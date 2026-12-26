// The telemetry layer of a service: JSON lines on stdout, traces and metrics over OTLP/HTTP.
import {
  Config,
  Duration,
  Effect,
  Layer,
  Logger,
  Option,
  Schema,
  Semaphore,
  Tracer,
} from "effect";
import {
  FetchHttpClient,
  HttpClient,
  HttpClientError,
  HttpClientRequest,
  HttpClientResponse,
} from "effect/http";
import {
  OtlpExporter,
  OtlpMetrics,
  OtlpSerialization,
  OtlpTracer,
} from "effect/observability";
import {
  exportedTracer,
  spanLogger,
  stdoutLogger,
  type TelemetryResource,
} from "./pipeline.ts";

export interface TelemetryOptions {
  /** The service's name when `OTEL_SERVICE_NAME` is not set. */
  readonly serviceName: string;
  /** What else every span and metric says of the process, such as the task it runs in. */
  readonly resourceAttributes?: Readonly<Record<string, string>>;
  readonly exportInterval?: Duration.Input;
  readonly shutdownTimeout?: Duration.Input;
  readonly requestTimeout?: Duration.Input;
}

const DEFAULT_REQUEST_TIMEOUT = Duration.seconds(5);
const MIN_REQUEST_TIMEOUT = Duration.millis(500);
const MAX_INFLIGHT_EXPORTS = 4;

const isHttpUrl = (text: string) =>
  ["http:", "https:"].includes(URL.parse(text)?.protocol ?? "") ||
  "an http(s) URL";
const HttpUrl = Schema.String.check(Schema.makeFilter(isHttpUrl));

const isProduction = (
  nodeEnv: Option.Option<string>,
  environment: Option.Option<string>,
) =>
  Option.contains(nodeEnv, "production") ||
  Option.contains(environment, "prod") ||
  Option.contains(environment, "production");

const telemetryConfig = (serviceName: string) =>
  Config.all({
    endpoint: Config.option(
      Config.schema(HttpUrl, "OTEL_EXPORTER_OTLP_ENDPOINT"),
    ),
    nodeEnv: Config.option(Config.String("NODE_ENV")),
    explicitEnvironment: Config.option(
      Config.NonEmptyString("DEPLOYMENT_ENVIRONMENT"),
    ),
    serviceName: Config.NonEmptyString("OTEL_SERVICE_NAME").pipe(
      Config.withDefault(serviceName),
    ),
    serviceVersion: Config.NonEmptyString("SERVICE_VERSION").pipe(
      Config.orElse(() => Config.NonEmptyString("APP_VERSION")),
      Config.withDefault("unknown"),
    ),
    instanceId: Config.option(Config.NonEmptyString("ECS_TASK_ID")),
  });

const otlpEndpoint = (baseUrl: string, path: string) =>
  HttpClientRequest.appendUrl(
    HttpClientRequest.get(baseUrl.replace(/\/+$/, "")),
    path,
  ).url;

const resolveRequestTimeout = (
  options: TelemetryOptions,
): Duration.Duration => {
  if (options.requestTimeout !== undefined)
    return Duration.fromInputUnsafe(options.requestTimeout);
  if (options.exportInterval !== undefined)
    return Duration.min(
      DEFAULT_REQUEST_TIMEOUT,
      Duration.max(
        MIN_REQUEST_TIMEOUT,
        Duration.times(Duration.fromInputUnsafe(options.exportInterval), 4),
      ),
    );
  return DEFAULT_REQUEST_TIMEOUT;
};

/**
 * Bounds every OTLP export request — both response headers AND full response body draining —
 * inside a per-attempt timeout and an in-flight concurrency ceiling so a stalling collector
 * aborts hung sockets, caps memory/FD growth, and lets OtlpExporter recover cleanly.
 */
const boundedOtlpHttpClient = (requestTimeout: Duration.Duration) =>
  Layer.effect(
    HttpClient.HttpClient,
    Effect.gen(function* () {
      const base = yield* HttpClient.HttpClient;
      const permits = yield* Semaphore.make(MAX_INFLIGHT_EXPORTS);
      const executeAndDrain = (request: HttpClientRequest.HttpClientRequest) =>
        Effect.scoped(
          base.execute(request).pipe(
            Effect.flatMap((response) =>
              Effect.map(response.arrayBuffer, (body) =>
                HttpClientResponse.fromWeb(
                  request,
                  new Response(
                    response.status === 204 || response.status === 304
                      ? null
                      : body,
                    {
                      status: response.status,
                      headers: response.headers,
                    },
                  ),
                ),
              ),
            ),
          ),
        ).pipe(
          Effect.timeout(requestTimeout),
          Effect.mapError((error) =>
            HttpClientError.isHttpClientError(error)
              ? error
              : new HttpClientError.HttpClientError({
                  reason: new HttpClientError.TransportError({
                    request,
                    cause: error,
                    description: "OTLP export timed out",
                  }),
                }),
          ),
        );
      return HttpClient.make((request) =>
        permits
          .withPermitsIfAvailable(1)(executeAndDrain(request))
          .pipe(
            Effect.flatMap(
              Option.match({
                onSome: Effect.succeed,
                onNone: () =>
                  Effect.fail(
                    new HttpClientError.HttpClientError({
                      reason: new HttpClientError.TransportError({
                        request,
                        description: "OTLP export concurrency limit reached",
                      }),
                    }),
                  ),
              }),
            ),
          ),
      );
    }),
  );

/**
 * The exporter's own HTTP client. One layer is built once for all who ask for it, with the settings of whoever asked first,
 * so sharing this one would undo a service's own, such as `redirect: "manual"`.
 */
const exportClient = Layer.fresh(FetchHttpClient.layer);

/**
 * JSON lines on stdout, and traces and metrics posted to `OTEL_EXPORTER_OTLP_ENDPOINT`. Without that setting nothing is
 * posted, and in production (`NODE_ENV=production` or `DEPLOYMENT_ENVIRONMENT=prod|production`) the layer fails.
 */
export const layer = (options: TelemetryOptions) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const config = yield* telemetryConfig(options.serviceName);
      const production = isProduction(
        config.nodeEnv,
        config.explicitEnvironment,
      );
      const endpoint = Option.isSome(config.endpoint)
        ? Option.some(config.endpoint.value)
        : production
          ? Option.some(
              yield* Config.schema(HttpUrl, "OTEL_EXPORTER_OTLP_ENDPOINT"),
            )
          : Option.none();
      const resource: TelemetryResource = {
        serviceName: config.serviceName,
        serviceVersion: config.serviceVersion,
        deploymentEnvironment: Option.getOrElse(
          config.explicitEnvironment,
          () => (production ? "production" : "development"),
        ),
        serviceInstanceId: Option.getOrElse(config.instanceId, () =>
          crypto.randomUUID(),
        ),
      };
      const logger = Logger.layer([stdoutLogger(resource), spanLogger]);
      if (Option.isNone(endpoint)) return logger;

      const otlpResource = {
        serviceName: resource.serviceName,
        serviceVersion: resource.serviceVersion,
        attributes: {
          ...options.resourceAttributes,
          "deployment.environment": resource.deploymentEnvironment,
          "deployment.environment.name": resource.deploymentEnvironment,
          "service.instance.id": resource.serviceInstanceId,
        },
      };
      const requestTimeout = resolveRequestTimeout(options);
      const otlp = Layer.mergeAll(
        OtlpTracer.make({
          url: otlpEndpoint(endpoint.value, "/v1/traces"),
          resource: otlpResource,
          exportInterval: options.exportInterval,
          shutdownTimeout: options.shutdownTimeout,
        }).pipe(
          Effect.map(exportedTracer),
          Layer.effect(Tracer.Tracer),
          Layer.provideMerge(OtlpExporter.layerFlusher),
        ),
        OtlpMetrics.layer({
          url: otlpEndpoint(endpoint.value, "/v1/metrics"),
          resource: otlpResource,
          exportInterval: options.exportInterval,
          shutdownTimeout: options.shutdownTimeout,
        }),
      ).pipe(
        Layer.provide(OtlpSerialization.layerJson),
        Layer.provide(boundedOtlpHttpClient(requestTimeout)),
        Layer.provide(logger),
      );

      return Layer.merge(otlp, logger);
    }),
  ).pipe(Layer.provide(exportClient));
