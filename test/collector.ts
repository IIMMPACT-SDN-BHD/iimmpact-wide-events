// The telemetry layer as a service runs it, with a collector that keeps what it is sent.
import { expect, spyOn } from "bun:test";
import { ConfigProvider, Effect, Layer, type Schema } from "effect";
import * as Telemetry from "../src/telemetry.ts";

type Env = Readonly<Record<string, string>>;

/** Runs `program` under the layer a service configures with `env`, to its exit. */
export const configured = <A, E>(env: Env, program: Effect.Effect<A, E>) => {
  const provider = ConfigProvider.layer(ConfigProvider.fromUnknown(env));
  const layer = Telemetry.layer({
    serviceName: "shop",
    resourceAttributes: { "aws.ecs.task.family": "shop-prod" },
  }).pipe(Layer.provide(provider));
  return Effect.runPromiseExit(program.pipe(Effect.provide(layer)));
};

/** What `program` writes to stdout and posts, by path, to a collector, once its layer has closed. */
export const shipped = async <A, E>(
  program: Effect.Effect<A, E>,
  answer: Schema.JsonObject = {},
) => {
  const posted = new Map<string, string>();
  const collector = Bun.serve({
    port: 0,
    fetch: async (request) => {
      const { pathname } = new URL(request.url);
      posted.set(
        pathname,
        (posted.get(pathname) ?? "") + (await request.text()),
      );
      return Response.json(answer);
    },
  });
  const written: Array<string> = [];
  const log = spyOn(console, "log").mockImplementation((...parts) => {
    written.push(parts.map(String).join(" "));
  });
  try {
    const exit = await configured(
      {
        OTEL_EXPORTER_OTLP_ENDPOINT: collector.url.origin,
        DEPLOYMENT_ENVIRONMENT: "prod",
      },
      program,
    );
    expect(exit).toMatchObject({ _tag: "Success" });
  } finally {
    log.mockRestore();
    await collector.stop(true);
  }
  return {
    lines: written.join("\n"),
    traces: posted.get("/v1/traces") ?? "",
    metrics: posted.get("/v1/metrics") ?? "",
  };
};
