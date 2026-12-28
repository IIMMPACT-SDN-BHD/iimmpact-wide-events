// What a program logs and which of its spans it exports, as the telemetry layer writes and samples them.
import { Effect, Layer, Logger, Predicate, Schema, Tracer } from "effect";
import { type Quiet, QuietLoops } from "./index.ts";
import { exportedTracer, lineLogger, spanLogger } from "./pipeline.ts";

const Line = Schema.fromJsonString(Schema.Record(Schema.String, Schema.Json));
const parse = Schema.decodeUnknownSync(Line);

/** What a program given `layer` logs, a test server's address apart, and which of its spans it exports. */
export const observed = () => {
  const lines: Array<typeof Line.Type> = [];
  const spans: Array<Tracer.Span> = [];
  const format = lineLogger({
    serviceName: "test",
    serviceVersion: "v1",
    deploymentEnvironment: "test",
    serviceInstanceId: "task",
  });
  const exporting = Tracer.make({
    span: (options) => {
      const span = Tracer.nativeTracer.span(options);
      const end = span.end.bind(span);
      span.end = (at, exit) => {
        end(at, exit);
        spans.push(span);
      };
      return span;
    },
  });
  const layer = Layer.mergeAll(
    Layer.succeed(QuietLoops, new Map<string, Quiet>()),
    Logger.layer([
      Logger.make((options) => {
        const line = parse(format.log(options));
        const text = line["message"];
        if (!(Predicate.isString(text) && text.startsWith("Listening on")))
          lines.push(line);
      }),
      spanLogger,
    ]),
    Layer.succeed(Tracer.Tracer, exportedTracer(exporting)),
  );
  return { lines, spans, layer };
};

/** Runs what `program` makes of the spans exported so far to its exit, observed. */
export const watching = async <A, E>(
  program: (spans: ReadonlyArray<Tracer.Span>) => Effect.Effect<A, E>,
) => {
  const seen = observed();
  const exit = await Effect.runPromiseExit(
    program(seen.spans).pipe(Effect.provide(seen.layer)),
  );
  return { ...seen, exit };
};

/** Runs `effect` to its exit, observed. */
export const run = <A, E>(effect: Effect.Effect<A, E>) =>
  watching(() => effect);
