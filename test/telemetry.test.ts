// The layer as a service runs it: the bytes it writes to stdout and posts to a collector.
import { expect, mock, spyOn, test } from "bun:test";
import { Cause, Effect, Exit, Layer, Metric, Schema, Tracer } from "effect";
import { FetchHttpClient, HttpClient, HttpClientRequest } from "effect/http";
import { SqlError } from "effect/sql";
import * as WideEvent from "../src/index.ts";
import { configured, shipped } from "./collector.ts";

const decodeLine = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Json)),
);

const SECRET = "+60199887766";

const sqlFailure = new SqlError.SqlError({
  reason: new SqlError.UnknownError({
    cause: {
      severity: "ERROR",
      code: "23505",
      constraint: "buyer_phone_key",
      detail: `Key (phone)=(${SECRET}) already exists`,
    },
    message: `private ${SECRET}`,
  }),
});

/** Every shape a failure that quotes something private has come in. */
const failures = new Map<string, Effect.Effect<never, unknown>>(
  Object.entries({
    "a bug": Effect.die(new TypeError(`private ${SECRET}`)),
    "a thrown text": Effect.die(`private ${SECRET}`),
    "a typed failure": Effect.fail({
      _tag: "Refused",
      message: `private ${SECRET}`,
      body: SECRET,
    }),
    "an SQL failure": Effect.fail(sqlFailure),
    "an SQL failure inside another error": Effect.fail(
      new Error(`private ${SECRET}`, { cause: sqlFailure }),
    ),
    "an error that cannot be read": Effect.die(
      Object.defineProperty(new Error(SECRET), "stack", {
        get: () => {
          throw new Error(SECRET);
        },
      }),
    ),
  }),
);

for (const [name, failure] of failures)
  test(`${name} reaches neither stdout nor a trace with what it said`, async () => {
    const { lines, traces } = await shipped(
      Effect.gen(function* () {
        yield* Effect.exit(failure.pipe(WideEvent.job("order.pay", {})));
        const exit = yield* Effect.exit(failure);
        if (Exit.isFailure(exit)) {
          yield* Effect.logWarning("outside a unit", exit.cause);
          yield* Effect.logWarning("held", { inner: { cause: exit.cause } });
          yield* Effect.logWarning("annotated").pipe(
            Effect.annotateLogs({ failed: { errors: exit.cause.reasons } }),
          );
        }
      }).pipe(Effect.withSpan("around")),
    );
    expect(lines).toContain("order.pay failed");
    for (const said of ["outside a unit", "held", "annotated"])
      expect(lines).toContain(said);
    expect(traces).toContain("order.pay");
    expect(traces).toContain("exception.type");
    for (const said of [lines, traces]) {
      expect(said).not.toContain("private");
      expect(said).not.toContain("60199887766");
    }
  });

/** What is logged or put on a span may itself hold, or turn into, something private. */
const holders = new Map(
  Object.entries({
    "an error": () => new Error(SECRET),
    "a tagged object": () => ({ _tag: "Denied", message: SECRET }),
    "a nested cause": () => ({ a: [{ b: Exit.fail(new Error(SECRET)) }] }),
    "a map": () => new Map([["a", new Error(SECRET)]]),
    "a toJSON": () => ({ toJSON: () => SECRET }),
    "a getter": () => ({
      get a() {
        return SECRET;
      },
    }),
    "a class of its own": () =>
      new (class {
        toString = () => SECRET;
      })(),
    "a list with its own toJSON": () =>
      new (class extends Array<string> {
        toJSON = () => SECRET;
      })(),
    "a date with its own text": () =>
      Object.assign(new Date(0), { toISOString: () => SECRET }),
    "a cycle": () => {
      const loop: Array<unknown> = [new Error(SECRET)];
      loop.push(loop);
      return loop;
    },
    "a proxy that throws": () =>
      new Proxy(
        {},
        {
          getPrototypeOf: () => {
            throw new Error(SECRET);
          },
        },
      ),
    "an object that cannot be text": () => ({ message: { toString: null } }),
  }),
);

for (const [name, make] of holders)
  test(`${name} can be logged, annotated and put on a span, and says nothing private`, async () => {
    const value = make();
    const link = {
      span: Tracer.externalSpan({
        spanId: "1".repeat(16),
        traceId: "2".repeat(32),
      }),
      attributes: { value },
    };
    const { lines, traces } = await shipped(
      Effect.gen(function* () {
        yield* Effect.logWarning("logged", value);
        yield* Effect.logWarning(value);
        yield* Effect.logWarning("annotated").pipe(
          Effect.annotateLogs({ value }),
        );
        yield* Effect.annotateCurrentSpan("value", value);
        const span = yield* Effect.currentSpan;
        span.event("told", 0n, { value });
        span.addLinks([link]);
      }).pipe(
        Effect.withSpan("around", { attributes: { value }, links: [link] }),
        Effect.orDie,
      ),
    );
    expect(lines.split("\n").map((line) => decodeLine(line)).length).toBe(3);
    expect(lines).toContain("annotated");
    expect(traces).toContain("around");
    expect(traces).toContain("told");
    for (const said of [lines, traces])
      expect(said).not.toContain("60199887766");
  });

test("a request's query, credentials and headers are on no span", async () => {
  const server = Bun.serve({
    port: 0,
    fetch: () => new Response("", { headers: { "x-session": SECRET } }),
  });
  const url = `http://user:pa55word@${server.url.host}/orders`;
  const request = HttpClientRequest.get(url).pipe(
    HttpClientRequest.setUrlParams({ password: "pa55word" }),
    HttpClientRequest.setHeader("x-supplier-key", "pa55word"),
  );
  const { traces } = await shipped(
    Effect.gen(function* () {
      const client = yield* Layer.build(FetchHttpClient.layer);
      yield* Effect.provideContext(HttpClient.execute(request), client);
    }).pipe(Effect.scoped),
  );
  await server.stop(true);
  expect(traces).toContain(`http://${server.url.host}/orders`);
  expect(traces).not.toContain("pa55word");
  expect(traces).not.toContain("60199887766");
  expect(traces).not.toContain("x-session");
});

test("every span and metric says what the service adds of its process", async () => {
  const { traces, metrics } = await shipped(
    Effect.void.pipe(
      WideEvent.job("order.pay", {}),
      Effect.andThen(Metric.update(Metric.counter("orders"), 1)),
    ),
  );
  for (const posted of [traces, metrics]) {
    expect(posted).toContain('"aws.ecs.task.family"');
    expect(posted).toContain('"deployment.environment"');
  }
});

test("what a collector answers is not repeated", async () => {
  const { lines } = await shipped(Effect.void.pipe(Effect.withSpan("around")), {
    partialSuccess: { rejectedSpans: 1, errorMessage: `private ${SECRET}` },
  });
  // Effect says so from 4.2.2 on.
  for (const line of lines.split("\n").filter((each) => each !== ""))
    expect(decodeLine(line)).toMatchObject({
      message: "OTLP partial success",
      rejected: 1,
    });
  expect(lines).not.toContain("private");
});

test("a stdout that fails does not fail the program", async () => {
  const log = spyOn(console, "log").mockImplementation(() => {
    throw new Error("stdout is closed");
  });
  const paid = Effect.gen(function* () {
    yield* Effect.logInfo("one");
    return 1;
  });
  const exit = await configured({}, WideEvent.job("order.pay", {})(paid));
  log.mockRestore();
  expect(exit).toMatchObject({ _tag: "Success", value: 1 });
});

test("a trace says what kind of failure it was and where a bug was thrown", async () => {
  const { traces } = await shipped(
    Effect.all(
      [
        Effect.fail(sqlFailure).pipe(WideEvent.batchJob("a", {})),
        Effect.sync(() => {
          throw new RangeError("private");
        }).pipe(WideEvent.batchJob("b", {})),
      ],
      { discard: true },
    ),
  );
  expect(traces).toContain("sqlstate=23505");
  expect(traces).toContain("constraint=buyer_phone_key");
  expect(traces).toContain("RangeError");
  expect(traces).toContain("telemetry.test.ts");
});

test("a stack says where, whatever became of its message", async () => {
  const changed = new Error(`x\n    at ${SECRET}:1:1`);
  changed.message = "changed";
  const unnamed = new Error("");
  unnamed.stack = `Bad\n    at ${SECRET}:1:1`;
  unnamed.name = `Bad\n    at ${SECRET}:1:1`;
  const { lines, traces } = await shipped(
    Effect.forEach([changed, unnamed, sqlFailure], (bug) =>
      Effect.die(bug).pipe(WideEvent.batchJob("order.pay", {})),
    ),
  );
  expect(lines + traces).not.toContain("60199887766");
  expect(lines.split("\n")[2]).toContain("telemetry.test.ts");
});

test("what is said beside a cause is kept, and an odd value costs only itself", async () => {
  const beside = { sqlstate: "57014", at: new Date("never"), order_id: "42" };
  const hostile = new Proxy(
    {},
    {
      ownKeys: () => {
        throw new Error(SECRET);
      },
    },
  );
  const { lines } = await shipped(
    Effect.gen(function* () {
      yield* Effect.logError("broke", beside, Cause.fail(new Error("private")));
      const span = yield* Effect.currentSpan;
      span.event("told", 0n, hostile);
    }).pipe(Effect.withSpan("around"), Effect.orDie),
  );
  expect(decodeLine(lines)).toMatchObject({
    error_type: "Error",
    sqlstate: "57014",
    order_id: "42",
  });
});

test("a line outside a unit has its cause's fields at the top level", async () => {
  const { lines } = await shipped(
    Effect.logError("not stored", { supplier: "acme" }, sqlFailure),
  );
  expect(decodeLine(lines)).toMatchObject({
    message: "not stored",
    supplier: "acme",
    error_type: "SqlError",
    sqlstate: "23505",
    service: "shop",
    env: "prod",
  });
});

test("an SQL failure that broke no constraint still has its SQLSTATE", async () => {
  const missing = new SqlError.SqlError({
    reason: new SqlError.UnknownError({
      cause: { severity: "ERROR", code: "42703", constraint: undefined },
    }),
  });
  const { lines } = await shipped(Effect.logError("not read", missing));
  expect(decodeLine(lines)).toMatchObject({ sqlstate: "42703" });
});

test("without a collector a service refuses to start in production, and exports nothing elsewhere", async () => {
  const refused = await configured({ NODE_ENV: "production" }, Effect.void);
  expect(Exit.isFailure(refused)).toBe(true);
  const log = spyOn(console, "log").mockImplementation(() => undefined);
  const elsewhere = Effect.fail(new Error("private")).pipe(
    WideEvent.batchJob("order.pay", {}),
  );
  expect(Exit.isSuccess(await configured({}, elsewhere))).toBe(true);
  const lines = log.mock.calls.map(([line]) => String(line));
  log.mockRestore();
  expect(lines.map((line) => decodeLine(line))).toMatchObject([
    { event: "order.pay", outcome: "failed", env: "development" },
  ]);
  expect(lines.join()).not.toContain("private");
});

test("a service's HTTP client keeps the settings it was built with", async () => {
  const fetch = mock((_url: URL | RequestInfo, _init?: RequestInit) =>
    Promise.resolve(new Response()),
  );
  const client = FetchHttpClient.layer.pipe(
    Layer.provide(
      Layer.succeed(FetchHttpClient.RequestInit, { redirect: "manual" }),
    ),
  );
  const ask = HttpClient.get("https://biller.example");
  const asked = Layer.build(client).pipe(
    Effect.flatMap((built) => Effect.provideContext(ask, built)),
    Effect.scoped,
    Effect.provideService(
      FetchHttpClient.Fetch,
      Object.assign(fetch, { preconnect: globalThis.fetch.preconnect }),
    ),
  );
  await shipped(asked);
  expect(fetch.mock.calls[0]?.[1]?.redirect).toBe("manual");
});
