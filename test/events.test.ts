import { describe, expect, test } from "bun:test";
import { Cause, Clock, Deferred, Duration, Effect, Exit, Fiber } from "effect";
import { SqlError } from "effect/sql";
import { TestClock } from "effect/testing";
import * as WideEvent from "../src/index.ts";
import { run, watching } from "../src/testing.ts";

describe("jobs", () => {
  test("a job writes one flat line, and its span carries the same fields", async () => {
    const { lines, spans } = await run(
      Effect.gen(function* () {
        yield* WideEvent.set({ result: "valid" });
        yield* WideEvent.count("supplier_calls");
        yield* WideEvent.count("supplier_calls");
      }).pipe(WideEvent.job("order.sync", { order_id: "A-1" })),
    );
    expect(lines).toMatchObject([
      {
        level: "INFO",
        message: "order.sync A-1 valid ok",
        event: "order.sync",
        order_id: "A-1",
        result: "valid",
        supplier_calls: 2,
        outcome: "ok",
        service: "test",
        env: "test",
        trace_id: spans[0]?.traceId,
        span_id: spans[0]?.spanId,
      },
    ]);
    expect(spans.length).toBe(1);
    expect(Object.fromEntries(spans[0]?.attributes ?? [])).toEqual({
      event: "order.sync",
      order_id: "A-1",
      result: "valid",
      supplier_calls: 2,
      outcome: "ok",
    });
  });

  test("a step that failed is the job's line, not one of its own", async () => {
    const { lines } = await run(
      WideEvent.failed("the read failed", { error_type: "Unavailable" }).pipe(
        WideEvent.job("order.sync", {}),
      ),
    );
    expect(lines).toMatchObject([
      {
        level: "WARN",
        outcome: "failed",
        error_type: "Unavailable",
        error_message: "the read failed",
      },
    ]);
  });

  test("a failed batch job says its SQLSTATE but not what PostgreSQL said, and the batch goes on", async () => {
    const failure = new SqlError.SqlError({
      reason: new SqlError.UnknownError({
        cause: {
          severity: "ERROR",
          code: "57014",
          detail: "phone +60199887766",
        },
        message: "private +60199887766",
      }),
    });
    const { lines, exit } = await run(
      Effect.fail(failure).pipe(WideEvent.batchJob("order.sync", {})),
    );
    expect(Exit.isSuccess(exit)).toBe(true);
    expect(lines).toMatchObject([
      {
        level: "WARN",
        outcome: "failed",
        error_type: "SqlError",
        sqlstate: "57014",
      },
    ]);
    expect(Bun.inspect(lines)).not.toContain("+60199887766");
  });

  test("a bug is one error line with where it was thrown, never what it said", async () => {
    const { lines, spans } = await run(
      Effect.sync(() => {
        throw new TypeError("private\n    at +60199887766 (x.ts:1:1)");
      }).pipe(WideEvent.batchJob("order.sync", {})),
    );
    expect(lines).toMatchObject([
      { level: "ERROR", outcome: "failed", error_type: "TypeError" },
    ]);
    expect(lines[0]?.["error_stack"]).toContain("events.test.ts");
    expect(Bun.inspect(lines)).not.toContain("private");
    expect(Bun.inspect(lines)).not.toContain("+60199887766");
    expect(spans[0]?.attributes.has("error_stack")).toBe(false);
  });

  test("a bug whose name is a sentence, or whose stack cannot be read, is still one line", async () => {
    const quoting = Object.assign(new Error("x"), {
      name: "Key (phone)=(+60199887766) exists",
      stack: null,
    });
    const hostile = Object.defineProperty(new Error("x"), "stack", {
      get: () => {
        throw new Error("no stack");
      },
    });
    const addressed = Object.assign(new Error("x"), {
      name: "buyer@example.test",
      reason: "sent to buyer@example.test",
    });
    const taxed = { _tag: "IG12345678901", reason: "IG12345678901" };
    const { lines } = await run(
      Effect.forEach([quoting, hostile, addressed, taxed], (bug) =>
        Effect.die(bug).pipe(WideEvent.batchJob("order.sync", {})),
      ),
    );
    expect(lines).toMatchObject([
      { level: "ERROR", error_type: "unknown" },
      { level: "ERROR", error_type: "Unreadable" },
      { level: "ERROR", error_type: "unknown" },
      { level: "ERROR", error_type: "unknown" },
    ]);
    expect(Bun.inspect(lines)).not.toContain("example.test");
    expect(Bun.inspect(lines)).not.toContain("12345678901");
    expect(Bun.inspect(lines)).not.toContain("+60199887766");
  });

  test("an interruption whose cleanup breaks is a failure", async () => {
    const { lines } = await run(
      Effect.failCause(
        Cause.combine(Cause.interrupt(1), Cause.die(new Error("cleanup"))),
      ).pipe(WideEvent.job("order.sync", {})),
    );
    expect(lines).toMatchObject([{ level: "ERROR", outcome: "failed" }]);
  });

  test("what outlives its job is a line of its own", async () => {
    const { lines } = await run(
      Effect.gen(function* () {
        const answered = yield* Deferred.make<void>();
        const late = yield* Deferred.await(answered).pipe(
          Effect.andThen(WideEvent.failed("too late")),
          Effect.forkDetach,
          WideEvent.job("order.cancel", {}),
        );
        yield* Deferred.succeed(answered, undefined);
        yield* Fiber.join(late);
      }),
    );
    expect(lines.map(({ message }) => message)).toEqual([
      "order.cancel ok",
      "too late",
    ]);
  });
});

describe("failures one after another", () => {
  const first = { _tag: "First", reason: "denied", operation: "one" };

  test("the last one's fields replace all of the one before", async () => {
    const { lines } = await run(
      Effect.gen(function* () {
        yield* WideEvent.failed("first", { step: 1 }, Cause.fail(first));
        yield* WideEvent.failed("next", {}, Cause.fail({ _tag: "Next" }));
      }).pipe(WideEvent.job("order.sync", {})),
    );
    expect(lines).toMatchObject([
      {
        error_type: "Next",
        error_message: "next",
        first_error_message: "first",
        failed_steps: 2,
        step: 1,
      },
    ]);
    expect(lines[0]).not.toHaveProperty("error_reason");
    expect(lines[0]).not.toHaveProperty("error_operation");
  });

  test("one alone is not counted", async () => {
    const { lines } = await run(
      WideEvent.failed("only").pipe(WideEvent.job("order.sync", {})),
    );
    expect(lines).toMatchObject([{ error_message: "only" }]);
    expect(lines[0]).not.toHaveProperty("failed_steps");
    expect(lines[0]).not.toHaveProperty("first_error_message");
  });

  test("one told without a cause leaves nothing of the one before", async () => {
    const { lines } = await run(
      Effect.gen(function* () {
        yield* WideEvent.failed("first", {}, Cause.fail(first));
        yield* WideEvent.failed("next", { error_type: "Next" });
      }).pipe(WideEvent.job("order.sync", {})),
    );
    expect(lines).toMatchObject([{ error_type: "Next" }]);
    expect(lines[0]).not.toHaveProperty("error_reason");
  });

  test("a SQLSTATE of digits is kept", async () => {
    const { lines } = await run(
      Effect.fail({ _tag: "Unavailable", sqlstate: "57014" }).pipe(
        WideEvent.batchJob("order.sync", {}),
      ),
    );
    expect(lines).toMatchObject([{ sqlstate: "57014" }]);
  });

  test("an ending keeps its own word for the outcome and its own time", async () => {
    const { lines, spans } = await run(
      Effect.void.pipe(
        WideEvent.recorded("queue.outcome", {}, () => ({
          outcome: "superseded",
          level: "Warn",
          message: "queue superseded",
          duration: Duration.millis(250),
        })),
        Effect.withSpan("queue"),
      ),
    );
    expect(lines).toMatchObject([
      { level: "WARN", outcome: "superseded", duration_ms: 250 },
    ]);
    expect(spans[0]?.attributes.get("outcome")).toBe("superseded");
  });

  test("an ending keeps from the span what only the line may say", async () => {
    const { lines, spans } = await run(
      WideEvent.set({ order_id: 7 }).pipe(
        WideEvent.recorded("order.place", {}, () => ({
          outcome: "ok",
          level: "Info",
          message: "order.place ok",
          fields: { result: "placed", reason: null },
          lineFields: { body: "masked", order_id: 8 },
        })),
        Effect.withSpan("order.place"),
      ),
    );
    expect(lines).toMatchObject([
      { order_id: 7, result: "placed", body: "masked" },
    ]);
    const attributes = Object.fromEntries(spans[0]?.attributes ?? []);
    expect(attributes).toMatchObject({ order_id: 7, result: "placed" });
    expect(attributes).not.toHaveProperty("body");
    expect(attributes).not.toHaveProperty("reason");
  });

  test("an ending that breaks does not change how the unit ended", async () => {
    const { lines, exit } = await run(
      Effect.succeed(1).pipe(
        WideEvent.recorded("order.sync", {}, () => {
          throw new Error("private");
        }),
      ),
    );
    expect(exit).toMatchObject({ _tag: "Success", value: 1 });
    expect(lines).toMatchObject([
      { message: "an event could not be written", event: "order.sync" },
    ]);
    expect(Bun.inspect(lines)).not.toContain("private");
  });
});

describe("a log line outside a job", () => {
  test("is flat: its objects and annotations are top-level fields", async () => {
    const { lines } = await run(
      Effect.logWarning("two parts", { month: "2026-10" }).pipe(
        Effect.annotateLogs({ error_code: "X", level: "not the level" }),
      ),
    );
    expect(lines).toMatchObject([
      {
        level: "WARN",
        message: "two parts",
        month: "2026-10",
        error_code: "X",
      },
    ]);
  });
});

describe("loop passes", () => {
  /** Three passes of a loop that runs `pass`, failed or not. */
  const looped = <E>(pass: Effect.Effect<unknown, E>) =>
    run(
      pass.pipe(
        WideEvent.pass("reservations"),
        Effect.exit,
        Effect.repeat({ times: 2 }),
      ),
    );

  /** The line and the span an idle loop starts with, to say that it runs. */
  const running = {
    lines: [{ event: "loop.pass", loop: "reservations", idle_passes: 1 }],
    spans: ["Loop.reservations"],
  };
  const names = (spans: ReadonlyArray<{ readonly name: string }>) =>
    spans.map(({ name }) => name);

  test("an idle loop says once that it runs, without its steps, and then nothing", async () => {
    let passes = 0;
    const { lines, spans } = await looped(
      Effect.sync(() => (passes += 1)).pipe(Effect.withSpan("sql.execute")),
    );
    expect(passes).toBeGreaterThan(1);
    expect(lines).toMatchObject(running.lines);
    expect(lines.length).toBe(1);
    expect(names(spans)).toEqual(running.spans);
  });

  test("an idle loop writes a line an hour, with what it found unchanged", async () => {
    const waiting = WideEvent.state({ waits_for: "statement" });
    const { lines } = await run(
      Effect.gen(function* () {
        const clock = yield* TestClock.make();
        const after = Effect.fn("after")(function* (
          minutes: number,
          found: Effect.Effect<void>,
        ) {
          yield* clock.adjust(Duration.minutes(minutes));
          yield* found.pipe(
            WideEvent.pass("reservations"),
            Effect.provideService(Clock.Clock, clock),
          );
        });
        yield* after(0, waiting);
        yield* after(20, waiting);
        yield* after(20, waiting);
        yield* after(20, waiting);
        yield* after(20, WideEvent.set({ sold: 1 }));
        yield* after(50, waiting);
        yield* after(20, waiting);
      }).pipe(Effect.scoped),
    );
    expect(
      lines.map(({ idle_passes, waits_for, sold }) => ({
        idle_passes,
        waits_for,
        sold,
      })),
    ).toEqual([
      { idle_passes: 1, waits_for: "statement", sold: undefined },
      { idle_passes: 3, waits_for: "statement", sold: undefined },
      { idle_passes: undefined, waits_for: undefined, sold: 1 },
      { idle_passes: 2, waits_for: "statement", sold: undefined },
    ]);
  });

  test("a pass that did something and went well is one line and one span", async () => {
    const { lines, spans } = await looped(
      Effect.void.pipe(
        Effect.withSpan("sql.execute"),
        Effect.andThen(WideEvent.count("rows_changed", 2)),
      ),
    );
    expect(lines.length).toBe(3);
    expect(spans.map(({ name }) => name)).toEqual([
      "Loop.reservations",
      "Loop.reservations",
      "Loop.reservations",
    ]);
    expect(lines[0]).toMatchObject({ span_id: spans[0]?.spanId });
  });

  test("one that failed at a step, or was slow, is exported with its steps", async () => {
    const step = Effect.void.pipe(Effect.withSpan("sql.execute"));
    const failed = await looped(
      step.pipe(Effect.andThen(WideEvent.failed("a row was skipped"))),
    );
    const slow = await run(
      Effect.gen(function* () {
        const clock = yield* TestClock.make();
        yield* step.pipe(
          Effect.andThen(clock.adjust("10 seconds")),
          WideEvent.pass("reservations"),
          Effect.provideService(Clock.Clock, clock),
        );
      }).pipe(Effect.scoped),
    );
    for (const { spans } of [failed, slow])
      expect(spans.map(({ name }) => name)).toContain("sql.execute");
  });

  test("a line of its own in a healthy pass keeps the pass's steps", async () => {
    const line = Effect.logWarning(
      new WideEvent.WideEvent("lease", { event: "work.lease" }),
    );
    const { lines, spans } = await looped(
      Effect.void.pipe(
        Effect.withSpan("sql.execute"),
        Effect.andThen(line),
        Effect.andThen(WideEvent.count("rows_changed")),
      ),
    );
    expect(lines.length).toBe(6);
    expect(spans.map(({ name }) => name)).toContain("sql.execute");
  });

  test("steps past the thousandth are not held", async () => {
    const steps = Effect.void.pipe(
      Effect.withSpan("step"),
      Effect.repeat({ times: 1200 }),
    );
    expect(names((await looped(steps)).spans)).toEqual(running.spans);
    const late = WideEvent.failed("late");
    const { spans } = await looped(steps.pipe(Effect.andThen(late)));
    expect(spans.length).toBe(3 * 1001);
  });

  test("a held span keeps the first way it ended", async () => {
    const { spans } = await looped(
      Effect.gen(function* () {
        const span = yield* Effect.makeSpan("call");
        span.end(1n, Exit.fail("refused"));
        span.end(2n, Exit.void);
        yield* WideEvent.failed("told");
      }),
    );
    const call = spans.find(({ name }) => name === "call");
    expect(call?.status).toMatchObject({
      endTime: 1n,
      exit: { _tag: "Failure" },
    });
  });

  test("a pass that handled a failure and recorded nothing is still idle", async () => {
    const { lines, spans } = await looped(
      Effect.fail("not ready").pipe(
        Effect.withSpan("check"),
        Effect.catch(() => Effect.void),
      ),
    );
    expect(lines).toMatchObject(running.lines);
    expect(names(spans)).toEqual(running.spans);
  });

  test("a pass whose job did something is exported whole, the job's line naming the loop", async () => {
    let passes = 0;
    const once = Effect.suspend(() =>
      (passes += 1) === 2
        ? Effect.void.pipe(WideEvent.job("stock.release", {}))
        : Effect.void,
    );
    const { lines, spans } = await looped(
      Effect.void.pipe(Effect.withSpan("sql.execute"), Effect.andThen(once)),
    );
    expect(lines).toMatchObject([
      ...running.lines,
      { event: "stock.release", loop: "reservations" },
    ]);
    expect(new Set(spans.map(({ name }) => name))).toEqual(
      new Set(["Loop.reservations", "stock.release", "sql.execute"]),
    );
  });

  test("a long job is exported while it runs, and a held span keeps no rows", async () => {
    const { spans, exit } = await watching((exported) =>
      Effect.gen(function* () {
        yield* Effect.succeed(["a row"]).pipe(Effect.withSpan("sql.execute"));
        const before = exported.length;
        const during = yield* Effect.gen(function* () {
          yield* Effect.void;
          return exported.map(({ status }) => status);
        }).pipe(WideEvent.job("invoice.make", {}));
        return { before, during };
      }).pipe(WideEvent.pass("invoices")),
    );
    expect(exit).toMatchObject(
      Exit.succeed({
        before: 0,
        during: [{ _tag: "Ended", exit: Exit.void }],
      }),
    );
    expect(spans.length).toBe(3);
  });

  /** The exported spans, by name, once `end` has run in a span whose own parent and pass ended idle before it. */
  const outlived = async (end: Effect.Effect<void, string>) => {
    const { spans, lines } = await run(
      Effect.gen(function* () {
        const over = yield* Deferred.make<void>();
        const late = yield* Deferred.await(over).pipe(
          Effect.andThen(end),
          Effect.withSpan("late"),
          Effect.exit,
          Effect.forkDetach,
          Effect.withSpan("step"),
          WideEvent.pass("deliveries"),
        );
        yield* Deferred.succeed(over, undefined);
        yield* Fiber.join(late);
      }),
    );
    return { lines, names: spans.map(({ name }) => name).sort() };
  };

  test("what outlives an idle pass is exported with all it hangs from, if it has something to tell", async () => {
    const whole = ["Loop.deliveries", "late", "step"];
    expect((await outlived(Effect.void)).names).toEqual(["Loop.deliveries"]);
    expect((await outlived(Effect.fail("late"))).names).toEqual(whole);
    const told = await outlived(WideEvent.failed("too late"));
    expect(told.lines.at(-1)).toMatchObject({ message: "too late" });
    expect(told.names).toEqual(whole);
    const remarked = await outlived(WideEvent.remarked("odd", { odd: true }));
    expect(remarked.lines.at(-1)).toMatchObject({
      message: "odd",
      odd: true,
    });
    expect(whole.filter((name) => !remarked.names.includes(name))).toEqual([]);
  });

  test("every failed pass is a line and a trace, and the loop goes on", async () => {
    const { lines, spans } = await looped(Effect.fail({ _tag: "Broken" }));
    expect(lines.length).toBeGreaterThan(1);
    expect(lines[0]).toMatchObject({
      level: "ERROR",
      event: "loop.pass",
      loop: "reservations",
      outcome: "failed",
      error_type: "Broken",
    });
    expect(spans.length).toBe(lines.length);
  });
});
