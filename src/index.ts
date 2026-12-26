// Wide events: one flat log line per unit of work, a request or a job, written once when it ends. What the unit
// learns on the way (`set`, `count`, `failed`) is a field of that line, never a line of its own, and an attribute of
// the unit's span, so one query on `outcome` or an id finds both. Fields carry ids, codes and counts.
import {
  Cause,
  Clock,
  Context,
  Duration,
  Effect,
  Exit,
  Option,
  Record,
  Ref,
} from "effect";
import { failureFields, type Fields, NOTHING_KNOWN } from "./failure.ts";

export { failureFields, type Fields } from "./failure.ts";

/** How a unit ended: a request answered 4xx is `refused`, one its caller gave up or a shutdown stopped `interrupted`. */
export type Outcome = "ok" | "refused" | "failed" | "interrupted";

/** A log line whose fields the logger writes at the top level (`telemetry.ts`). */
export class WideEvent {
  readonly message: string;
  readonly fields: Fields;
  constructor(message: string, fields: Fields) {
    this.message = message;
    this.fields = Record.filter(fields, (value) => value != null);
  }
}

type Gravity = "Warn" | "Error";

/** What a unit has recorded so far. */
interface Unit {
  readonly fields: Fields;
  readonly counts: Readonly<Record<string, number>>;
  /** Whether the unit recorded anything: a loop pass that did not is idle. */
  readonly worked: boolean;
  /** How gravely a step of it failed (`failed`, `gaveUp`), none when none did, though the unit itself went on. */
  readonly degraded: Option.Option<Gravity>;
  /** Its line is written: what a fiber that outlives it records comes too late. */
  readonly ended: boolean;
}

/** The unit running now, shared by every fiber it forks. */
const Current = Context.Reference<Option.Option<Ref.Ref<Unit>>>(
  "@iimmpact-sdn-bhd/wide-events/Unit",
  { defaultValue: Option.none },
);

const patched = (unit: Unit, patch: Partial<Unit>): Unit => ({
  ...unit,
  ...patch,
  worked: true,
});

/** Changes the current unit, unless there is none or it has ended; answers whether it did. */
const change = (patch: (unit: Unit) => Partial<Unit>) =>
  Effect.service(Current).pipe(
    Effect.flatMap(
      Option.match({
        onNone: () => Effect.succeed(false),
        onSome: Ref.modify((unit) =>
          unit.ended ? [false, unit] : [true, patched(unit, patch(unit))],
        ),
      }),
    ),
  );

/** Adds `fields` to the current unit's event; answers whether there was one. */
const add = (fields: Fields) =>
  change((unit) => ({ fields: { ...unit.fields, ...fields } }));

/** Adds `fields` to the current unit's event; nothing outside one. */
export const set = (fields: Fields) => add(fields).pipe(Effect.asVoid);

/** Adds `by` to the current unit's counter `name`; zero leaves an idle pass idle. */
export const count = (name: string, by = 1) =>
  by === 0
    ? Effect.void
    : change(({ counts }) => ({
        counts: { ...counts, [name]: (counts[name] ?? 0) + by },
      })).pipe(Effect.asVoid);

const graver = (known: Option.Option<Gravity>, next: Gravity) =>
  Option.some(Option.contains(known, "Error") ? "Error" : next);

const noted =
  (level: Gravity) =>
  (
    message: string,
    fields: Fields = {},
    cause: Cause.Cause<unknown> = Cause.empty,
  ) =>
    Effect.gen(function* () {
      const known =
        cause.reasons.length > 0 ? failureFields(cause) : NOTHING_KNOWN;
      const all = { ...known, ...fields };
      const gravity = Cause.hasDies(cause) ? "Error" : level;
      const recorded = yield* change((unit) => ({
        fields: { ...unit.fields, ...all, error_message: message },
        degraded: graver(unit.degraded, gravity),
      }));
      if (!recorded)
        yield* Effect.logWithLevel(gravity)(
          new WideEvent(message, { ...all, outcome: "failed" }),
        );
    });

/**
 * A step that failed while its unit goes on, with what a log may say of `cause` (`failureFields`): `message`, fixed
 * wording, is the event's `error_message`. Outside a unit, or in work that outlives one, it is a line of its own.
 */
export const failed = noted("Warn");

/** `failed` for a step nothing tries again: the event is an error. */
export const gaveUp = noted("Error");

/** Adds `fields` to the current unit's event, which goes on well; in work that outlives one, a line `message` of its own. */
export const remarked = Effect.fn("WideEvent.remarked")(function* (
  message: string,
  fields: Fields,
) {
  if (!(yield* add(fields)))
    yield* Effect.logWarning(new WideEvent(message, fields));
});

/** Fields SigNoz names on every span itself, or that only a log line needs. */
const LOG_ONLY: ReadonlySet<string> = new Set([
  "status_code",
  "duration_ms",
  "method",
  "endpoint",
  "http.route",
  "user_agent",
  "error_stack",
]);

/** What a unit's end adds to its event, and whether the event is worth a line. */
export interface Ending {
  /** An `Outcome`, or the word a service's alerts and runbooks already read. */
  readonly outcome: Outcome | (string & {});
  readonly level: "Info" | Gravity;
  readonly message: string;
  readonly fields?: Fields;
  /** What only its line says, too long or too personal for a span: a masked request body, a phone number. */
  readonly lineFields?: Fields;
  /** How long it took, when what the unit did last, such as recording its end, is not its time. */
  readonly duration?: Duration.Duration;
  readonly written?: boolean;
}

export interface Ended {
  readonly fields: Fields;
  readonly worked: boolean;
  readonly degraded: Unit["degraded"];
  readonly duration: Duration.Duration;
}

/** Writes the event of `unit`, ended so after `duration`, on the current span and as a line. */
const write = (
  event: string,
  unit: Unit,
  duration: Duration.Duration,
  ended: Ending,
) => {
  const counts = Record.map(unit.counts, Math.round);
  const all = {
    event,
    ...unit.fields,
    ...counts,
    ...ended.fields,
    outcome: ended.outcome,
    duration_ms: Math.round(Duration.toMillis(ended.duration ?? duration)),
  };
  const line = new WideEvent(ended.message, { ...ended.lineFields, ...all });
  return Effect.annotateCurrentSpan(
    Record.filter(all, (value, name) => value != null && !LOG_ONLY.has(name)),
  ).pipe(Effect.andThen(Effect.logWithLevel(ended.level)(line)));
};

/** `telling` of the unit `event`, whose own failure never changes how the unit ended. */
const harmless = <A, E, R>(event: string, telling: Effect.Effect<A, E, R>) =>
  telling.pipe(
    Effect.catchCause((cause) =>
      Effect.logError("an event could not be written", { event }, cause),
    ),
    Effect.ignoreCause,
  );

/**
 * `effect` as one unit named `event`, whose line is written when it ends, however it ends. The current span is the
 * unit's: it carries the event's fields.
 */
export const recorded =
  <A, E>(
    event: string,
    fields: Fields,
    ending: (exit: Exit.Exit<A, E>, unit: Ended) => Ending,
  ) =>
  <R>(effect: Effect.Effect<A, E, R>) =>
    Effect.gen(function* () {
      const outer = yield* Effect.service(Current);
      const around = yield* Effect.forEach(Option.toArray(outer), Ref.get);
      const loop = around[0]?.fields["loop"];
      const unit = yield* Ref.make<Unit>({
        fields: loop === undefined ? fields : { loop, ...fields },
        counts: {},
        worked: false,
        degraded: Option.none(),
        ended: false,
      });
      const started = yield* Clock.monotonicTimeNanos;
      return yield* effect.pipe(
        Effect.provideService(Current, Option.some(unit)),
        Effect.onExit((exit) =>
          harmless(
            event,
            Effect.gen(function* () {
              const now = yield* Clock.monotonicTimeNanos;
              const duration = Duration.nanos(now - started);
              const last = yield* Ref.updateAndGet(unit, (open) => ({
                ...open,
                ended: true,
              }));
              const ended = ending(exit, { ...last, duration });
              if (ended.written !== false)
                yield* write(event, last, duration, ended);
            }),
          ),
        ),
      );
    });

/** A unit as its line's message names it. */
interface Named {
  readonly event: string;
  readonly subject: Fields[string];
}

/** Named by the first field it starts with, such as the document it works on. */
const named = (event: string, fields: Fields): Named => ({
  event,
  subject: Object.values(fields).find((value) => value != null),
});

const endOf = <A, E>(
  { event, subject }: Named,
  exit: Exit.Exit<A, E>,
  unit: Ended,
): Ending => {
  const outcome = Exit.isSuccess(exit)
    ? Option.isSome(unit.degraded)
      ? "failed"
      : "ok"
    : Cause.hasInterruptsOnly(exit.cause)
      ? "interrupted"
      : "failed";
  return {
    outcome,
    level:
      outcome === "failed" && Exit.isFailure(exit)
        ? "Error"
        : outcome === "interrupted"
          ? "Warn"
          : Option.getOrElse(unit.degraded, () => "Info" as const),
    message: [event, subject, unit.fields["result"], outcome]
      .filter((part) => part !== undefined && part !== null)
      .join(" "),
    fields: Exit.isFailure(exit) ? failureFields(exit.cause) : {},
  };
};

const jobEnding =
  (
    event: string,
    fields: Fields,
    ending: <A, E>(exit: Exit.Exit<A, E>, unit: Ended) => Ending,
  ) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      recorded(event, fields, (exit, unit) => ending(exit, unit)),
      // Named from its start, so its pass is exported while a long job runs (`droppingRoutine`).
      Effect.withSpan(event, { attributes: { event } }),
    );

/**
 * `effect` as a job named `event` of its own span and line, such as one document's submission. Its first field is
 * what it works on, which the line's message names.
 */
export const job = (event: string, fields: Fields) =>
  jobEnding(event, fields, (exit, unit) =>
    endOf(named(event, fields), exit, unit),
  );

/** The end of a batch's step, whose failure the next pass tries again: a warning, unless it is a bug. */
const endOfStep =
  (step: Named) =>
  <A, E>(exit: Exit.Exit<A, E>, unit: Ended): Ending => {
    const ending = endOf(step, exit, unit);
    return Exit.isFailure(exit) && !Cause.hasDies(exit.cause)
      ? { ...ending, level: "Warn" }
      : ending;
  };

/** `job` for one step of a batch: a failure ends the step, not the batch; interruption still stops the pass. */
export const batchJob =
  (event: string, fields: Fields) =>
  <A, E, R>(step: Effect.Effect<A, E, R>): Effect.Effect<void, never, R> =>
    step.pipe(
      jobEnding(event, fields, endOfStep(named(event, fields))),
      Effect.asVoid,
      Effect.catchCause((cause) =>
        Cause.hasInterrupts(cause) ? Effect.interrupt : Effect.void,
      ),
    );

/** Marks the root span of a repeated pass, whose trace is exported only if the pass did something (`telemetry.ts`). */
export const RepeatedPass = Context.Reference<boolean>(
  "@iimmpact-sdn-bhd/wide-events/RepeatedPass",
  { defaultValue: () => false },
);

/** `effect` as a trace of its own that is exported only if a unit in it wrote its event, a log was written or it failed. */
export const repeated = (name: string) =>
  Effect.withSpan(name, {
    root: true,
    annotations: Context.make(RepeatedPass, true),
  });

/** The event of a pass, which ends its trace. */
export const PASS = "loop.pass";

/** A pass that took this long is told of though it found nothing to do, and with every step it took. */
export const SLOW_PASS = Duration.seconds(10);

const endOfPass = <A, E>(
  loop: string,
  exit: Exit.Exit<A, E>,
  unit: Ended,
): Ending => {
  const ending = endOf({ event: PASS, subject: loop }, exit, unit);
  const idle =
    !unit.worked &&
    ending.outcome !== "failed" &&
    Duration.isLessThan(unit.duration, SLOW_PASS);
  return { ...ending, written: !idle };
};

/**
 * One pass of loop `loop`: an idle one, that recorded nothing and ended well, leaves no line and no trace. One that did
 * something and ended well is its line and one span.
 */
export const pass =
  (loop: string) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      recorded(PASS, { loop }, (exit, unit) => endOfPass(loop, exit, unit)),
      repeated(`Loop.${loop}`),
    );
