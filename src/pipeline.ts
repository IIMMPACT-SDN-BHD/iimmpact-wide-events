// What leaves the process: a log line as flat JSON, a unit's span with its fields, and of routine
// work that went well no more than one. No error message leaves either way (`failure.ts`).
import {
  Array as Arr,
  Cause,
  Context,
  Duration,
  Exit,
  Formatter,
  Logger,
  Option,
  Predicate,
  Record,
  Tracer,
} from "effect";
import { CurrentLogAnnotations } from "effect/References";
import { failureFields, plain, type Plain, safeCause } from "./failure.ts";
import { PASS, RepeatedPass, SLOW_PASS, WideEvent } from "./index.ts";

export interface TelemetryResource {
  readonly serviceName: string;
  readonly serviceVersion: string;
  readonly deploymentEnvironment: string;
  readonly serviceInstanceId: string;
}

/** What one logged value says: its text, and its fields if it is an object. */
interface Said {
  readonly text: ReadonlyArray<string>;
  readonly fields: Readonly<Record<string, Plain>>;
}

const isFields = (value: Plain): value is Readonly<Record<string, Plain>> =>
  Predicate.isObject(value);

const saidBy = <A>(part: A): Said => {
  if (part instanceof WideEvent)
    return { text: [part.message], fields: Record.map(part.fields, plain) };
  const copy = plain(part);
  if (isFields(copy)) return { text: [], fields: copy };
  return {
    text: [Predicate.isString(copy) ? copy : Formatter.formatJson(copy)],
    fields: {},
  };
};

const textOf = (said: ReadonlyArray<Said>) =>
  said.flatMap(({ text }) => text).join(" ");

/** The keys every line has, which no field may replace: an object's `message` may be someone else's words. */
const ENVELOPE: ReadonlySet<string> = new Set([
  "timestamp",
  "level",
  "message",
  "cause",
  "service",
  "version",
  "env",
  "trace_id",
  "span_id",
]);

/** The fields a line has from what was logged and its annotations. */
const fieldsOf = (
  { fiber }: Logger.Options<unknown>,
  said: ReadonlyArray<Said>,
) => {
  const annotations = Record.map(fiber.getRef(CurrentLogAnnotations), plain);
  const parts = [annotations, ...said.map(({ fields }) => fields)];
  return Record.filter(
    Object.fromEntries(parts.flatMap((part) => Object.entries(part))),
    (_, name) => !ENVELOPE.has(name),
  );
};

const envelope = (
  resource: TelemetryResource,
  { date, fiber, logLevel }: Logger.Options<unknown>,
) => {
  const span = Option.getOrUndefined(
    Context.getOption(fiber.context, Tracer.ParentSpan),
  );
  return {
    before: { timestamp: date.toISOString(), level: logLevel.toUpperCase() },
    after: {
      service: resource.serviceName,
      version: resource.serviceVersion,
      env: resource.deploymentEnvironment,
      trace_id: span?.traceId,
      span_id: span?.spanId,
    },
  };
};

/**
 * A log line as one flat JSON object: its text as `message`, and the fields of its wide event, its objects and its
 * annotations at the top level, where a log store makes each an attribute to filter and group by.
 */
const formatLine = (
  resource: TelemetryResource,
  options: Logger.Options<unknown>,
): string => {
  const { before, after } = envelope(resource, options);
  const said = Arr.ensure(options.message).map(saidBy);
  const fields = fieldsOf(options, said);
  if (options.cause.reasons.length === 0)
    return Formatter.formatJson({
      ...before,
      message: textOf(said),
      ...fields,
      ...after,
    });
  const failure = failureFields(options.cause);
  const cause = Cause.pretty(safeCause(options.cause));
  return Formatter.formatJson({
    ...before,
    message: textOf(said) || cause,
    ...failure,
    ...fields,
    cause,
    ...after,
  });
};

/** What a log that could not be written leaves instead. */
const unwritten = (
  resource: TelemetryResource,
  options: Logger.Options<unknown>,
) => {
  const { before, after } = envelope(resource, options);
  const message = "a log could not be written";
  return Formatter.formatJson({ ...before, message, ...after });
};

/** Each log as one line of flat JSON, for a collector that makes every top-level key an attribute. */
export const lineLogger = (resource: TelemetryResource) =>
  Logger.make<unknown, string>((options) =>
    Option.getOrElse(Option.liftThrowable(formatLine)(resource, options), () =>
      unwritten(resource, options),
    ),
  );

/** `logger`, whose own failure is never the program's. */
const guarded = <A>(logger: Logger.Logger<unknown, A>) =>
  Logger.make<unknown, void>((options) => {
    Option.liftThrowable(() => logger.log(options))();
  });

/** `lineLogger` on stdout. */
export const stdoutLogger = (resource: TelemetryResource) =>
  guarded(Logger.withConsoleLog(lineLogger(resource)));

/** Only a unit's end says how long it took. */
const isUnitsEvent = <A>(part: A) =>
  part instanceof WideEvent && part.fields["duration_ms"] !== undefined;

/** One logged value as a span's event names it. */
const named = <A>(part: A) => {
  const { text, fields } = saidBy(part);
  return text.length > 0
    ? text
    : [Formatter.formatJson(Record.remove(fields, "message"))];
};

/**
 * Effect's span-event logger, but for a unit's event, whose fields are its span's attributes already. Any other
 * `WideEvent` was written outside a unit: its message is an event of the span it was written in. The span's own
 * tracer copies the annotations (`exportingSafely`).
 */
export const spanLogger = guarded(
  Logger.make<unknown, void>((options) => {
    const parts = Arr.ensure(options.message);
    if (!parts.some(isUnitsEvent))
      Logger.tracerLogger.log({
        ...options,
        message: parts.flatMap(named).join(" "),
        cause: safeCause(options.cause),
      });
  }),
);

/** A URL without what may be a credential or name anyone: its user, query and fragment. */
const placeOf = <A>(url: A) => {
  const parsed = Predicate.isString(url) ? URL.parse(url) : null;
  return parsed === null ? undefined : `${parsed.origin}${parsed.pathname}`;
};

/** What a span may say under `name`; nothing for a header or a query, which carry credentials under any name. */
const attributeOf = <A>(name: string, value: A): Plain => {
  if (name === "url.full") return placeOf(value);
  return /^(?:url\.query$|http\.(?:request|response)\.header\.)/u.test(name)
    ? undefined
    : plain(value);
};

const copyAttributes = (attributes: Readonly<Record<string, unknown>>) =>
  Record.filter(
    Record.map(attributes, (value, name) => attributeOf(name, value)),
    (value) => value !== undefined,
  );

const attributesOf = (attributes: Readonly<Record<string, unknown>>) =>
  Option.getOrElse(
    Option.liftThrowable(copyAttributes)(attributes),
    () => ({}),
  );

const linkOf = ({ span, attributes }: Tracer.SpanLink) => ({
  span,
  attributes: attributesOf(attributes),
});

const linksOf = (links: ReadonlyArray<Tracer.SpanLink>) =>
  links.flatMap((link) => Option.toArray(Option.liftThrowable(linkOf)(link)));

/** `tracer` given only plain data, and of a failure what `safeCause` tells. The program still sees the failure whole. */
const exportingSafely = (tracer: Tracer.Tracer): Tracer.Tracer =>
  Tracer.make({
    context: tracer.context,
    span(options) {
      const span = tracer.span({ ...options, links: linksOf(options.links) });
      const attribute = span.attribute.bind(span);
      const event = span.event.bind(span);
      const addLinks = span.addLinks.bind(span);
      const end = span.end.bind(span);
      span.attribute = (name, value) => {
        const said = attributeOf(name, value);
        if (said !== undefined) attribute(name, said);
      };
      span.event = (name, at, attributes = {}) =>
        event(name, at, attributesOf(attributes));
      span.addLinks = (links) => addLinks(linksOf(links));
      span.end = (at, exit) =>
        end(
          at,
          Exit.isFailure(exit) ? Exit.failCause(safeCause(exit.cause)) : exit,
        );
      return span;
    },
  });

/** The trace of a repeated pass or of a request, which may turn out not to be worth finding. */
interface HeldTrace {
  /** Something in it was worth finding: its spans are exported as they end. */
  kept: boolean;
  /** Its root span ended, and the steps it held were not worth finding. */
  over: boolean;
  /** Its ended spans, until it is kept or over. */
  held: Array<HeldSpan>;
}

/** One span of such a trace, and how to export it once it has ended without that. */
interface HeldSpan {
  readonly trace: HeldTrace;
  readonly parent: HeldSpan | undefined;
  release: (() => void) | undefined;
  ended: boolean;
}

/** Exports what `span` hangs from, itself included, where it ended unexported. */
const exportUpFrom = (span: HeldSpan) => {
  for (let at: HeldSpan | undefined = span; at !== undefined; at = at.parent) {
    at.release?.();
    at.release = undefined;
  }
};

/** How much of a trace is worth exporting: every span, its root alone, or nothing. */
type Worth = "whole" | "root" | "none";

/** What the traces of quiet requests that went well are worth, by their server span (`http.ts`). */
export const quietRequests = new WeakMap<Tracer.AnySpan, Worth>();

/** Ended spans one trace may hold: a pass that takes more steps and then fails is exported without the rest. */
const MAX_HELD = 1000;

/**
 * `tracer` without the steps of what went well over and over: loops poll and probes ask every few seconds, and would
 * bury every other trace. A repeated pass (`WideEvent.repeated`) that found nothing to do leaves nothing, and one that
 * did something its root alone; a quiet request leaves what `quietRequests` says. Spans are held as they end, and all
 * exported once a unit of work in the trace writes its event, a line is logged, the pass fails or is slow, or any other
 * request ends. Work that outlives its trace and then has something to tell is exported with the spans it hangs from. A
 * held span keeps no result: a statement's is every row it read.
 */
const droppingRoutine = (tracer: Tracer.Tracer): Tracer.Tracer => {
  const held = new WeakMap<object, HeldSpan>();
  return Tracer.make({
    context: tracer.context,
    span(options) {
      const span = tracer.span(options);
      const repeats = Context.get(options.annotations, RepeatedPass);
      const parent = repeats
        ? undefined
        : Option.getOrUndefined(
            Option.flatMapNullishOr(options.parent, (above) => held.get(above)),
          );
      const starts =
        repeats || (options.kind === "server" && parent === undefined);
      const trace: HeldTrace | undefined = starts
        ? { kept: false, over: false, held: [] }
        : parent?.trace;
      if (trace === undefined) return span;
      const own: HeldSpan = {
        trace,
        parent,
        release: undefined,
        ended: false,
      };
      held.set(span, own);
      const keep = () => {
        trace.kept = true;
        for (const ended of trace.held.splice(0)) exportUpFrom(ended);
        exportUpFrom(own);
      };
      const end = span.end.bind(span);
      const attribute = span.attribute.bind(span);
      const event = span.event.bind(span);
      // A pass writes its own event on its root as it ends, so what the trace is worth is for the end to say.
      let told = false;
      let outcome: unknown;
      span.attribute = (name, value) => {
        attribute(name, value);
        if (name === "outcome") outcome = value;
        if (name !== "event") return;
        if (repeats && value === PASS) told = true;
        else keep();
      };
      span.event = (...args) => {
        event(...args);
        if (!told) keep();
      };
      const worth = (endTime: bigint): Worth => {
        if (!repeats) return quietRequests.get(span) ?? "whole";
        if (!told) return "none";
        const took = Duration.nanos(endTime - options.startTime);
        return outcome === "ok" && Duration.isLessThan(took, SLOW_PASS)
          ? "root"
          : "whole";
      };
      span.end = (endTime, exit) => {
        // Effect ends a client's span with its failure, then again with the scope around it.
        if (own.ended) return;
        own.ended = true;
        const ended = Exit.asVoid(exit);
        own.release = () => end(endTime, ended);
        const broke =
          Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause);
        // A failure inside work that goes on is that work's to record: only its own, or a later one, tells itself.
        if (trace.kept || (broke && (starts || trace.over))) return keep();
        if (trace.over) return;
        if (!starts) {
          if (trace.held.length < MAX_HELD) trace.held.push(own);
          return;
        }
        const worthy = worth(endTime);
        if (worthy === "whole") return keep();
        trace.over = true;
        trace.held = [];
        if (worthy === "root") exportUpFrom(own);
      };
      return span;
    },
  });
};

/** `tracer` given only what may be exported and is worth finding; a held failure is its summary already. */
export const exportedTracer = (tracer: Tracer.Tracer) =>
  exportingSafely(droppingRoutine(tracer));
