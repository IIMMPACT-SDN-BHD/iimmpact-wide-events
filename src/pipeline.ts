// What leaves the process: a log line as flat JSON, a unit's span with its fields, and no trace of an idle pass. No
// error message leaves either way (`failure.ts`).
import {
  Array as Arr,
  Cause,
  Context,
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
import { RepeatedPass, WideEvent } from "./index.ts";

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

const isUnitsEvent = <A>(part: A) =>
  part instanceof WideEvent && part.fields["event"] !== undefined;

/** One logged value as a span's event names it. */
const named = <A>(part: A) => {
  const { text, fields } = saidBy(part);
  return text.length > 0
    ? text
    : [Formatter.formatJson(Record.remove(fields, "message"))];
};

/**
 * Effect's span-event logger, but for a unit's event, whose fields are its span's attributes already. A `WideEvent`
 * without one was written outside a unit: its message is an event of the span it was written in. The span's own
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

const linksOf = (links: ReadonlyArray<Tracer.SpanLink>) =>
  links.map((link) => ({ ...link, attributes: attributesOf(link.attributes) }));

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

interface RepeatedTrace {
  /** Something in it was worth finding: its spans are exported as they end. */
  kept: boolean;
  /** Its root span ended with nothing worth finding. */
  idle: boolean;
  /** Its ended spans, until it is kept or idle. */
  held: Array<PassSpan>;
}

/** One span of a repeated pass, and how to export it once it has ended without that. */
interface PassSpan {
  readonly trace: RepeatedTrace;
  readonly parent: PassSpan | undefined;
  release: (() => void) | undefined;
  ended: boolean;
}

/** Exports what `span` hangs from, itself included, where it ended unexported. */
const exportUpFrom = (span: PassSpan) => {
  for (let at: PassSpan | undefined = span; at !== undefined; at = at.parent) {
    at.release?.();
    at.release = undefined;
  }
};

/** Spans one pass may hold: past it the pass did enough to be exported. */
const MAX_HELD = 1000;

/**
 * `tracer` exporting a repeated pass's trace (`WideEvent.repeated`) only once something in it is worth finding: a
 * unit of work wrote its event, a line was logged, or the pass failed. Until then its ended spans are held, and dropped
 * when the pass ends idle; the loops poll every few seconds, so idle passes would bury every other trace. Work that
 * outlives an idle pass and then has something to tell is exported with the spans it hangs from. A held span keeps no
 * result: a statement's is every row it read.
 */
const droppingIdlePasses = (tracer: Tracer.Tracer): Tracer.Tracer => {
  const passes = new WeakMap<object, PassSpan>();
  return Tracer.make({
    context: tracer.context,
    span(options) {
      const span = tracer.span(options);
      const starts = Context.get(options.annotations, RepeatedPass);
      const parent = starts
        ? undefined
        : Option.getOrUndefined(
            Option.flatMapNullishOr(options.parent, (above) =>
              passes.get(above),
            ),
          );
      const trace: RepeatedTrace | undefined = starts
        ? { kept: false, idle: false, held: [] }
        : parent?.trace;
      if (trace === undefined) return span;
      const own: PassSpan = {
        trace,
        parent,
        release: undefined,
        ended: false,
      };
      passes.set(span, own);
      const keep = () => {
        trace.kept = true;
        for (const ended of trace.held.splice(0)) exportUpFrom(ended);
        exportUpFrom(own);
      };
      const end = span.end.bind(span);
      const attribute = span.attribute.bind(span);
      const event = span.event.bind(span);
      span.attribute = (name, value) => {
        attribute(name, value);
        if (name === "event") keep();
      };
      span.event = (...args) => {
        event(...args);
        keep();
      };
      span.end = (endTime, exit) => {
        // Effect ends a client's span with its failure, then again with the scope around it.
        if (own.ended) return;
        own.ended = true;
        const ended = Exit.asVoid(exit);
        own.release = () => end(endTime, ended);
        const broke =
          Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause);
        // A failure inside a pass that goes on is the pass's to record: only its own, or a later one, tells itself.
        if (trace.kept || (broke && (starts || trace.idle))) return keep();
        if (trace.idle) return;
        if (starts) {
          trace.idle = true;
          trace.held = [];
          return;
        }
        trace.held.push(own);
        if (trace.held.length > MAX_HELD) keep();
      };
      return span;
    },
  });
};

/** `tracer` given only what may be exported and is worth finding. */
export const exportedTracer = (tracer: Tracer.Tracer) =>
  droppingIdlePasses(exportingSafely(tracer));
