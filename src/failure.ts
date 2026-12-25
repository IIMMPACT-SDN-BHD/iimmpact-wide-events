// What a log line or a span may say. An error's message can quote anything: the row PostgreSQL refused, the URL a
// client called, the body a server answered. So none is ever repeated, only names, codes and source locations.
// Whatever else a program logs is copied into plain data once, and only the copy is written.
import {
  Cause,
  DateTime,
  Option,
  Predicate,
  Record,
  Result,
  Schema,
  SchemaGetter,
} from "effect";
import { SqlError } from "effect/sql";

export type Value = string | number | boolean | null | undefined;
/** Fields by name, in snake_case; an absent or null one is not written. */
export type Fields = Readonly<Record<string, Value>>;

/**
 * A name as code writes one. Text of another shape, such as an address, a sentence or a run of digits as long as a
 * phone, identity or tax number's, may quote what failed.
 */
const isCodeName = Schema.is(
  Schema.String.check(Schema.isPattern(/^(?!.*\d{6})[A-Za-z][\w.:/-]{0,99}$/u)),
);
const codeName = (text: string | undefined) =>
  isCodeName(text) ? text : undefined;

/** The fields of a failure a log may repeat; everything else on the error is ignored. */
const Classified = Schema.Struct({
  _tag: Schema.optional(Schema.String),
  reason: Schema.optional(
    Schema.Union([
      Schema.String,
      Schema.Struct({ _tag: Schema.String }).pipe(
        Schema.decodeTo(Schema.String, {
          decode: SchemaGetter.transform((reason) => reason._tag),
          encode: SchemaGetter.transform((tag) => ({ _tag: tag })),
        }),
      ),
    ]),
  ),
  operation: Schema.optional(Schema.String),
  httpStatus: Schema.optional(Schema.Number),
  sqlstate: Schema.optional(Schema.NullOr(Schema.String)),
  constraint: Schema.optional(Schema.NullOr(Schema.String)),
});
const classify = Schema.decodeUnknownOption(Classified);

const Sqlstate = Schema.String.check(Schema.isPattern(/^[0-9A-Z]{5}$/u));
const isSqlstate = Schema.is(Sqlstate);

/**
 * PostgreSQL's error response. A driver's or the socket's own error (`ECONNRESET`) carries a `code` too, but no
 * severity, and says nothing about what the server did.
 */
const decodeServerError = Schema.decodeUnknownOption(
  Schema.Struct({
    severity: Schema.String,
    code: Sqlstate,
    // The driver sets this key on every error, and names a constraint only when one was broken.
    constraint: Schema.optional(Schema.NullOr(Schema.String)),
  }),
);

/** Every field a failure may have, so that spreading one failure's over another's leaves nothing of the first. */
export const NOTHING_KNOWN = {
  error_type: undefined,
  error_reason: undefined,
  error_operation: undefined,
  error_http_status: undefined,
  error_stack: undefined,
  sqlstate: undefined,
  constraint: undefined,
} satisfies Fields;

/** An SQL failure's kind, operation, SQLSTATE and constraint, never the server's message or DETAIL. */
const sqlFields = ({ reason }: SqlError.SqlError): Fields => {
  const server = Option.getOrUndefined(decodeServerError(reason.cause));
  return {
    error_type: "SqlError",
    error_reason: reason._tag,
    error_operation: codeName(reason.operation),
    sqlstate: server?.code,
    constraint: codeName(server?.constraint ?? undefined),
  };
};

const LOCATION =
  /^\s+at (?:.*\()?((?:file:|node:|bun:|native|\/|[A-Za-z]:[\\/])[^\s()]*:\d+:\d+)\)?$/u;
const MAX_FRAMES = 12;

/** `stack` below its message, or nothing when it cannot be told where the message ends. */
const belowMessage = (stack: string, message: string) => {
  const at = message === "" ? -1 : stack.indexOf(message);
  if (at >= 0) return stack.slice(at + message.length);
  const [first = "", ...rest] = stack.split("\n");
  return isCodeName(first.replace(/:\s*$/u, "")) ? rest.join("\n") : "";
};

/** Where a defect was thrown: the source locations of its stack, without the message above them. */
const framesOf = ({ message, stack }: Error) => {
  if (!Predicate.isString(stack) || !Predicate.isString(message))
    return undefined;
  const frames = belowMessage(stack, message)
    .split("\n")
    .flatMap((line) => LOCATION.exec(line)?.[1] ?? []);
  return frames.slice(0, MAX_FRAMES).join("\n") || undefined;
};

const nameOf = (tag: string | undefined, error: Option.Option<Error>) =>
  [tag, Option.getOrUndefined(error)?.name].find(isCodeName) ?? "unknown";

const readFailure = (cause: Cause.Cause<unknown>): Fields => {
  const defect = Result.getSuccess(Cause.findDefect(cause));
  const found = Option.orElse(Cause.findErrorOption(cause), () => defect);
  if (Option.isNone(found)) return { error_type: "Interrupted" };
  const error_stack = Option.filter(defect, Predicate.isError).pipe(
    Option.map(framesOf),
    Option.getOrUndefined,
  );
  if (SqlError.isSqlError(found.value)) {
    const failure = sqlFields(found.value);
    return { ...failure, error_stack };
  }
  const fields = Option.getOrUndefined(classify(found.value));
  return {
    error_stack,
    error_type: nameOf(fields?._tag, Option.filter(found, Predicate.isError)),
    error_reason: codeName(fields?.reason),
    error_operation: codeName(fields?.operation),
    error_http_status: fields?.httpStatus,
    sqlstate: isSqlstate(fields?.sqlstate) ? fields.sqlstate : undefined,
    constraint: codeName(fields?.constraint ?? undefined),
  };
};

/**
 * What a log may say about a failure, or a defect when there is none: its tag and classified fields (reason,
 * operation, HTTP status, SQLSTATE) and a defect's stack frames, never a message or a response body. A field it does
 * not have is there as `undefined`, so these replace an earlier failure's whole.
 */
export const failureFields = (cause: Cause.Cause<unknown>): Fields => {
  const known = Option.getOrElse(
    Option.liftThrowable(readFailure)(cause),
    (): Fields => ({ error_type: "Unreadable" }),
  );
  return { ...NOTHING_KNOWN, ...known };
};

const present = (fields: Fields) =>
  Record.filter(fields, (value) => value != null);

/** `failure` as an error object that says only what `failureFields` does. */
const summary = <E>(reason: Cause.Fail<E> | Cause.Die) => {
  const { error_type, error_stack, ...rest } = present(
    failureFields(Cause.fromReasons([reason])),
  );
  const name = String(error_type);
  const said = Object.entries(rest).map(([key, value]) => `${key}=${value}`);
  const message = said.join(" ") || name;
  const frames = String(error_stack ?? "")
    .split("\n")
    .flatMap((frame) => (frame === "" ? [] : [`    at ${frame}`]));
  return {
    name,
    message,
    stack: [`${name}: ${message}`, ...frames].join("\n"),
  };
};

/** `cause` with each failure and defect as its summary, for whatever prints a cause whole. */
export const safeCause = <E>(cause: Cause.Cause<E>) =>
  Cause.fromReasons(
    cause.reasons.map((reason) =>
      reason._tag === "Interrupt"
        ? reason
        : (reason._tag === "Fail"
            ? Cause.makeFailReason(summary(reason))
            : Cause.makeDieReason(summary(reason))
          ).annotate(Cause.reasonAnnotations(reason)),
    ),
  );

/** Plain data, holding nothing that could still change or run. */
export type Plain =
  | string
  | number
  | boolean
  | null
  | undefined
  | ReadonlyArray<Plain>
  | { readonly [name: string]: Plain };

/** How much of one value is copied: a log is for reading. */
const MAX_NODES = 500;
const MAX_DEPTH = 6;
const CUT = "[cut]";
const UNREADABLE = "[unreadable]";

/** An error, a cause or one of its reasons, or a plain object that says what went wrong as one does. */
const asFailure = <A extends object>(
  value: A,
): Option.Option<Cause.Cause<unknown>> => {
  if (Cause.isCause(value)) return Option.some(value);
  if (Cause.isReason(value)) return Option.some(Cause.fromReasons([value]));
  const tagged =
    Object.hasOwn(value, "_tag") && Object.hasOwn(value, "message");
  return tagged || Predicate.isError(value)
    ? Option.some(Cause.fail(value))
    : Option.none();
};

const isPlainObject = <A extends object>(value: A) => {
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === null || prototype === Object.prototype;
};

/** Its own data by name: a getter is not run, and a method is not data. */
const dataOf = <A extends object>(value: A) =>
  Object.entries(Object.getOwnPropertyDescriptors(value)).flatMap(
    ([name, { enumerable, value: held }]) =>
      enumerable === true && held !== undefined && !Predicate.isFunction(held)
        ? [[name, held] as const]
        : [],
  );

const copier = () => {
  let left = MAX_NODES;
  const copy = <A>(value: A, depth: number): Plain => {
    if (Predicate.isString(value) || Predicate.isBoolean(value)) return value;
    if (Predicate.isNumber(value)) return value;
    if (value === null || value === undefined) return undefined;
    if (Predicate.isBigInt(value)) return value.toString();
    if (!Predicate.isObjectOrArray(value)) return UNREADABLE;
    left -= 1;
    if (left < 0 || depth > MAX_DEPTH) return CUT;
    const failure = asFailure(value);
    if (Option.isSome(failure)) return present(failureFields(failure.value));
    if (DateTime.isDateTime(value)) return DateTime.formatIso(value);
    if (value instanceof Date) {
      const at = Date.prototype.getTime.call(value);
      return Number.isNaN(at) ? UNREADABLE : new Date(at).toISOString();
    }
    if (Array.isArray(value))
      return Array.from(
        { length: Math.min(value.length, MAX_NODES) },
        (_, at) => copy(value[at], depth + 1),
      );
    // Another class's instance may hold, or turn into, anything.
    if (!isPlainObject(value)) return UNREADABLE;
    return Object.fromEntries(
      dataOf(value)
        .slice(0, MAX_NODES)
        .map(([name, held]) => [name, copy(held, depth + 1)]),
    );
  };
  return <A>(value: A) => copy(value, 0);
};

/** `value` as plain data, each failure in it as `failureFields` tells it. Never throws. */
export const plain = <A>(value: A): Plain =>
  Option.getOrElse(Option.liftThrowable(copier())(value), () => UNREADABLE);
