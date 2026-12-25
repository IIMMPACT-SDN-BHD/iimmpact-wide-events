// The `http.request` event: one per request a server answers, written inside its server span.
import { type Cause, Effect, Exit, Option } from "effect";
import {
  HttpMiddleware,
  HttpServerError,
  HttpServerRequest,
  type HttpServerResponse,
} from "effect/http";
import { HttpApiError } from "effect/http-api";
import * as WideEvent from "./index.ts";
import { quietRequests } from "./pipeline.ts";

export interface RequestEventOptions {
  /** Requests that write no line when they go well, such as health probes, and leave one span. `path` has no query. */
  readonly quiet?: (path: string) => boolean;
  /** Quiet requests that leave no span either. An alert that counts probes needs theirs. */
  readonly untraced?: (path: string) => boolean;
  /** What a request's event repeats of its answer: codes and ids, never free text. */
  readonly answered?: (
    request: HttpServerRequest.HttpServerRequest,
    response: HttpServerResponse.HttpServerResponse,
  ) => WideEvent.Fields;
}

/** A request the API's schemas refused (400), by the part at fault: never its value or the schema's message. */
const refusedFields = (cause: Cause.Cause<unknown>): WideEvent.Fields => {
  for (const reason of cause.reasons) {
    const failure = reason._tag === "Die" ? reason.defect : undefined;
    if (HttpApiError.HttpApiSchemaError.is(failure))
      return { error_type: "InvalidRequest", error_code: failure.kind };
  }
  return WideEvent.failureFields(cause);
};

const CLIENT_ABORTED = 499;

const outcomeOf = (status: number): WideEvent.Outcome => {
  if (status === CLIENT_ABORTED) return "interrupted";
  if (status >= 500) return "failed";
  return status >= 400 ? "refused" : "ok";
};

const LEVEL = {
  ok: "Info",
  refused: "Warn",
  interrupted: "Warn",
  failed: "Error",
} as const;

/** An error the request recorded stays one whatever it then answered. */
const levelOf = (
  outcome: WideEvent.Outcome,
  degraded: WideEvent.Ended["degraded"],
) => {
  if (Option.contains(degraded, "Error")) return "Error";
  return outcome === "ok"
    ? Option.getOrElse(degraded, () => LEVEL.ok)
    : LEVEL[outcome];
};

/** The `endpoint` of a request no route has claimed: its path, which may name anyone, is only on its span. */
const UNMATCHED = "unmatched";

const noFields = (): WideEvent.Fields => ({});

/**
 * Writes each request's event, around everything that answers it. `endpoint` is the route that matched unless a
 * handler sets it to something more exact.
 */
export const requestEvents = ({
  quiet = () => false,
  untraced = () => false,
  answered = noFields,
}: RequestEventOptions = {}) =>
  HttpMiddleware.make((app) =>
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const path = request.url.split(/[?#]/u)[0] ?? "";
      const span = yield* Effect.option(Effect.currentSpan);
      const endOf = (
        exit: Exit.Exit<HttpServerResponse.HttpServerResponse, unknown>,
        unit: WideEvent.Ended,
      ): WideEvent.Ending => {
        const [response, cause] = Exit.isSuccess(exit)
          ? [exit.value, Option.none()]
          : HttpServerError.causeResponseStripped(exit.cause);
        const outcome = outcomeOf(response.status);
        const matched = Option.map(span, ({ attributes }) =>
          attributes.get("http.route"),
        ).pipe(
          Option.filter((route) => route !== undefined),
          Option.map(String),
        );
        const route =
          unit.fields["http.route"] ?? Option.getOrUndefined(matched);
        const endpoint = unit.fields["endpoint"] ?? route ?? UNMATCHED;
        const level = levelOf(outcome, unit.degraded);
        const refused = Option.getOrUndefined(Option.map(cause, refusedFields));
        const answer = answered(request, response);
        const written = level !== "Info" || !quiet(path);
        if (!written && Option.isSome(span))
          quietRequests.set(span.value, untraced(path) ? "none" : "root");
        return {
          outcome,
          level,
          message: `${request.method} ${endpoint} ${response.status}`,
          fields: {
            endpoint,
            "http.route": route,
            status_code: response.status,
            ...refused,
            ...answer,
          },
          written,
        };
      };
      return yield* app.pipe(
        WideEvent.recorded(
          "http.request",
          {
            method: request.method,
            user_agent: request.headers["user-agent"],
          },
          endOf,
        ),
      );
    }),
  );
