import { expect, test } from "bun:test";
import { Effect, Layer } from "effect";
import { HttpRouter, HttpServerResponse } from "effect/http";
import * as WideEvent from "../src/index.ts";
import { asked } from "./server.ts";

const routes = Layer.mergeAll(
  HttpRouter.add(
    "GET",
    "/health",
    Effect.succeed(HttpServerResponse.text("ok")).pipe(
      Effect.withSpan("probe"),
    ),
  ),
  HttpRouter.add(
    "GET",
    "/orders/:id",
    Effect.gen(function* () {
      yield* WideEvent.set({ order_id: "42" });
      return HttpServerResponse.text("ok");
    }),
  ),
  HttpRouter.add("GET", "/teapot", HttpServerResponse.empty({ status: 418 })),
  HttpRouter.add("GET", "/broken", Effect.die(new TypeError("private"))),
  HttpRouter.add(
    "GET",
    "/degraded",
    WideEvent.failed("the cache was down").pipe(
      Effect.map(() => HttpServerResponse.text("ok")),
    ),
  ),
  HttpRouter.add(
    "GET",
    "/abandoned",
    WideEvent.gaveUp("the cache was down").pipe(
      Effect.map(() => HttpServerResponse.empty({ status: 409 })),
    ),
  ),
);

test("a request is one line with its route, fields and answer, and its span has them", async () => {
  const { lines, spans } = await asked(routes, ["/orders/42?token=private"]);
  expect(lines).toMatchObject([
    {
      level: "INFO",
      event: "http.request",
      message: "GET /orders/:id 200",
      method: "GET",
      endpoint: "/orders/:id",
      "http.route": "/orders/:id",
      order_id: "42",
      status_code: 200,
      outcome: "ok",
    },
  ]);
  const span = spans.find(({ spanId }) => spanId === lines[0]?.["span_id"]);
  expect(span?.kind).toBe("server");
  expect(span?.attributes.get("order_id")).toBe("42");
  expect(Bun.inspect(lines)).not.toContain("private");
});

test("a refusal, a bug and an unknown path each say so, never the path or message", async () => {
  const { lines } = await asked(routes, [
    "/teapot",
    "/broken",
    "/buyer@example.test",
  ]);
  expect(lines).toMatchObject([
    { level: "WARN", outcome: "refused", status_code: 418 },
    {
      level: "ERROR",
      outcome: "failed",
      status_code: 500,
      endpoint: "/broken",
      error_type: "TypeError",
    },
    { level: "WARN", endpoint: "unmatched", status_code: 404 },
  ]);
  expect(Bun.inspect(lines)).not.toContain("private");
  expect(Bun.inspect(lines)).not.toContain("example.test");
});

test("a refusal that gave something up is an error", async () => {
  const { lines } = await asked(routes, ["/abandoned"]);
  expect(lines).toMatchObject([
    {
      level: "ERROR",
      outcome: "refused",
      status_code: 409,
      error_message: "the cache was down",
    },
  ]);
});

test("a quiet request that goes well is one span still", async () => {
  const { lines, spans } = await asked(routes, ["/health"], {
    quiet: () => true,
  });
  expect(lines).toEqual([]);
  expect(spans.map(({ kind }) => kind)).toContain("server");
  expect(spans.map(({ name }) => name)).not.toContain("probe");
});

test("an untraced one is a line and a trace only when something went wrong", async () => {
  const { lines, spans } = await asked(routes, ["/health", "/degraded"], {
    quiet: () => true,
    untraced: () => true,
  });
  expect(lines).toMatchObject([
    { endpoint: "/degraded", level: "WARN", outcome: "ok" },
  ]);
  const answered = spans.filter(({ kind }) => kind === "server");
  expect(answered.length).toBe(1);
  expect(lines[0]).toMatchObject({ span_id: answered[0]?.spanId });
  expect(spans.map(({ name }) => name)).not.toContain("probe");
});

test("a server that writes no events still exports every request with its spans", async () => {
  const { spans } = await asked(routes, ["/health"], "no events");
  expect(spans.map(({ name }) => name)).toContain("probe");
  expect(spans.some(({ kind }) => kind === "server")).toBe(true);
});

test("a service adds what its own answers say", async () => {
  const { lines } = await asked(routes, ["/teapot"], {
    answered: (_, { status }) => ({ error_code: `T${status}` }),
  });
  expect(lines).toMatchObject([{ error_code: "T418" }]);
});
