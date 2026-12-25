import { BunHttpServer } from "@effect/platform-bun";
import { Effect, Layer } from "effect";
import { HttpClient, HttpClientRequest, HttpRouter } from "effect/http";
import { requestEvents, type RequestEventOptions } from "../src/http.ts";
import { observed } from "../src/testing.ts";

/** What a server of `routes` logs and exports while it answers `paths`. */
export const asked = async (
  routes: Layer.Layer<never, never, HttpRouter.HttpRouter>,
  paths: ReadonlyArray<string>,
  options?: RequestEventOptions,
) => {
  const seen = observed();
  const server = HttpRouter.serve(routes, {
    middleware: requestEvents(options),
    disableLogger: true,
  }).pipe(Layer.provideMerge(BunHttpServer.layerTest));
  const asking = Effect.forEach(paths, (path) =>
    HttpClient.execute(HttpClientRequest.get(path)),
  );
  await Effect.runPromise(
    asking.pipe(Effect.provide(server), Effect.provide(seen.layer)),
  );
  return seen;
};
