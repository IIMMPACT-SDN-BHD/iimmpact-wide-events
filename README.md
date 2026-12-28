# @iimmpact-sdn-bhd/wide-events

Wide events for [Effect](https://effect.website) services: one flat log line per unit of work, written when it ends, with the same fields on its span.

A unit is a request, a job, or a pass of a loop. Instead of a line for each step, every step adds what it learned to the unit's event. One query on an id or an outcome then finds the whole story, in logs and in traces.

```sh
bun add --exact @iimmpact-sdn-bhd/wide-events
```

`effect` is a peer dependency: the service's own copy is used.

## Record

```ts
import * as WideEvent from "@iimmpact-sdn-bhd/wide-events";

const submit = (order: Order) =>
  Effect.gen(function* () {
    yield* WideEvent.count("supplier_calls");
    const answer = yield* send(order);
    yield* WideEvent.set({ result: answer.state, supplier_ref: answer.ref });
  }).pipe(WideEvent.job("order.submit", { order_id: order.id }));
```

```json
{
  "level": "INFO",
  "message": "order.submit 42 accepted ok",
  "event": "order.submit",
  "order_id": "42",
  "supplier_calls": 1,
  "result": "accepted",
  "supplier_ref": "R-7",
  "outcome": "ok",
  "duration_ms": 212,
  "service": "shop",
  "trace_id": "…"
}
```

| Function                          | Use                                                                                                                                                                                                                                                                                                                 |
| --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `job(event, fields)`              | A unit with its own span. The first field is what it works on.                                                                                                                                                                                                                                                      |
| `batchJob(event, fields)`         | A `job` whose failure ends the step and not the batch: it is recorded, then swallowed.                                                                                                                                                                                                                              |
| `pass(loop)`                      | One pass of a loop. A pass that recorded nothing and ended well leaves no line and no trace, but for the first and then one an hour (`idle_passes`), so a loop without a line has stopped. One that did something is a line and one span; its steps are exported too when it failed, took 10 s, or had a job in it. |
| `repeated(name)`                  | A trace of its own that is exported only if something in it was worth finding.                                                                                                                                                                                                                                      |
| `set(fields)`, `count(name, by)`  | Add to the current unit. Outside one they do nothing.                                                                                                                                                                                                                                                               |
| `state(fields)`                   | Add what the unit found as it was, such as a check that waits for its source: an idle pass stays idle, and its hourly line has them.                                                                                                                                                                                |
| `failed(message, fields, cause)`  | A step failed and the unit goes on. `message` is fixed wording. Outside a unit it writes a line. When several fail the event has `failed_steps` and `first_error_message` too.                                                                                                                                      |
| `gaveUp(message, fields, cause)`  | `failed`, for a step nothing tries again: the event is an error.                                                                                                                                                                                                                                                    |
| `recorded(event, fields, ending)` | The primitive under all of these, when the ending needs its own rules.                                                                                                                                                                                                                                              |

Every event has `event`, `outcome` (`ok`, `refused`, `failed` or `interrupted`) and `duration_ms`. A service whose alerts already read other words for its endings keeps them through `recorded`. What only the line may say, such as a masked request body, goes in its ending's `lineFields`, which the span does not get. Name events `<thing>.<action>` and fields in snake_case. Put the domain's own answer in `result`.

Two kinds of name are lost on the way to a reader. The container log driver writes its own `source` over yours, so say where an answer came from in another name, such as `answered_from`. The SigNoz MCP server hides the value of any field named after a credential: a `token`, `session`, `secret`, `password` or `auth`.

## Export

```ts
import * as Telemetry from "@iimmpact-sdn-bhd/wide-events/telemetry";
import { requestEvents } from "@iimmpact-sdn-bhd/wide-events/http";

const telemetry = Telemetry.layer({ serviceName: "shop" });
const server = HttpRouter.serve(routes, {
  middleware: requestEvents({ quiet: (path) => path.startsWith("/health") }),
  disableLogger: true,
});
```

A `quiet` request that goes well writes no line and leaves one span, and one that is `untraced` too leaves nothing. Leave a probe its span if an alert counts its answers.

Steps left out of a trace include calls to other services, whose own spans then name a parent that is not there. Put such a call in a `job` to keep it.

`resourceAttributes` adds what else the process should say of itself on every span and metric.

Logs are JSON lines on stdout. Traces and metrics go over OTLP/HTTP.

| Variable                            | Meaning                                                                                                         |
| ----------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `OTEL_EXPORTER_OTLP_ENDPOINT`       | The collector. Required when `NODE_ENV` or `DEPLOYMENT_ENVIRONMENT` says production; elsewhere nothing is sent. |
| `OTEL_SERVICE_NAME`                 | Replaces `serviceName`.                                                                                         |
| `SERVICE_VERSION`, or `APP_VERSION` | The version on every line and span.                                                                             |
| `DEPLOYMENT_ENVIRONMENT`            | The environment on every line and span.                                                                         |

## What never leaves

An error's message can quote anything: the row a database refused, the URL a client called. So no line and no span repeats one. They say its name, reason, operation, HTTP status, SQLSTATE, constraint, and, for a bug, where it was thrown. To say more, pass wording you chose to `failed`.

A span carries no header but the user agent, and no URL query, whatever they are named: either may be a credential. A path is kept.

Anything else you log or annotate is copied into plain data first. A getter or a `toJSON` is not run, an instance of a class is `[unreadable]`, and a very large value is cut. Text, and the fields you set yourself, are written as they are.

A log that cannot be written never fails the program.

## Test

`@iimmpact-sdn-bhd/wide-events/testing` runs an effect and answers the lines it logged and the spans it exported:

```ts
const { lines, spans } = await run(submit(order));
expect(lines).toMatchObject([{ event: "order.submit", outcome: "ok" }]);
```

## Release

Set the version in `package.json` and push the tag `v<version>`. npm trusted publishing does the rest.
