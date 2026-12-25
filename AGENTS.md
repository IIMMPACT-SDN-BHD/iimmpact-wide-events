# Rules

- This repository and its package are public. Never add a company host, credential, customer datum, or a service's own routes, fields or error codes: those stay in the service.
- No error message, header (but the user agent) or URL query leaves the process, in a line or a span. Copy what is allowed (`plain` in `src/failure.ts`) and never filter what is not. `test/telemetry.test.ts` reads the bytes that leave; add a case there for any new way out.
- Telling of a unit never changes how the unit ends.
- `effect` stays a peer dependency and the only one. Two copies would not share the current unit.
- `bun run check` is the gate. CI also runs types and tests on each Effect version a consumer pins; add a new minor there before raising the peer range.
