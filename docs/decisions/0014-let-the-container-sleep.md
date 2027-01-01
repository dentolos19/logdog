# 0014. Let the Container Sleep

- Status: Accepted
- Date: 2027-01-01

## Context

The container should sleep after ten minutes without requests, but it stayed awake for up to 27 hours at a time in December 2026. Cloudflare bills its memory for all of that time. Bots probed addresses such as `/api/.env` and `/api/stripe/config`, which woke the container, and left before it had started. `@cloudflare/containers` counts a request as active until its response is read, so these requests counted forever and kept renewing the sleep timer. The library has no fix yet ([issue 242](https://github.com/cloudflare/containers/issues/242)).

## Decision

- **Abandoned Requests**: `Analyzer` cancels the response when the visitor has left, which ends the request for the library. The `enable_request_signal` compatibility flag tells it that they left. The library does not get that signal, because requests share one start and a visitor who leaves would cancel it for the others.
- **Unknown Addresses**: The Worker answers `404` to an `/api/*` address that is not one of the server's routes, without waking the container.

### Alternatives Considered

- **Stop the container with our own idle timer.** It works whatever keeps the count up, but repeats what the library does and needs its own state.
- **A shorter `sleepAfter`.** The timer never ran out, so its length did not matter.

## Consequences

- A new route in `src/backend/routes` must match `SERVER_PATH` in [`protection.server.ts`](../../src/lib/protection.server.ts). A test checks this.
- A probe of a real route, such as `/api/auth/me`, still wakes the container, which then sleeps after ten minutes.
- The flag can go when the compatibility date reaches November 17, 2026, and the override when the library releases abandoned requests itself.
