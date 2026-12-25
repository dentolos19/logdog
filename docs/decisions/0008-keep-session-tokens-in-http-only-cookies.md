# 0008. Keep Session Tokens in HttpOnly Cookies

- Status: Accepted
- Date: 2026-12-23

## Context

The browser app wrote the access and refresh tokens into cookies itself, so any script on a page could read them and use the account elsewhere for up to seven days.

## Decision

The Worker sets both tokens as `HttpOnly`, `SameSite=Strict` cookies ([`session.server.ts`](../../src/lib/session.server.ts)). Toward the container it turns the access cookie into the `Authorization` header and puts the refresh cookie into the body of `/auth/refresh` and `/auth/logout`. It rejects requests that change data from another origin, since sibling subdomains count as the same site. Scripts see only two markers without secrets. The Python server is unchanged.

### Alternatives Considered

- **Set the cookies in Python.** The chat's server functions and the rate limits read them in the Worker anyway.
- **Keep the tokens in memory.** A reload would sign the user out, and the server functions could not read them.

## Consequences

- `/api/auth/login` and `/api/auth/refresh` no longer return tokens through the Worker.
- Signing out needs the server, since only it can clear the cookies.
- On December 25, 2026, the cookies were renamed to `logdog.<camelCaseName>`, so everyone signed in again once.
