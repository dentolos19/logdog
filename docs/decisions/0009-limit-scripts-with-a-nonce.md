# 0009. Limit Scripts With a Nonce

- Status: Accepted
- Date: 2026-12-23

## Context

[Decision 0007](0007-load-images-and-styles-only-from-the-site.md) left scripts and connections unrestricted.

## Decision

Scripts run only from the site, Turnstile, and Cloudflare Web Analytics, and inline ones only with the nonce that [`server.ts`](../../src/server.ts) makes for each request. Connections stay on the site and Web Analytics. [`_headers`](../../public/_headers) holds the same policy without a nonce.

## Consequences

- A new third-party script or connection does not load until it is added to both copies.
- Some libraries probe for `eval`, which the policy refuses; they fall back without it.
