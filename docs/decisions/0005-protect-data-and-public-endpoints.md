# 0005. Protect Data and Public Endpoints

- Status: Accepted
- Date: 2026-12-21

## Context

An audit of the Alchemy stack on December 20, 2026 found that production data had no guard against a replacement or deletion, and that the public endpoints had no throttle. Registration is open, sign-in accepts unlimited guesses, and the AI chat spends OpenRouter credits for any signed-in user. Deploys could also be cancelled mid-apply, and nothing checked the deployed resources for dashboard edits.

## Decision

- **Removal Protection**: In `production`, the `Database` and `Megabase` D1 databases, the `Bucket` R2 bucket, and the `App` Worker, which holds the `Server` Durable Object data, use `RemovalPolicy.protect`. A plan that would replace or delete them fails before anything is applied, so a rename or a dropped declaration cannot lose data. Other stages stay destroyable. The container is not protected, since its image is replaced on every deploy. The policy is not a prop, so the plan shows no change. To remove a protected resource on purpose, deploy without `protect` first.
- **Rate Limits**: Three `Cloudflare.RateLimit` bindings, in the 1200 to 1299 namespace range, count requests per minute. `THROTTLE_SIGN_IN` allows 10 sign-ins and `THROTTLE_REGISTER` 5 registrations per client address (`cf-connecting-ip`), checked in `forward` before the container is reached. `THROTTLE_CHAT` allows 20 requests per minute per signed-in user across the Worker's chat and suggestion functions and the server's `/logs/{id}/chat` route, keyed by the user ID in the access token, whose signature the Worker checks. Each answers with `429` and `Retry-After`. The counters are per location and approximate.
- **Turnstile**: Registration requires a Cloudflare Turnstile token. In `production`, a managed `Cloudflare.Turnstile.Widget` for `logdog.dennise.me` supplies the site key, inlined into the client bundle as `VITE_TURNSTILE_SITE_KEY`, and the secret, bound as `TURNSTILE_SECRET`. Every other stage, including `alchemy dev`, uses Cloudflare's documented always-pass test keys, since a widget needs a known hostname. The Worker verifies the token with `siteverify` after the rate limit and before the request reaches the container, and fails closed when Cloudflare is unreachable. The register form sends the token as `turnstile_token`, which the Python server ignores.
- **Deploys And Drift**: The deploy workflow queues a second push instead of cancelling a deploy in flight. A weekly Alchemy Drift workflow runs `just drift` for `production`, never repairs, and fails on drift. `observability.enabled` is set explicitly.

### Alternatives Considered

- **Verify Turnstile in Python.** It keeps the check beside the account creation, but needs another secret forwarded into the container and leaves the Worker tests without coverage.
- **A Turnstile widget on sign-in.** Sign-in is rate limited per address, and a challenge there would hurt returning users.
- **A zone WAF rate limit.** The `dennise.me` zone is shared with other apps, so it needs one shared stack. Worker bindings need none.
- **A queue with a dead letter queue for parse jobs, and security headers.** Left out of this batch.

## Consequences

- Deploying to `production` needs the Cloudflare token to manage Turnstile widgets, and the first deploy creates the widget.
- Users behind one shared address, such as an office, share the sign-in and registration limits.
- The registration form needs Cloudflare's script, so it fails when `challenges.cloudflare.com` is blocked.
