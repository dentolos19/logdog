# 0006. Derive the OpenRouter Attribution From the Stage

- Status: Accepted
- Date: 2026-12-21

## Context

`OPENROUTER_REFERER` and `OPENROUTER_TITLE` tell OpenRouter which app sent a request. They were stored in both Infisical environments, as [0003](0003-alchemy-and-infisical.md) lists, although neither is secret and both follow from the deployment. The user asked on December 21, 2026 to keep only real secrets in Infisical.

## Decision

[`alchemy.run.ts`](../../alchemy.run.ts) computes both and binds them on the Worker as plain-text variables with the same names, so the app and the server read the same keys. The Worker still passes them to the container through `SERVER_KEYS` in [`container.server.ts`](../../src/lib/container.server.ts).

| Key                  | `production`                | `alchemy dev`          | Other Stages          |
| -------------------- | --------------------------- | ---------------------- | --------------------- |
| `OPENROUTER_REFERER` | `https://logdog.dennise.me` | The local server's URL | The `workers.dev` URL |
| `OPENROUTER_TITLE`   | `Logdog`                    | `Logdog (Development)` | `Logdog (Preview)`    |

Other stages use `Cloudflare.Worker.URL`. `alchemy dev` is detected with `ALCHEMY_DEV=true`.

## Consequences

- After the first deploy with this change, delete `OPENROUTER_REFERER` and `OPENROUTER_TITLE` from the `prod` and `dev` environments of the `logdog` Infisical project. A local `.env` no longer needs them.
- OpenRouter's activity separates production requests from development and preview ones by title.
- The app secrets are now `OPENROUTER_API_KEY`, `OPENROUTER_MODEL`, and `SECRET_KEY`.
