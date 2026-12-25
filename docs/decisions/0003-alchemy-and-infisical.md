# 0003. Deploy With Alchemy and Infisical

- Status: Accepted
- Date: 2026-12-20
- Supersedes: [0001](0001-per-project-env-files.md).

## Context

Logdog deployed with the beta `cf` CLI from `cloudflare.config.ts`. The deployment workflow wrote eleven values from the GitHub `Production` environment into `src/app/.env`, and `deploy-secrets.py` merged the app and server files into a temporary secrets file for `cf deploy`, as [0001](0001-per-project-env-files.md) describes. Tekong and Denizen deploy with Alchemy and read their secrets from Infisical. The user asked on December 20, 2026 to align Logdog with them.

## Decision

[`alchemy.run.ts`](../../alchemy.run.ts) declares every resource: the `logdog-app` Worker on `logdog.dennise.me`, both D1 databases with their migrations, the R2 bucket, and the `logdog-backend` container on the `Server` Durable Object class. `just plan`, `just deploy`, and `just destroy` run Alchemy for a stage chosen by `environment`; stages other than `production` append their name and use `workers.dev`. The stack adopts nothing.

Production moved to Alchemy as a new Worker rather than by adopting the `logdog` Worker and `logdog-server` container that the `cf` CLI had deployed. Adopting a live Worker uploads a placeholder that answers 503 until the real script lands, and Alchemy deletes a Worker it replaces. On December 20, 2026, `logdog-app` and `logdog-backend` were deployed on `workers.dev` only and checked against the live site, and the custom domain was then moved to `logdog-app` in one call to the Workers domains API with `override_existing_origin`, as Tekong did. The old Worker and container were deleted right after, at the user's request.

Application secrets live in the `logdog` Infisical project, `prod` for production and `dev` for every other stage; stages other than production read a local `.env` instead when one exists. Only `OPENROUTER_API_KEY`, `OPENROUTER_MODEL`, `OPENROUTER_REFERER`, `OPENROUTER_TITLE`, and `SECRET_KEY` remain, since D1 and R2 are bindings. Deployed state lives in the `logdog-state` Worker, encrypted with `ALCHEMY_PASSWORD`; `alchemy dev` keeps its state on the machine.

The workflow keeps the GitHub `Production` environment and its push trigger on `main`, runs only after the Quality Gate passes, and logs into Infisical with GitHub's OIDC token through the shared `GitHub` machine identity, a Viewer of the project that trusts only `main`.

### Alternatives Considered

- **Keep the `cf` CLI.** It works, but Logdog would be the only project on it, and D1 and R2 would need separate provisioning.
- **Adopt the existing Worker and container.** It keeps one of each, but serves a 503 placeholder during the deploy and leaves no release to check before the switch.
- **Detach the domain, then deploy.** The site is down until the new Worker attaches it.

## Consequences

- One file describes the infrastructure, and a stage is one command away for testing.
- Manual workflow runs deploy only `main`.
- Losing `ALCHEMY_PASSWORD` loses access to the secrets stored in state.
- The secrets and variables in the GitHub `Production` environment became unused at the cutover and were removed.
- With the old Worker deleted, rolling back means redeploying the Neon release from Git, and requests made after the cutover exist only in D1 and R2.
- On December 25, 2026, the production Worker was renamed in place from `logdog-app` to `logdog`, because the app's main resources share its plain name. Cloudflare kept the Worker's ID, domains, and data. Mentions of `logdog-app` in earlier text use the old name.
