# 0003. Deploy With Alchemy and Infisical

- Status: Accepted
- Date: 2026-12-20
- Supersedes: [0001](0001-per-project-env-files.md).

## Context

Logdog deployed with the beta `cf` CLI from `cloudflare.config.ts`. The deployment workflow wrote eleven values from the GitHub `Production` environment into `src/app/.env`, and `deploy-secrets.py` merged the app and server files into a temporary secrets file for `cf deploy`, as [0001](0001-per-project-env-files.md) describes. Tekong and Denizen deploy with Alchemy and read their secrets from Infisical. The user asked on December 20, 2026 to align Logdog with them.

## Decision

[`alchemy.run.ts`](../../alchemy.run.ts) declares every resource: the Worker on `logdog.dennise.me`, both D1 databases with their migrations, the R2 bucket, and the `logdog-server` container on the `Server` Durable Object class. `just plan`, `just deploy`, and `just destroy` run Alchemy for a stage chosen by `environment`. The `production` stage adopts the Worker and container deployed before Alchemy under their existing names; other stages append their name and use `workers.dev`. Because the Durable Object class keeps its name, Alchemy reuses the existing Worker's namespace instead of uploading a placeholder script first, which is what stopped Tekong from adopting its Worker.

Application secrets live in the `logdog` Infisical project, `prod` for production and `dev` for every other stage; stages other than production read a local `.env` instead when one exists. Only `OPENROUTER_API_KEY`, `OPENROUTER_MODEL`, `OPENROUTER_REFERER`, `OPENROUTER_TITLE`, and `SECRET_KEY` remain, since D1 and R2 are bindings. Deployed state lives in the `logdog-state` Worker, encrypted with `ALCHEMY_PASSWORD`; `alchemy dev` keeps its state on the machine.

The workflow keeps the GitHub `Production` environment and its push trigger on `main`, runs only after the Quality Gate passes, and logs into Infisical with GitHub's OIDC token through the shared `GitHub` machine identity, a Viewer of the project that trusts only `main`.

### Alternatives Considered

- **Keep the `cf` CLI.** It works, but Logdog would be the only project on it, and D1 and R2 would need separate provisioning.
- **Deploy a new Worker and move the domain, as Tekong did.** It allows checking the new release on `workers.dev` before the switch, but leaves two Workers and two container applications to clean up. Adoption keeps one of each, and a `staging` stage serves for checking.

## Consequences

- One file describes the infrastructure, and a stage is one command away for testing.
- Manual workflow runs deploy only `main`.
- Losing `ALCHEMY_PASSWORD` loses access to the secrets stored in state.
- The secrets and variables in the GitHub `Production` environment become unused after the cutover in the [migration plan](../plans/2026-12-20-alchemy-d1-r2-migration.md).
