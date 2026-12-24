# Deployment

[Alchemy](https://alchemy.run) deploys every Cloudflare resource from [`alchemy.run.ts`](../../alchemy.run.ts): the `logdog-app` Worker on `logdog.dennise.me`, the `logdog` and `logdog-megabase` D1 databases, the `logdog` R2 bucket, and the `logdog-backend` container on the `Server` Durable Object class. It builds the Vite app, applies the migrations in `migrations/` and `migrations-megabase/`, and creates or updates everything in one step. See [decision 0003](../decisions/0003-alchemy-and-infisical.md).

| Command                           | Action                                                               |
| --------------------------------- | -------------------------------------------------------------------- |
| `just plan`                       | Preview the changes `just deploy` would make, with the same options. |
| `just drift`                      | Compare the deployed resources with the state. It never repairs.     |
| `just deploy`                     | Deploy the `production` stage with Infisical's `prod` secrets.       |
| `just environment=staging deploy` | Deploy a separate `staging` stage with Infisical's `dev` secrets.    |
| `just environment=<name> destroy` | Delete every resource of a stage. Without `environment`, it refuses. |

`plan` and `deploy` pass extra arguments to Alchemy, such as `--include Database --include Megabase --include Bucket` to deploy only the data resources.

## Stages

`environment` selects the stage. An empty environment or `production` deploys the `production` stage; any other name deploys its own stage. `workerName` in `alchemy.run.ts` is the only hard-coded name, and every resource name derives from it. In `production`, the Worker is `logdog-app`, the container `logdog-backend`, the bucket `logdog`, and the databases `logdog` and `logdog-megabase`. Every other stage appends its name, so the `staging` stage's Worker is `logdog-app-staging`. The stack adopts nothing: renaming a resource Alchemy already manages replaces it, and a replaced Worker is deleted. Only `production` is served on `logdog.dennise.me`; other stages use their `workers.dev` URL.

In `production`, the databases, the bucket, and the Worker are protected: a plan that would replace or delete them fails before anything is applied, so a rename or a removed declaration cannot lose data. To remove one on purpose, deploy without `RemovalPolicy.protect` first. See [decision 0005](../decisions/0005-protect-data-and-public-endpoints.md).

Deployed stages keep their state in the shared `denizen-state` Worker at `state.dennise.me`, which Denizen provisions, so CI and every machine with the Cloudflare credentials share it. Secrets stored in state are encrypted with `ALCHEMY_PASSWORD`; keep it in a password manager, since losing it loses access to them. The deployment token needs access to Workers Scripts, Durable Objects, D1, R2, Containers, the `logdog.dennise.me` zone's Workers routes, and Turnstile.

## Secrets

Application secrets live in the `logdog` project in [Infisical](https://infisical.com): the `production` stage reads the `prod` environment, and every other stage reads `dev` unless a local `.env` exists. `production` never reads `.env`. Add any new key to the Worker's `env` in `alchemy.run.ts`, to `SERVER_KEYS` in [`container.server.ts`](../../src/lib/container.server.ts) when the server needs it, and to both Infisical environments. Values that follow from the stage, such as the OpenRouter referer and title, are computed in `alchemy.run.ts` instead of stored in Infisical ([decision 0006](../decisions/0006-derive-openrouter-attribution.md)).

Supply `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_API_TOKEN`, and `ALCHEMY_PASSWORD` through the process environment. Locally, connect a machine identity once with `bunx alchemy profile edit --add Infisical`, or export `INFISICAL_TOKEN`.

## Automatic Deployment

A push to `main` runs the [Alchemy Deployment workflow](../../.github/workflows/deploy.yml) after the [Quality Gate](../../.github/workflows/test.yml) passes. It uses the GitHub `Production` environment, sets the deployment credentials from repository secrets, logs into Infisical with its OIDC token through the shared `GitHub` machine identity in `INFISICAL_IDENTITY_ID`, and runs `just deploy --yes`, since a push to `main` approves the plan printed in the log. A second push waits for the running deploy instead of cancelling it. The identity trusts only `main` of the `dentolos19` repositories, so a manual run from another branch fails before deploying.

## Drift Check

The [Alchemy Drift workflow](../../.github/workflows/drift.yml) runs every Saturday at 00:00 UTC and on demand, with the same credentials as the deployment but not the `Production` environment. It runs `just drift`, which compares the `production` resources with the state without repairing anything. Drift fails the job (exit code 2), as does a resource an interrupted deploy left unchecked (3), and GitHub emails the owner. Repair with `just drift --repair`, or deploy again to restore the declared state.

## Bot Protection And Limits

Registration requires a Cloudflare Turnstile token, and sign-in, registration, AI requests, parse jobs, and SQL queries have rate limits, all enforced in the Worker before a request reaches the container. The Worker also rejects bodies over 26 MB for uploads and 10 MB for everything else. A limiter that fails lets the request through. `production` creates the Turnstile widget; every other stage uses Cloudflare's always-pass test keys, so `just start` needs no setup. See [decision 0005](../decisions/0005-protect-data-and-public-endpoints.md).

## Runtime Configuration

The `logdog-backend` container runs one `standard-1` instance, named `singleton`, which sleeps after ten minutes without requests. Parse jobs run on a thread pool inside it, so a restart interrupts them. When the server starts, it marks the processes left `queued` or `processing` as failed, and the user can start the parse again.
