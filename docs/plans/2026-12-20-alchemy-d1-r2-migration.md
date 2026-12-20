# Alchemy, D1, and R2 Migration

Logdog is moving from the `cf` CLI, two Neon Postgres databases, and Neon's S3-compatible storage to the stack Tekong and Denizen use: Alchemy deploys every Cloudflare resource, Infisical holds the app secrets, the data lives in two D1 databases, and uploads live in R2. See decisions [0002](../decisions/0002-single-project.md), [0003](../decisions/0003-alchemy-and-infisical.md), and [0004](../decisions/0004-d1-r2-and-data-bridge.md). The code is ready; production still runs the Neon release. Delete this plan and [`scripts/migrate-neon.py`](../../scripts/migrate-neon.py) when the cleanup is done.

**A push to `main` deploys production.** The deploy switches `logdog.dennise.me` to D1 at once, so push only at step 5 of the cutover, after the data is loaded.

## Done

- The single-project layout, `alchemy.run.ts`, the Justfile recipes, and the Alchemy Deployment, Quality Gate, and Security Checks workflows.
- Both data layers on D1 and R2, the data bridge, and both test suites on in-memory SQLite. Under `just start`, a sample upload was parsed into the local megabase, queried, downloaded, and deleted through the bridge.
- The `logdog` Infisical project with `dev`, `staging`, and `prod` environments. `dev` and `prod` hold `OPENROUTER_API_KEY`, `OPENROUTER_MODEL`, `OPENROUTER_REFERER`, `OPENROUTER_TITLE`, and `SECRET_KEY`, loaded from the local `.env` and `.env.production` files; `staging` is empty, since every non-production stage reads `dev`. The shared `GitHub` machine identity is a Viewer.
- The `ALCHEMY_PASSWORD`, `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_API_TOKEN`, and `INFISICAL_IDENTITY_ID` repository secrets, and the `logdog-state` Alchemy state store in Cloudflare.
- `just plan` for `production` adopts the `logdog-server` container and creates the Worker entry, both D1 databases, the bucket, the five secret bindings, and the `SERVER` binding. The Worker shows as created because Alchemy has no state for it yet; at deploy time it finds `logdog` and reuses it, since the `Server` class keeps its name.

## Before the Cutover

1. Confirm that the `OPENROUTER_API_KEY` and `SECRET_KEY` values in Infisical `prod` match the secrets in the GitHub `Production` environment, which the live Worker uses. They were loaded from `.env.production` and cannot be compared automatically. A different `SECRET_KEY` signs everyone out.
2. Optionally rehearse on a `staging` stage: `just environment=staging deploy`, then `migrate-neon.py --stage staging load` (below), and check the app on its `workers.dev` URL. Destroy it afterwards with `just environment=staging destroy`.

## Cutover

Run from a workstation with `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_API_TOKEN`, `ALCHEMY_PASSWORD`, and Infisical access. The migration script reads the Neon credentials from `src/server/.env.production`; its docstring has the full commands.

1. Create only the data resources, which leaves the live Worker alone:

   ```sh
   just plan --include Database --include Megabase --include Bucket
   just deploy --include Database --include Megabase --include Bucket
   ```

2. Copy the data and verify it:

   ```sh
   uv run --env-file src/server/.env.production --with "psycopg[binary]" --with boto3 \
       python scripts/migrate-neon.py --stage production load
   ```

3. Check that nothing is parsing in Neon: `SELECT status, count(*) FROM log_processes GROUP BY status` shows no `queued` or `processing` rows.
4. Copy what changed since, right before the switch, with the same command and `sync` in place of `load`.
5. Push `main`, or run `just deploy`. The Worker and `logdog-server` container switch to the new release together.
6. Check production: sign in, open a log group and its tables, run a chat query, download a file, and upload and parse a file from `samples/`. Confirm with the Workers API that the Worker's bindings are only the five secrets, `DATABASE`, `MEGABASE`, `BUCKET`, and `SERVER`; the old `AWS_*`, `BUCKET_*`, `DATABASE_URL`, and `MEGABASE_URL` secrets should be gone.

Never run `sync` after step 5: it deletes D1 rows that Neon lacks, which by then includes new work. Writes the old release accepted between steps 4 and 5 are lost, so keep that window short.

To roll back, check out the commit before the restructure (`2eee283`) and run its `just environment=production deploy` with both `.env.production` files restored, which redeploys the Neon release, Worker and container image together. Uploads and changes made after the cutover exist only in D1 and R2.

## After a Week Without Rollback

1. Remove the unused secrets from the GitHub `Production` environment: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `DATABASE_URL`, `MEGABASE_URL`, `OPENROUTER_API_KEY`, and `SECRET_KEY`, and the variables `AWS_ENDPOINT_URL_S3`, `AWS_REGION`, `OPENROUTER_MODEL`, `OPENROUTER_REFERER`, and `OPENROUTER_TITLE`. Keep the environment itself, which the workflow uses.
2. Delete the local `src/app/.env*` and `src/server/.env*` files and the then-empty `src/app/` folder.
3. Retire the Neon project, delete `scripts/migrate-neon.py`, and delete this plan.

No old container application needs deleting: production adopts `logdog-server`, the only Logdog container application in the account.
