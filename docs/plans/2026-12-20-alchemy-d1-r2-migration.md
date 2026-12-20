# Alchemy, D1, and R2 Migration

Logdog has moved from the `cf` CLI, two Neon Postgres databases, and Neon's S3-compatible storage to the stack Tekong and Denizen use: Alchemy deploys every Cloudflare resource, Infisical holds the app secrets, the data lives in two D1 databases, and uploads live in R2. See decisions [0002](../decisions/0002-single-project.md), [0003](../decisions/0003-alchemy-and-infisical.md), and [0004](../decisions/0004-d1-r2-and-data-bridge.md). Production switched on December 20, 2026. What remains is the cleanup a week later, after which this plan and [`scripts/migrate-neon.py`](../../scripts/migrate-neon.py) are deleted.

## Done

- The single-project layout, `alchemy.run.ts`, the Justfile recipes, and the Alchemy Deployment, Quality Gate, and Security Checks workflows.
- Both data layers on D1 and R2, the data bridge, and both test suites on in-memory SQLite.
- The `logdog` Infisical project with `dev`, `staging`, and `prod` environments, each but `staging` holding `OPENROUTER_API_KEY`, `OPENROUTER_MODEL`, `OPENROUTER_REFERER`, `OPENROUTER_TITLE`, and `SECRET_KEY`. The `prod` `SECRET_KEY` matches the old release's, so existing sessions stayed valid.
- The `ALCHEMY_PASSWORD`, `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_API_TOKEN`, and `INFISICAL_IDENTITY_ID` repository secrets, and the `logdog-state` Alchemy state store in Cloudflare.

## Cutover

On December 20, 2026, with no queued or processing jobs in Neon:

1. Alchemy created the `logdog` and `logdog-megabase` D1 databases and the `logdog` R2 bucket with `--include Database --include Megabase --include Bucket`, and `migrate-neon.py load` copied and verified every row, parsed table, and object.
2. The `logdog-app` Worker and `logdog-backend` container deployed from a workstation on `workers.dev` only, and matched the old release on every page and API response checked.
3. `migrate-neon.py sync` ran, and the `logdog.dennise.me` custom domain moved from `logdog` to `logdog-app` about a second later, with no failed requests. `verify` then confirmed that Neon took no writes before the move.
4. The old `logdog` Worker, which had no cron, and its `logdog-server` container application were deleted.

To roll back, check out `2eee283`, the commit before the restructure, restore both `.env.production` files, and run its `just environment=production deploy`, which recreates the `logdog` Worker and `logdog-server` container on Neon. If it cannot attach `logdog.dennise.me`, which `logdog-app` holds, move the domain with `PUT /accounts/{account}/workers/domains` (`service: "logdog"`, `override_existing_origin: true`). Uploads and changes made after the cutover exist only in D1 and R2.

## After a Week Without Rollback

1. Remove the unused secrets from the GitHub `Production` environment: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `DATABASE_URL`, `MEGABASE_URL`, `OPENROUTER_API_KEY`, and `SECRET_KEY`, and the variables `AWS_ENDPOINT_URL_S3`, `AWS_REGION`, `OPENROUTER_MODEL`, `OPENROUTER_REFERER`, and `OPENROUTER_TITLE`. Keep the environment itself, which the workflow uses.
2. Delete the local `src/app/.env*` and `src/server/.env*` files and the then-empty `src/app/` folder.
3. Retire the Neon project, delete `scripts/migrate-neon.py`, and delete this plan.
