# 0001. Per-Project Environment Files

- Status: Superseded by 0003
- Date: 2026-11-28

## Context

The conventions start the `Justfile` with a header that loads `.env` from the repository root, and `deploy` passes that file to the Cloudflare CLI as the secrets file. Logdog keeps a separate environment file in each project instead: [`src/app/.env`](../../src/app/.env.template) holds the app values and [`src/server/.env`](../../src/server/.env.template) holds the server values. The Worker forwards its secrets to the server container, so a deployment needs values from both files. In CI, the deployment workflow writes every value into `src/app/.env`, and migrations read the database URLs from the environment that `just` loads.

## Decision

The `Justfile` header adds `dotenv_path := "src/app/" + dotenv_file` and sets `dotenv-filename` to it, so `just` loads the selected app environment file. The `deploy` recipe checks that this file exists, then runs [`deploy-secrets.py`](../../src/app/scripts/deploy-secrets.py) to merge the selected server and app files, with app values taking precedence, into a temporary secrets file that it passes to `cf deploy`.

The alternatives were a single root `.env`, which would mix app and server values and break running each project on its own, and passing `src/app/.env` directly, which would leave out the server values in local deployments.

## Consequences

The header differs from the standard one by the `dotenv_path` line, and `deploy` passes a generated secrets file instead of the dotenv file. A new Worker secret must be added to `cloudflare.config.ts`, `deploy-secrets.py`, the matching `.env.template`, and the deployment workflow.
