# Cloudflare Development

The app uses the beta `cf` CLI and the Cloudflare Vite plugin with [`src/app/cloudflare.config.ts`](../../src/app/cloudflare.config.ts). Local development runs the Python server directly and does not start its Cloudflare Container.

## Deployment

`just deploy` builds the app and container, migrates both server databases, and deploys with values from the app and server `.env` files. Use `just environment=production deploy` to select their `.env.production` files instead. The selector changes the environment files, not the `cf` mode or deployment target.

The recipe merges both files into a temporary secrets file under `.tmp`, with app values taking precedence, and removes it after deployment. Cloudflare credentials stay in the process environment. In CI, the deployment workflow writes every value into the app `.env` before running `just deploy`. See [0001. Per-Project Environment Files](../decisions/0001-per-project-env-files.md).

## Migrations

`just migrate` applies the server migrations with the selected server `.env` file. The deploy recipe runs migrations before uploading the Worker and stops if they fail. It sets `CI=true` for the migration call to skip local Compose and database bootstrap, including when deploying locally.

## Durable Objects

The Cloudflare configuration keeps the existing `Server` Durable Object and container name. After a deployment adopts declarative Durable Object exports, Cloudflare does not permit returning to the legacy migration-array configuration.
