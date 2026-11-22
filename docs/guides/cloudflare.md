# Cloudflare Development

The app uses the beta `cf` CLI and Cloudflare Vite plugin with `src/app/cloudflare.config.ts`.
Run `just setup`, `just start`, and `just check` from the repository root. Local development
uses the Python backend directly and does not start its Cloudflare Container.

`just deploy` builds the app and container, migrates both backend databases, and deploys with values from the app and server
`.env` files. Use `just environment=production deploy` to select their `.env.production`
files. App values take precedence where both files define a key. The combined secrets file
is created temporarily under `.tmp` and removed after deployment; Cloudflare credentials
remain in the process environment. CI creates the combined app `.env` before deployment.
The selector changes the environment files, not the cf mode or deployment target.

`just migrate` applies the Python backend migrations using the selected server `.env` file.
The deploy recipe runs migrations before uploading the Worker and stops if they fail.
It sets `CI=true` for the migration call to skip local Compose and database bootstrap,
including when deploying locally. CI supplies values through the generated app `.env`;
the same selected environment and app-over-server precedence apply.

The Cloudflare configuration retains the existing Server Durable Object and container
name. After a deployment adopts declarative Durable Object exports, Cloudflare does not
permit returning to the legacy migration-array configuration.
