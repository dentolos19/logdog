import { existsSync } from "node:fs";

import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Infisical from "@alchemy.run/infisical";
import * as Alchemy from "alchemy";
import * as Secrets from "alchemy/Secrets";
import { Stack } from "alchemy/Stack";
import { passphraseEncryption } from "alchemy/State/PassphraseEncryption";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import type { Server } from "./src/lib/container.ts";

const workerName = "logdog";
const productionStage = "production";
const infisicalProject = "logdog";
const domain = "logdog.dennise.me";

/**
 * Derives every resource name from `workerName`. Production keeps the names deployed before Alchemy, so adopting
 * them keeps the live Worker and container, and every other stage appends its own name, so `logdog-server` becomes
 * `logdog-server-staging`. Names only allow lowercase letters, digits, and hyphens, so `dev_dennise` becomes
 * `dev-dennise`.
 */
const names = Effect.gen(function* () {
  const { stage } = yield* Stack;
  const suffix = stage === productionStage ? "" : `-${stage.toLowerCase().replace(/[^a-z0-9-]+/g, "-")}`;
  return (resource?: string) => `${workerName}${resource ? `-${resource}` : ""}${suffix}`;
});

const secret = (key: string) => Config.Redacted(key);

/** Accounts, log groups, uploads, and parsing results. */
export const Database = Effect.gen(function* () {
  const name = yield* names;
  return yield* Cloudflare.D1.Database("Database", { name: name(), migrations: "./migrations" });
});

/** The parsed tables, created at runtime, kept apart from the main database. See decision 0004. */
export const Megabase = Effect.gen(function* () {
  const name = yield* names;
  return yield* Cloudflare.D1.Database("Megabase", { name: name("megabase"), migrations: "./migrations-megabase" });
});

/** The uploaded log files. */
export const Bucket = Effect.gen(function* () {
  const name = yield* names;
  return yield* Cloudflare.R2.Bucket("Bucket", { name: name() });
});

export const App = Cloudflare.Website.Vite(
  "App",
  Effect.gen(function* () {
    const { stage } = yield* Stack;
    const name = yield* names;
    const production = stage === productionStage;
    return {
      name: name(),
      main: "./src/server.ts",
      compatibility: { date: "2026-10-01", flags: ["nodejs_compat"] },
      // Production is served only on its custom domain; other stages use their workers.dev URL.
      domain: production ? domain : undefined,
      workersDev: !production,
      dev: { port: 3000 },
      observability: {
        logs: { enabled: true, invocationLogs: true },
        traces: { enabled: true },
        issues: { enabled: true },
      },
      env: {
        OPENROUTER_API_KEY: secret("OPENROUTER_API_KEY"),
        OPENROUTER_MODEL: secret("OPENROUTER_MODEL"),
        OPENROUTER_REFERER: secret("OPENROUTER_REFERER"),
        OPENROUTER_TITLE: secret("OPENROUTER_TITLE"),
        SECRET_KEY: secret("SECRET_KEY"),

        DATABASE: yield* Database,
        MEGABASE: yield* Megabase,
        BUCKET: yield* Bucket,
        // The whole Python API runs in one container instance. See decision 0002.
        SERVER: Cloudflare.Container<Server>("Server", {
          name: name("server"),
          className: "Server",
          context: import.meta.dirname,
          dockerfile: "./src/server/Dockerfile",
          instanceType: "standard-1",
          maxInstances: 1,
        }),
      },
    };
  }),
);

export type AppEnv = Cloudflare.InferEnv<typeof App>;

export default Alchemy.Stack(
  "Logdog",
  {
    providers: Cloudflare.providers(),
    // The app's secrets come from Infisical: `prod` for production and `dev` for every other stage. Other stages
    // use a local `.env` instead when one exists, so someone without Infisical access can still run the app;
    // production never reads it. The shell comes first, so it only fills in what the source lacks, such as the
    // deployment credentials.
    secrets: ({ stage }) =>
      stage !== productionStage && existsSync(".env")
        ? [Secrets.ProcessEnv(), Secrets.DotEnv()]
        : [
            Secrets.ProcessEnv(),
            Infisical.Secrets({
              project: infisicalProject,
              environment: stage === productionStage ? "prod" : "dev",
            }),
          ],
    // `alchemy dev` keeps its state on this machine; deployed stages share one store in Cloudflare, a Durable
    // Object Worker named after the app, with secrets in state encrypted by `ALCHEMY_PASSWORD`.
    state:
      process.env.ALCHEMY_DEV === "true"
        ? Alchemy.localState()
        : Cloudflare.state({ workerName: `${workerName}-state` }).pipe(
            Layer.provide(Layer.orDie(passphraseEncryption({ passphrase: Config.Redacted("ALCHEMY_PASSWORD") }))),
          ),
  },
  Effect.gen(function* () {
    const app = yield* App;
    return { url: app.url };
  }).pipe(
    // Takes over resources deployed before Alchemy, keeping the live Worker and container, instead of failing on the
    // conflict.
    Alchemy.AdoptPolicy.adopt(true),
  ),
);
