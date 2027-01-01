import { existsSync } from "node:fs";

import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Infisical from "@alchemy.run/infisical";
import * as Alchemy from "alchemy";
import * as Secrets from "alchemy/Secrets";
import { Stack } from "alchemy/Stack";
import { passphraseEncryption } from "alchemy/State/PassphraseEncryption";
import * as Config from "effect/Config";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";

import type { Analyzer } from "./src/lib/container.server.ts";
import type { Megabase } from "./src/lib/megabase.server.ts";

const workerName = "logdog";
const productionStage = "production";
const infisicalProject = "logdog";
const domain = "logdog.dennise.me";
const title = "Logdog";

// Cloudflare's documented Turnstile keys that always pass, for every stage except production. See decision 0005.
const turnstileTestSiteKey = "1x00000000000000000000AA";
const turnstileTestSecret = "1x0000000000000000000000000000000AA";

/**
 * Derives every resource name from `workerName`: the app Worker, database, and bucket are `logdog`, and the container
 * `logdog-analyzer`. Every other stage appends its own name, so `logdog` becomes `logdog-staging`. Names only allow
 * lowercase letters, digits, and hyphens, so `dev_dennise` becomes `dev-dennise`.
 */
const names = Effect.gen(function* () {
  const { stage } = yield* Stack;
  const suffix = stage === productionStage ? "" : `-${stage.toLowerCase().replace(/[^a-z0-9-]+/g, "-")}`;
  return (resource?: string) => `${workerName}${resource ? `-${resource}` : ""}${suffix}`;
});

const secret = (key: string) => Config.Redacted(key);

/** Resources that hold data are protected in production, so a replacing edit or a destroy fails at plan time. See decision 0005. */
const protectProduction = Alchemy.RemovalPolicy.protect(Effect.map(Stack, ({ stage }) => stage === productionStage));

/** Accounts, log groups, uploads, and parsing results. */
export const Database = Effect.gen(function* () {
  const name = yield* names;
  return yield* Cloudflare.D1.Database("Database", { name: name(), migrations: "./migrations" });
}).pipe(protectProduction);

/** The uploaded log files. */
export const Bucket = Effect.gen(function* () {
  const name = yield* names;
  return yield* Cloudflare.R2.Bucket("Bucket", { name: name() });
}).pipe(protectProduction);

export const App = Cloudflare.Website.Vite(
  "App",
  Effect.gen(function* () {
    const { stage } = yield* Stack;
    const name = yield* names;
    const production = stage === productionStage;
    const development = process.env.ALCHEMY_DEV === "true";
    // Production is served on its custom domain. Every other stage uses its own URL: the Worker's, or the local dev
    // server's under `alchemy dev`.
    const url = production ? `https://${domain}` : Cloudflare.Worker.URL;
    // Only production has a real widget, since it needs a known hostname; every other stage uses the test keys.
    const turnstile = production
      ? yield* Cloudflare.Turnstile.Widget("Turnstile", { name: name(), domains: [domain], mode: "managed" })
      : undefined;
    return {
      name: name(),
      main: "./src/server.ts",
      // The signal tells the container when a visitor has left. See decision 0014.
      compatibility: { date: "2026-10-01", flags: ["enable_request_signal", "nodejs_compat"] },
      // Production is served only on its custom domain; other stages use their workers.dev URL.
      domain: production ? domain : undefined,
      workersDev: !production,
      dev: { port: 3000 },
      observability: {
        enabled: true,
        logs: { enabled: true, invocationLogs: true },
        traces: { enabled: true },
        issues: { enabled: true },
      },
      env: {
        OPENROUTER_API_KEY: secret("OPENROUTER_API_KEY"),
        OPENROUTER_MODEL: secret("OPENROUTER_MODEL"),
        // OpenRouter attributes requests to the app's URL and name, marked outside production. See decision 0006.
        OPENROUTER_REFERER: url,
        OPENROUTER_TITLE: production ? title : `${title} (${development ? "Development" : "Preview"})`,
        SECRET_KEY: secret("SECRET_KEY"),
        TURNSTILE_SECRET_KEY: turnstile?.secret ?? Redacted.make(turnstileTestSecret),
        // The public site key is inlined into the client bundle, which renders the widget on the register form.
        VITE_TURNSTILE_SITE_KEY: turnstile?.sitekey ?? turnstileTestSiteKey,

        // Request limits per minute. See decision 0005.
        SIGN_IN_LIMIT: Cloudflare.RateLimit("SIGN_IN_LIMIT", {
          namespaceId: 1201,
          simple: { limit: 10, period: 60 },
        }),
        REGISTER_LIMIT: Cloudflare.RateLimit("REGISTER_LIMIT", {
          namespaceId: 1202,
          simple: { limit: 5, period: 60 },
        }),
        CHAT_LIMIT: Cloudflare.RateLimit("CHAT_LIMIT", { namespaceId: 1203, simple: { limit: 20, period: 60 } }),
        PARSE_LIMIT: Cloudflare.RateLimit("PARSE_LIMIT", { namespaceId: 1204, simple: { limit: 10, period: 60 } }),
        QUERY_LIMIT: Cloudflare.RateLimit("QUERY_LIMIT", { namespaceId: 1205, simple: { limit: 120, period: 60 } }),

        DATABASE: yield* Database,
        // One object per log group, holding its parsed tables. See decision 0012.
        MEGABASE: Cloudflare.DurableObject<Megabase>("Megabase", { className: "Megabase" }),
        BUCKET: yield* Bucket,
        // The whole Python API runs in one container instance. See decision 0002.
        ANALYZER: Cloudflare.Container<Analyzer>("Analyzer", {
          name: name("analyzer"),
          className: "Analyzer",
          context: import.meta.dirname,
          dockerfile: "./src/backend/Dockerfile",
          instanceType: "standard-1",
          maxInstances: 1,
        }),
      },
    };
  }),
).pipe(protectProduction);

export type AppEnv = Cloudflare.InferEnv<typeof App>;

export default Alchemy.Stack(
  "Logdog",
  {
    providers: Cloudflare.providers(),
    // The app's secrets come from Infisical: `prod` for production and `dev` for every other stage. Outside production,
    // a local `.env` overrides the values it lists, and replaces Infisical for someone without access to it. The shell
    // comes first, so it only fills in what the sources lack, such as the deployment credentials.
    secrets: ({ stage }) => {
      const infisical = Infisical.Secrets({
        project: infisicalProject,
        environment: stage === productionStage ? "prod" : "dev",
      });
      if (stage === productionStage || !existsSync(".env")) return [Secrets.ProcessEnv(), infisical];
      const optional = infisical.layer.pipe(
        Layer.catch((error) =>
          ConfigProvider.layerAdd(
            Effect.logWarning(`${error instanceof Error ? error.message : String(error)} Using only \`.env\`.`).pipe(
              Effect.as(ConfigProvider.fromEnv({ env: {} })),
            ),
          ),
        ),
      );
      return [Secrets.ProcessEnv(), optional, Secrets.DotEnv()];
    },
    // `alchemy dev` keeps its state on this machine; deployed stages use the store that every project
    // shares, which the Denizen repository provisions, with secrets in state encrypted by `ALCHEMY_PASSWORD`.
    state:
      process.env.ALCHEMY_DEV === "true"
        ? Alchemy.localState()
        : Cloudflare.state({ workerName: "denizen-state", domain: "state.dennise.me" }).pipe(
            Layer.provide(Layer.orDie(passphraseEncryption({ passphrase: Config.Redacted("ALCHEMY_PASSWORD") }))),
          ),
  },
  Effect.gen(function* () {
    const app = yield* App;
    return { url: app.url };
  }),
);
