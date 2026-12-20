import { bindings, defineConfig, defineContainer, defineWorker, exports } from "cf/config";

import * as entrypoint from "./src/server.ts" with { type: "cf-worker" };

const workerName = "logdog";

const server = defineContainer({
  name: `${workerName}-server`,
  image: { dockerfile: "./src/server/Dockerfile" },
  instanceType: "standard-1",
  maxInstances: 1,
});

const worker = defineWorker({
  name: workerName,
  compatibilityDate: "2026-10-01",
  entrypoint,
  exports: {
    Server: exports.durableObject({ storage: "sqlite", container: server }),
  },
});

export default defineConfig(({ mode }) => ({
  containers: mode === "development" ? [] : [server],
  worker: {
    ...worker,
    exports: {
      ...worker.exports,
      Server: mode === "development" ? exports.durableObject({ storage: "sqlite" }) : worker.exports.Server,
    },
    observability: {
      logs: { enabled: true },
      traces: { enabled: true },
      issues: { enabled: true },
    },
    domains: ["logdog.dennise.me"],
    env: {
      AWS_ACCESS_KEY_ID: bindings.secret(),
      AWS_ENDPOINT_URL_S3: bindings.secret(),
      AWS_REGION: bindings.secret(),
      AWS_SECRET_ACCESS_KEY: bindings.secret(),
      DATABASE_URL: bindings.secret(),
      MEGABASE_URL: bindings.secret(),
      OPENROUTER_API_KEY: bindings.secret(),
      OPENROUTER_MODEL: bindings.secret(),
      OPENROUTER_REFERER: bindings.secret(),
      OPENROUTER_TITLE: bindings.secret(),
      SECRET_KEY: bindings.secret(),
      SERVER: bindings.durableObject<typeof worker, "Server">({ worker, exportName: "Server" }),
    },
  },
}));
