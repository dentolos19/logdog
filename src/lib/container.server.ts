import { Container, getContainer } from "@cloudflare/containers";
import { env, WorkerEntrypoint } from "cloudflare:workers";

import { type BridgeEnv, DATA_HOST, serveBindings } from "#/lib/data-bridge.server";
import { logError } from "#/lib/http.server";
import { decodePath, isServerPath, limitBody, protectRequest } from "#/lib/protection.server";
import { sessionResponse, withSession } from "#/lib/session.server";

const PORT = 3001;
// The Worker's secrets and the settings `alchemy.run.ts` derives from the stage, passed on to the server.
const ANALYZER_KEYS = [
  "OPENROUTER_API_KEY",
  "OPENROUTER_MODEL",
  "OPENROUTER_REFERER",
  "OPENROUTER_TITLE",
  "SECRET_KEY",
] as const;

// A narrow environment keeps the Analyzer class out of the `Cloudflare.Env` type it is part of.
type AnalyzerEnv = BridgeEnv & Record<(typeof ANALYZER_KEYS)[number], string>;

/** The Python API server, one container behind the `ANALYZER` Durable Object namespace. */
export class Analyzer extends Container<AnalyzerEnv> {
  // The container reaches its data through `DataBridge`. It is registered here instead of with `outboundByHost`, whose
  // handlers live in module state that the library's proxy entrypoint cannot see under `alchemy dev`.
  override async onStart() {
    const exports = this.ctx.exports as unknown as { DataBridge: (options: { props: object }) => Fetcher };
    await this.ctx.container?.interceptOutboundHttp(DATA_HOST, exports.DataBridge({ props: {} }));
  }

  defaultPort = PORT;
  sleepAfter = "10m";
  envVars: Record<string, string> = {
    ...Object.fromEntries(ANALYZER_KEYS.map((key) => [key, this.env[key]])),
    LOGDOG_DATA_URL: `http://${DATA_HOST}`,
  };

  // The library counts a request as active until its response is read, so one visitor who left during a start would keep
  // the container awake for good. See decision 0014.
  override async fetch(request: Request) {
    // Requests share one start, so the library must not see this signal and cancel the start for the others.
    const response = await super.fetch(new Request(request, { signal: null }));
    if (request.signal.aborted) await response.body?.cancel();
    return response;
  }
}

/** Serves the container's data requests with this Worker's bindings (decision 0004). */
export class DataBridge extends WorkerEntrypoint<BridgeEnv> {
  override fetch(request: Request) {
    return serveBindings(request, new URL(request.url).pathname.slice(1), this.env);
  }
}

/** Forwards an `/api/*` request to the server container without the `/api` prefix. */
export async function forward({ request }: { request: Request }) {
  const url = new URL(request.url);
  url.pathname = url.pathname.replace(/^\/api/, "") || "/";
  const path = decodePath(url.pathname);
  if (path === undefined) return Response.json({ detail: "The address is not valid." }, { status: 400 });
  // Bots probe addresses that do not exist, and each one would wake the container.
  if (!isServerPath(path)) return Response.json({ detail: "Not Found" }, { status: 404 });
  const limited = limitBody(request, path);
  if (limited instanceof Response) return limited;
  const headers = new Headers(request.headers);
  // The container's server answers `Expect: 100-continue` with an interim response, which the proxy rejects.
  headers.delete("expect");
  // The containers library reads this header to pick the port, which is not the client's choice.
  headers.delete("cf-container-target-port");
  const session = withSession(request, path, headers, limited);
  if (session instanceof Response) return session;
  const forwarded = new Request(url, { method: request.method, headers, body: session.body });
  const rejected = await protectRequest(forwarded, path, env);
  if (rejected) return rejected;
  const server = getContainer(env.ANALYZER as DurableObjectNamespace<Analyzer>, "singleton");
  // A server that cannot be reached must not keep this browser signed in.
  const response = await server.fetch(forwarded).catch((error: unknown) => {
    if (path !== "/auth/logout") throw error;
    logError("sign_out_failed", error);
    return Response.json({ detail: "The server could not be reached." }, { status: 502 });
  });
  return sessionResponse(request, path, response);
}
