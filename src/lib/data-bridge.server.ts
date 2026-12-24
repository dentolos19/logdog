import { z } from "zod";

import { bind, d1Executor, type Executor } from "#/lib/database/sqlite";

// The Python container cannot use Worker bindings, so it reaches its data through this protocol (decision 0004).
// `DataBridge` in `container.server.ts` serves it to the container.

// An IP address, not a hostname: local workerd resolves an intercepted hostname through DNS and fails to start the
// container when it doesn't exist. 192.0.2.1 is reserved for documentation (RFC 5737), so it never reaches a real host.
export const DATA_HOST = "192.0.2.1";

export type Bindings = {
  database: Executor;
  /** The object that holds a log group's parsed tables. */
  megabase: (groupId: string) => Pick<Fetcher, "fetch">;
  bucket: R2Bucket;
};
export type BridgeEnv = { DATABASE: D1Database; MEGABASE: DurableObjectNamespace; BUCKET: R2Bucket };

const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

const Parameter = z.union([z.string(), z.number(), z.boolean(), z.null()]);
const Statement = z.object({ sql: z.string().min(1), params: z.array(Parameter).optional() });
const Batch = z.object({ statements: z.array(Statement) });

const failure = (status: number, error: string) => Response.json({ error }, { status });
const statement = (value: z.infer<typeof Statement>) => ({ sql: value.sql, params: (value.params ?? []).map(bind) });

function parse<T>(schema: z.ZodType<T>, body: string) {
  try {
    const result = schema.safeParse(JSON.parse(body));
    return result.success ? result.data : undefined;
  } catch {
    return undefined;
  }
}

function objectHeaders(object: R2Object) {
  const headers = new Headers();
  object.writeHttpMetadata(headers);
  headers.set("ETag", object.httpEtag);
  headers.set("Last-Modified", object.uploaded.toUTCString());
  return headers;
}

async function serveObject(request: Request, key: string, bucket: R2Bucket) {
  if (!key) return failure(400, "An object key is required.");
  if (request.method === "PUT") {
    const object = await bucket.put(key, request.body, {
      httpMetadata: { contentType: request.headers.get("Content-Type") ?? "application/octet-stream" },
    });
    return Response.json({ etag: object.etag });
  }
  if (request.method === "DELETE") {
    await bucket.delete(key);
    return new Response(null, { status: 204 });
  }
  if (request.method === "HEAD") {
    const object = await bucket.head(key);
    if (!object) return new Response(null, { status: 404 });
    const headers = objectHeaders(object);
    headers.set("Content-Length", String(object.size));
    return new Response(null, { headers });
  }
  if (request.method !== "GET") return failure(405, "Use GET, HEAD, PUT, or DELETE for objects.");
  const object = await bucket.get(key);
  if (!object) return failure(404, "The object does not exist.");
  const headers = objectHeaders(object);
  headers.set("Content-Length", String(object.size));
  return new Response(object.body, { headers });
}

async function listObjects(url: URL, bucket: R2Bucket) {
  const listed = await bucket.list({
    prefix: url.searchParams.get("prefix") ?? undefined,
    cursor: url.searchParams.get("cursor") ?? undefined,
    limit: 1000,
  });
  return Response.json({
    objects: listed.objects.map((object) => ({
      key: object.key,
      size: object.size,
      etag: object.etag,
      uploaded: object.uploaded.toISOString(),
    })),
    cursor: listed.truncated ? listed.cursor : null,
    truncated: listed.truncated,
  });
}

async function serveSql(request: Request, executor: Executor, action: "query" | "batch") {
  if (request.method !== "POST") return failure(405, "Use POST for SQL.");
  const body = await request.text();
  if (action === "query") {
    const decoded = parse(Statement, body);
    if (!decoded) return failure(400, "Send a JSON body with `sql` and `params`.");
    return Response.json(await executor.all(statement(decoded)));
  }
  const decoded = parse(Batch, body);
  if (!decoded) return failure(400, "Send a JSON body with `statements`.");
  return Response.json({ results: await executor.batch(decoded.statements.map(statement)) });
}

// SQL and storage errors go back to the trusted container so its logs show the failing statement.
const failed = (error: unknown) => failure(500, error instanceof Error ? error.message : "The data bridge failed.");

const isAction = (action: string | undefined): action is "query" | "batch" => action === "query" || action === "batch";

/** Serves a request that reached a log group's object: SQL at `megabase/<group>/<action>`, or DELETE to clear it. */
export async function serveMegabase(request: Request, executor: Executor, clear: () => Promise<void>) {
  try {
    const action = new URL(request.url).pathname.split("/")[3];
    if (isAction(action)) return await serveSql(request, executor, action);
    if (request.method !== "DELETE") return failure(405, "Use DELETE to clear a log group.");
    await clear();
    return new Response(null, { status: 204 });
  } catch (error) {
    return failed(error);
  }
}

/** Serves one bridge request; `path` is the part after the bridge root, such as `main/query` or `objects/a/b.log`. */
export async function serveData(
  request: Request,
  path: string,
  { database, megabase, bucket }: Bindings,
): Promise<Response> {
  try {
    const parts = path.split("/");
    if (parts[0] === "main" && parts.length === 2 && isAction(parts[1]))
      return await serveSql(request, database, parts[1]);
    if (
      parts[0] === "megabase" &&
      UUID.test(parts[1] ?? "") &&
      (parts.length === 2 || (parts.length === 3 && isAction(parts[2])))
    )
      return await megabase(parts[1]).fetch(request);
    if (path === "objects") {
      if (request.method !== "GET") return failure(405, "Use GET to list objects.");
      return await listObjects(new URL(request.url), bucket);
    }
    if (path.startsWith("objects/")) {
      const key = path.slice("objects/".length).split("/").map(decodeURIComponent).join("/");
      return await serveObject(request, key, bucket);
    }
    return failure(404, "Unknown data bridge path.");
  } catch (error) {
    return failed(error);
  }
}

export function serveBindings(request: Request, path: string, env: BridgeEnv) {
  return serveData(request, path, {
    database: d1Executor(env.DATABASE),
    megabase: (groupId) => env.MEGABASE.getByName(groupId),
    bucket: env.BUCKET,
  });
}
