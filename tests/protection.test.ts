import { expect, test } from "bun:test";

import {
  accessTokenUser,
  decodePath,
  isServerPath,
  limitBody,
  limitChat,
  type ProtectionEnv,
  protectRequest,
} from "#/lib/protection.server";
import type { Limiter } from "#/lib/rate-limit.server";

const SECRET = "test-secret-key-with-enough-length";

/** A limiter that allows `allowed` calls per key and counts them. */
function limiter(allowed: number): Limiter & { keys: string[] } {
  const keys: string[] = [];
  return {
    keys,
    limit: async ({ key }) => {
      keys.push(key);
      return { success: keys.filter((used) => used === key).length <= allowed };
    },
  };
}

function environment(allowed = 2) {
  return {
    SIGN_IN_LIMIT: limiter(allowed),
    REGISTER_LIMIT: limiter(allowed),
    CHAT_LIMIT: limiter(allowed),
    PARSE_LIMIT: limiter(allowed),
    QUERY_LIMIT: limiter(allowed),
    TURNSTILE_SECRET_KEY: "turnstile-secret",
    SECRET_KEY: SECRET,
  } satisfies ProtectionEnv;
}

const encode = (value: object) => Buffer.from(JSON.stringify(value)).toString("base64url");

async function token(claims: object, secret = SECRET) {
  const unsigned = `${encode({ alg: "HS256", typ: "JWT" })}.${encode(claims)}`;
  const key = await crypto.subtle.importKey(
    "raw",
    new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const signature = await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(unsigned));
  return `${unsigned}.${Buffer.from(signature).toString("base64url")}`;
}

const inOneHour = () => Math.floor(Date.now() / 1000) + 3600;

function post(path: string, body: unknown, address = "203.0.113.7") {
  return new Request(`https://logdog.test/api${path}`, {
    method: "POST",
    headers: { "cf-connecting-ip": address, "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
}

/** A stand-in for Cloudflare's siteverify that accepts one token. */
function siteverify(valid: string) {
  const calls: URLSearchParams[] = [];
  const fetcher = (async (_url: string, init: RequestInit) => {
    const body = init.body as URLSearchParams;
    calls.push(body);
    return Response.json({ success: body.get("response") === valid });
  }) as unknown as typeof fetch;
  return { calls, fetcher };
}

test("sign-in is limited per client address and answers 429", async () => {
  const env = environment(2);
  const attempt = (address: string) => protectRequest(post("/auth/login", {}, address), "/auth/login", env);
  expect(await attempt("203.0.113.7")).toBeUndefined();
  expect(await attempt("203.0.113.7")).toBeUndefined();
  const limited = await attempt("203.0.113.7");
  expect(limited?.status).toBe(429);
  expect(limited?.headers.get("Retry-After")).toBe("60");
  // Another address has its own count.
  expect(await attempt("203.0.113.8")).toBeUndefined();
  expect(env.SIGN_IN_LIMIT.keys).toEqual(["203.0.113.7", "203.0.113.7", "203.0.113.7", "203.0.113.8"]);
});

test("registration needs a valid Turnstile token before it reaches the container", async () => {
  const env = environment(10);
  const { calls, fetcher } = siteverify("good");
  const register = (turnstile_token?: string) =>
    protectRequest(
      post("/auth/register", { email: "a@b.co", password: "x", turnstile_token }),
      "/auth/register",
      env,
      fetcher,
    );

  expect((await register())?.status).toBe(400);
  expect((await register("bad"))?.status).toBe(400);
  expect(await register("good")).toBeUndefined();
  // A missing token never reaches Cloudflare.
  expect(calls.map((body) => body.get("response"))).toEqual(["bad", "good"]);
  expect(calls[1].get("secret")).toBe("turnstile-secret");
  expect(calls[1].get("remoteip")).toBe("203.0.113.7");
});

test("registration is limited before Turnstile is checked", async () => {
  const env = environment(1);
  const { calls, fetcher } = siteverify("good");
  const register = () =>
    protectRequest(post("/auth/register", { turnstile_token: "good" }), "/auth/register", env, fetcher);
  expect(await register()).toBeUndefined();
  expect((await register())?.status).toBe(429);
  expect(calls).toHaveLength(1);
});

test("registration fails closed when Turnstile is unreachable", async () => {
  const fetcher = (async () => {
    throw new Error("offline");
  }) as unknown as typeof fetch;
  const rejected = await protectRequest(
    post("/auth/register", { turnstile_token: "good" }),
    "/auth/register",
    environment(),
    fetcher,
  );
  expect(rejected?.status).toBe(503);
});

test("the original request body survives the Turnstile check", async () => {
  const request = post("/auth/register", { email: "a@b.co", turnstile_token: "good" });
  await protectRequest(request, "/auth/register", environment(), siteverify("good").fetcher);
  expect(await request.json()).toEqual({ email: "a@b.co", turnstile_token: "good" });
});

test("AI, parse, and query routes are limited per user", async () => {
  const bearer = await token({ sub: "user-1", type: "access", exp: inOneHour() });
  const send = (env: ProtectionEnv, path: string, authorization: string) =>
    protectRequest(
      new Request(`https://logdog.test/api${path}`, {
        method: "POST",
        headers: { authorization, "cf-connecting-ip": "203.0.113.7" },
      }),
      path,
      env,
    );
  const routes = {
    "/logs/group-1/chat": "CHAT_LIMIT",
    "/logs/group-1/insights": "CHAT_LIMIT",
    "/logs/group-1/tables/events/summarize": "CHAT_LIMIT",
    "/logs/group-1/files/upload": "PARSE_LIMIT",
    "/logs/group-1/processes": "PARSE_LIMIT",
    "/logs/group-1/query": "QUERY_LIMIT",
  } as const;
  for (const [path, name] of Object.entries(routes)) {
    const env = environment(1);
    expect(await send(env, path, `Bearer ${bearer}`)).toBeUndefined();
    expect((await send(env, path, `Bearer ${bearer}`))?.status).toBe(429);
    // Python ignores the stray character in the signature, so the request still has to count.
    expect(await send(env, path, `Bearer ${bearer}!`)).toBeUndefined();
    expect((await send(env, path, `Bearer ${bearer}!`))?.status).toBe(429);
    expect(env[name].keys).toEqual(["user-1", "user-1", "203.0.113.7", "203.0.113.7"]);
  }
});

test("a limiter that fails does not block the request", async () => {
  const failing: Limiter = {
    limit: async () => {
      throw new Error("offline");
    },
  };
  const env = { ...environment(), SIGN_IN_LIMIT: failing };
  expect(await protectRequest(post("/auth/login", {}), "/auth/login", env)).toBeUndefined();
});

test("paths are checked as the server decodes them", () => {
  expect(decodePath("/auth/%6Cogin")).toBe("/auth/login");
  expect(decodePath("/logs/a/ch%61t")).toBe("/logs/a/chat");
  expect(decodePath("/auth/login%0A")).toBeUndefined();
  expect(decodePath("/auth/%zz")).toBeUndefined();
});

test("only the server's own routes reach it", async () => {
  // Each router names its prefix, and each route its path, so a new route that the Worker would reject fails here.
  for (const name of ["auth", "logs", "stats"]) {
    const source = await Bun.file(`src/backend/routes/${name}.py`).text();
    const routes = [...source.matchAll(/@router\.\w+\(\s*"([^"]*)"/g)].map(([, path]) => `/${name}${path}`);
    expect(routes).not.toBeEmpty();
    expect(routes.filter((path) => !isServerPath(path))).toEqual([]);
  }
  const probes = ["/", "/.env", "/config", "/stripe/config", "/swagger.json", "/v1", "/auth/session", "/logsx"];
  expect(probes.filter(isServerPath)).toEqual([]);
});

test("bodies are bounded with and without a declared length", async () => {
  const send = (size: number, declared: boolean) =>
    new Request("https://logdog.test/api/logs", {
      method: "POST",
      headers: declared ? { "content-length": String(size) } : {},
      body: declared ? "x" : new Blob([new Uint8Array(size)]).stream(),
    });
  const large = 11 * 1024 * 1024;
  expect(limitBody(send(large, true), "/logs")).toHaveProperty("status", 413);
  expect(limitBody(send(large, true), "/logs/a/files/upload")).toBeInstanceOf(ReadableStream);
  await expect(new Response(limitBody(send(large, false), "/logs") as ReadableStream).bytes()).rejects.toThrow(
    "too large",
  );
  expect(await new Response(limitBody(send(10, false), "/logs") as ReadableStream).bytes()).toHaveLength(10);
});

test("other requests are not limited", async () => {
  const env = environment(0);
  expect(await protectRequest(post("/logs", {}), "/logs", env)).toBeUndefined();
  expect(await protectRequest(new Request("https://logdog.test/api/auth/login"), "/auth/login", env)).toBeUndefined();
});

test("an access token identifies its user only when signed, live, and of the access type", async () => {
  const claims = { sub: "user-1", type: "access", exp: inOneHour() };
  expect(await accessTokenUser(await token(claims), SECRET)).toBe("user-1");
  expect(await accessTokenUser(await token(claims, "another-secret"), SECRET)).toBeUndefined();
  expect(await accessTokenUser(await token({ ...claims, exp: 1 }), SECRET)).toBeUndefined();
  expect(await accessTokenUser(await token({ ...claims, type: "refresh" }), SECRET)).toBeUndefined();
  expect(await accessTokenUser("not-a-token", SECRET)).toBeUndefined();
  expect(await accessTokenUser(null, SECRET)).toBeUndefined();
});

test("chat is limited per signed-in user", async () => {
  const env = environment(1);
  const first = await token({ sub: "user-1", type: "access", exp: inOneHour() });
  const second = await token({ sub: "user-2", type: "access", exp: inOneHour() });
  await limitChat(first, env);
  await expect(limitChat(first, env)).rejects.toThrow("Too many chat requests");
  await limitChat(second, env);
  await expect(limitChat(null, env)).rejects.toThrow("Sign in");
  expect(env.CHAT_LIMIT.keys).toEqual(["user-1", "user-1", "user-2"]);
});
