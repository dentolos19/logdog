import { expect, test } from "bun:test";

import {
  accessTokenUser,
  limitChat,
  type Limiter,
  type ProtectionEnv,
  protectRequest,
} from "../src/lib/protection.server";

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
    THROTTLE_SIGN_IN: limiter(allowed),
    THROTTLE_REGISTER: limiter(allowed),
    THROTTLE_CHAT: limiter(allowed),
    TURNSTILE_SECRET: "turnstile-secret",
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
  expect(env.THROTTLE_SIGN_IN.keys).toEqual(["203.0.113.7", "203.0.113.7", "203.0.113.7", "203.0.113.8"]);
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

test("the server's chat route is limited per user and shares the chat limit", async () => {
  const env = environment(1);
  const bearer = await token({ sub: "user-1", type: "access", exp: inOneHour() });
  const chat = (authorization?: string) =>
    protectRequest(
      new Request("https://logdog.test/api/logs/group-1/chat", {
        method: "POST",
        headers: authorization ? { authorization } : {},
      }),
      "/logs/group-1/chat",
      env,
    );
  expect(await chat(`Bearer ${bearer}`)).toBeUndefined();
  expect((await chat(`Bearer ${bearer}`))?.status).toBe(429);
  // Without a valid token the container answers 401 and nothing is spent.
  expect(await chat()).toBeUndefined();
  expect(await chat("Bearer forged")).toBeUndefined();
  expect(env.THROTTLE_CHAT.keys).toEqual(["user-1", "user-1"]);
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
  expect(env.THROTTLE_CHAT.keys).toEqual(["user-1", "user-1", "user-2"]);
});
