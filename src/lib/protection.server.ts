// Limits and bot checks in front of the container and the AI chat. See decision 0005.

import { type Limiter, withinLimit } from "#/lib/rate-limit.server";

const SITEVERIFY_URL = "https://challenges.cloudflare.com/turnstile/v0/siteverify";
const SITEVERIFY_TIMEOUT = 10_000;
const RETRY_AFTER_SECONDS = 60;

// The server accepts 25 MB of files per upload; the rest leaves room for the form around them.
const MAX_UPLOAD_SIZE = 26 * 1024 * 1024;
const MAX_BODY_SIZE = 10 * 1024 * 1024;

const UPLOAD_PATH = /^\/logs\/[^/]+\/files\/upload$/;
/** Every route that calls the AI model during the request. */
const AI_PATH = /^\/logs\/[^/]+\/(chat|insights|tables\/[^/]+\/summarize)$/;
/** Every route that starts parse jobs, which also call the AI model. */
const PARSE_PATH = /^\/logs\/[^/]+\/(files\/upload|processes)$/;
const QUERY_PATH = /^\/logs\/[^/]+\/query$/;
/** Every route in `src/backend/routes`. */
const SERVER_PATH = /^\/(auth\/(login|logout|me|refresh|register)|logs(\/.+)?|stats)\/?$/;

export type ProtectionEnv = {
  SIGN_IN_LIMIT: Limiter;
  REGISTER_LIMIT: Limiter;
  CHAT_LIMIT: Limiter;
  PARSE_LIMIT: Limiter;
  QUERY_LIMIT: Limiter;
  TURNSTILE_SECRET_KEY: string;
  SECRET_KEY: string;
};

const fail = (status: number, detail: string, headers?: HeadersInit) => Response.json({ detail }, { status, headers });

/** The response for a request over its limit. */
export const tooManyRequests = () =>
  fail(429, "Too many requests. Try again in a minute.", { "Retry-After": String(RETRY_AFTER_SECONDS) });

export const clientAddress = (request: Request) => request.headers.get("cf-connecting-ip") ?? "unknown";

/** Checks the Turnstile token the register form sends against Cloudflare. */
export async function verifyTurnstile(
  token: unknown,
  address: string,
  secret: string,
  fetcher: typeof fetch = fetch,
): Promise<Response | undefined> {
  if (typeof token !== "string" || !token) return fail(400, "Complete the verification challenge.");
  const body = new URLSearchParams({ secret, response: token });
  if (address !== "unknown") body.set("remoteip", address);
  try {
    const signal = AbortSignal.timeout(SITEVERIFY_TIMEOUT);
    const response = await fetcher(SITEVERIFY_URL, { method: "POST", body, signal });
    if (response.ok && ((await response.json()) as { success?: boolean }).success === true) return undefined;
  } catch {
    return fail(503, "The verification service is unavailable. Try again shortly.");
  }
  return fail(400, "The verification challenge failed. Try again.");
}

/**
 * The path the server will route on, or nothing when it is malformed. The server decodes percent escapes, so checks on
 * the raw path would miss `/auth/%6Cogin`, and its route patterns ignore a trailing line break.
 */
export function decodePath(pathname: string) {
  try {
    const path = decodeURIComponent(pathname);
    return /\p{Cc}/u.test(path) ? undefined : path;
  } catch {
    return undefined;
  }
}

/** Whether the server could have this route. The path is decoded and has no `/api` prefix. */
export const isServerPath = (path: string) => SERVER_PATH.test(path);

/**
 * Bounds the size of a request body before the server buffers it. Returns the body to forward, which fails when a body
 * without a declared length turns out too long, or the response that rejects the request.
 */
export function limitBody(request: Request, path: string): Response | ReadableStream<Uint8Array> | null {
  const limit = UPLOAD_PATH.test(path) ? MAX_UPLOAD_SIZE : MAX_BODY_SIZE;
  const length = request.headers.get("content-length");
  if (length !== null) return Number(length) > limit ? fail(413, "The request is too large.") : request.body;
  let size = 0;
  return (
    request.body?.pipeThrough(
      new TransformStream<Uint8Array, Uint8Array>({
        transform(chunk, controller) {
          size += chunk.byteLength;
          if (size > limit) controller.error(new Error("The request is too large."));
          else controller.enqueue(chunk);
        },
      }),
    ) ?? null
  );
}

/**
 * Limits sign-in and registration per client address, requires a valid Turnstile token to register, and limits AI
 * requests, parse jobs, and queries per user. The path is decoded and has no `/api` prefix. Returns the response that
 * rejects the request, or nothing when it may go on.
 */
export async function protectRequest(
  request: Request,
  path: string,
  env: ProtectionEnv,
  fetcher?: typeof fetch,
): Promise<Response | undefined> {
  if (request.method !== "POST") return undefined;
  const address = clientAddress(request);
  if (path === "/auth/login") {
    return (await withinLimit(env.SIGN_IN_LIMIT, address)) ? undefined : tooManyRequests();
  }
  if (path === "/auth/register") {
    if (!(await withinLimit(env.REGISTER_LIMIT, address))) return tooManyRequests();
    // A clone keeps the original body for the container.
    const token = await request
      .clone()
      .json()
      .then((body) => (body as { turnstile_token?: unknown } | null)?.turnstile_token)
      .catch(() => undefined);
    return verifyTurnstile(token, address, env.TURNSTILE_SECRET_KEY, fetcher);
  }
  const limiter = AI_PATH.test(path)
    ? env.CHAT_LIMIT
    : PARSE_PATH.test(path)
      ? env.PARSE_LIMIT
      : QUERY_PATH.test(path)
        ? env.QUERY_LIMIT
        : undefined;
  if (limiter) {
    // The server reads some malformed tokens that this check rejects, so those requests count against the address.
    const token = request.headers.get("authorization")?.replace(/^Bearer +/i, "");
    const key = (await accessTokenUser(token, env.SECRET_KEY)) ?? address;
    if (!(await withinLimit(limiter, key))) return tooManyRequests();
  }
  return undefined;
}

const base64Url = (value: string) =>
  Uint8Array.from(atob(value.replace(/-/g, "+").replace(/_/g, "/")), (c) => c.charCodeAt(0));

/**
 * The user ID in a valid, unexpired access token, or nothing. It checks the HS256 signature only to key the
 * limits; the server still authenticates every request itself.
 */
export async function accessTokenUser(token: string | null | undefined, secret: string): Promise<string | undefined> {
  const parts = token?.split(".");
  if (parts?.length !== 3) return undefined;
  try {
    const key = await crypto.subtle.importKey(
      "raw",
      new TextEncoder().encode(secret),
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["verify"],
    );
    const signed = new TextEncoder().encode(`${parts[0]}.${parts[1]}`);
    if (!(await crypto.subtle.verify("HMAC", key, base64Url(parts[2]), signed))) return undefined;
    const payload = JSON.parse(new TextDecoder().decode(base64Url(parts[1]))) as {
      sub?: unknown;
      type?: unknown;
      exp?: unknown;
    };
    const live = typeof payload.exp === "number" && payload.exp * 1000 > Date.now();
    return live && payload.type === "access" && typeof payload.sub === "string" ? payload.sub : undefined;
  } catch {
    return undefined;
  }
}

/** Limits chat requests per signed-in user. Throws when the token is invalid or the user is over the limit. */
export async function limitChat(accessToken: string | null, env: ProtectionEnv) {
  const user = await accessTokenUser(accessToken, env.SECRET_KEY);
  if (!user) throw new Error("Sign in to use the chat.");
  if (!(await withinLimit(env.CHAT_LIMIT, user))) {
    throw new Error("Too many chat requests. Try again in a minute.");
  }
}
