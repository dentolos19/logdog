// Limits and bot checks in front of the container and the AI chat. See decision 0005.

const SITEVERIFY_URL = "https://challenges.cloudflare.com/turnstile/v0/siteverify";
const RETRY_AFTER_SECONDS = 60;

/** The `limit` method of a Workers rate limit binding. */
export type Limiter = { limit(options: { key: string }): Promise<{ success: boolean }> };

export type ProtectionEnv = {
  THROTTLE_SIGN_IN: Limiter;
  THROTTLE_REGISTER: Limiter;
  THROTTLE_CHAT: Limiter;
  TURNSTILE_SECRET: string;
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
  let verified = false;
  try {
    const response = await fetcher(SITEVERIFY_URL, { method: "POST", body });
    verified = response.ok && ((await response.json()) as { success?: boolean }).success === true;
  } catch {
    return fail(503, "The verification service is unavailable. Try again shortly.");
  }
  return verified ? undefined : fail(400, "The verification challenge failed. Try again.");
}

/**
 * Limits sign-in and registration per client address, requires a valid Turnstile token to register, and limits the
 * server's chat route per user. The path has no `/api` prefix. Returns the response that rejects the request, or
 * nothing when it may go on.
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
    return (await env.THROTTLE_SIGN_IN.limit({ key: address })).success ? undefined : tooManyRequests();
  }
  if (path === "/auth/register") {
    if (!(await env.THROTTLE_REGISTER.limit({ key: address })).success) return tooManyRequests();
    // A clone keeps the original body for the container.
    const token = await request
      .clone()
      .json()
      .then((body) => (body as { turnstile_token?: unknown } | null)?.turnstile_token)
      .catch(() => undefined);
    return verifyTurnstile(token, address, env.TURNSTILE_SECRET, fetcher);
  }
  if (/^\/logs\/[^/]+\/chat$/.test(path)) {
    // An unauthenticated request is left to the container, which rejects it before it spends anything.
    const user = await accessTokenUser(request.headers.get("authorization")?.replace(/^Bearer /i, ""), env.SECRET_KEY);
    if (user && !(await env.THROTTLE_CHAT.limit({ key: user })).success) return tooManyRequests();
  }
  return undefined;
}

const base64Url = (value: string) =>
  Uint8Array.from(atob(value.replace(/-/g, "+").replace(/_/g, "/")), (c) => c.charCodeAt(0));

/**
 * The user ID in a valid, unexpired access token, or nothing. It checks the HS256 signature only to key the chat
 * limit; the server still authenticates every request itself.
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
  if (!(await env.THROTTLE_CHAT.limit({ key: user })).success) {
    throw new Error("Too many chat requests. Try again in a minute.");
  }
}
