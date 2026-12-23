// Turns the server's bearer tokens into HttpOnly cookies on the way to the browser, and back on the way to the server.
// See decision 0008.

import {
  ACCESS_COOKIE,
  ACCESS_MAX_AGE,
  FRESH_COOKIE,
  FRESH_MAX_AGE,
  readCookie,
  REFRESH_COOKIE,
  REFRESH_MAX_AGE,
  SESSION_COOKIE,
} from "#/lib/session";

const SAFE_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);
/** The routes that answer with a new pair of tokens. */
const TOKEN_PATHS = new Set(["/auth/login", "/auth/refresh"]);
/** The routes whose body is the refresh token. */
const REFRESH_PATHS = new Set(["/auth/refresh", "/auth/logout"]);

/**
 * Whether another site's page sent a request that can change data. The browser attaches the cookies by itself, and
 * `SameSite` still counts every subdomain of the domain as the same site.
 */
export function isCrossOrigin(request: Request) {
  if (SAFE_METHODS.has(request.method)) return false;
  const site = request.headers.get("sec-fetch-site");
  if (site) return site !== "same-origin" && site !== "none";
  // Older browsers send only the origin, and clients other than browsers send neither.
  const origin = request.headers.get("origin");
  return origin !== null && origin !== new URL(request.url).origin;
}

/**
 * Gives a request for the server the credentials from the browser's cookies, which it takes off. Returns the body to
 * forward, or the response that rejects the request.
 */
export function withSession<Body>(request: Request, path: string, headers: Headers, body: Body) {
  if (isCrossOrigin(request)) {
    return Response.json({ detail: "This request did not come from the app." }, { status: 403 });
  }

  const cookies = headers.get("cookie") ?? "";
  headers.delete("cookie");

  const accessToken = readCookie(cookies, ACCESS_COOKIE);
  if (accessToken && !headers.has("authorization")) headers.set("Authorization", `Bearer ${accessToken}`);

  if (request.method !== "POST" || !REFRESH_PATHS.has(path)) return { body };

  const refreshToken = readCookie(cookies, REFRESH_COOKIE);
  if (!refreshToken && path === "/auth/refresh") {
    return Response.json({ detail: "Sign in to continue." }, { status: 401 });
  }
  headers.set("Content-Type", "application/json");
  headers.delete("content-length");
  return { body: JSON.stringify({ refresh_token: refreshToken }) };
}

/** Moves the tokens in the server's answer into cookies, and clears them when the user signs out. */
export async function sessionResponse(request: Request, path: string, response: Response) {
  if (request.method !== "POST") return response;
  const secure = new URL(request.url).protocol === "https:";

  if (path === "/auth/logout") {
    // The cookies go even when the server could not revoke the token, so this browser is signed out either way.
    const headers = new Headers(response.headers);
    setSessionCookies(headers, secure, null);
    return new Response(response.body, { status: response.status, headers });
  }

  if (!TOKEN_PATHS.has(path) || !response.ok) return response;

  const tokens = (await response.json()) as { access_token: string; refresh_token: string };
  const headers = new Headers();
  setSessionCookies(headers, secure, tokens);
  return Response.json({ message: "Signed in." }, { headers });
}

function setSessionCookies(
  headers: Headers,
  secure: boolean,
  tokens: { access_token: string; refresh_token: string } | null,
) {
  const append = (name: string, value: string, maxAge: number, hidden: boolean) => {
    const attributes = ["Path=/", `Max-Age=${tokens ? maxAge : 0}`, "SameSite=Strict"];
    if (hidden) attributes.push("HttpOnly");
    if (secure) attributes.push("Secure");
    headers.append("Set-Cookie", `${name}=${tokens ? value : ""}; ${attributes.join("; ")}`);
  };

  append(ACCESS_COOKIE, tokens?.access_token ?? "", ACCESS_MAX_AGE, true);
  append(REFRESH_COOKIE, tokens?.refresh_token ?? "", REFRESH_MAX_AGE, true);
  append(SESSION_COOKIE, crypto.randomUUID(), REFRESH_MAX_AGE, false);
  append(FRESH_COOKIE, "1", FRESH_MAX_AGE, false);
}
