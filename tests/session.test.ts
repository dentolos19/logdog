import { expect, test } from "bun:test";

import { readCookie } from "#/lib/session";
import { isCrossOrigin, sessionResponse, withSession } from "#/lib/session.server";

const COOKIES = "logdog-access-token=access; logdog-refresh-token=refresh";

function request(path: string, init: { method?: string; headers?: Record<string, string>; secure?: boolean } = {}) {
  const origin = init.secure === false ? "http://localhost:3000" : "https://logdog.test";
  return new Request(`${origin}/api${path}`, {
    method: init.method ?? "POST",
    headers: { cookie: COOKIES, ...init.headers },
  });
}

function forward(path: string, init?: Parameters<typeof request>[1]) {
  const incoming = request(path, init);
  const headers = new Headers(incoming.headers);
  return { headers, session: withSession(incoming, path, headers, "original" as string) };
}

const tokens = () => Response.json({ access_token: "a.b.c", refresh_token: "d.e.f", token_type: "bearer" });

test("the access cookie becomes the server's bearer token", () => {
  const { headers, session } = forward("/logs", { method: "GET" });
  expect(session).toEqual({ body: "original" });
  expect(headers.get("Authorization")).toBe("Bearer access");
  expect(headers.has("cookie")).toBe(false);
});

test("a token the caller sends itself is kept", () => {
  const { headers } = forward("/logs", { method: "GET", headers: { Authorization: "Bearer other" } });
  expect(headers.get("Authorization")).toBe("Bearer other");
});

test("refresh and sign-out send the refresh token from the cookie, never the page's body", () => {
  for (const path of ["/auth/refresh", "/auth/logout"]) {
    const { session } = forward(path);
    expect(session).toEqual({ body: JSON.stringify({ refresh_token: "refresh" }) });
  }
});

test("a refresh without the cookie is rejected", () => {
  const { session } = forward("/auth/refresh", { headers: { cookie: "" } });
  expect((session as Response).status).toBe(401);
});

test("another site cannot change data with the user's cookies", () => {
  const foreign: Record<string, string>[] = [
    { "sec-fetch-site": "cross-site" },
    // A sibling subdomain is the same site to `SameSite`, so its requests carry the cookies.
    { "sec-fetch-site": "same-site" },
    { origin: "https://evil.example" },
    { origin: "null" },
  ];
  for (const headers of foreign) {
    expect((forward("/logs", { headers }).session as Response).status).toBe(403);
  }
  const own: Record<string, string>[] = [
    { "sec-fetch-site": "same-origin" },
    { origin: "https://logdog.test" },
    // Clients that are not browsers send neither header.
    {},
  ];
  for (const headers of own) expect(isCrossOrigin(request("/logs", { headers }))).toBe(false);
  expect(isCrossOrigin(request("/logs", { method: "GET", headers: { "sec-fetch-site": "cross-site" } }))).toBe(false);
});

test("sign-in and refresh put the tokens in cookies scripts cannot read and leave them out of the body", async () => {
  for (const path of ["/auth/login", "/auth/refresh"]) {
    const response = await sessionResponse(request(path), path, tokens());
    const body = await response.text();
    expect(body).not.toContain("a.b.c");
    expect(body).not.toContain("d.e.f");

    const cookies = response.headers.getSetCookie();
    const access = cookies.find((cookie) => cookie.startsWith("logdog-access-token=a.b.c"));
    const refresh = cookies.find((cookie) => cookie.startsWith("logdog-refresh-token=d.e.f"));
    for (const cookie of [access, refresh]) {
      expect(cookie).toContain("HttpOnly");
      expect(cookie).toContain("Secure");
      expect(cookie).toContain("SameSite=Strict");
    }
    const session = cookies.find((cookie) => cookie.startsWith("logdog-session="));
    expect(session).not.toContain("HttpOnly");
    expect(session).not.toContain("a.b.c");
  }
});

test("local development over plain HTTP gets cookies without the Secure attribute", async () => {
  const response = await sessionResponse(request("/auth/login", { secure: false }), "/auth/login", tokens());
  expect(response.headers.getSetCookie().join()).not.toContain("Secure");
});

test("a failed sign-in sets no cookies", async () => {
  const failure = Response.json({ detail: "Invalid credentials." }, { status: 401 });
  const response = await sessionResponse(request("/auth/login"), "/auth/login", failure);
  expect(response.headers.getSetCookie()).toEqual([]);
  expect(await response.json()).toEqual({ detail: "Invalid credentials." });
});

test("sign-out clears every cookie, even when the server failed", async () => {
  const failure = new Response("unavailable", { status: 502 });
  const response = await sessionResponse(request("/auth/logout"), "/auth/logout", failure);
  expect(response.status).toBe(502);
  const cookies = response.headers.getSetCookie();
  expect(cookies).toHaveLength(4);
  for (const cookie of cookies) expect(cookie).toContain("Max-Age=0");
});

test("a cookie value that cannot be decoded is ignored", () => {
  expect(readCookie("logdog-access-token=%E0%A4%A", "logdog-access-token")).toBeNull();
  expect(readCookie("a=1; logdog-session=two", "logdog-session")).toBe("two");
});
