import { expect, test } from "bun:test";

import { secureResponse } from "#/lib/http.server";

const baseline = Object.fromEntries(secureResponse(new Response()).headers);

test("adds the security headers and keeps the response", async () => {
  const response = secureResponse(
    new Response("Missing", { status: 404, statusText: "Not Found", headers: { "Content-Type": "text/html" } }),
  );
  expect(response.status).toBe(404);
  expect(response.statusText).toBe("Not Found");
  expect(await response.text()).toBe("Missing");
  expect(response.headers.get("Content-Type")).toBe("text/html");
  expect(response.headers.get("Content-Security-Policy")).toContain("frame-ancestors 'none'");
  expect(response.headers.get("X-Content-Type-Options")).toBe("nosniff");
  expect(response.headers.get("Strict-Transport-Security")).toBe("max-age=31536000");
});

test("keeps a policy the route already set", () => {
  const response = secureResponse(new Response(null, { headers: { "Content-Security-Policy": "sandbox" } }));
  expect(response.headers.get("Content-Security-Policy")).toBe("sandbox");
});

test("never touches a WebSocket upgrade", () => {
  const upgrade = { status: 101 } as Response;
  expect(secureResponse(upgrade)).toBe(upgrade);
});

const sources = (policy: string, directive: string) =>
  policy.match(new RegExp(`(?:^|; )${directive} ([^;]+)`))?.[1].split(" ") ?? [];

// Cloudflare injects the Web Analytics beacon at the edge, and registration needs Turnstile's script and frame.
test("runs only the app's, Turnstile's, and Web Analytics' scripts", () => {
  const policy = baseline["content-security-policy"];
  expect(sources(policy, "script-src")).toEqual([
    "'self'",
    "https://challenges.cloudflare.com",
    "https://static.cloudflareinsights.com",
  ]);
  expect(sources(policy, "connect-src")).toEqual(["'self'", "https://cloudflareinsights.com"]);
  expect(sources(policy, "frame-src")).toEqual(["https://challenges.cloudflare.com"]);
  expect(sources(policy, "default-src")).toEqual(["'self'"]);
});

test("lets a page run its own inline scripts only with its nonce", () => {
  const policy = secureResponse(new Response(), "abc123").headers.get("Content-Security-Policy") ?? "";
  expect(sources(policy, "script-src")).toContain("'nonce-abc123'");
  expect(sources(policy, "script-src").join(" ")).not.toContain("unsafe");
});

// The AI reads log contents, and a Mermaid diagram it writes can name an image on another site.
test("loads images, fonts, and styles only from the app", () => {
  const policy = baseline["content-security-policy"];
  for (const kind of ["img", "font", "style"]) {
    const allowed = sources(policy, `${kind}-src`);
    expect(allowed[0]).toBe("'self'");
    expect(allowed.join(" ")).not.toMatch(/\*|https?:/);
  }
});

test("static assets send the same headers", async () => {
  const [, block] = (await Bun.file("public/_headers").text()).split(/^\/\*\n/m);
  const headers = block
    .split("\n\n")[0]
    .split("\n")
    .map((line) => line.trim().split(/:\s(.*)/));
  expect(Object.fromEntries(headers.map(([name, value]) => [name.toLowerCase(), value]))).toEqual(baseline);
});
