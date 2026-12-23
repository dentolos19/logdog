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

// Cloudflare injects the Web Analytics beacon at the edge, so the policy must not restrict scripts.
test("allows the Web Analytics script", () => {
  expect(baseline["content-security-policy"]).not.toMatch(/(script|default|connect)-src/);
});

// The AI reads log contents, and a Mermaid diagram it writes can name an image on another site.
test("loads images, fonts, and styles only from the app", () => {
  const policy = baseline["content-security-policy"];
  for (const kind of ["img", "font", "style"]) {
    const sources = policy.match(new RegExp(`${kind}-src ([^;]+)`))?.[1].split(" ");
    expect(sources?.[0]).toBe("'self'");
    expect(sources?.join(" ")).not.toMatch(/\*|https?:/);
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
