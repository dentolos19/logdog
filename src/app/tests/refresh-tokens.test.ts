import { afterEach, expect, test } from "bun:test";

import { createTokenRefresher, logout } from "../src/lib/auth";
import { $fetch } from "../src/lib/utils";

const globals = ["document", "window", "navigator", "fetch"] as const;
const originalDescriptors = new Map(globals.map((key) => [key, Object.getOwnPropertyDescriptor(globalThis, key)]));

afterEach(() => {
  for (const key of globals) {
    const descriptor = originalDescriptors.get(key);
    if (descriptor) {
      Object.defineProperty(globalThis, key, descriptor);
    } else {
      Reflect.deleteProperty(globalThis, key);
    }
  }
});

class CookieJar {
  private values = new Map<string, string>();

  get cookie() {
    return [...this.values].map(([key, value]) => `${key}=${value}`).join("; ");
  }

  set cookie(value: string) {
    const [pair, ...attributes] = value.split(";");
    const split = pair.indexOf("=");
    const key = pair.slice(0, split);
    if (attributes.some((attribute) => attribute.trim().toLowerCase() === "max-age=0")) {
      this.values.delete(key);
    } else {
      this.values.set(key, pair.slice(split + 1));
    }
  }
}

function browser(locks?: object) {
  const jar = new CookieJar();
  jar.cookie = "logdog-access-token=old-access";
  jar.cookie = "logdog-refresh-token=old-refresh";
  Object.defineProperty(globalThis, "document", { configurable: true, value: jar });
  Object.defineProperty(globalThis, "window", { configurable: true, value: { location: { protocol: "https:" } } });
  Object.defineProperty(globalThis, "navigator", { configurable: true, value: { locks } });
  return jar;
}

function successfulRefresh() {
  return Response.json({ access_token: "new-access", refresh_token: "new-refresh", token_type: "bearer" });
}

function lockManager() {
  let tail: Promise<unknown> = Promise.resolve();
  return {
    request<T>(_name: string, callback: () => Promise<T>) {
      const result = tail.then(callback);
      tail = result.then(
        () => undefined,
        () => undefined,
      );
      return result;
    },
  };
}

test("tabs serialize refresh and reuse the updated cookies", async () => {
  const jar = browser(lockManager());
  let calls = 0;
  Object.defineProperty(globalThis, "fetch", {
    configurable: true,
    value: async () => {
      calls += 1;
      await Promise.resolve();
      return successfulRefresh();
    },
  });
  const first = createTokenRefresher();
  const second = createTokenRefresher();
  const results = await Promise.all([first(), second()]);
  expect(calls).toBe(1);
  expect(results.map((result) => result.refresh_token)).toEqual(["new-refresh", "new-refresh"]);
  expect(jar.cookie).toContain("logdog-refresh-token=new-refresh");
});

test("a transient coordinated refresh failure keeps the session cookies", async () => {
  const jar = browser(lockManager());
  Object.defineProperty(globalThis, "fetch", {
    configurable: true,
    value: async () => new Response("unavailable", { status: 500 }),
  });
  await expect(createTokenRefresher()()).rejects.toThrow();
  expect(jar.cookie).toContain("logdog-refresh-token=old-refresh");
});

test("logout waits for rotation and revokes the latest refresh token", async () => {
  const jar = browser(lockManager());
  let resolveRefresh = (_response: Response) => {};
  let logoutPayload: unknown;
  Object.defineProperty(globalThis, "fetch", {
    configurable: true,
    value: (input: RequestInfo | URL, init?: RequestInit) => {
      if (input === "/api/auth/refresh") {
        return new Promise<Response>((resolve) => {
          resolveRefresh = resolve;
        });
      }
      if (input === "/api/auth/logout") {
        logoutPayload = JSON.parse(init?.body?.toString() ?? "{}");
        return Promise.resolve(Response.json({ message: "Logged out." }));
      }
      throw new Error("Unexpected request");
    },
  });
  const rotating = createTokenRefresher()();
  await Promise.resolve();
  const signingOut = logout();
  await Promise.resolve();
  expect(logoutPayload).toBeUndefined();
  resolveRefresh(successfulRefresh());
  await Promise.all([rotating, signingOut]);
  expect(logoutPayload).toEqual({ refresh_token: "new-refresh" });
  expect(jar.cookie).toBe("");
});

test("concurrent refreshes within one tab share a request", async () => {
  browser();
  let resolveRefresh = (_response: Response) => {};
  let calls = 0;
  Object.defineProperty(globalThis, "fetch", {
    configurable: true,
    value: () =>
      new Promise<Response>((resolve) => {
        calls += 1;
        resolveRefresh = resolve;
      }),
  });
  const refresh = createTokenRefresher();
  const first = refresh();
  const second = refresh();
  expect(calls).toBe(1);
  resolveRefresh(successfulRefresh());
  expect((await Promise.all([first, second])).map((result) => result.refresh_token)).toEqual([
    "new-refresh",
    "new-refresh",
  ]);
});

test("an unauthorized request retries with the refreshed access token", async () => {
  browser();
  let requests = 0;
  Object.defineProperty(globalThis, "fetch", {
    configurable: true,
    value: async (input: RequestInfo | URL, init?: RequestInit) => {
      if (input === "/api/auth/refresh") return successfulRefresh();
      if (input === "/api/logs") {
        requests += 1;
        return new Headers(init?.headers).get("Authorization") === "Bearer new-access"
          ? new Response("ok")
          : new Response("expired", { status: 401 });
      }
      throw new Error("Unexpected request");
    },
  });
  expect((await $fetch("/logs")).status).toBe(200);
  expect(requests).toBe(2);
});

test("a stale failure without Web Locks never clears a newer session", async () => {
  const jar = browser();
  let resolveFirst = (_response: Response) => {};
  let resolveSecond = (_response: Response) => {};
  let calls = 0;
  Object.defineProperty(globalThis, "fetch", {
    configurable: true,
    value: () =>
      new Promise<Response>((resolve) => {
        calls += 1;
        if (calls === 1) resolveFirst = resolve;
        else resolveSecond = resolve;
      }),
  });
  const first = createTokenRefresher();
  const second = createTokenRefresher();
  const winning = first();
  const stale = second();
  expect(calls).toBe(2);
  resolveFirst(successfulRefresh());
  await winning;
  resolveSecond(new Response("revoked", { status: 401 }));
  expect((await stale).refresh_token).toBe("new-refresh");
  expect(jar.cookie).toContain("logdog-refresh-token=new-refresh");
});

test("a failed uncoordinated refresh leaves cookies for a pending winner", async () => {
  const jar = browser();
  let resolveFirst = (_response: Response) => {};
  let resolveSecond = (_response: Response) => {};
  let calls = 0;
  Object.defineProperty(globalThis, "fetch", {
    configurable: true,
    value: () =>
      new Promise<Response>((resolve) => {
        calls += 1;
        if (calls === 1) resolveFirst = resolve;
        else resolveSecond = resolve;
      }),
  });
  const first = createTokenRefresher();
  const second = createTokenRefresher();
  const winning = first();
  const failed = second();
  expect(calls).toBe(2);
  resolveSecond(new Response("revoked", { status: 401 }));
  await expect(failed).rejects.toThrow();
  expect(jar.cookie).toContain("logdog-refresh-token=old-refresh");
  resolveFirst(successfulRefresh());
  await winning;
  expect(jar.cookie).toContain("logdog-refresh-token=new-refresh");
});
