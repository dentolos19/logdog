import { afterEach, expect, test } from "bun:test";

import {
  $fetch,
  createTokenRefresher,
  ensureFreshSession,
  getSessionVersion,
  logout,
  onSessionEnd,
} from "../src/lib/auth";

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

/** A signed-in browser. Scripts see only the markers; the tokens are in cookies they cannot read. */
function browser(locks?: object) {
  const jar = new CookieJar();
  jar.cookie = "logdog-session=old";
  Object.defineProperty(globalThis, "document", { configurable: true, value: jar });
  Object.defineProperty(globalThis, "navigator", { configurable: true, value: { locks } });
  return jar;
}

function serve(handler: (path: string) => Response | Promise<Response>) {
  const paths: string[] = [];
  Object.defineProperty(globalThis, "fetch", {
    configurable: true,
    value: (input: string) => {
      paths.push(input);
      return Promise.resolve(handler(input));
    },
  });
  return paths;
}

/** The answer to a successful refresh, whose cookies the browser stores before the script sees it. */
function successfulRefresh(jar: CookieJar) {
  jar.cookie = "logdog-session=new";
  jar.cookie = "logdog-fresh=1";
  return Response.json({ message: "Signed in." });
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

/** Requests that stay pending until the test answers them. */
function deferred() {
  const answers: Array<(response: Response) => void> = [];
  const paths = serve(() => new Promise<Response>((resolve) => answers.push(resolve)));
  return { answers, paths };
}

test("tabs serialize refresh and reuse the new session", async () => {
  const jar = browser(lockManager());
  const paths = serve(() => successfulRefresh(jar));
  await Promise.all([createTokenRefresher()(), createTokenRefresher()()]);
  expect(paths).toEqual(["/api/auth/refresh"]);
});

test("a transient coordinated refresh failure keeps the session", async () => {
  browser(lockManager());
  serve(() => new Response("unavailable", { status: 500 }));
  await expect(createTokenRefresher()()).rejects.toThrow();
  expect(getSessionVersion()).toBe("old");
});

test("a rejected coordinated refresh forgets the session", async () => {
  browser(lockManager());
  serve(() => new Response("revoked", { status: 401 }));
  await expect(createTokenRefresher()()).rejects.toThrow();
  expect(getSessionVersion()).toBeNull();
});

test("logout waits for a refresh in flight and forgets the session", async () => {
  const jar = browser(lockManager());
  const { answers, paths } = deferred();
  const rotating = createTokenRefresher()();
  await Promise.resolve();
  const signingOut = logout();
  await Promise.resolve();
  expect(paths).toEqual(["/api/auth/refresh"]);
  answers[0](successfulRefresh(jar));
  await rotating;
  await Bun.sleep(0);
  expect(paths).toEqual(["/api/auth/refresh", "/api/auth/logout"]);
  answers[1](Response.json({ message: "Logged out." }));
  await signingOut;
  expect(getSessionVersion()).toBeNull();
});

test("a sign-out that never reaches the server keeps the session", async () => {
  browser();
  serve(() => Promise.reject(new TypeError("offline")));
  await expect(logout()).rejects.toThrow("Could not reach the server");
  expect(getSessionVersion()).toBe("old");
});

test("concurrent refreshes within one tab share a request", async () => {
  const jar = browser();
  const { answers, paths } = deferred();
  const refresh = createTokenRefresher();
  const first = refresh();
  const second = refresh();
  expect(paths).toHaveLength(1);
  answers[0](successfulRefresh(jar));
  await Promise.all([first, second]);
});

test("an unauthorized request refreshes once and retries", async () => {
  const jar = browser();
  let renewed = false;
  const paths = serve((path) => {
    if (path === "/api/auth/refresh") {
      renewed = true;
      return successfulRefresh(jar);
    }
    return renewed ? new Response("ok") : new Response("expired", { status: 401 });
  });
  expect((await $fetch("/logs")).status).toBe(200);
  expect(paths).toEqual(["/api/logs", "/api/auth/refresh", "/api/logs"]);
});

test("an unauthorized request does not refresh a session another tab already renewed", async () => {
  const jar = browser();
  let requests = 0;
  const paths = serve(() => {
    requests += 1;
    if (requests > 1) return new Response("ok");
    jar.cookie = "logdog-session=new";
    return new Response("expired", { status: 401 });
  });
  expect((await $fetch("/logs")).status).toBe(200);
  expect(paths).toEqual(["/api/logs", "/api/logs"]);
});

test("a visitor's unauthorized request is not retried", async () => {
  const jar = browser();
  jar.cookie = "logdog-session=; max-age=0";
  const paths = serve(() => new Response("missing", { status: 401 }));
  expect((await $fetch("/logs")).status).toBe(401);
  expect(paths).toEqual(["/api/logs"]);
});

test("a stale failure without Web Locks never clears a newer session", async () => {
  const jar = browser();
  const { answers } = deferred();
  const winning = createTokenRefresher()();
  const stale = createTokenRefresher()();
  answers[0](successfulRefresh(jar));
  await winning;
  answers[1](new Response("revoked", { status: 401 }));
  await stale;
  expect(getSessionVersion()).toBe("new");
});

test("a failed uncoordinated refresh leaves the session for a pending winner", async () => {
  const jar = browser();
  const { answers } = deferred();
  const winning = createTokenRefresher()();
  const failed = createTokenRefresher()();
  answers[1](new Response("revoked", { status: 401 }));
  await expect(failed).rejects.toThrow();
  expect(getSessionVersion()).toBe("old");
  answers[0](successfulRefresh(jar));
  await winning;
  expect(getSessionVersion()).toBe("new");
});

// The chat runs through a server function, which cannot retry after the access token expired.
test("an expiring access token is renewed ahead of a chat request", async () => {
  const jar = browser();
  const paths = serve(() => successfulRefresh(jar));
  await ensureFreshSession();
  await ensureFreshSession();
  expect(paths).toEqual(["/api/auth/refresh"]);
});

test("tokens written by an earlier release still count as a session", async () => {
  const jar = browser();
  jar.cookie = "logdog-session=; max-age=0";
  jar.cookie = "logdog-refresh-token=readable";
  expect(getSessionVersion()).toBe("readable");
});

test("the app hears about a session the server no longer accepts, and stops listening", async () => {
  browser(lockManager());
  serve(() => new Response("expired", { status: 401 }));
  let ended = 0;
  const stop = onSessionEnd(() => {
    ended += 1;
  });
  await expect($fetch("/logs")).rejects.toThrow("Your session ended");
  expect(ended).toBe(1);
  expect((await $fetch("/logs")).status).toBe(401);
  expect(ended).toBe(2);
  stop();
  await $fetch("/logs");
  expect(ended).toBe(2);
});

test("a server error during the refresh does not end the session", async () => {
  browser(lockManager());
  serve((path) => new Response("", { status: path.endsWith("/auth/refresh") ? 503 : 401 }));
  let ended = false;
  const stop = onSessionEnd(() => {
    ended = true;
  });
  await expect($fetch("/logs")).rejects.toThrow("Something went wrong");
  expect(ended).toBe(false);
  stop();
});
