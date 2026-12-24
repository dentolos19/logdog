import { FRESH_COOKIE, readCookie, REFRESH_COOKIE, SESSION_COOKIE } from "#/lib/session";

type RegisterPayload = {
  email: string;
  password: string;
  turnstile_token: string;
};

type LoginPayload = {
  email: string;
  password: string;
};

type User = {
  id: string;
  email: string;
  created_at: string;
};

type MessageResponse = {
  message: string;
};

const cookies = () => (typeof document === "undefined" ? "" : document.cookie);

/** Whether this browser still holds tokens that scripts can read, as earlier releases wrote them. */
export function hasReadableTokens() {
  return readCookie(cookies(), REFRESH_COOKIE) !== null;
}

/** Changes whenever the session gets new tokens, and is `null` when nobody is signed in. */
export function getSessionVersion() {
  return readCookie(cookies(), SESSION_COOKIE) ?? readCookie(cookies(), REFRESH_COOKIE);
}

/** Forgets the session in this browser. The tokens themselves are cleared by signing out. */
export function clearSession() {
  if (typeof document === "undefined") return;
  for (const name of [SESSION_COOKIE, FRESH_COOKIE, REFRESH_COOKIE]) {
    document.cookie = `${name}=; path=/; max-age=0; SameSite=Strict`;
  }
}

const sessionEndListeners = new Set<() => void>();

/** Calls `listener` when the server stops accepting this browser's session. Returns the way to stop listening. */
export function onSessionEnd(listener: () => void) {
  sessionEndListeners.add(listener);
  return () => {
    sessionEndListeners.delete(listener);
  };
}

/** Tells the app when nobody is signed in anymore, and reports whether that is so. */
function checkSessionEnd() {
  if (getSessionVersion() !== null) return false;
  for (const listener of sessionEndListeners) listener();
  return true;
}

/** A failed API call. The server writes `detail` for the user; anything else is replaced with a general message. */
export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

export async function assertOk(response: Response) {
  if (response.ok) return;
  const payload: unknown = await response.json().catch(() => null);
  const detail = payload !== null && typeof payload === "object" && "detail" in payload ? payload.detail : null;
  throw new ApiError(typeof detail === "string" ? detail : "Something went wrong. Please try again.", response.status);
}

export async function parseJsonResponse<T>(response: Response) {
  await assertOk(response);
  return (await response.json()) as T;
}

async function withAuthLock<T>(action: (coordinated: boolean) => Promise<T>): Promise<T> {
  const locks = typeof navigator === "undefined" ? undefined : navigator.locks;
  if (!locks) {
    return action(false);
  }
  let acquired = false;
  try {
    return await locks.request("logdog-refresh-token", () => {
      acquired = true;
      return action(true);
    });
  } catch (error) {
    if (!acquired) {
      return action(false);
    }
    throw error;
  }
}

export async function register(payload: RegisterPayload) {
  const response = await $fetch("/auth/register", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
    },
    body: JSON.stringify(payload),
  });

  return parseJsonResponse<User>(response);
}

export async function login(payload: LoginPayload) {
  const response = await $fetch("/auth/login", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
    },
    body: JSON.stringify(payload),
  });

  await assertOk(response);
}

export function createTokenRefresher() {
  let refreshPromise: Promise<void> | null = null;
  /** Replaces the tokens, unless the session already changed since the caller saw `version`. */
  return function refreshTokens(version = getSessionVersion()) {
    if (refreshPromise) {
      return refreshPromise;
    }
    if (version === null) {
      return Promise.reject(new Error("Nobody is signed in."));
    }

    // Another tab may have refreshed or signed out in the meantime.
    const replaced = () => {
      const latest = getSessionVersion();
      if (latest === null) throw new Error("Session changed during token refresh.");
      return latest !== version;
    };

    const performRefresh = async (coordinated: boolean) => {
      if (replaced()) return;
      const response = await $fetch("/auth/refresh", { method: "POST" });
      if (response.ok) return;

      const latest = getSessionVersion();
      if (latest !== null && latest !== version) return;
      if (coordinated && latest === version && (response.status === 401 || response.status === 403)) {
        clearSession();
      }
      await assertOk(response);
    };

    refreshPromise = withAuthLock(performRefresh).finally(() => {
      refreshPromise = null;
    });
    return refreshPromise;
  };
}

export const refreshTokens = createTokenRefresher();

/** Renews an access token that is about to expire, for requests that cannot retry, such as the chat's. */
export async function ensureFreshSession() {
  if (getSessionVersion() === null || readCookie(cookies(), FRESH_COOKIE) !== null) return;
  // The request itself reports a session that could not be renewed.
  await refreshTokens().catch(() => {
    checkSessionEnd();
  });
}

export function logout() {
  return withAuthLock(async () => {
    const response = await $fetch("/auth/logout", { method: "POST" });
    // The answer clears the cookies, whether or not the server could revoke the token.
    clearSession();
    return parseJsonResponse<MessageResponse>(response);
  });
}

export async function getMe() {
  const response = await $fetch("/auth/me");
  return parseJsonResponse<User>(response);
}

const SESSION_ENDED = "Your session ended. Sign in to continue.";

async function send(path: string, init?: RequestInit) {
  try {
    return await fetch(`/api${path}`, init);
  } catch {
    throw new ApiError("Could not reach the server. Check your connection and try again.", 0);
  }
}

/** Calls the API as the signed-in user, refreshing an expired access token once. The cookies travel by themselves. */
export const $fetch = async (path: string, init?: RequestInit) => {
  const version = getSessionVersion();
  const response = await send(path, init);

  if (response.status !== 401 || path.startsWith("/auth/")) return response;
  if (checkSessionEnd()) return response;

  try {
    await refreshTokens(version ?? undefined);
  } catch (error) {
    if (checkSessionEnd()) throw new ApiError(SESSION_ENDED, 401);
    throw error;
  }
  return send(path, init);
};
