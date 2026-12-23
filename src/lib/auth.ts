const ACCESS_TOKEN_COOKIE_NAME = "logdog-access-token";
const REFRESH_TOKEN_COOKIE_NAME = "logdog-refresh-token";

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

type TokenResponse = {
  access_token: string;
  refresh_token: string;
  token_type: string;
};

type MessageResponse = {
  message: string;
};

export type AuthTokens = {
  accessToken: string;
  refreshToken: string;
};

function getCookieValue(name: string) {
  if (typeof document === "undefined") {
    return null;
  }

  const cookies = document.cookie.split(";");
  for (const cookie of cookies) {
    const [rawKey, ...rawValue] = cookie.trim().split("=");
    if (rawKey === name) {
      return decodeURIComponent(rawValue.join("="));
    }
  }

  return null;
}

function setCookieValue(name: string, value: string, maxAgeSeconds: number) {
  if (typeof document === "undefined") {
    return;
  }

  const secureSegment = window.location.protocol === "https:" ? "; Secure" : "";
  document.cookie = `${name}=${encodeURIComponent(value)}; path=/; max-age=${maxAgeSeconds}; SameSite=Strict${secureSegment}`;
}

function clearCookieValue(name: string) {
  if (typeof document === "undefined") {
    return;
  }

  document.cookie = `${name}=; path=/; max-age=0; SameSite=Strict`;
}

export function getAccessToken() {
  return getCookieValue(ACCESS_TOKEN_COOKIE_NAME);
}

export function getRefreshToken() {
  return getCookieValue(REFRESH_TOKEN_COOKIE_NAME);
}

export function setAuthTokens(tokens: AuthTokens) {
  setCookieValue(ACCESS_TOKEN_COOKIE_NAME, tokens.accessToken, 60 * 30);
  setCookieValue(REFRESH_TOKEN_COOKIE_NAME, tokens.refreshToken, 60 * 60 * 24 * 7);
}

export function clearAuthTokens() {
  clearCookieValue(ACCESS_TOKEN_COOKIE_NAME);
  clearCookieValue(REFRESH_TOKEN_COOKIE_NAME);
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

  const tokens = await parseJsonResponse<TokenResponse>(response);
  setAuthTokens({
    accessToken: tokens.access_token,
    refreshToken: tokens.refresh_token,
  });

  return tokens;
}

export function createTokenRefresher() {
  let refreshPromise: Promise<TokenResponse> | null = null;
  return function refreshTokens(refreshToken?: string) {
    if (refreshPromise) {
      return refreshPromise;
    }

    const tokenToUse = refreshToken ?? getRefreshToken();
    if (!tokenToUse) {
      return Promise.reject(new Error("Refresh token is missing."));
    }
    const cookieBound = getRefreshToken() === tokenToUse;

    const currentTokens = (): TokenResponse => {
      const accessToken = getAccessToken();
      const currentRefreshToken = getRefreshToken();
      if (!accessToken || !currentRefreshToken) {
        throw new Error("Session changed during token refresh.");
      }
      return { access_token: accessToken, refresh_token: currentRefreshToken, token_type: "bearer" };
    };

    const performRefresh = async (coordinated: boolean): Promise<TokenResponse> => {
      if (cookieBound && getRefreshToken() !== tokenToUse) {
        return currentTokens();
      }
      const response = await $fetch("/auth/refresh", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ refresh_token: tokenToUse }),
      });

      if (!response.ok) {
        const latest = getRefreshToken();
        if (cookieBound && latest && latest !== tokenToUse) {
          return currentTokens();
        }
        if (
          coordinated &&
          cookieBound &&
          latest === tokenToUse &&
          (response.status === 401 || response.status === 403)
        ) {
          clearAuthTokens();
        }
        return parseJsonResponse<TokenResponse>(response);
      }

      const tokens = await parseJsonResponse<TokenResponse>(response);
      if (cookieBound && getRefreshToken() !== tokenToUse) {
        return currentTokens();
      }
      setAuthTokens({ accessToken: tokens.access_token, refreshToken: tokens.refresh_token });
      return tokens;
    };

    refreshPromise = withAuthLock(performRefresh).finally(() => {
      refreshPromise = null;
    });
    return refreshPromise;
  };
}

export const refreshTokens = createTokenRefresher();

export function logout() {
  return withAuthLock(async () => {
    const refreshToken = getRefreshToken();
    const response = await $fetch("/auth/logout", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ refresh_token: refreshToken }),
    });

    const payload = await parseJsonResponse<MessageResponse>(response);
    if (getRefreshToken() === refreshToken) {
      clearAuthTokens();
    }
    return payload;
  });
}

export async function getMe() {
  const response = await $fetch("/auth/me");
  return parseJsonResponse<User>(response);
}

function shouldRetryWithRefresh(path: string, response: Response) {
  return response.status === 401 && !path.startsWith("/auth/") && getRefreshToken() !== null;
}

function withAuthHeaders(init?: RequestInit) {
  const headers = new Headers(init?.headers);
  const accessToken = getAccessToken();

  if (accessToken && !headers.has("Authorization")) {
    headers.set("Authorization", `Bearer ${accessToken}`);
  }

  return headers;
}

async function send(path: string, init: RequestInit) {
  try {
    return await fetch(`/api${path}`, init);
  } catch {
    throw new ApiError("Could not reach the server. Check your connection and try again.", 0);
  }
}

/** Calls the API as the signed-in user, refreshing an expired access token once. */
export const $fetch = async (path: string, init?: RequestInit) => {
  const previousAccessToken = getAccessToken();
  const headers = withAuthHeaders(init);

  const response = await send(path, {
    ...init,
    headers,
  });

  if (!shouldRetryWithRefresh(path, response)) {
    return response;
  }

  const latestAccessToken = getAccessToken();
  if (
    new Headers(init?.headers).has("Authorization") ||
    !latestAccessToken ||
    latestAccessToken === previousAccessToken
  ) {
    await refreshTokens();
  }

  return send(path, {
    ...init,
    headers: withAuthHeaders(init),
  });
};
