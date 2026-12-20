import { type ClassValue, clsx } from "clsx";
import { twMerge } from "tailwind-merge";

import { getAccessToken, getRefreshToken, refreshTokens } from "#/lib/auth";

export function cn(...inputs: ClassValue[]) {
  return twMerge(clsx(inputs));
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

export const $fetch = async (path: string, init?: RequestInit) => {
  const previousAccessToken = getAccessToken();
  const headers = withAuthHeaders(init);

  const response = await fetch(`/api${path}`, {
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

  return fetch(`/api${path}`, {
    ...init,
    headers: withAuthHeaders(init),
  });
};
