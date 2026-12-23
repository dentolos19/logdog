// The browser's session. Both tokens stay in HttpOnly cookies, which scripts cannot read, so a script injected into a
// page cannot take them elsewhere. Scripts only see the two markers, which hold no secret. See decision 0008.

export const ACCESS_COOKIE = "logdog-access-token";
export const REFRESH_COOKIE = "logdog-refresh-token";
/** Says that someone is signed in. Its value changes with every new pair of tokens. */
export const SESSION_COOKIE = "logdog-session";
/** Lasts a little shorter than the access token, so the app can renew it before a request that cannot retry. */
export const FRESH_COOKIE = "logdog-fresh";

export const ACCESS_MAX_AGE = 60 * 30;
export const REFRESH_MAX_AGE = 60 * 60 * 24 * 7;
export const FRESH_MAX_AGE = ACCESS_MAX_AGE - 60;

/** The value of a cookie in a `Cookie` header or in `document.cookie`. */
export function readCookie(cookies: string, name: string): string | null {
  for (const cookie of cookies.split(";")) {
    const separator = cookie.indexOf("=");
    if (separator === -1 || cookie.slice(0, separator).trim() !== name) continue;
    // Tokens hold only characters that need no escaping, so a value that cannot be decoded is not one.
    try {
      return decodeURIComponent(cookie.slice(separator + 1).trim()) || null;
    } catch {
      return null;
    }
  }
  return null;
}
