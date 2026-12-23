/**
 * Scripts run only from the app, Turnstile, and Cloudflare Web Analytics, and inline ones only with the page's nonce.
 *
 * Log contents reach the AI, whose Mermaid diagrams can name images, fonts, and stylesheets. Loading them only from this
 * site keeps an address in a diagram from carrying log data elsewhere.
 */
function contentSecurityPolicy(nonce?: string) {
  const scripts = ["'self'", "https://challenges.cloudflare.com", "https://static.cloudflareinsights.com"];
  if (nonce) scripts.push(`'nonce-${nonce}'`);
  return [
    "default-src 'self'",
    `script-src ${scripts.join(" ")}`,
    "connect-src 'self' https://cloudflareinsights.com",
    "frame-src https://challenges.cloudflare.com",
    "frame-ancestors 'none'",
    "base-uri 'self'",
    "form-action 'self'",
    "object-src 'none'",
    "img-src 'self' blob: data:",
    "font-src 'self' data:",
    "style-src 'self' 'unsafe-inline'",
  ].join("; ");
}

const SECURITY_HEADERS = {
  "Permissions-Policy": "camera=(), geolocation=(), microphone=(), payment=(), usb=()",
  "Referrer-Policy": "strict-origin-when-cross-origin",
  "Strict-Transport-Security": "max-age=31536000",
  "X-Content-Type-Options": "nosniff",
};

// Route-specific policies, such as sandboxed images, take precedence over the defaults.
export function secureResponse(response: Response, nonce?: string) {
  if (response.status === 101) return response;
  const headers = new Headers(response.headers);
  const defaults = { "Content-Security-Policy": contentSecurityPolicy(nonce), ...SECURITY_HEADERS };
  for (const [name, value] of Object.entries(defaults)) if (!headers.has(name)) headers.set(name, value);
  return new Response(response.body, { headers, status: response.status, statusText: response.statusText });
}

export function logError(event: string, error: unknown) {
  console.error(JSON.stringify({ event, reason: String(error) }));
}
