# 0007. Load Images, Fonts, and Styles Only From the Site

- Status: Accepted
- Date: 2026-12-23

## Context

Log contents reach the AI, so a crafted log line can influence what the chat shows. Markdown images were already blocked, because their address could carry log data to another site. A Mermaid diagram in an answer could still do the same: its labels and styles can name an external image, font, or stylesheet, and a test in the browser confirmed that the request was sent without a click.

## Decision

The `Content-Security-Policy` in [`http.server.ts`](../../src/lib/http.server.ts) and [`_headers`](../../public/_headers) loads images, fonts, and styles only from the site itself, plus the inline styles and `data:` and `blob:` addresses that the components need. It also limits forms to the site. The two copies must stay the same.

### Alternatives Considered

- **Filter the diagram source.** Mermaid has several ways to name an address and adds more, so a filter would miss some.
- **Drop diagrams from the chat.** The browser can already enforce the limit, so the feature can stay.
- **Limit scripts too.** It needs a nonce on every page, and Cloudflare Web Analytics adds its script at the edge. It is left for later.

## Consequences

- An external image, font, or stylesheet does not load until its origin is added to both copies.
- Scripts and connections are still unrestricted, so this does not replace escaping.
