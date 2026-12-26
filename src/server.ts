import handler, { createServerEntry } from "@tanstack/react-start/server-entry";

import { secureResponse } from "#/lib/http.server";

export { ContainerProxy } from "@cloudflare/containers";
export { Analyzer, DataBridge, Server } from "#/lib/container.server";
export { Megabase } from "#/lib/megabase.server";

export default createServerEntry({
  async fetch(request) {
    // Lets this page's own inline scripts run. See `router.tsx`.
    const nonce = crypto.randomUUID().replaceAll("-", "");
    return secureResponse(await handler.fetch(request, { context: { nonce } }), nonce);
  },
});
