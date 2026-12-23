import handler, { createServerEntry } from "@tanstack/react-start/server-entry";

import { secureResponse } from "#/lib/http.server";

export { ContainerProxy } from "@cloudflare/containers";
export { DataBridge, Server } from "#/lib/container";

export default createServerEntry({
  async fetch(request) {
    return secureResponse(await handler.fetch(request));
  },
});
