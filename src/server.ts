import handler, { createServerEntry } from "@tanstack/react-start/server-entry";

export { ContainerProxy } from "@cloudflare/containers";
export { DataBridge, Server } from "#/lib/container";

export default createServerEntry({
  fetch(request) {
    return handler.fetch(request);
  },
});
