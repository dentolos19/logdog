import { createFileRoute } from "@tanstack/react-router";

import { forward } from "#/lib/container.server";

export const Route = createFileRoute("/api/$")({
  server: {
    handlers: {
      ANY: forward,
    },
  },
});
