import { createRouter as createTanStackRouter } from "@tanstack/react-router";
import { createIsomorphicFn, getGlobalStartContext } from "@tanstack/react-start";

import ErrorOccurred from "#/components/error";
import Loading from "#/components/loading";
import NotFound from "#/components/not-found";

import { routeTree } from "./routeTree.gen";

// The `Content-Security-Policy` runs only inline scripts that carry the page's nonce, which the server puts into a meta
// tag for the browser.
const getNonce = createIsomorphicFn()
  .server(() => getGlobalStartContext()?.nonce)
  .client(() => document.querySelector<HTMLMetaElement>('meta[property="csp-nonce"]')?.content);

export function getRouter() {
  const router = createTanStackRouter({
    routeTree,
    ssr: { nonce: getNonce() },
    scrollRestoration: true,
    defaultPreload: "intent",
    defaultPreloadStaleTime: 0,
    // Only moving to another page animates, not a changed filter or a link within the page.
    defaultViewTransition: {
      types: ({ fromLocation, pathChanged }) => (fromLocation && pathChanged ? [] : false),
    },
    defaultPendingComponent: Loading,
    defaultPendingMs: 150,
    defaultPendingMinMs: 300,
    defaultErrorComponent: ErrorOccurred,
    defaultNotFoundComponent: NotFound,
  });

  return router;
}

declare module "@tanstack/react-router" {
  interface Register {
    router: ReturnType<typeof getRouter>;
    server: { requestContext: { nonce: string } };
  }
}
