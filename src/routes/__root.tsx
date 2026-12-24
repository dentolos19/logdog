import { createRootRoute, HeadContent, Scripts } from "@tanstack/react-router";

import AppProvider from "#/components/app-provider";
import ConceptNotice from "#/components/concept-notice";
import { ScrollArea } from "#/components/ui/scroll-area";
import { siteLinks, siteMeta } from "#/lib/seo";

import appCss from "../styles.css?url";

export const Route = createRootRoute({
  head: () => ({
    meta: [
      {
        charSet: "utf-8",
      },
      {
        name: "viewport",
        content: "width=device-width, initial-scale=1",
      },
      ...siteMeta,
      {
        name: "theme-color",
        content: "#141414",
      },
    ],
    links: [
      ...siteLinks,
      {
        rel: "stylesheet",
        href: appCss,
      },
    ],
  }),
  shellComponent: ({ children }) => (
    <html className={"dark"} lang={"en"}>
      <head>
        <HeadContent />
      </head>
      <body className={"antialiased"}>
        <AppProvider>
          <ScrollArea className={"h-dvh w-dvw"}>{children}</ScrollArea>
        </AppProvider>
        <ConceptNotice />
        <Scripts />
      </body>
    </html>
  ),
});
