/** What search results, link previews, and browser tabs say about the app. */
const site = {
  url: "https://logdog.dennise.me",
  name: "Logdog",
  title: "Logdog: Turn Raw Logs into Tables You Can Query",
  description: "Logdog turns raw log files of any format into structured, queryable tables you can explore with AI.",
  preview: "Parse any log. Then ask it questions.",
};

/**
 * The tags every page shares. Search engines skip a page unless its own head is the `homeHead`.
 */
export const siteMeta = [
  { title: site.name },
  { name: "description", content: site.description },
  { name: "robots", content: "noindex" },
  { property: "og:type", content: "website" },
  { property: "og:site_name", content: site.name },
  { property: "og:title", content: site.title },
  { property: "og:description", content: site.description },
  { property: "og:image", content: `${site.url}/preview.png` },
  { property: "og:image:width", content: "1200" },
  { property: "og:image:height", content: "630" },
  { property: "og:image:alt", content: `${site.name}: ${site.preview}` },
  { name: "twitter:card", content: "summary_large_image" },
];

export const siteLinks = [
  // Holds sizes up to 48 px, but saying 32 keeps Chrome from picking it over the SVG.
  { rel: "icon", href: "/favicon.ico", sizes: "32x32" },
  { rel: "icon", type: "image/png", sizes: "192x192", href: "/icon-192.png" },
  { rel: "icon", type: "image/svg+xml", href: "/icon.svg" },
  { rel: "apple-touch-icon", href: "/apple-touch-icon.png" },
  { rel: "manifest", href: "/site.webmanifest" },
];

/** The head of a page that only needs a title of its own. */
export function pageHead(title: string) {
  return { meta: [{ title: `${title} | ${site.name}` }] };
}

/** The head of the home page, which search engines list with the name of the site. */
export function homeHead() {
  const url = `${site.url}/`;
  return {
    meta: [
      { title: site.title },
      { name: "robots", content: "index, follow, max-image-preview:large" },
      { property: "og:url", content: url },
    ],
    links: [{ rel: "canonical", href: url }],
    scripts: [
      {
        type: "application/ld+json",
        children: JSON.stringify({
          "@context": "https://schema.org",
          "@type": "WebSite",
          name: site.name,
          description: site.description,
          url,
        }),
      },
    ],
  };
}
