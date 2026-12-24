# Design System

Logdog uses a dark, high-contrast look: near-black surfaces, light gray text, and a signature yellow for primary actions, focus, and highlights.

## Framework

- The UI uses React 19 with TanStack Router file routes in [`src/routes`](src/routes).
- Components come from shadcn/ui in the `radix-vega` style on Radix UI primitives, configured in [`components.json`](components.json). Generated primitives live in [`src/components/ui`](src/components/ui).
- Icons come from Lucide.
- Data tables use TanStack Table through [`src/components/ui/data-table.tsx`](src/components/ui/data-table.tsx).
- Chat charts use Recharts through the shadcn/ui chart wrapper. The dashboard and report show headline numbers with [`stat-strip.tsx`](<src/routes/(platform)/-components/stat-strip.tsx>), and the dashboard compares counts with labeled bars from [`bar-list.tsx`](<src/routes/(platform)/dashboard/-components/bar-list.tsx>).
- Chat messages render Markdown and Mermaid diagrams with Streamdown, and toasts use Sonner.

## Styling

- Styling uses Tailwind CSS 4 with tokens defined in [`src/styles.css`](src/styles.css). Do not add a Tailwind config file.
- Use the semantic color utilities (`bg-background`, `text-primary`, `border-border`) instead of raw colors, on the public landing page too.
- The app is always dark: the root document sets the `dark` class for the primitives' `dark:` styles, and `:root` holds the only set of tokens.

## Tokens

- **Colors**: Background `#141414`, foreground `#f4f4f4`, card and popover `#1d1d1d`, muted `#2b2b2b`, secondary, border, and input `#404040`, and primary, accent, and ring `#f9f618` with `#141414` text. Muted text is `#b0b0b0`. Destructive is `oklch(0.704 0.191 22.216)`, success `#22c55e`, and warning `#f59e0b`; all three are readable as text on the background and cards. Charts run from yellow through white to grays.
- **Radius**: `--radius` is `0.375rem`. The `sm` to `4xl` radius scale is derived from it by fixed offsets.
- **Fonts**: Inter Variable is the bundled sans font, and `--font-sans` must use that exact family name. `--font-mono` names JetBrains Mono and falls back to the system monospace font, and `--font-serif` names Source Serif 4. Neither is bundled.
- **Shadows and Tracking**: Shadow tokens from `2xs` to `2xl` use a black shadow color with a `4px` vertical offset, and tracking tokens derive from `--tracking-normal`.

## Layout

- Authenticated pages sit under the `(platform)` route group, which uses `SidebarProvider` with the app sidebar and a full-height `SidebarInset`.
- A shared page header shows breadcrumbs and page actions through a page header context.
- The log group page organizes content into Data, Processes, Chat, and Report tabs.
- Logos and icons have light and dark variants in [`public`](public).
- Every page ends with a slim notice that the app is a concept, not for use in real situations. [`src/components/concept-notice.tsx`](src/components/concept-notice.tsx) stays fixed at the bottom of the screen, so anything pinned there or sized to the screen subtracts `--concept-notice-height`.

## Landing Page

- The page is flat black with large type set to the left. Yellow marks one thing in each section, and fills the closing call to action.
- The panel at the top shows a real file from [`samples`](samples) before and after parsing. Its data is in [`key-value-trace.json`](<src/routes/(public)/-components/key-value-trace.json>), and a parser test fails when the parser would return something else.
- The other excerpts are also from `samples`. Claims on the page must match what the code does, including its limits.

## Component Rules

- Prefer existing primitives in `src/components/ui` before adding new ones, and add new primitives with the shadcn CLI.
- Use `rounded-md` for most controls and `rounded-full` for badges, dots, and avatars.
- Render chat tool results with the widget components in `src/routes/(platform)/logs/-components`.
- Controls are at least 44px tall below the `md` breakpoint and on touch screens. The primitives in `src/components/ui` set this, so pages do not.
- In data tables, set `meta.align` to `"right"` for columns of numbers. Log values, file names, and identifiers use `font-mono`, and counts use `tabular-nums`.
- Log rows form one keyboard grid through the `gridLabel` prop of `DataTable`: a single Tab stop, with the arrow, Home, End, Page Up, and Page Down keys moving between cells and Enter opening one. Every header and cell of such a table holds one button.
- The log group page has two header menus: Download for every export of the group, and More Actions for renaming and deleting. New group actions go into these, which leaves the title room on phones.
- The Data tab reports files that are being parsed or failed with `ParseNotice`.
- Toasts appear at the top, clear of the chat input.
- On small screens, lists of files and tables stack instead of scrolling sideways. Only log rows scroll sideways, inside their frame.
- Show AI severity with `SeverityBadge` and AI findings with `InsightList`. Status colors always come with a text label.
- Under `prefers-reduced-motion`, [`src/styles.css`](src/styles.css) turns off animations and transitions, except for a slower spinner.
