# Design System

Logdog uses a dark, high-contrast look: near-black surfaces, light gray text, and a signature yellow for primary actions, focus, and highlights.

## Framework

- Components come from shadcn/ui in the `radix-vega` style, with icons from Lucide. Prefer the primitives in [`src/components/ui`](src/components/ui) before adding new ones, and add new ones with the shadcn CLI.
- Data tables use TanStack Table through [`data-table.tsx`](src/components/ui/data-table.tsx), and chat charts use Recharts through the shadcn/ui chart wrapper.
- Chat messages render Markdown and Mermaid diagrams with Streamdown, and toasts use Sonner.

## Tokens

- [`src/styles.css`](src/styles.css) defines the Tailwind CSS 4 tokens. Do not add a Tailwind config file.
- Use the semantic color utilities, such as `bg-background`, `text-primary`, and `border-border`, instead of raw colors, on the public landing page too.
- The app is always dark: the root document sets the `dark` class for the primitives' `dark:` styles, and `:root` holds the only set of tokens.
- Destructive, success, and warning are readable as text on the background and cards. Charts run from yellow through white to grays.
- Inter Variable is bundled, and `--font-sans` must use that exact family name. JetBrains Mono is not, so `--font-mono` falls back to the system monospace font.
- Use `rounded-md` for most controls and `rounded-full` for badges, dots, and avatars.

## Layout

- Signed-in pages sit under the `(platform)` route group, with the app sidebar and a shared header for breadcrumbs and page actions.
- The log group page has Data, Processes, Chat, and Report tabs, and two header menus: Download for every export of the group, and More Actions for renaming and deleting. New group actions go into these, which leaves the title room on phones.
- Toasts appear at the top, clear of the chat input.
- On small screens, lists of files and tables stack instead of scrolling sideways. Only log rows scroll sideways, inside their frame.
- Every page ends with a slim notice that the app is a concept, not for use in real situations. [`concept-notice.tsx`](src/components/concept-notice.tsx) stays fixed at the bottom of the screen, so anything pinned there or sized to the screen subtracts `--concept-notice-height`.

## Landing Page

- The page is flat black with large type set to the left. Yellow marks one thing in each section, and fills the closing call to action.
- The panel at the top starts as one line of a real file from [`samples`](samples), and nothing else. Visitors press a button to parse it, which moves its fields into a table one at a time. Pointing at a column then marks the text it came from. Keep the first view this quiet. Its data is in [`key-value-trace.json`](<src/routes/(public)/-components/key-value-trace.json>), and a parser test fails when the parser would return something else.
- The other excerpts are also from `samples`. Claims on the page must match what the code does, including its limits.

## Motion

- Pages fade into each other through view transitions, while the sidebar and header stay still. Give the element that changes `[view-transition-name:content]`.
- Movements take at most 300 milliseconds and only show what changed, such as a new tab or a parsed field.

## Components

- Show headline numbers with [`stat-strip.tsx`](<src/routes/(platform)/-components/stat-strip.tsx>) and compare counts with [`bar-list.tsx`](<src/routes/(platform)/dashboard/-components/bar-list.tsx>).
- Show files that are being parsed or failed with `ParseNotice`, AI severity with `SeverityBadge`, and AI findings with `InsightList`. Status colors always come with a text label.
- Controls are at least 44px tall below the `md` breakpoint and on touch screens. The primitives set this, so pages do not.
- In data tables, set `meta.align` to `"right"` for columns of numbers. Log values, file names, and identifiers use `font-mono`, and counts use `tabular-nums`.
- Log rows form one keyboard grid through the `gridLabel` prop of `DataTable`: a single Tab stop, with the arrow, Home, End, Page Up, and Page Down keys moving between cells and Enter opening one. Every header and cell of such a table holds one button.
- Under `prefers-reduced-motion`, [`src/styles.css`](src/styles.css) turns off animations and transitions, except for a slower spinner.
