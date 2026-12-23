# Design System

Logdog uses a dark, high-contrast look: near-black surfaces, light gray text, and a signature yellow for primary actions, focus, and highlights.

## Framework

- The UI uses React 19 with TanStack Router file routes in [`src/routes`](src/routes).
- Components come from shadcn/ui in the `radix-vega` style on Radix UI primitives, configured in [`components.json`](components.json). Generated primitives live in [`src/components/ui`](src/components/ui).
- Icons come from Lucide.
- Data tables use TanStack Table through [`src/components/ui/data-table.tsx`](src/components/ui/data-table.tsx).
- Charts use Recharts through the shadcn/ui chart wrapper.
- Chat messages render Markdown and Mermaid diagrams with Streamdown, and toasts use Sonner.

## Styling

- Styling uses Tailwind CSS 4 with tokens defined in [`src/styles.css`](src/styles.css). Do not add a Tailwind config file.
- Use the semantic color utilities (`bg-background`, `text-primary`, `border-border`) instead of raw colors. The public landing page is the exception and uses the brand yellow directly.
- The app is always dark: the root document sets the `dark` class for the primitives' `dark:` styles, and `:root` holds the only set of tokens.

## Tokens

- **Colors**: Background `#141414`, foreground `#f4f4f4`, card and popover `#1d1d1d`, muted `#2b2b2b`, secondary, border, and input `#404040`, and primary, accent, and ring `#f9f618` with `#141414` text. Destructive is `oklch(0.6368 0.2078 25.3313)`. Charts run from yellow through white to grays.
- **Radius**: `--radius` is `0.375rem`. The `sm` to `4xl` radius scale is derived from it by fixed offsets.
- **Fonts**: Inter Variable is the bundled sans font. `--font-mono` names JetBrains Mono and `--font-serif` names Source Serif 4, but neither is bundled.
- **Shadows and Tracking**: Shadow tokens from `2xs` to `2xl` use a black shadow color with a `4px` vertical offset, and tracking tokens derive from `--tracking-normal`.

## Layout

- Authenticated pages sit under the `(platform)` route group, which uses `SidebarProvider` with the app sidebar and a full-height `SidebarInset`.
- A shared page header shows breadcrumbs and page actions through a page header context.
- The log group page organizes content into Data, Processes, Chat, and Report tabs.
- Logos and icons have light and dark variants in [`public`](public).
- Every page ends with a slim notice that the app is a concept, not for use in real situations. [`src/components/concept-notice.tsx`](src/components/concept-notice.tsx) stays fixed at the bottom of the screen, so anything pinned there or sized to the screen subtracts `--concept-notice-height`.

## Component Rules

- Prefer existing primitives in `src/components/ui` before adding new ones, and add new primitives with the shadcn CLI.
- Use `rounded-md` for most controls and `rounded-full` for badges, dots, and avatars.
- Render chat tool results with the widget components in `src/routes/(platform)/logs/-components`.
