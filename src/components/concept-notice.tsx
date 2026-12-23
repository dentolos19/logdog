/** Marks the app as a concept on every page. `styles.css` keeps full-height layouts clear of it. */
export default function ConceptNotice() {
  return (
    <aside
      aria-label="Notice"
      className="fixed inset-x-0 bottom-0 z-40 flex h-(--concept-notice-height) items-center justify-center bg-foreground px-2 text-center text-xs font-medium text-background"
    >
      Concept app. Not for use in real situations.
    </aside>
  );
}
