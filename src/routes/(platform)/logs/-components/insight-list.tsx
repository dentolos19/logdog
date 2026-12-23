import { cn } from "#/lib/utils";

type InsightListProps = {
  items: string[];
  title: string;
  className?: string;
  ordered?: boolean;
};

/** A titled list of findings from the AI. Renders nothing without items. */
export function InsightList({ items, title, className, ordered = false }: InsightListProps) {
  if (items.length === 0) {
    return null;
  }

  return (
    <div className={cn("flex min-w-0 flex-col gap-1.5", className)}>
      <h4 className={"text-xs font-medium text-muted-foreground"}>{title}</h4>
      <InsightItems items={items} ordered={ordered} />
    </div>
  );
}

export function InsightItems({ items, ordered = false }: { items: string[]; ordered?: boolean }) {
  const List = ordered ? "ol" : "ul";

  return (
    <List
      className={cn(
        "flex flex-col gap-1.5 pl-5 text-sm leading-relaxed wrap-break-word marker:text-muted-foreground",
        ordered ? "list-decimal" : "list-disc",
      )}
    >
      {items.map((item, index) => (
        <li key={index}>{item}</li>
      ))}
    </List>
  );
}
