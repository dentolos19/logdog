import { cn } from "#/lib/utils";

type InsightListProps = {
  items: string[];
  title: string;
};

/** A titled list of findings from the AI. Renders nothing without items. */
export function InsightList({ items, title }: InsightListProps) {
  if (items.length === 0) {
    return null;
  }

  return (
    <div className={"flex min-w-0 flex-col gap-1.5"}>
      <h4 className={"text-xs font-medium text-muted-foreground"}>{title}</h4>
      <InsightItems items={items} />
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
