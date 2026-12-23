import { cn } from "#/lib/utils";

type BarListItem = {
  label: string;
  value: number;
  className?: string;
};

/** Counts as labeled horizontal bars, each measured against the largest one. */
export function BarList({ items }: { items: BarListItem[] }) {
  const largest = Math.max(...items.map((item) => item.value), 1);

  return (
    <ul className={"flex flex-col gap-3"}>
      {items.map((item) => (
        <li className={"grid grid-cols-[6rem_minmax(0,1fr)_3rem] items-center gap-3 text-sm"} key={item.label}>
          <span className={"truncate"}>{item.label}</span>
          <span aria-hidden className={"h-2 rounded-full bg-muted"}>
            {item.value > 0 && (
              <span
                className={cn("block h-full min-w-2 rounded-full bg-chart-1", item.className)}
                style={{ width: `${(item.value / largest) * 100}%` }}
              />
            )}
          </span>
          <span className={cn("text-right tabular-nums", item.value === 0 && "text-muted-foreground")}>
            {item.value.toLocaleString("en-US")}
          </span>
        </li>
      ))}
    </ul>
  );
}
