import { Skeleton } from "#/components/ui/skeleton";

type Stat = {
  label: string;
  value: string | number;
};

/** The headline numbers as one ruled row, two by two on phones, where an odd last one takes the full width. */
export function StatStrip({ stats, loading }: { stats: Stat[]; loading: boolean }) {
  return (
    <dl
      className={
        "grid grid-cols-2 gap-px overflow-hidden rounded-xl bg-border ring-1 ring-foreground/10 lg:auto-cols-fr lg:grid-flow-col lg:grid-cols-none max-lg:[&>:last-child:nth-child(odd)]:col-span-2"
      }
    >
      {stats.map((stat) => (
        <div className={"flex flex-col gap-1 bg-card px-4 py-3"} key={stat.label}>
          <dt className={"text-sm text-muted-foreground"}>{stat.label}</dt>
          <dd className={"text-2xl font-semibold tabular-nums"}>
            {loading ? (
              <Skeleton className={"h-8 w-20"} />
            ) : typeof stat.value === "number" ? (
              stat.value.toLocaleString("en-US")
            ) : (
              stat.value
            )}
          </dd>
        </div>
      ))}
    </dl>
  );
}
