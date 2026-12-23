type StatItem = {
  label: string;
  value: string | number;
  description?: string;
};

type WidgetStatsProps = {
  stats: StatItem[];
};

export function WidgetStats({ stats }: WidgetStatsProps) {
  return (
    <dl className={"grid grid-cols-2 gap-x-6 gap-y-4 sm:grid-cols-3"}>
      {stats.map((stat) => (
        <div className={"flex min-w-0 flex-col gap-0.5"} key={stat.label}>
          <dt className={"text-xs text-muted-foreground"}>{stat.label}</dt>
          <dd className={"text-xl font-semibold wrap-anywhere tabular-nums"}>
            {typeof stat.value === "number" ? stat.value.toLocaleString("en-US") : stat.value}
          </dd>
          {stat.description && <dd className={"text-xs text-muted-foreground"}>{stat.description}</dd>}
        </div>
      ))}
    </dl>
  );
}
