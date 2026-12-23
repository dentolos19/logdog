import { useMemo } from "react";
import { Bar, BarChart, CartesianGrid, Cell, Legend, Line, LineChart, Pie, PieChart, XAxis, YAxis } from "recharts";

import { type ChartConfig, ChartContainer, ChartTooltip, ChartTooltipContent } from "#/components/ui/chart";

// Recharts sets its own gray inline, which is too dark to read on this background.
const AXIS_TICK = { fontSize: 11, style: { fill: "var(--muted-foreground)" } };

type WidgetChartProps = {
  chart_type: "bar" | "line" | "pie";
  data: Record<string, unknown>[];
  x_key: string;
  y_key: string;
  title?: string;
};

const CHART_COLORS = ["var(--chart-1)", "var(--chart-2)", "var(--chart-3)", "var(--chart-4)", "var(--chart-5)"];

export function WidgetChart({ chart_type, data, x_key, y_key, title }: WidgetChartProps) {
  const chartConfig = useMemo<ChartConfig>(() => {
    return { value: { label: y_key, color: CHART_COLORS[0] } };
  }, [y_key]);

  const sanitizedData = useMemo(
    () =>
      data.map((item) => ({
        name: String(item[x_key] ?? ""),
        value: typeof item[y_key] === "number" ? item[y_key] : Number.parseFloat(String(item[y_key])) || 0,
      })),
    [data, x_key, y_key],
  );

  return (
    <div className={"flex flex-col gap-2"}>
      {title && <span className={"text-sm font-medium"}>{title}</span>}
      <ChartContainer className={"max-h-[300px] w-full"} config={chartConfig}>
        {chart_type === "bar" ? (
          <BarChart accessibilityLayer data={sanitizedData}>
            <CartesianGrid vertical={false} />
            <XAxis axisLine={false} dataKey={"name"} tick={AXIS_TICK} tickLine={false} tickMargin={8} />
            <YAxis axisLine={false} tick={AXIS_TICK} tickLine={false} />
            <ChartTooltip content={<ChartTooltipContent />} />
            <Bar dataKey={"value"} fill={"var(--color-value)"} radius={[4, 4, 0, 0]} />
          </BarChart>
        ) : chart_type === "line" ? (
          <LineChart accessibilityLayer data={sanitizedData}>
            <CartesianGrid vertical={false} />
            <XAxis axisLine={false} dataKey={"name"} tick={AXIS_TICK} tickLine={false} tickMargin={8} />
            <YAxis axisLine={false} tick={AXIS_TICK} tickLine={false} />
            <ChartTooltip content={<ChartTooltipContent />} />
            <Line dataKey={"value"} dot={false} stroke={"var(--color-value)"} strokeWidth={2} />
          </LineChart>
        ) : (
          <PieChart>
            <ChartTooltip content={<ChartTooltipContent />} />
            <Pie
              cx={"50%"}
              cy={"50%"}
              data={sanitizedData}
              dataKey={"value"}
              label={({ name, percent }) => `${name} (${((percent ?? 0) * 100).toFixed(0)}%)`}
              labelLine={true}
              nameKey={"name"}
              outerRadius={100}
            >
              {sanitizedData.map((_, index) => (
                <Cell fill={CHART_COLORS[index % CHART_COLORS.length]} key={`cell-${index}`} />
              ))}
            </Pie>
            <Legend />
          </PieChart>
        )}
      </ChartContainer>
    </div>
  );
}
