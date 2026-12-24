import { createFileRoute, Link } from "@tanstack/react-router";
import { PlusIcon } from "lucide-react";
import { useCallback, useEffect, useMemo, useState } from "react";

import { Alert, AlertDescription, AlertTitle } from "#/components/ui/alert";
import { Button } from "#/components/ui/button";
import { Card, CardAction, CardContent, CardHeader, CardTitle } from "#/components/ui/card";
import { Skeleton } from "#/components/ui/skeleton";
import { type DashboardGroup, type DashboardStats, getDashboardStats } from "#/lib/logs";
import { pageHead } from "#/lib/seo";
import { cn } from "#/lib/utils";
import { PageHeader } from "#/routes/(platform)/-components/page-header";
import { StatStrip } from "#/routes/(platform)/-components/stat-strip";
import { FailedFiles, RecentFiles, RecentGroups } from "#/routes/(platform)/dashboard/-components/activity";
import { BarList } from "#/routes/(platform)/dashboard/-components/bar-list";

export const Route = createFileRoute("/(platform)/dashboard/")({
  component: DashboardPage,
  head: () => pageHead("Dashboard"),
});

function DashboardPage() {
  const [stats, setStats] = useState<DashboardStats | null>(null);
  const [error, setError] = useState<string | null>(null);
  const loading = stats === null;

  const fetchStats = useCallback(async () => {
    setError(null);
    try {
      setStats(await getDashboardStats());
    } catch (error) {
      setError(error instanceof Error ? error.message : "Something went wrong. Please try again.");
    }
  }, []);

  useEffect(() => {
    void fetchStats();
  }, [fetchStats]);

  const processStatuses = useMemo(() => {
    if (!stats) return [];
    return [
      { label: "Completed", value: stats.processes.completed, className: "bg-success" },
      { label: "Processing", value: stats.processes.processing, className: "bg-warning" },
      { label: "Queued", value: stats.processes.queued, className: "bg-muted-foreground" },
      { label: "Failed", value: stats.processes.failed, className: "bg-destructive" },
    ];
  }, [stats]);

  const fileFormats = useMemo(() => {
    if (!stats) return [];
    return stats.format_distribution
      .map((item) => ({ label: item.format.replace(/^\./, "").toUpperCase() || "Unknown", value: item.count }))
      .sort((left, right) => right.value - left.value);
  }, [stats]);

  if (error !== null) {
    return (
      <>
        <PageHeader breadcrumbs={[{ label: "Dashboard" }]} />
        <div className={"p-4 md:p-6"}>
          <Alert variant={"destructive"}>
            <AlertTitle>Could Not Load the Dashboard</AlertTitle>
            <AlertDescription className={"flex flex-col items-start gap-3"}>
              {error}
              <Button onClick={() => void fetchStats()} size={"sm"} variant={"outline"}>
                Try Again
              </Button>
            </AlertDescription>
          </Alert>
        </div>
      </>
    );
  }

  return (
    <>
      <PageHeader breadcrumbs={[{ label: "Dashboard" }]} />
      <div className={"flex flex-1 flex-col gap-4 p-4 md:p-6"}>
        {stats !== null && stats.total_files === 0 ? (
          <GettingStarted group={stats.recent_groups[0]} />
        ) : (
          <>
            <StatStrip
              loading={loading}
              stats={[
                { label: "Log Groups", value: stats?.log_group_count ?? 0 },
                { label: "Files", value: stats?.total_files ?? 0 },
                { label: "Parsed Rows", value: stats?.total_rows ?? 0 },
                {
                  label: "Avg. Confidence",
                  value:
                    stats?.avg_parser_confidence != null ? `${Math.round(stats.avg_parser_confidence * 100)}%` : "—",
                },
              ]}
            />

            {stats !== null && stats.failed_files.length > 0 && (
              <DashboardList title={"Needs Attention"}>
                <FailedFiles files={stats.failed_files} />
              </DashboardList>
            )}

            <div className={"grid gap-4 lg:grid-cols-5"}>
              <DashboardList className={"lg:col-span-3"} loading={loading} title={"Recent Files"}>
                <RecentFiles files={stats?.recent_files ?? []} />
              </DashboardList>
              <DashboardList
                action={
                  <Link
                    className={
                      "relative block rounded-sm text-sm leading-[1.4] text-muted-foreground underline-offset-4 outline-none after:absolute after:-inset-3 hover:text-foreground hover:underline focus-visible:ring-3 focus-visible:ring-ring/50"
                    }
                    to={"/logs"}
                  >
                    All Log Groups
                  </Link>
                }
                className={"lg:col-span-2"}
                loading={loading}
                title={"Log Groups"}
              >
                <RecentGroups groups={stats?.recent_groups ?? []} />
              </DashboardList>
            </div>

            <div className={"grid gap-4 md:grid-cols-2"}>
              <DashboardCard loading={loading} title={"Process Status"}>
                <BarList items={processStatuses} />
              </DashboardCard>
              <DashboardCard loading={loading} title={"File Formats"}>
                <BarList items={fileFormats} />
              </DashboardCard>
            </div>
          </>
        )}
      </div>
    </>
  );
}

const STEPS = [
  { title: "Create a Log Group", description: "It keeps the files of one investigation together." },
  { title: "Upload Log Files", description: "Logdog finds their fields and turns them into tables." },
  { title: "Explore the Tables", description: "Search and filter the rows, ask the chat, or generate a report." },
];

/** What a new user sees until the first file is uploaded. `group` is the group they already created, if any. */
function GettingStarted({ group }: { group?: DashboardGroup }) {
  const current = group === undefined ? 0 : 1;

  return (
    <section className={"flex max-w-2xl flex-col items-start gap-8 py-4 md:py-10"}>
      <h1 className={"text-3xl font-semibold tracking-tight text-balance md:text-4xl"}>
        {group === undefined ? "Turn your first log into a table." : "Now add a log file."}
      </h1>
      <ol className={"flex w-full flex-col border-t"}>
        {STEPS.map((step, index) => (
          <li
            aria-current={index === current ? "step" : undefined}
            className={cn("flex gap-4 border-b py-4", index !== current && "text-muted-foreground")}
            key={step.title}
          >
            <span className={cn("w-5 shrink-0 font-mono tabular-nums", index === current && "text-primary")}>
              {index + 1}
            </span>
            <div className={"flex flex-col gap-0.5"}>
              <h2 className={"font-medium"}>
                {step.title}
                {index < current && <span className={"font-normal"}> (Done)</span>}
              </h2>
              <p className={"text-sm text-muted-foreground"}>{step.description}</p>
            </div>
          </li>
        ))}
      </ol>
      <Button asChild size={"lg"}>
        {group === undefined ? (
          <Link search={{ create: true }} to={"/logs"}>
            <PlusIcon data-icon={"inline-start"} />
            New Log Group
          </Link>
        ) : (
          <Link className={"max-w-full"} params={{ id: group.id }} to={"/logs/$id"}>
            <span className={"truncate"}>Open {group.name}</span>
          </Link>
        )}
      </Button>
    </section>
  );
}

function DashboardCard({ title, loading, children }: { title: string; loading: boolean; children: React.ReactNode }) {
  return (
    <Card size={"sm"}>
      <CardHeader>
        <CardTitle>
          <h2>{title}</h2>
        </CardTitle>
      </CardHeader>
      <CardContent>{loading ? <Skeleton className={"h-[116px] w-full"} /> : children}</CardContent>
    </Card>
  );
}

function DashboardList({
  title,
  action,
  loading = false,
  className,
  children,
}: {
  title: string;
  action?: React.ReactNode;
  loading?: boolean;
  className?: string;
  children: React.ReactNode;
}) {
  return (
    <Card className={cn("gap-3 pb-0! data-[size=sm]:gap-3", className)} size={"sm"}>
      <CardHeader>
        <CardTitle>
          <h2>{title}</h2>
        </CardTitle>
        {action !== undefined && <CardAction className={"row-span-1"}>{action}</CardAction>}
      </CardHeader>
      {loading ? (
        <div className={"flex flex-col gap-3 border-t p-4"}>
          <Skeleton className={"h-9 w-full"} />
          <Skeleton className={"h-9 w-full"} />
          <Skeleton className={"h-9 w-full"} />
        </div>
      ) : (
        children
      )}
    </Card>
  );
}
