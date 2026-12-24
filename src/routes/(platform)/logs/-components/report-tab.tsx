import { Link } from "@tanstack/react-router";
import { AlertTriangleIcon, DownloadIcon, FileTextIcon, RefreshCwIcon, SparklesIcon, TableIcon } from "lucide-react";
import { type ReactNode, useCallback, useEffect, useRef, useState } from "react";
import { toast } from "sonner";

import { Alert, AlertDescription, AlertTitle } from "#/components/ui/alert";
import { Button } from "#/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "#/components/ui/card";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "#/components/ui/empty";
import { Skeleton } from "#/components/ui/skeleton";
import { Spinner } from "#/components/ui/spinner";
import {
  generateLogReport,
  generateTableSummary,
  getGroupStats,
  getLogReport,
  getTableSummary,
  type GroupStats,
  type LogInsightReport,
  type TableSummaryResponse,
} from "#/lib/logs";
import { StatStrip } from "#/routes/(platform)/-components/stat-strip";
import { InsightItems, InsightList } from "#/routes/(platform)/logs/-components/insight-list";
import { SeverityBadge } from "#/routes/(platform)/logs/-components/severity-badge";
import { saveWordReport } from "#/routes/(platform)/logs/-components/word-report";

// ── Types ──────────────────────────────────────────────────────────────────────

type ReportTabProps = {
  logGroupId: string;
  tableNames: { id: string; name: string }[];
};

// The fifth stat fills the last row on narrow screens.
type TableReportState = {
  tableName: string;
  displayName: string;
  report: TableSummaryResponse | null;
  loading: boolean;
  generating: boolean;
};

// ── Main Component ─────────────────────────────────────────────────────────────

export function ReportTab({ logGroupId, tableNames }: ReportTabProps) {
  // Report state
  const [report, setReport] = useState<LogInsightReport | null>(null);
  const [loadingReport, setLoadingReport] = useState(true);
  const [generating, setGenerating] = useState(false);
  const [downloading, setDownloading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // Group stats state
  const [stats, setStats] = useState<GroupStats | null>(null);

  // Per-table reports state
  const [tableReports, setTableReports] = useState<Map<string, TableReportState>>(new Map());
  const loadingTableIdsRef = useRef<Set<string>>(new Set());

  // ── Fetch Report ──────────────────────────────────────────────────────────

  const fetchReport = useCallback(async () => {
    setLoadingReport(true);
    setError(null);
    try {
      const data = await getLogReport(logGroupId);
      setReport(data);
    } catch (err) {
      const message = err instanceof Error ? err.message : "Could not load the report.";
      setError(message);
    } finally {
      setLoadingReport(false);
    }
  }, [logGroupId]);

  const fetchStats = useCallback(async () => {
    try {
      const data = await getGroupStats(logGroupId);
      setStats(data);
    } catch {
      // Stats are non-critical; silently fail
    }
  }, [logGroupId]);

  useEffect(() => {
    void fetchReport();
    void fetchStats();
  }, [fetchReport, fetchStats]);

  // ── Generate / Regenerate Report ─────────────────────────────────────────

  const handleGenerate = useCallback(async () => {
    setGenerating(true);
    try {
      const data = await generateLogReport(logGroupId);
      setReport(data);
      toast.success("Report generated.");
    } catch (err) {
      const message = err instanceof Error ? err.message : "Could not generate the report.";
      toast.error(message);
    } finally {
      setGenerating(false);
    }
  }, [logGroupId]);

  const handleDownload = async () => {
    if (report === null) return;
    setDownloading(true);
    try {
      await saveWordReport(logGroupId, report, tableNames, stats);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Could not download the report.");
    } finally {
      setDownloading(false);
    }
  };

  // ── Per-Table Reports ──────────────────────────────────────────────────

  useEffect(() => {
    for (const table of tableNames) {
      const state = tableReports.get(table.id);
      if (state === undefined && !loadingTableIdsRef.current.has(table.id)) {
        loadingTableIdsRef.current.add(table.id);
        setTableReports((prev) => {
          if (prev.has(table.id)) {
            return prev;
          }

          const next = new Map(prev);
          next.set(table.id, {
            tableName: table.id,
            displayName: table.name,
            report: null,
            loading: true,
            generating: false,
          });
          return next;
        });

        void loadTableSummary(logGroupId, table.id, table.name, setTableReports).finally(() => {
          loadingTableIdsRef.current.delete(table.id);
        });
      }
    }
  }, [tableNames, logGroupId, tableReports]);

  const handleGenerateTableSummary = useCallback(
    async (tableId: string, displayName: string) => {
      setTableReports((prev) => {
        const next = new Map(prev);
        const existing = next.get(tableId);
        next.set(tableId, {
          tableName: tableId,
          displayName,
          report: existing?.report ?? null,
          loading: false,
          generating: true,
        });
        return next;
      });

      try {
        const data = await generateTableSummary(logGroupId, tableId);
        setTableReports((prev) => {
          const next = new Map(prev);
          next.set(tableId, {
            tableName: tableId,
            displayName,
            report: data,
            loading: false,
            generating: false,
          });
          return next;
        });
        toast.success(`Summary generated for "${displayName}".`);
      } catch (err) {
        const message = err instanceof Error ? err.message : "Could not generate the summary.";
        toast.error(message);
        setTableReports((prev) => {
          const next = new Map(prev);
          const existing = next.get(tableId);
          if (existing !== undefined) {
            next.set(tableId, { ...existing, generating: false });
          }
          return next;
        });
      }
    },
    [logGroupId],
  );

  // ── Derived ─────────────────────────────────────────────────────────────

  const isLoading = loadingReport;

  const groupStats = [
    { label: "Files", value: stats?.file_count ?? 0 },
    { label: "Tables", value: stats?.table_count ?? 0 },
    { label: "Processes", value: stats?.process_count ?? 0 },
    { label: "Total Rows", value: stats?.total_rows ?? 0 },
    {
      label: "Confidence",
      value: stats?.parser_confidence != null ? `${Math.round(stats.parser_confidence * 100)}%` : "—",
    },
  ];

  // ── Loading ─────────────────────────────────────────────────────────────

  if (isLoading) {
    return (
      <div aria-busy className={"flex flex-col gap-6"}>
        <StatStrip loading stats={groupStats} />
        <Skeleton className={"h-[200px] w-full rounded-xl"} />
        <Skeleton className={"h-[200px] w-full rounded-xl"} />
      </div>
    );
  }

  // ── Error ───────────────────────────────────────────────────────────────

  if (error !== null) {
    return (
      <Alert variant={"destructive"}>
        <AlertTriangleIcon />
        <AlertTitle>Could Not Load the Report</AlertTitle>
        <AlertDescription className={"flex flex-col items-start gap-3"}>
          {error}
          <Button onClick={() => void fetchReport()} size={"sm"} variant={"outline"}>
            Try Again
          </Button>
        </AlertDescription>
      </Alert>
    );
  }

  return (
    <div className={"flex flex-col gap-6"}>
      {stats !== null && <StatStrip loading={false} stats={groupStats} />}

      {report === null ? (
        <Empty className={"border"}>
          <EmptyHeader>
            <EmptyMedia variant={"icon"}>
              <FileTextIcon />
            </EmptyMedia>
            <EmptyTitle>No AI Report Yet</EmptyTitle>
            <EmptyDescription>
              Generate a report with a summary, severity, anomalies, and recommendations for this log group.
            </EmptyDescription>
          </EmptyHeader>
          <Button disabled={generating} onClick={() => void handleGenerate()}>
            {generating ? <Spinner data-icon={"inline-start"} /> : <SparklesIcon data-icon={"inline-start"} />}
            {generating ? "Generating…" : "Generate Report"}
          </Button>
        </Empty>
      ) : (
        <section className={"flex flex-col gap-4"}>
          <div className={"flex flex-wrap items-center justify-between gap-2"}>
            <h2 className={"font-semibold"}>AI Insight Report</h2>
            <div className={"flex flex-wrap gap-2"}>
              <Button disabled={generating} onClick={() => void handleGenerate()} size={"sm"} variant={"ghost"}>
                {generating ? <Spinner data-icon={"inline-start"} /> : <RefreshCwIcon data-icon={"inline-start"} />}
                {generating ? "Generating…" : "Regenerate"}
              </Button>
              <Button
                disabled={downloading || generating}
                onClick={() => void handleDownload()}
                size={"sm"}
                variant={"outline"}
              >
                {downloading ? <Spinner data-icon={"inline-start"} /> : <DownloadIcon data-icon={"inline-start"} />}
                Download Word
              </Button>
            </div>
          </div>

          <Card size={"sm"}>
            <CardContent className={"flex flex-col items-start gap-3"}>
              <SeverityBadge severity={report.severity} />
              <p className={"max-w-prose text-base leading-relaxed"}>{report.summary}</p>
            </CardContent>
          </Card>

          <div className={"grid gap-4 md:grid-cols-2"}>
            <ReportCard title={"Root Cause Hypothesis"}>
              <p className={"leading-relaxed"}>{report.root_cause_hypothesis}</p>
            </ReportCard>
            <ReportCard title={"Recommendations"}>
              <InsightItemsOrEmpty empty={"No recommendations."} items={report.recommendations} ordered />
            </ReportCard>
            <ReportCard title={"Top Errors"}>
              <InsightItemsOrEmpty empty={"No top errors identified."} items={report.top_errors} />
            </ReportCard>
            <ReportCard title={"Anomalies"}>
              <InsightItemsOrEmpty empty={"No anomalies detected."} items={report.anomalies} />
            </ReportCard>
            <ReportCard className={"md:col-span-2"} title={"Log Sequence Narrative"}>
              <p className={"max-w-prose leading-relaxed"}>{report.log_sequence_narrative}</p>
            </ReportCard>
          </div>
        </section>
      )}

      <section className={"flex flex-col gap-4"}>
        <h2 className={"font-semibold"}>Per-Table Reports</h2>
        <PerTableReportsGrid
          handleGenerateTableSummary={handleGenerateTableSummary}
          logGroupId={logGroupId}
          tableNames={tableNames}
          tableReports={tableReports}
        />
      </section>
    </div>
  );
}

function ReportCard({ title, className, children }: { title: string; className?: string; children: ReactNode }) {
  return (
    <Card className={className} size={"sm"}>
      <CardHeader>
        <CardTitle>
          <h3>{title}</h3>
        </CardTitle>
      </CardHeader>
      <CardContent>{children}</CardContent>
    </Card>
  );
}

function InsightItemsOrEmpty({ items, empty, ordered }: { items: string[]; empty: string; ordered?: boolean }) {
  if (items.length === 0) {
    return <p className={"text-muted-foreground"}>{empty}</p>;
  }
  return <InsightItems items={items} ordered={ordered} />;
}

// ── PerTableReportsGrid ────────────────────────────────────────────────────────

function PerTableReportsGrid({
  logGroupId,
  tableNames,
  tableReports,
  handleGenerateTableSummary,
}: {
  logGroupId: string;
  tableNames: { id: string; name: string }[];
  tableReports: Map<string, TableReportState>;
  handleGenerateTableSummary: (tableId: string, displayName: string) => void;
}) {
  if (tableNames.length === 0) {
    return (
      <Empty className={"border"}>
        <EmptyHeader>
          <EmptyMedia variant={"icon"}>
            <TableIcon />
          </EmptyMedia>
          <EmptyTitle>No Tables Yet</EmptyTitle>
          <EmptyDescription>Upload and parse log files to generate per-table reports.</EmptyDescription>
        </EmptyHeader>
      </Empty>
    );
  }

  return (
    <div className={"grid gap-4 md:grid-cols-2"}>
      {tableNames.map((table) => {
        const state = tableReports.get(table.id);
        const report = state?.report ?? null;
        const loading = state?.loading ?? false;
        const generating = state?.generating ?? false;

        return (
          <Card key={table.id} size={"sm"}>
            <CardHeader className={"flex flex-wrap items-center gap-x-3 gap-y-1"}>
              <CardTitle className={"min-w-0"}>
                <h3>
                  <Link
                    className={
                      "rounded-sm wrap-anywhere underline decoration-muted-foreground/50 underline-offset-4 transition-colors outline-none hover:decoration-primary focus-visible:ring-3 focus-visible:ring-ring/50"
                    }
                    params={{ id: logGroupId, tableId: table.id }}
                    to={"/logs/$id/$tableId"}
                  >
                    {table.name}
                  </Link>
                </h3>
              </CardTitle>
              {report !== null && <SeverityBadge severity={report.severity} />}
              {report !== null && (
                <Button
                  aria-label={`Regenerate Summary of ${table.name}`}
                  className={"-my-1 ml-auto"}
                  disabled={generating}
                  onClick={() => handleGenerateTableSummary(table.id, table.name)}
                  size={"icon-sm"}
                  variant={"ghost"}
                >
                  {generating ? <Spinner /> : <RefreshCwIcon />}
                </Button>
              )}
            </CardHeader>
            <CardContent className={"flex flex-col gap-4"}>
              {loading ? (
                <div className={"flex flex-col gap-2"}>
                  <Skeleton className={"h-4 w-full"} />
                  <Skeleton className={"h-4 w-3/4"} />
                  <Skeleton className={"h-4 w-1/2"} />
                </div>
              ) : report !== null ? (
                <>
                  <p className={"leading-relaxed"}>{report.summary}</p>
                  <InsightList items={report.errors_or_anomalies} title={"Errors and Anomalies"} />
                  <InsightList items={report.key_observations} title={"Key Observations"} />
                  <InsightList items={report.next_actions} title={"Next Actions"} />
                </>
              ) : (
                <div className={"flex flex-wrap items-center justify-between gap-3"}>
                  <p className={"text-muted-foreground"}>No summary yet.</p>
                  <Button
                    disabled={generating}
                    onClick={() => handleGenerateTableSummary(table.id, table.name)}
                    size={"sm"}
                    variant={"outline"}
                  >
                    {generating ? <Spinner data-icon={"inline-start"} /> : <SparklesIcon data-icon={"inline-start"} />}
                    {generating ? "Generating…" : "Generate Summary"}
                  </Button>
                </div>
              )}
            </CardContent>
          </Card>
        );
      })}
    </div>
  );
}

// ── Helpers ────────────────────────────────────────────────────────────────────

async function loadTableSummary(
  logGroupId: string,
  tableId: string,
  displayName: string,
  setTableReports: React.Dispatch<React.SetStateAction<Map<string, TableReportState>>>,
) {
  try {
    const data = await getTableSummary(logGroupId, tableId);
    setTableReports((prev) => {
      const next = new Map(prev);
      next.set(tableId, {
        tableName: tableId,
        displayName,
        report: data,
        loading: false,
        generating: false,
      });
      return next;
    });
  } catch {
    setTableReports((prev) => {
      const next = new Map(prev);
      next.set(tableId, {
        tableName: tableId,
        displayName,
        report: null,
        loading: false,
        generating: false,
      });
      return next;
    });
  }
}
