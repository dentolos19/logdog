import { saveFile } from "#/lib/download";
import { downloadWordReport, type GroupStats, type LogInsightReport, type ReportDocument } from "#/lib/logs";
import { severityLabel } from "#/routes/(platform)/logs/-components/severity-badge";

type NamedTable = { id: string; name: string };

// The server accepts this many rows in one table.
const MAX_ROWS = 500;

/** Lays out the AI report in the order the Report tab shows it, followed by the tables it covers. */
export function toWordReport(
  report: LogInsightReport,
  tables: NamedTable[],
  rowCounts: GroupStats["table_row_counts"],
): ReportDocument {
  const list = (items: string[], empty: string) =>
    items.length === 0 ? empty : items.map((item) => `• ${item}`).join("\n");

  return {
    title: "Log Analysis Report",
    sections: [
      { heading: "Summary", content: `${severityLabel(report.severity)}\n${report.summary}` },
      { heading: "Root Cause Hypothesis", content: report.root_cause_hypothesis },
      {
        heading: "Recommendations",
        content:
          report.recommendations.map((item, index) => `${index + 1}. ${item}`).join("\n") || "No recommendations.",
      },
      { heading: "Top Errors", content: list(report.top_errors, "No top errors identified.") },
      { heading: "Anomalies", content: list(report.anomalies, "No anomalies detected.") },
      { heading: "Log Sequence Narrative", content: report.log_sequence_narrative },
      {
        heading: "Tables",
        content: "",
        tables: [
          {
            title: "",
            columns: ["Table", "Rows"],
            rows: tables.slice(0, MAX_ROWS).map((table) => [table.name, rowCounts[table.id] ?? "Unknown"]),
          },
        ],
      },
    ],
  };
}

export async function saveWordReport(
  groupId: string,
  report: LogInsightReport,
  tables: NamedTable[],
  stats: GroupStats | null,
) {
  const document = toWordReport(report, tables, stats?.table_row_counts ?? {});
  saveFile(await downloadWordReport(groupId, document), "logdog_report.docx");
}
