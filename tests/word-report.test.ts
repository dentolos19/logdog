import { expect, test } from "bun:test";

import type { LogProcess } from "#/lib/logs";
import { countLatestProcesses } from "#/routes/(platform)/logs/-components/table-summaries";
import { toWordReport } from "#/routes/(platform)/logs/-components/word-report";

const report = {
  summary: "Pressure drifted.",
  severity: "high",
  top_errors: ["RF_MISMATCH", "VACUUM_DRIFT"],
  root_cause_hypothesis: "The valve is late.",
  log_sequence_narrative: "Pressure rose, then the match failed.",
  recommendations: ["Inspect the valve.", "Recalibrate."],
  anomalies: [],
};

test("the Word report holds every part of the AI report and the tables", () => {
  const { sections } = toWordReport(report, [{ id: "t1", name: "Etch" }], { t1: 24 });
  const content = Object.fromEntries(sections.map((section) => [section.heading, section.content]));
  expect(content.Summary).toBe("High Severity\nPressure drifted.");
  expect(content.Recommendations).toBe("1. Inspect the valve.\n2. Recalibrate.");
  expect(content["Top Errors"]).toBe("• RF_MISMATCH\n• VACUUM_DRIFT");
  expect(content.Anomalies).toBe("No anomalies detected.");
  expect(sections.at(-1)?.tables?.[0].rows).toEqual([["Etch", 24]]);
});

test("the Word report stays within the rows the server accepts", () => {
  const tables = Array.from({ length: 501 }, (_, index) => ({ id: `t${index}`, name: `Table ${index}` }));
  expect(toWordReport(report, tables, {}).sections.at(-1)?.tables?.[0].rows).toHaveLength(500);
});

test("a file counts by its newest run", () => {
  const run = (id: string, file_id: string | null, status: LogProcess["status"], created_at: string) =>
    ({ id, file_id, status, created_at }) as LogProcess;
  expect(
    countLatestProcesses([
      run("1", "a", "failed", "2026-01-01T00:00:00Z"),
      run("2", "a", "completed", "2026-01-02T00:00:00Z"),
      run("3", "b", "failed", "2026-01-01T00:00:00Z"),
      run("4", "c", "processing", "2026-01-01T00:00:00Z"),
      run("5", null, "queued", "2026-01-01T00:00:00Z"),
    ]),
  ).toEqual({ active: 2, failed: 1 });
});
