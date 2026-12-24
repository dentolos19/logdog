import { expect, test } from "bun:test";

import type { LogProcess } from "#/lib/logs";
import {
  getCurrentProcesses,
  inferTablesFromProcesses,
  listTableNames,
} from "#/routes/(platform)/logs/-components/table-summaries";

const parsed = (id: string, fileId: string, rows: number): LogProcess => ({
  id,
  group_id: "group",
  file_id: fileId,
  status: "completed",
  classification: null,
  result: {
    table_definitions: [{ table_name: "events", columns: [{ name: "level" }] }],
    records: { events: [{ level: "ERROR" }] },
    diagnostics: { row_counts: { events: rows } },
  },
  error: null,
  created_at: "2026-01-01T00:00:00Z",
  updated_at: "2026-01-01T00:00:00Z",
});

test("counts every row of a table and not only the sampled ones", () => {
  const [table] = inferTablesFromProcesses([], [parsed("1", "a", 5000)]);
  expect(table?.rowCount).toBe(5000);
  expect(table?.rows).toHaveLength(1);
});

test("counts a file that was parsed again once", () => {
  const [table] = inferTablesFromProcesses([], [parsed("2", "a", 20), parsed("1", "a", 10)]);
  expect(table?.rowCount).toBe(20);
});

test("lists the tables of a file's newest parse, and older ones only for the chat", () => {
  const run = (id: string, table: string) => ({
    ...parsed(id, "a", 1),
    result: { table_definitions: [{ table_name: table, display_name: "Events" }] },
  });
  const processes = [run("2", "new"), run("1", "old")];
  expect(listTableNames(getCurrentProcesses(processes)).map(({ id }) => id)).toEqual(["new"]);
  expect(listTableNames(processes).map(({ id }) => id)).toEqual(["new", "old"]);
});
