import { expect, test } from "bun:test";

import { buildDiscoveredTables, type LogProcessResponse } from "#/lib/chat-tables";

const parsed = (fileId: string, table: string, rows: number): LogProcessResponse => ({
  file_id: fileId,
  status: "completed",
  result: {
    table_definitions: [{ table_name: table, columns: [{ name: "level" }] }],
    records: { [table]: [{}] },
    diagnostics: { row_counts: { [table]: rows } },
  },
});

test("offers the chat only the tables of a file's latest result", () => {
  const failed = { file_id: "a", status: "failed", result: null };
  const tables = buildDiscoveredTables([
    failed,
    parsed("a", "new", 20),
    parsed("b", "other", 5),
    parsed("a", "old", 10),
  ]);
  expect(tables.map(({ table_name, row_count }) => [table_name, row_count])).toEqual([
    ["new", 20],
    ["other", 5],
  ]);
});
