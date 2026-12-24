import type { LogFile, LogProcess } from "#/lib/logs";
import { asArray, asRecord, asString } from "#/lib/utils";

export type TableColumn = {
  name: string;
  type: string;
  nullable: boolean;
  primary_key: boolean;
  description: string;
};

export type TableSummary = {
  id: string;
  name: string;
  rowCount: number;
  columns: TableColumn[];
  rows: Record<string, unknown>[];
  sourceFile: LogFile | null;
};

/**
 * The processes whose tables still exist, because parsing a file again replaces its tables. `processes` starts with the
 * newest.
 */
export function getCurrentProcesses(processes: LogProcess[]) {
  const parsedFileIds = new Set<string>();
  return processes.filter(({ file_id, result }) => {
    if (result === null || (file_id !== null && parsedFileIds.has(file_id))) return false;
    if (file_id !== null) parsedFileIds.add(file_id);
    return true;
  });
}

/** The ID and display name of every table in the results. */
export function listTableNames(processes: LogProcess[]) {
  const names = new Map<string, string>();
  for (const { result } of processes) {
    for (const table of asArray(result?.table_definitions).map(asRecord)) {
      const id = asString(table?.table_name, "").trim();
      if (id !== "" && !names.has(id)) names.set(id, asString(table?.display_name, "").trim() || id);
    }
  }
  return [...names].map(([id, name]) => ({ id, name }));
}

export function inferTablesFromProcesses(files: LogFile[], processes: LogProcess[]) {
  const fileById = new Map<string, LogFile>(files.map((file) => [file.id, file]));
  const tableMap = new Map<string, TableSummary>();

  for (const process of getCurrentProcesses(processes)) {
    const result = asRecord(process.result);
    if (result === null) {
      continue;
    }

    const generatedTables = asArray(result.table_definitions);
    const recordsByTable = asRecord(result.records);

    for (const generatedTable of generatedTables) {
      const tableRecord = asRecord(generatedTable);
      if (tableRecord === null) {
        continue;
      }

      const tableName = asString(tableRecord.table_name, "unknown_table");
      const displayName = asString(tableRecord.display_name, tableName);
      const rawColumns = asArray(tableRecord.columns);
      const columns: TableColumn[] = rawColumns.map((column) => {
        const columnRecord = asRecord(column) ?? {};
        return {
          name: asString(columnRecord.name, "column"),
          type: asString(columnRecord.sql_type, "TEXT"),
          nullable: asBoolean(columnRecord.nullable, true),
          primary_key: asBoolean(columnRecord.primary_key, false),
          description: asString(columnRecord.description, ""),
        };
      });

      const recordRows = recordsByTable ? asArray(recordsByTable[tableName]) : [];
      const rowCount = getRowCount(result, tableName);
      const rows = recordRows.map((row) => asRecord(row)).filter((row): row is Record<string, unknown> => row !== null);

      const sourceFileByProcess = process.file_id !== null ? (fileById.get(process.file_id) ?? null) : null;
      const sourceFileByHint = resolveSourceFileByHint(tableName, files);

      const nextSourceFile = sourceFileByProcess ?? sourceFileByHint;
      const existing = tableMap.get(tableName);
      if (existing === undefined) {
        tableMap.set(tableName, {
          id: tableName,
          name: displayName,
          rowCount,
          columns,
          rows,
          sourceFile: nextSourceFile,
        });
        continue;
      }

      const columnsByName = new Map<string, TableColumn>(existing.columns.map((column) => [column.name, column]));
      for (const column of columns) {
        columnsByName.set(column.name, columnsByName.get(column.name) ?? column);
      }

      tableMap.set(tableName, {
        ...existing,
        name: existing.name === "unknown_table" ? displayName : existing.name,
        rowCount: existing.rowCount + rowCount,
        columns: [...columnsByName.values()],
        rows: [...existing.rows, ...rows],
        sourceFile: existing.sourceFile?.id === nextSourceFile?.id ? existing.sourceFile : null,
      });
    }
  }

  return [...tableMap.values()].sort((leftTable, rightTable) => {
    const leftLabel = getTableDisplayName(leftTable).toLowerCase();
    const rightLabel = getTableDisplayName(rightTable).toLowerCase();
    return leftLabel.localeCompare(rightLabel);
  });
}

/** How many rows a table has. `records` holds only a sample, so the count comes from the diagnostics. */
export function getRowCount(result: Record<string, unknown> | null, tableName: string) {
  const count = asRecord(asRecord(result?.diagnostics)?.row_counts)?.[tableName];
  return typeof count === "number" ? count : asArray(asRecord(result?.records)?.[tableName]).length;
}

export function getTableDisplayName(table: TableSummary) {
  if (table.sourceFile !== null) {
    return table.sourceFile.name;
  }

  return table.name;
}

export function plural(count: number, noun: string) {
  return `${count.toLocaleString("en-US")} ${noun}${count === 1 ? "" : "s"}`;
}

export function formatFileSize(bytes: number) {
  const bytesPerKilobyte = 1024;
  const bytesPerMegabyte = bytesPerKilobyte * 1024;

  if (bytes >= bytesPerMegabyte) {
    return `${(bytes / bytesPerMegabyte).toFixed(1)} MB`;
  }

  if (bytes >= bytesPerKilobyte) {
    return `${(bytes / bytesPerKilobyte).toFixed(1)} KB`;
  }

  return `${bytes} B`;
}

function resolveSourceFileByHint(tableName: string, files: LogFile[]) {
  const fileIdMatch = tableName.match(/[a-f0-9]{12}$/i);
  if (!fileIdMatch) {
    return null;
  }

  const hint = fileIdMatch[0].toLowerCase();
  return files.find((file) => file.id.replace(/-/g, "").toLowerCase().startsWith(hint)) ?? null;
}

function asBoolean(value: unknown, fallback: boolean) {
  return typeof value === "boolean" ? value : fallback;
}

export type ProcessCounts = { active: number; failed: number };

/** Counts the files by their newest run, so a file that was parsed again no longer counts as failed. */
export function countLatestProcesses(processes: readonly LogProcess[]): ProcessCounts {
  const latest = new Map<string, LogProcess>();
  for (const process of processes) {
    const key = process.file_id ?? process.id;
    const known = latest.get(key);
    if (known === undefined || process.created_at > known.created_at) latest.set(key, process);
  }
  const counts = { active: 0, failed: 0 };
  for (const { status } of latest.values()) {
    if (status === "queued" || status === "processing") counts.active += 1;
    if (status === "failed") counts.failed += 1;
  }
  return counts;
}
