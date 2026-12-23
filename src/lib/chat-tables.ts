const TABLE_RESULT_LIMIT = 200;
const DEFAULT_SQL_TYPE = "TEXT";

type TableDefinition = {
  table_name?: string;
  display_name?: string;
  columns?: Array<{
    name?: string;
    sql_type?: string;
  }>;
};

type LogProcessResult = {
  table_definitions?: TableDefinition[];
  records?: Record<string, unknown[]>;
  diagnostics?: { row_counts?: Record<string, number> };
};

export type LogProcessResponse = {
  file_id: string | null;
  status: string;
  result: LogProcessResult | null;
};

type TableAccumulator = {
  rowCount: number;
  columns: Map<string, string>;
  displayName: string;
};

function getOrCreateTableAccumulator(
  tableMetadata: Map<string, TableAccumulator>,
  tableName: string,
  displayName?: string,
) {
  let accumulator = tableMetadata.get(tableName);
  if (accumulator === undefined) {
    accumulator = {
      rowCount: 0,
      columns: new Map<string, string>(),
      displayName: displayName ?? "",
    };
    tableMetadata.set(tableName, accumulator);
  } else if (displayName !== undefined && displayName.length > 0 && accumulator.displayName.length === 0) {
    accumulator.displayName = displayName;
  }

  return accumulator;
}

/** The tables the chat may query. `processes` starts with the newest. */
export function buildDiscoveredTables(processes: LogProcessResponse[]) {
  const completedProcesses = processes.filter((process) => process.status === "completed" && process.result !== null);
  if (completedProcesses.length === 0) {
    return [];
  }

  const tableMetadata = new Map<string, TableAccumulator>();
  const parsedFileIds = new Set<string>();

  for (const process of completedProcesses) {
    // Parsing a file again replaces its tables, so the ones of an earlier process are gone.
    if (process.file_id !== null) {
      if (parsedFileIds.has(process.file_id)) continue;
      parsedFileIds.add(process.file_id);
    }
    const result = process.result;
    if (result === null || typeof result !== "object") {
      continue;
    }

    const records =
      result.records !== null &&
      result.records !== undefined &&
      typeof result.records === "object" &&
      !Array.isArray(result.records)
        ? result.records
        : null;

    const tableDefinitions = Array.isArray(result.table_definitions) ? result.table_definitions : [];

    for (const definition of tableDefinitions) {
      const tableName = typeof definition.table_name === "string" ? definition.table_name.trim() : "";
      if (tableName.length === 0) {
        continue;
      }

      const defDisplayName = typeof definition.display_name === "string" ? definition.display_name.trim() : "";
      const accumulator = getOrCreateTableAccumulator(tableMetadata, tableName, defDisplayName);

      if (Array.isArray(definition.columns)) {
        for (const column of definition.columns) {
          const columnName = typeof column.name === "string" ? column.name.trim() : "";
          if (columnName.length === 0) {
            continue;
          }

          const sqlType =
            typeof column.sql_type === "string" && column.sql_type.trim().length > 0
              ? column.sql_type
              : DEFAULT_SQL_TYPE;
          if (!accumulator.columns.has(columnName)) {
            accumulator.columns.set(columnName, sqlType);
          }
        }
      }
    }

    if (records !== null) {
      for (const [tableName, rows] of Object.entries(records)) {
        const normalizedTableName = tableName.trim();
        if (normalizedTableName.length === 0 || !Array.isArray(rows)) {
          continue;
        }

        const accumulator = getOrCreateTableAccumulator(tableMetadata, normalizedTableName);
        // The stored records are only a sample of a large table.
        accumulator.rowCount += result.diagnostics?.row_counts?.[tableName] ?? rows.length;
      }
    }
  }

  return [...tableMetadata.entries()]
    .map(([tableName, details]) => ({
      table_name: tableName,
      display_name: details.displayName.length > 0 ? details.displayName : tableName,
      row_count: details.rowCount,
      columns: [...details.columns.entries()]
        .map(([columnName, sqlType]) => ({
          name: columnName,
          sql_type: sqlType,
        }))
        .sort((leftColumn, rightColumn) => leftColumn.name.localeCompare(rightColumn.name)),
    }))
    .sort((leftTable, rightTable) => leftTable.table_name.localeCompare(rightTable.table_name))
    .slice(0, TABLE_RESULT_LIMIT);
}
