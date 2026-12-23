type LogRow = Record<string, unknown>;

export type RowFilters = { search: string; fields: Record<string, string>; from: string; to: string };

const toText = (value: unknown) =>
  value === null || value === undefined ? "" : typeof value === "object" ? JSON.stringify(value) : String(value);

/** Reads a log time. A time without a zone counts as UTC, as it does on the server, so exports match the page. */
export function parseLogTime(value: unknown) {
  if (typeof value !== "string" || value.trim() === "") return null;
  const text = value.trim();
  const zoneless = /^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}(?::\d{2}(?:[.,]\d+)?)?)$/.exec(text);
  const date = new Date(zoneless ? `${zoneless[1]}T${zoneless[2].replace(",", ".")}Z` : text);
  return Number.isNaN(date.valueOf()) ? null : date;
}

function getRowTime(row: LogRow) {
  for (const key of ["timestamp", "ts", "time"]) {
    const time = parseLogTime(row[key]);
    if (time !== null) return time;
  }
  return null;
}

/** The rows that pass every filter. The search looks at a row's values and not at its column names. */
export function filterRows(rows: LogRow[], { search, fields, from, to }: RowFilters) {
  const searched = search.trim().toLowerCase();
  const filters = Object.entries(fields)
    .map(([key, value]) => [key, value.trim().toLowerCase()] as const)
    .filter(([, value]) => value !== "");
  const fromTime = parseLogTime(from);
  const toTime = parseLogTime(to);

  return rows.filter((row) => {
    if (searched !== "" && !Object.values(row).some((value) => toText(value).toLowerCase().includes(searched))) {
      return false;
    }
    if (!filters.every(([key, value]) => toText(row[key]).toLowerCase().includes(value))) return false;
    if (fromTime === null && toTime === null) return true;
    const time = getRowTime(row);
    return time !== null && (fromTime === null || time >= fromTime) && (toTime === null || time <= toTime);
  });
}
