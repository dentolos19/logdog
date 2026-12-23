import { expect, test } from "bun:test";

import { filterRows, parseLogTime } from "#/routes/(platform)/logs/-components/row-filters";

const none = { search: "", fields: {}, from: "", to: "" };
const rows = [
  { place: "München", level: "ERROR", timestamp: "2025-01-01T08:00:00" },
  { place: "Oslo", level: "INFO", timestamp: "2025-01-01T16:30:00+08:00" },
  { place: "Lima", level: null, timestamp: "unknown" },
];

test("searches values and not column names", () => {
  expect(filterRows(rows, { ...none, search: " münchen " })).toEqual([rows[0]]);
  expect(filterRows(rows, { ...none, search: "place" })).toEqual([]);
  expect(filterRows(rows, { ...none, fields: { level: "err", place: "" } })).toEqual([rows[0]]);
});

test("compares times in UTC whatever the zone of the browser", () => {
  expect(parseLogTime("2025-01-01 08:00:00,250")?.toISOString()).toBe("2025-01-01T08:00:00.250Z");
  expect(parseLogTime("2025-01-01T08:00")?.toISOString()).toBe("2025-01-01T08:00:00.000Z");
  expect(filterRows(rows, { ...none, from: "2025-01-01T08:15" })).toEqual([rows[1]]);
  expect(filterRows(rows, { ...none, to: "2025-01-01T08:15" })).toEqual([rows[0]]);
});
