import { expect, test } from "bun:test";

import { parseWidget, toCsvValue } from "#/lib/widgets";

test("reads a widget from its parsed input or its raw arguments", () => {
  const stats = { type: "stats", stats: [{ label: "Errors", value: 3 }] };
  expect(parseWidget({ arguments: "", input: stats })).toEqual(stats as never);
  expect(parseWidget({ arguments: JSON.stringify(stats) })).toEqual(stats as never);
});

test("ignores a widget that is still streaming or has the wrong shape", () => {
  expect(parseWidget({ arguments: '{"type":"stats","st' })).toBeNull();
  expect(parseWidget({ arguments: '{"type":"chart","chart_type":"bar","data":[]}' })).toBeNull();
});

test("quotes CSV values and stores formulas as text", () => {
  expect(toCsvValue('a "b", c')).toBe('"a ""b"", c"');
  expect(toCsvValue("=HYPERLINK(1)")).toBe("'=HYPERLINK(1)");
  expect(toCsvValue("-1.5")).toBe("-1.5");
  expect(toCsvValue(null)).toBe("");
});
