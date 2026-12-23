import { expect, test } from "bun:test";

import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";

import { DataTable } from "#/components/ui/data-table";
import { nextGridPosition } from "#/hooks/use-grid-navigation";

type Row = { name: string };

test("Table v9 retains local pagination and escapes cell content", () => {
  const html = renderToStaticMarkup(
    createElement(DataTable<Row>, {
      columns: [{ accessorKey: "name", header: "Name" }],
      data: Array.from({ length: 12 }, (_, index) => ({ name: index === 0 ? "<script>" : `Record ${index}` })),
    }),
  );
  expect(html).toContain("&lt;script&gt;");
  expect(html).toContain("Record 9");
  expect(html).not.toContain("Record 10");
  expect(html).toContain("of 2");
});

test("Table v9 retains empty results", () => {
  const html = renderToStaticMarkup(
    createElement(DataTable<Row>, {
      columns: [{ accessorKey: "name", header: "Name" }],
      data: [],
    }),
  );
  expect(html).toContain("No results.");
});

test("Table v9 applies controlled sorting and filtering", () => {
  const html = renderToStaticMarkup(
    createElement(DataTable<Row>, {
      columns: [{ accessorKey: "name", header: "Name" }],
      data: [{ name: "Alpha One" }, { name: "Beta" }, { name: "Alpha Two" }],
      state: { sorting: [{ id: "name", desc: true }], columnFilters: [{ id: "name", value: "Alpha" }] },
    }),
  );
  expect(html).not.toContain(">Beta<");
  expect(html.indexOf("Alpha Two")).toBeLessThan(html.indexOf("Alpha One"));
});

test("a grid has a name and the roles its keyboard support promises", () => {
  const html = renderToStaticMarkup(
    createElement(DataTable<Row>, {
      columns: [{ accessorKey: "name", header: "Name" }],
      data: [{ name: "Alpha" }],
      gridLabel: "Etch Trace",
    }),
  );
  expect(html).toContain('role="grid"');
  expect(html).toContain('aria-label="Etch Trace"');
  expect(html).toContain('role="gridcell"');
});

test("grid keys move between cells and stop at the edges", () => {
  const size = { rows: 21, columns: 5 };
  const press = (key: string, ctrlKey = false, from = { row: 3, column: 2 }) =>
    nextGridPosition(from, { key, ctrlKey }, size);

  expect(press("ArrowDown")).toEqual({ row: 4, column: 2 });
  expect(press("ArrowLeft")).toEqual({ row: 3, column: 1 });
  expect(press("Home")).toEqual({ row: 3, column: 0 });
  expect(press("End", true)).toEqual({ row: 20, column: 4 });
  expect(press("Home", true)).toEqual({ row: 0, column: 0 });
  expect(press("PageDown", false, { row: 15, column: 0 })).toEqual({ row: 20, column: 0 });
  expect(press("ArrowUp", false, { row: 0, column: 4 })).toEqual({ row: 0, column: 4 });
  expect(press("Enter")).toBeNull();
  expect(press("Tab")).toBeNull();
  expect(press("ArrowRight", true)).toBeNull();
});
