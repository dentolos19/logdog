import { type ColumnDef, flexRender, type SortingState, useTable } from "@tanstack/react-table";
import { ArrowDownIcon, ArrowUpIcon, ChevronLeftIcon, ChevronRightIcon, DownloadIcon } from "lucide-react";
import { useCallback, useMemo, useState } from "react";

import { Button } from "#/components/ui/button";
import { type DataTableFeatures, dataTableFeatures } from "#/components/ui/data-table";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "#/components/ui/table";
import { saveFile } from "#/lib/download";
import { cn } from "#/lib/utils";
import { toCsvValue } from "#/lib/widgets";
import { plural } from "#/routes/(platform)/logs/-components/table-summaries";

type WidgetDataTableProps = {
  columns: string[];
  rows: unknown[][];
  title?: string;
};

export function WidgetDataTable({ columns, rows, title }: WidgetDataTableProps) {
  const [sorting, setSorting] = useState<SortingState>([]);

  // A column of numbers lines up on the right, like in the full tables.
  const numericColumns = useMemo(
    () =>
      new Set(
        columns.filter((_, index) => {
          const values = rows.map((row) => row[index]).filter((value) => value !== null && value !== undefined);
          return values.length > 0 && values.every((value) => typeof value === "number");
        }),
      ),
    [columns, rows],
  );

  const columnDefs = useMemo<ColumnDef<DataTableFeatures, Record<string, unknown>>[]>(
    () =>
      columns.map((col) => ({
        accessorKey: col,
        header: col,
        cell: ({ getValue }) => {
          const value = getValue();
          if (value === null || value === undefined) {
            return <span className={"text-muted-foreground"}>null</span>;
          }
          return String(value);
        },
      })),
    [columns],
  );

  const data = useMemo(
    () =>
      rows.map((row) => {
        const record: Record<string, unknown> = {};
        columns.forEach((col, index) => {
          record[col] = row[index] ?? null;
        });
        return record;
      }),
    [columns, rows],
  );

  const table = useTable({
    features: dataTableFeatures,
    data,
    columns: columnDefs,

    onSortingChange: setSorting,
    state: { sorting },
    initialState: { pagination: { pageIndex: 0, pageSize: 10 } },
  });

  const handleDownloadCsv = useCallback(() => {
    const headerRow = columns.map(toCsvValue).join(",");
    const dataRows = rows.map((row) => row.map(toCsvValue).join(","));
    const csv = [headerRow, ...dataRows].join("\n");
    saveFile(new Blob([csv], { type: "text/csv" }), `${title ?? "query_results"}.csv`);
  }, [columns, rows, title]);

  if (columns.length === 0) {
    return <p className={"text-sm text-muted-foreground"}>No results.</p>;
  }

  return (
    <div className={"flex flex-col gap-2"}>
      <div className={"flex items-center justify-between"}>
        {title && <span className={"text-sm font-medium"}>{title}</span>}
        <Button className={"ml-auto"} onClick={handleDownloadCsv} size={"sm"} variant={"ghost"}>
          <DownloadIcon data-icon={"inline-start"} />
          CSV
        </Button>
      </div>

      <div className={"rounded-md border"}>
        <Table>
          <TableHeader>
            {table.getHeaderGroups().map((headerGroup) => (
              <TableRow key={headerGroup.id}>
                {headerGroup.headers.map((header) => (
                  <TableHead className={cn(numericColumns.has(header.column.id) && "text-right")} key={header.id}>
                    <Button
                      className={cn("font-mono text-xs", numericColumns.has(header.column.id) ? "-mr-2" : "-ml-2.5")}
                      onClick={header.column.getToggleSortingHandler()}
                      size={"sm"}
                      variant={"ghost"}
                    >
                      {flexRender(header.column.columnDef.header, header.getContext())}
                      {header.column.getIsSorted() === "asc" && (
                        <ArrowUpIcon className={"text-primary"} data-icon={"inline-end"} />
                      )}
                      {header.column.getIsSorted() === "desc" && (
                        <ArrowDownIcon className={"text-primary"} data-icon={"inline-end"} />
                      )}
                    </Button>
                  </TableHead>
                ))}
              </TableRow>
            ))}
          </TableHeader>
          <TableBody>
            {table.getRowModel().rows.length === 0 ? (
              <TableRow>
                <TableCell className={"text-center text-muted-foreground"} colSpan={columns.length}>
                  No data.
                </TableCell>
              </TableRow>
            ) : (
              table.getRowModel().rows.map((row) => (
                <TableRow key={row.id}>
                  {row.getVisibleCells().map((cell) => (
                    <TableCell
                      className={cn(
                        "font-mono text-xs",
                        numericColumns.has(cell.column.id) && "text-right tabular-nums",
                      )}
                      key={cell.id}
                    >
                      {flexRender(cell.column.columnDef.cell, cell.getContext())}
                    </TableCell>
                  ))}
                </TableRow>
              ))
            )}
          </TableBody>
        </Table>
      </div>

      <div className={"flex items-center justify-between"}>
        <span className={"text-xs text-muted-foreground tabular-nums"}>{plural(rows.length, "row")}</span>
        {table.getPageCount() > 1 && (
          <div className={"flex items-center gap-1"}>
            <Button
              aria-label={"Previous Page"}
              disabled={!table.getCanPreviousPage()}
              onClick={() => table.previousPage()}
              size={"icon-sm"}
              variant={"outline"}
            >
              <ChevronLeftIcon />
            </Button>
            <span className={"px-2 text-xs text-muted-foreground tabular-nums"}>
              {table.store.state.pagination.pageIndex + 1} / {Math.max(table.getPageCount(), 1)}
            </span>
            <Button
              aria-label={"Next Page"}
              disabled={!table.getCanNextPage()}
              onClick={() => table.nextPage()}
              size={"icon-sm"}
              variant={"outline"}
            >
              <ChevronRightIcon />
            </Button>
          </div>
        )}
      </div>
    </div>
  );
}
