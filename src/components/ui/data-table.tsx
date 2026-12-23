import {
  type Column,
  type ColumnDef,
  type ColumnFiltersState,
  type ColumnVisibilityState,
  createFacetedRowModel,
  createFacetedUniqueValues,
  createFilteredRowModel,
  createPaginatedRowModel,
  createSortedRowModel,
  filterFns,
  flexRender,
  type PaginationState,
  type Row,
  type RowData,
  type RowSelectionState,
  sortFns,
  type SortingState,
  stockFeatures,
  type Table as TanstackTable,
  tableFeatures,
  useTable,
} from "@tanstack/react-table";
import {
  ArrowDownIcon,
  ArrowUpIcon,
  ChevronLeftIcon,
  ChevronRightIcon,
  ChevronsLeftIcon,
  ChevronsRightIcon,
  ChevronsUpDownIcon,
  Settings2Icon,
} from "lucide-react";
import type * as React from "react";

import { Button } from "#/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuTrigger,
} from "#/components/ui/dropdown-menu";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "#/components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "#/components/ui/table";
import { useGridNavigation } from "#/hooks/use-grid-navigation";
import { cn } from "#/lib/utils";

export const dataTableFeatures = tableFeatures({
  ...stockFeatures,
  facetedRowModel: createFacetedRowModel(),
  facetedUniqueValues: createFacetedUniqueValues(),
  filteredRowModel: createFilteredRowModel(),
  paginatedRowModel: createPaginatedRowModel(),
  sortedRowModel: createSortedRowModel(),
  filterFns,
  sortFns,
});
export type DataTableFeatures = typeof dataTableFeatures;

declare module "@tanstack/react-table" {
  interface ColumnMeta<
    in out TFeatures extends import("@tanstack/react-table").TableFeatures,
    in out TData extends RowData,
    TValue extends import("@tanstack/react-table").CellData = import("@tanstack/react-table").CellData,
  > {
    align?: "right";
    label?: string;
  }
}

interface DataTableProps<TData extends RowData> {
  columns: ColumnDef<DataTableFeatures, TData>[];
  data: TData[];
  pageCount?: number;
  toolbar?: (table: TanstackTable<DataTableFeatures, TData>) => React.ReactNode;
  state?: {
    sorting?: SortingState;
    columnFilters?: ColumnFiltersState;
    columnVisibility?: ColumnVisibilityState;
    rowSelection?: RowSelectionState;
    pagination?: PaginationState;
  };
  onPaginationChange?: (updater: PaginationState | ((prev: PaginationState) => PaginationState)) => void;
  onSortingChange?: (updater: SortingState | ((prev: SortingState) => SortingState)) => void;
  onColumnFiltersChange?: (updater: ColumnFiltersState | ((prev: ColumnFiltersState) => ColumnFiltersState)) => void;
  onColumnVisibilityChange?: (
    updater: ColumnVisibilityState | ((prev: ColumnVisibilityState) => ColumnVisibilityState),
  ) => void;
  onRowSelectionChange?: (updater: RowSelectionState | ((prev: RowSelectionState) => RowSelectionState)) => void;
  manualPagination?: boolean;
  manualSorting?: boolean;
  manualFiltering?: boolean;
  enableRowSelection?: boolean | ((row: Row<DataTableFeatures, TData>) => boolean);
  enableSorting?: boolean;
  enableColumnFilters?: boolean;
  enableHiding?: boolean;
  getRowId?: (row: TData, index: number, parent?: Row<DataTableFeatures, TData>) => string;
  className?: string;
  /** Shown in place of the rows when there are none. */
  empty?: React.ReactNode;
  /** Names the table and makes it a keyboard grid. Every header and cell must hold one button. */
  gridLabel?: string;
}

function DataTable<TData extends RowData>({
  columns,
  data,
  pageCount,
  toolbar,
  state,
  onPaginationChange,
  onSortingChange,
  onColumnFiltersChange,
  onColumnVisibilityChange,
  onRowSelectionChange,
  manualPagination = false,
  manualSorting = false,
  manualFiltering = false,
  enableRowSelection = false,
  enableSorting = true,
  enableColumnFilters = true,
  enableHiding = true,
  getRowId,
  className,
  empty = "No results.",
  gridLabel,
}: DataTableProps<TData>) {
  const table = useTable({
    features: dataTableFeatures,
    data,
    columns,
    pageCount,
    state,
    onPaginationChange,
    onSortingChange,
    onColumnFiltersChange,
    onColumnVisibilityChange,
    onRowSelectionChange,
    manualPagination,
    manualSorting,
    manualFiltering,
    enableRowSelection,
    enableSorting,
    enableColumnFilters,
    enableHiding,
    getRowId,
  });

  const isGrid = gridLabel !== undefined;
  const cellRole = isGrid ? "gridcell" : undefined;
  const gridNavigation = useGridNavigation(isGrid);

  return (
    <div className={cn("flex flex-col gap-4", className)}>
      {toolbar?.(table)}
      <div className="overflow-hidden rounded-md border">
        {/* The table scrolls inside its frame on larger screens, so the column names stay in view. */}
        <Table
          aria-label={gridLabel}
          containerClassName="md:max-h-[calc(100dvh-14rem)] md:scroll-pt-12 md:overflow-y-auto"
          role={isGrid ? "grid" : undefined}
          {...gridNavigation}
        >
          <TableHeader className="sticky top-0 z-10 bg-background shadow-[inset_0_-1px_0_var(--border)]">
            {table.getHeaderGroups().map((headerGroup) => (
              <TableRow key={headerGroup.id}>
                {headerGroup.headers.map((header) => (
                  <TableHead
                    aria-sort={
                      header.column.getIsSorted() === "asc"
                        ? "ascending"
                        : header.column.getIsSorted() === "desc"
                          ? "descending"
                          : undefined
                    }
                    className={cn(header.column.columnDef.meta?.align === "right" && "text-right")}
                    key={header.id}
                  >
                    {header.isPlaceholder ? null : flexRender(header.column.columnDef.header, header.getContext())}
                  </TableHead>
                ))}
              </TableRow>
            ))}
          </TableHeader>
          <TableBody>
            {table.getRowModel().rows.length > 0 ? (
              table.getRowModel().rows.map((row) => (
                <TableRow data-state={row.getIsSelected() && "selected"} key={row.id}>
                  {row.getVisibleCells().map((cell) => (
                    <TableCell
                      className={cn(cell.column.columnDef.meta?.align === "right" && "text-right tabular-nums")}
                      key={cell.id}
                      role={cellRole}
                    >
                      {flexRender(cell.column.columnDef.cell, cell.getContext())}
                    </TableCell>
                  ))}
                </TableRow>
              ))
            ) : (
              <TableRow>
                <TableCell className="h-24 text-center text-muted-foreground" colSpan={columns.length} role={cellRole}>
                  {empty}
                </TableCell>
              </TableRow>
            )}
          </TableBody>
        </Table>
      </div>
      <DataTablePagination table={table} />
    </div>
  );
}

function DataTableColumnHeader<TData extends RowData>({
  column,
  title,
  className,
}: {
  column: Column<DataTableFeatures, TData>;
  title: string;
  className?: string;
}) {
  if (!column.getCanSort()) {
    return <div className={cn(className)}>{title}</div>;
  }

  const isRightAligned = column.columnDef.meta?.align === "right";

  return (
    <div className={cn("flex items-center", isRightAligned && "justify-end", className)}>
      <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <Button className={cn("px-1.5 text-xs", isRightAligned ? "-mr-1.5" : "-ml-1.5")} size="sm" variant="ghost">
            {title}
            {column.getIsSorted() === "desc" ? (
              <ArrowDownIcon className="text-primary" data-icon="inline-end" />
            ) : column.getIsSorted() === "asc" ? (
              <ArrowUpIcon className="text-primary" data-icon="inline-end" />
            ) : (
              <ChevronsUpDownIcon className="text-muted-foreground" data-icon="inline-end" />
            )}
          </Button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="start">
          <DropdownMenuCheckboxItem
            checked={column.getIsSorted() === "asc"}
            onClick={() => column.toggleSorting(false)}
          >
            <ArrowUpIcon className="mr-2 size-3.5 text-muted-foreground/70" />
            Ascending
          </DropdownMenuCheckboxItem>
          <DropdownMenuCheckboxItem
            checked={column.getIsSorted() === "desc"}
            onClick={() => column.toggleSorting(true)}
          >
            <ArrowDownIcon className="mr-2 size-3.5 text-muted-foreground/70" />
            Descending
          </DropdownMenuCheckboxItem>
          {column.getIsSorted() && (
            <DropdownMenuCheckboxItem checked={false} onClick={() => column.clearSorting()}>
              <ChevronsUpDownIcon className="mr-2 size-3.5 text-muted-foreground/70" />
              Reset
            </DropdownMenuCheckboxItem>
          )}
        </DropdownMenuContent>
      </DropdownMenu>
    </div>
  );
}

function DataTablePagination<TData extends RowData>({ table }: { table: TanstackTable<DataTableFeatures, TData> }) {
  return (
    <div className="flex flex-wrap items-center gap-3 sm:justify-end">
      <div className="flex flex-1 items-center justify-between gap-x-4 sm:flex-none sm:gap-x-6">
        <div className="flex items-center gap-2">
          <p className="text-sm whitespace-nowrap text-muted-foreground max-sm:sr-only" id="rows-per-page">
            Rows per Page
          </p>
          <Select
            onValueChange={(value) => {
              table.setPageSize(Number(value));
            }}
            value={`${table.store.state.pagination.pageSize}`}
          >
            <SelectTrigger aria-labelledby="rows-per-page" className="h-8 w-[70px]">
              <SelectValue placeholder={table.store.state.pagination.pageSize} />
            </SelectTrigger>
            <SelectContent side="top">
              {[10, 20, 30, 40, 50].map((pageSize) => (
                <SelectItem key={pageSize} value={`${pageSize}`}>
                  {pageSize}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        <div className="text-sm whitespace-nowrap tabular-nums">
          Page {table.store.state.pagination.pageIndex + 1} of {Math.max(table.getPageCount(), 1)}
        </div>
        <div className="flex items-center gap-2">
          <Button
            className="hidden size-8 lg:flex"
            disabled={!table.getCanPreviousPage()}
            onClick={() => table.setPageIndex(0)}
            size="icon"
            variant="outline"
          >
            <span className="sr-only">First Page</span>
            <ChevronsLeftIcon />
          </Button>
          <Button
            className="size-8"
            disabled={!table.getCanPreviousPage()}
            onClick={() => table.previousPage()}
            size="icon"
            variant="outline"
          >
            <span className="sr-only">Previous Page</span>
            <ChevronLeftIcon />
          </Button>
          <Button
            className="size-8"
            disabled={!table.getCanNextPage()}
            onClick={() => table.nextPage()}
            size="icon"
            variant="outline"
          >
            <span className="sr-only">Next Page</span>
            <ChevronRightIcon />
          </Button>
          <Button
            className="hidden size-8 lg:flex"
            disabled={!table.getCanNextPage()}
            onClick={() => table.setPageIndex(table.getPageCount() - 1)}
            size="icon"
            variant="outline"
          >
            <span className="sr-only">Last Page</span>
            <ChevronsRightIcon />
          </Button>
        </div>
      </div>
    </div>
  );
}

function DataTableViewOptions<TData extends RowData>({
  table,
  label = "View",
  className,
}: {
  table: TanstackTable<DataTableFeatures, TData>;
  label?: string;
  className?: string;
}) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button className={cn("ml-auto", className)} size="sm" variant="outline">
          <Settings2Icon />
          {label}
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        {table
          .getAllColumns()
          .filter((column) => typeof column.accessorFn !== "undefined" && column.getCanHide())
          .map((column) => {
            return (
              <DropdownMenuCheckboxItem
                checked={column.getIsVisible()}
                key={column.id}
                onCheckedChange={(value) => column.toggleVisibility(!!value)}
              >
                {column.columnDef.meta?.label ?? column.id}
              </DropdownMenuCheckboxItem>
            );
          })}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

export { DataTable, DataTableColumnHeader, DataTablePagination, DataTableViewOptions };
