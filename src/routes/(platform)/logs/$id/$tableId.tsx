import { createFileRoute, Link } from "@tanstack/react-router";
import type { ColumnDef, ColumnVisibilityState, PaginationState, SortingState } from "@tanstack/react-table";
import { format } from "date-fns";
import {
  AlertTriangleIcon,
  ChevronDownIcon,
  DownloadIcon,
  FileSpreadsheetIcon,
  FileTextIcon,
  InfoIcon,
  ListFilterIcon,
  RefreshCwIcon,
  TableIcon,
  XIcon,
} from "lucide-react";
import { useCallback, useEffect, useMemo, useState } from "react";
import { toast } from "sonner";

import { Alert, AlertDescription, AlertTitle } from "#/components/ui/alert";
import { Button } from "#/components/ui/button";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "#/components/ui/collapsible";
import {
  DataTable,
  DataTableColumnHeader,
  type DataTableFeatures,
  DataTableViewOptions,
} from "#/components/ui/data-table";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "#/components/ui/dialog";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "#/components/ui/dropdown-menu";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "#/components/ui/empty";
import { Input } from "#/components/ui/input";
import { Label } from "#/components/ui/label";
import { Skeleton } from "#/components/ui/skeleton";
import { Spinner } from "#/components/ui/spinner";
import { saveFile } from "#/lib/download";
import {
  downloadFilteredTable,
  downloadLogFile,
  downloadTableCsv,
  downloadTableXlsx,
  generateTableSummary,
  getLogGroup,
  getTableSummary,
  listLogFiles,
  listLogProcesses,
  type LogFile,
  type LogGroup,
  type LogProcess,
  type TableSummaryResponse,
} from "#/lib/logs";
import { cn } from "#/lib/utils";
import { PageHeader } from "#/routes/(platform)/-components/page-header";
import { InsightList } from "#/routes/(platform)/logs/-components/insight-list";
import { filterRows, parseLogTime } from "#/routes/(platform)/logs/-components/row-filters";
import { SeverityBadge } from "#/routes/(platform)/logs/-components/severity-badge";
import { TableDetailsDialog } from "#/routes/(platform)/logs/-components/table-details-dialog";
import {
  formatFileSize,
  getTableDisplayName,
  inferTablesFromProcesses,
  plural,
  type TableSummary,
} from "#/routes/(platform)/logs/-components/table-summaries";

const FILTER_LABEL_CLASS_NAME = "flex-col items-start gap-1.5 text-xs font-normal text-muted-foreground";

export const Route = createFileRoute("/(platform)/logs/$id/$tableId")({
  head: () => ({ meta: [{ title: "Table - Logdog" }] }),
  component: LogTablePage,
});

function LogTablePage() {
  const { id, tableId } = Route.useParams();

  const [group, setGroup] = useState<LogGroup | null>(null);
  const [files, setFiles] = useState<LogFile[]>([]);
  const [processes, setProcesses] = useState<LogProcess[]>([]);

  const [entryLoading, setEntryLoading] = useState(false);
  const [filesLoading, setFilesLoading] = useState(false);
  const [processesLoading, setProcessesLoading] = useState(false);

  const [entryError, setEntryError] = useState<string | null>(null);
  const [filesError, setFilesError] = useState<string | null>(null);
  const [processesError, setProcessesError] = useState<string | null>(null);

  const [isDetailsOpen, setIsDetailsOpen] = useState(false);
  const [downloadingFormat, setDownloadingFormat] = useState<string | null>(null);

  const fetchGroup = useCallback(async () => {
    setEntryLoading(true);
    setEntryError(null);
    try {
      const nextGroup = await getLogGroup(id);
      setGroup(nextGroup);
    } catch (error) {
      setEntryError(error instanceof Error ? error.message : "Could not load the log group.");
    } finally {
      setEntryLoading(false);
    }
  }, [id]);

  const fetchFiles = useCallback(async () => {
    setFilesLoading(true);
    setFilesError(null);
    try {
      const nextFiles = await listLogFiles(id);
      setFiles(nextFiles);
    } catch (error) {
      setFilesError(error instanceof Error ? error.message : "Could not load the files.");
    } finally {
      setFilesLoading(false);
    }
  }, [id]);

  const fetchProcesses = useCallback(async () => {
    setProcessesLoading(true);
    setProcessesError(null);
    try {
      const nextProcesses = await listLogProcesses(id);
      setProcesses(nextProcesses);
    } catch (error) {
      setProcessesError(error instanceof Error ? error.message : "Could not load the table data.");
    } finally {
      setProcessesLoading(false);
    }
  }, [id]);

  useEffect(() => {
    void Promise.all([fetchGroup(), fetchFiles(), fetchProcesses()]);
  }, [fetchGroup, fetchFiles, fetchProcesses]);

  const tables = useMemo(() => inferTablesFromProcesses(files, processes), [files, processes]);

  const table = useMemo(() => tables.find((tableItem) => tableItem.id === tableId) ?? null, [tableId, tables]);

  const onDownload = useCallback(
    async (format: "original" | "csv" | "xlsx") => {
      if (table === null) {
        return;
      }

      if (format === "original" && table.sourceFile === null) {
        return;
      }

      setDownloadingFormat(format);
      try {
        let blob: Blob;
        let filename: string;

        if (format === "original" && table.sourceFile !== null) {
          blob = await downloadLogFile(id, table.sourceFile.id);
          filename = table.sourceFile.name;
        } else if (format === "csv") {
          blob = await downloadTableCsv(id, table.id);
          filename = `${table.name}.csv`;
        } else {
          blob = await downloadTableXlsx(id, table.id);
          filename = `${table.name}.xlsx`;
        }

        saveFile(blob, filename);
      } catch (error) {
        toast.error(error instanceof Error ? error.message : "Could not download the table.");
      } finally {
        setDownloadingFormat(null);
      }
    },
    [id, table],
  );

  const hasLoadingState = entryLoading || filesLoading || processesLoading;
  const hasRequestError = entryError !== null || filesError !== null || processesError !== null;

  return (
    <div className={"flex h-full flex-col"}>
      <PageHeader
        breadcrumbs={
          group !== null
            ? [
                { label: "Logs", href: "/logs" },
                { label: group.name, href: `/logs/${id}` },
                ...(table !== null ? [{ label: getTableDisplayName(table) }] : []),
              ]
            : [{ label: "Logs", href: "/logs" }]
        }
        loading={entryLoading}
      >
        {!hasLoadingState && !hasRequestError && table !== null && (
          <div className={"flex items-center gap-2"}>
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button
                  aria-label={"Download Table"}
                  disabled={downloadingFormat !== null}
                  size={"icon-sm"}
                  variant={"ghost"}
                >
                  {downloadingFormat !== null ? <Spinner /> : <DownloadIcon />}
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align={"end"} className={"w-56"}>
                {table.sourceFile !== null && (
                  <DropdownMenuItem onClick={() => void onDownload("original")}>
                    <FileTextIcon />
                    Original File
                  </DropdownMenuItem>
                )}
                <DropdownMenuItem onClick={() => void onDownload("csv")}>
                  <TableIcon />
                  CSV Spreadsheet
                </DropdownMenuItem>
                <DropdownMenuItem onClick={() => void onDownload("xlsx")}>
                  <FileSpreadsheetIcon />
                  Excel Spreadsheet
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
            <Button
              aria-label={"Show Table Details"}
              onClick={() => setIsDetailsOpen(true)}
              size={"icon-sm"}
              variant={"ghost"}
            >
              <InfoIcon />
            </Button>
          </div>
        )}
      </PageHeader>

      <div className={"flex min-w-0 flex-1 flex-col gap-4 p-4"}>
        {hasLoadingState && (
          <div className={"flex flex-col gap-4"}>
            <div className={"flex flex-col gap-2"}>
              <Skeleton className={"h-6 w-56 max-w-full"} />
              <Skeleton className={"h-4 w-80 max-w-full"} />
            </div>
            <Skeleton className={"h-24 w-full"} />
            <Skeleton className={"h-9 w-full"} />
            <Skeleton className={"h-96 w-full"} />
          </div>
        )}

        {!hasLoadingState && hasRequestError && (
          <div className={"flex flex-col items-start gap-3"}>
            {entryError !== null && (
              <Alert variant={"destructive"}>
                <AlertTitle>Could Not Load the Log Group</AlertTitle>
                <AlertDescription>{entryError}</AlertDescription>
              </Alert>
            )}
            {filesError !== null && (
              <Alert variant={"destructive"}>
                <AlertTitle>Could Not Load the Files</AlertTitle>
                <AlertDescription>{filesError}</AlertDescription>
              </Alert>
            )}
            {processesError !== null && (
              <Alert variant={"destructive"}>
                <AlertTitle>Could Not Load the Table Data</AlertTitle>
                <AlertDescription>{processesError}</AlertDescription>
              </Alert>
            )}
            <Button
              onClick={() => void Promise.all([fetchGroup(), fetchFiles(), fetchProcesses()])}
              size={"sm"}
              variant={"outline"}
            >
              Try Again
            </Button>
          </div>
        )}

        {!hasLoadingState && !hasRequestError && table === null && (
          <Empty className={"border"}>
            <EmptyHeader>
              <EmptyMedia variant={"icon"}>
                <TableIcon />
              </EmptyMedia>
              <EmptyTitle>Table Not Found</EmptyTitle>
              <EmptyDescription>The selected table is no longer available for this log group.</EmptyDescription>
            </EmptyHeader>
            <Button asChild size={"sm"} variant={"outline"}>
              <Link params={{ id }} to={"/logs/$id"}>
                Back to Log Group
              </Link>
            </Button>
          </Empty>
        )}

        {!hasLoadingState && !hasRequestError && table !== null && (
          <div className={"flex min-w-0 flex-col gap-4"}>
            <div className={"flex flex-col gap-1"}>
              <h2 className={"text-lg leading-snug font-semibold wrap-anywhere"}>{table.name}</h2>
              <ul className={"flex flex-wrap gap-x-4 gap-y-0.5 text-sm text-muted-foreground tabular-nums"}>
                {table.sourceFile !== null ? (
                  <>
                    <li className={"font-mono text-[13px] leading-5 wrap-anywhere"}>{table.sourceFile.name}</li>
                    <li>{formatFileSize(table.sourceFile.size)}</li>
                    <li>Uploaded {format(new Date(table.sourceFile.created_at), "MMM d, yyyy 'at' h:mm a")}</li>
                  </>
                ) : (
                  <li>Source file unknown</li>
                )}
                <li>
                  {plural(table.rowCount, "row")}, {plural(table.columns.length, "column")}
                </li>
              </ul>
            </div>

            <AITableSummary entryId={id} tableName={table.id} />

            <TableRowsDataTable entryId={id} table={table} />

            {isDetailsOpen && <TableDetailsDialog onClose={() => setIsDetailsOpen(false)} table={table} />}
          </div>
        )}
      </div>
    </div>
  );
}

function AITableSummary({ entryId, tableName }: { entryId: string; tableName: string }) {
  const [summary, setSummary] = useState<TableSummaryResponse | null>(null);
  const [isLoading, setIsLoading] = useState(true);
  const [isGenerating, setIsGenerating] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [isOpen, setIsOpen] = useState(false);

  const fetchCachedSummary = useCallback(async () => {
    setIsLoading(true);
    setError(null);
    try {
      const cached = await getTableSummary(entryId, tableName);
      if (cached !== null) {
        setSummary(cached);
        setIsLoading(false);
        return true;
      }
      return false;
    } catch {
      setError(null); // Don't surface GET errors, just try generating
      return false;
    } finally {
      setIsLoading(false);
    }
  }, [entryId, tableName]);

  const generate = useCallback(async () => {
    setIsGenerating(true);
    setError(null);
    try {
      const result = await generateTableSummary(entryId, tableName);
      setSummary(result);
    } catch (err) {
      const message = err instanceof Error ? err.message : "Could not generate the summary.";
      setError(message);
    } finally {
      setIsGenerating(false);
    }
  }, [entryId, tableName]);

  useEffect(() => {
    let cancelled = false;
    const load = async () => {
      const found = await fetchCachedSummary();
      if (!found && !cancelled) {
        await generate();
      }
    };
    void load();
    return () => {
      cancelled = true;
    };
  }, [fetchCachedSummary, generate]);

  const handleRegenerate = useCallback(() => {
    void generate();
  }, [generate]);

  // Loading state
  if (isLoading || (isGenerating && summary === null)) {
    return (
      <section aria-busy className={"flex flex-col gap-3 rounded-md border p-4"}>
        <div className={"flex h-8 items-center gap-2"}>
          <h3 className={"text-sm font-medium"}>AI Summary</h3>
          <Spinner className={"size-4 text-muted-foreground"} />
        </div>
        <div className={"flex flex-col gap-2"}>
          <Skeleton className={"h-4 w-full max-w-prose"} />
          <Skeleton className={"h-4 w-3/4 max-w-md"} />
        </div>
      </section>
    );
  }

  // Error state (only shown if we have no summary at all)
  if (error !== null && summary === null) {
    return (
      <Alert>
        <AlertTriangleIcon className={"text-destructive!"} />
        <AlertTitle>Could Not Generate the AI Summary</AlertTitle>
        <AlertDescription className={"flex flex-col items-start gap-3"}>
          {error}
          <Button disabled={isGenerating} onClick={handleRegenerate} size={"sm"} variant={"outline"}>
            {isGenerating ? <Spinner data-icon={"inline-start"} /> : <RefreshCwIcon data-icon={"inline-start"} />}
            Try Again
          </Button>
        </AlertDescription>
      </Alert>
    );
  }

  if (summary === null) {
    return null;
  }

  const hasDetails =
    summary.key_observations.length + summary.errors_or_anomalies.length + summary.next_actions.length > 0;

  // The summary stays short, so the rows below it are in reach. The findings open on request.
  return (
    <Collapsible asChild onOpenChange={setIsOpen} open={isOpen}>
      <section className={"flex flex-col gap-2 rounded-md border p-4"}>
        <div className={"flex items-center gap-3"}>
          <h3 className={"text-sm font-medium"}>AI Summary</h3>
          <SeverityBadge severity={summary.severity} />
          <Button
            aria-label={"Regenerate Summary"}
            className={"ml-auto"}
            disabled={isGenerating}
            onClick={handleRegenerate}
            size={"icon-sm"}
            type={"button"}
            variant={"ghost"}
          >
            {isGenerating ? <Spinner /> : <RefreshCwIcon />}
          </Button>
        </div>
        <p className={"max-w-prose text-sm leading-relaxed"}>{summary.summary}</p>

        {hasDetails && (
          <>
            <CollapsibleContent>
              <div className={"grid gap-x-8 gap-y-4 py-2 lg:grid-cols-3"}>
                <InsightList items={summary.key_observations} title={"Key Observations"} />
                <InsightList items={summary.errors_or_anomalies} title={"Errors and Anomalies"} />
                <InsightList items={summary.next_actions} title={"Next Actions"} />
              </div>
            </CollapsibleContent>
            <CollapsibleTrigger asChild>
              <Button className={"-ml-2.5 self-start text-muted-foreground"} size={"sm"} variant={"ghost"}>
                {isOpen ? "Hide Details" : "Show Details"}
                <ChevronDownIcon
                  className={cn("transition-transform", isOpen && "rotate-180")}
                  data-icon={"inline-end"}
                />
              </Button>
            </CollapsibleTrigger>
          </>
        )}
      </section>
    </Collapsible>
  );
}

function TableRowsDataTable({ table, entryId }: { table: TableSummary; entryId: string }) {
  const columnKeys = useMemo(() => {
    const keys = new Set(table.columns.map((column) => column.name));
    for (const row of table.rows) {
      for (const key of Object.keys(row)) {
        keys.add(key);
      }
    }
    return [...keys];
  }, [table.columns, table.rows]);

  const [sorting, setSorting] = useState<SortingState>([]);
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });
  const defaultColumnVisibility = useMemo(
    () => getDefaultColumnVisibility(columnKeys, table.rows),
    [columnKeys, table.rows],
  );
  const [columnVisibility, setColumnVisibility] = useState<ColumnVisibilityState>(defaultColumnVisibility);
  const [cellPreview, setCellPreview] = useState<CellPreview | null>(null);
  const [searchText, setSearchText] = useState("");
  const [timestampFrom, setTimestampFrom] = useState("");
  const [timestampTo, setTimestampTo] = useState("");
  const [fieldFilters, setFieldFilters] = useState<Record<string, string>>({});
  const [isExportingFiltered, setIsExportingFiltered] = useState(false);
  const [areFiltersOpen, setAreFiltersOpen] = useState(false);

  useEffect(() => {
    setColumnVisibility(defaultColumnVisibility);
  }, [defaultColumnVisibility]);

  useEffect(() => {
    const currentTableId = table.id;
    if (currentTableId === "") {
      return;
    }
    setSearchText("");
    setTimestampFrom("");
    setTimestampTo("");
    setFieldFilters({});
    setPagination({ pageIndex: 0, pageSize: 20 });
  }, [table.id]);

  const filterableFieldKeys = useMemo(() => {
    const preferred = ["tool_id", "tool", "chamber_id", "wafer_id", "lot_id"];
    return preferred.filter((key) => columnKeys.includes(key));
  }, [columnKeys]);

  const filteredRows = useMemo(
    () => filterRows(table.rows, { search: searchText, fields: fieldFilters, from: timestampFrom, to: timestampTo }),
    [fieldFilters, searchText, table.rows, timestampFrom, timestampTo],
  );

  const activeFilterCount = [timestampFrom, timestampTo, ...Object.values(fieldFilters)].filter(
    (value) => value.trim() !== "",
  ).length;
  const isFiltered = activeFilterCount > 0 || searchText.trim() !== "";

  const clearFilters = useCallback(() => {
    setSearchText("");
    setTimestampFrom("");
    setTimestampTo("");
    setFieldFilters({});
  }, []);

  const onChangeFieldFilter = useCallback((field: string, value: string) => {
    setFieldFilters((previous) => ({
      ...previous,
      [field]: value,
    }));
  }, []);

  const exportFiltered = useCallback(
    async (format: "csv" | "json") => {
      setIsExportingFiltered(true);
      try {
        const blob = await downloadFilteredTable(entryId, table.id, {
          format,
          search: searchText,
          field_filters: fieldFilters,
          timestamp_from: parseLogTime(timestampFrom)?.toISOString(),
          timestamp_to: parseLogTime(timestampTo)?.toISOString(),
        });
        const filename = `${table.name}.filtered.${format}`;
        saveFile(blob, filename);
      } catch (error) {
        toast.error(error instanceof Error ? error.message : "Could not export the filtered rows.");
      } finally {
        setIsExportingFiltered(false);
      }
    },
    [entryId, fieldFilters, searchText, table.id, table.name, timestampFrom, timestampTo],
  );

  const numericKeys = useMemo(
    () => new Set(columnKeys.filter((key) => isNumericColumn(key, table.rows))),
    [columnKeys, table.rows],
  );

  const columns = useMemo<ColumnDef<DataTableFeatures, Record<string, unknown>>[]>(() => {
    return columnKeys.map((key) => ({
      id: key,
      accessorKey: key,
      meta: { label: key, align: numericKeys.has(key) ? "right" : undefined },
      header: ({ column }) => <DataTableColumnHeader column={column} title={key} />,
      cell: ({ getValue, row }) => {
        const value = getValue();
        const displayValue = formatTableCellValue(value);
        const isEmptyValue = value === null || value === undefined;

        return (
          <button
            className={cn(
              "block max-w-[36ch] cursor-pointer truncate rounded-sm text-left font-mono text-xs outline-none hover:underline focus-visible:ring-3 focus-visible:ring-ring/50",
              numericKeys.has(key) && "ml-auto",
              isEmptyValue ? "text-muted-foreground" : getLevelClassName(key, displayValue),
            )}
            onClick={(event) =>
              setCellPreview({
                title: `${key}, row ${row.index + 1}`,
                value,
                opener: event.currentTarget,
              })
            }
            title={displayValue}
            type={"button"}
          >
            {displayValue}
          </button>
        );
      },
      enableHiding: true,
      enableSorting: true,
    }));
  }, [columnKeys, numericKeys]);

  if (table.rows.length === 0) {
    return (
      <Empty className={"border"}>
        <EmptyHeader>
          <EmptyMedia variant={"icon"}>
            <TableIcon />
          </EmptyMedia>
          <EmptyTitle>No Rows</EmptyTitle>
          <EmptyDescription>This table has no rows.</EmptyDescription>
        </EmptyHeader>
      </Empty>
    );
  }

  return (
    <>
      <DataTable
        columns={columns}
        data={filteredRows}
        gridLabel={getTableDisplayName(table)}
        empty={
          <span className={"flex flex-col items-center gap-3 py-6"}>
            No rows match these filters.
            <Button onClick={clearFilters} size={"sm"} variant={"outline"}>
              Clear Filters
            </Button>
          </span>
        }
        onColumnVisibilityChange={setColumnVisibility}
        onPaginationChange={setPagination}
        onSortingChange={setSorting}
        state={{ sorting, columnVisibility, pagination }}
        toolbar={(reactTable) => (
          <div className={"flex flex-col gap-3"}>
            <div className={"flex flex-wrap items-center gap-2"}>
              <Input
                aria-label={"Search Table"}
                className={"h-8 min-w-0 flex-1 md:max-w-72"}
                onChange={(event) => setSearchText(event.target.value)}
                placeholder={"Search Table"}
                type={"search"}
                value={searchText}
              />
              <Button
                aria-controls={"table-filters"}
                aria-expanded={areFiltersOpen}
                className={"md:hidden"}
                onClick={() => setAreFiltersOpen((open) => !open)}
                size={"sm"}
                variant={"outline"}
              >
                <ListFilterIcon data-icon={"inline-start"} />
                Filters{activeFilterCount > 0 && ` (${activeFilterCount})`}
              </Button>
              <div className={"flex items-center gap-2 max-md:w-full md:ml-auto"}>
                <p aria-live={"polite"} className={"mr-auto text-sm text-muted-foreground tabular-nums md:mr-2"}>
                  {isFiltered
                    ? `${filteredRows.length.toLocaleString("en-US")} of ${plural(table.rows.length, "row")}`
                    : plural(table.rows.length, "row")}
                </p>
                <DropdownMenu>
                  <DropdownMenuTrigger asChild>
                    <Button disabled={isExportingFiltered} size={"sm"} variant={"outline"}>
                      {isExportingFiltered ? (
                        <Spinner data-icon={"inline-start"} />
                      ) : (
                        <DownloadIcon data-icon={"inline-start"} />
                      )}
                      <span>
                        Export<span className={"max-sm:sr-only"}> Filtered</span>
                      </span>
                      <ChevronDownIcon data-icon={"inline-end"} />
                    </Button>
                  </DropdownMenuTrigger>
                  <DropdownMenuContent align={"end"}>
                    <DropdownMenuItem onClick={() => void exportFiltered("csv")}>CSV</DropdownMenuItem>
                    <DropdownMenuItem onClick={() => void exportFiltered("json")}>JSON</DropdownMenuItem>
                  </DropdownMenuContent>
                </DropdownMenu>
                <DataTableViewOptions className={"ml-0"} label={"Columns"} table={reactTable} />
              </div>
            </div>

            <div
              className={cn(
                "grid grid-cols-1 gap-3 md:flex md:flex-wrap md:items-end",
                !areFiltersOpen && "max-md:hidden",
              )}
              id={"table-filters"}
            >
              {filterableFieldKeys.map((fieldKey) => (
                <Label className={FILTER_LABEL_CLASS_NAME} key={fieldKey}>
                  <span className={"font-mono"}>{fieldKey}</span>
                  <Input
                    className={"h-8 text-foreground md:w-36"}
                    onChange={(event) => onChangeFieldFilter(fieldKey, event.target.value)}
                    placeholder={"Any"}
                    value={fieldFilters[fieldKey] ?? ""}
                  />
                </Label>
              ))}
              <Label className={FILTER_LABEL_CLASS_NAME}>
                From (UTC)
                <Input
                  className={"h-8 text-foreground md:w-52"}
                  onChange={(event) => setTimestampFrom(event.target.value)}
                  type={"datetime-local"}
                  value={timestampFrom}
                />
              </Label>
              <Label className={FILTER_LABEL_CLASS_NAME}>
                To (UTC)
                <Input
                  className={"h-8 text-foreground md:w-52"}
                  onChange={(event) => setTimestampTo(event.target.value)}
                  type={"datetime-local"}
                  value={timestampTo}
                />
              </Label>
              {isFiltered && (
                <Button onClick={clearFilters} size={"sm"} variant={"ghost"}>
                  <XIcon data-icon={"inline-start"} />
                  Clear Filters
                </Button>
              )}
            </div>

            {table.rowCount > table.rows.length && (
              <p className={"text-sm text-muted-foreground"}>
                This page shows the first {table.rows.length.toLocaleString("en-US")} of{" "}
                {table.rowCount.toLocaleString("en-US")} rows. Downloads and exports include every row.
              </p>
            )}
          </div>
        )}
      />

      {cellPreview !== null && (
        <CellValuePreviewDialog
          onClose={() => setCellPreview(null)}
          opener={cellPreview.opener}
          title={cellPreview.title}
          value={cellPreview.value}
        />
      )}
    </>
  );
}

type CellPreview = {
  title: string;
  value: unknown;
  /** The cell that gets the focus back when the preview closes. */
  opener: HTMLElement;
};

function CellValuePreviewDialog({ onClose, opener, title, value }: CellPreview & { onClose: () => void }) {
  const previewValue = getPreviewableJsonValue(value);

  return (
    <Dialog
      onOpenChange={(open) => {
        if (!open) {
          onClose();
        }
      }}
      open
    >
      <DialogContent
        className={"flex max-h-[85dvh] flex-col overflow-hidden sm:max-w-3xl"}
        onCloseAutoFocus={() => opener.focus()}
      >
        <DialogHeader className={"shrink-0 pr-10"}>
          <DialogTitle>Cell Value</DialogTitle>
          <DialogDescription className={"wrap-anywhere"}>{title}</DialogDescription>
        </DialogHeader>

        <div className={"min-h-0 flex-1 overflow-auto rounded-md border bg-muted/20 p-3"}>
          {previewValue !== null ? (
            <JsonTreeNode depth={0} label={null} value={previewValue} />
          ) : (
            <pre className={"font-mono text-xs break-all whitespace-pre-wrap"}>{formatTableCellValue(value)}</pre>
          )}
        </div>
      </DialogContent>
    </Dialog>
  );
}

function JsonTreeNode({ label, value, depth }: { label: string | null; value: unknown; depth: number }) {
  const indentation = { paddingLeft: `${depth * 0.9}rem` };

  if (Array.isArray(value)) {
    return (
      <div className={"flex flex-col gap-1"}>
        <div className={"font-mono text-xs"} style={indentation}>
          {label !== null && <span className={"text-muted-foreground"}>{label}: </span>}
          <span>[{value.length}]</span>
        </div>

        {value.length === 0 ? (
          <div className={"font-mono text-xs text-muted-foreground"} style={{ paddingLeft: `${(depth + 1) * 0.9}rem` }}>
            Empty array.
          </div>
        ) : (
          value.map((item) => (
            <JsonTreeNode depth={depth + 1} key={`${depth}-${safeSerialize(item)}`} label={null} value={item} />
          ))
        )}
      </div>
    );
  }

  if (isJsonRecord(value)) {
    const entries = Object.entries(value);

    return (
      <div className={"flex flex-col gap-1"}>
        <div className={"font-mono text-xs"} style={indentation}>
          {label !== null && <span className={"text-muted-foreground"}>{label}: </span>}
          <span>{`{${entries.length}}`}</span>
        </div>

        {entries.length === 0 ? (
          <div className={"font-mono text-xs text-muted-foreground"} style={{ paddingLeft: `${(depth + 1) * 0.9}rem` }}>
            Empty object.
          </div>
        ) : (
          entries.map(([entryKey, entryValue]) => (
            <JsonTreeNode depth={depth + 1} key={`${depth}-${entryKey}`} label={entryKey} value={entryValue} />
          ))
        )}
      </div>
    );
  }

  return (
    <div className={"font-mono text-xs"} style={indentation}>
      {label !== null && <span className={"text-muted-foreground"}>{label}: </span>}
      <span className={getJsonValueClassName(value)}>{formatJsonPrimitive(value)}</span>
    </div>
  );
}

/** Errors and warnings stand out while scanning a column of levels. */
function getLevelClassName(key: string, value: string) {
  if (!/^(level|log_level|severity|status)$/i.test(key)) {
    return undefined;
  }
  if (/^(error|err|critical|crit|fatal|alarm|fail|failed)$/i.test(value)) {
    return "text-destructive";
  }
  if (/^(warn|warning)$/i.test(value)) {
    return "text-warning";
  }
  return undefined;
}

function safeSerialize(value: unknown) {
  try {
    return JSON.stringify(value);
  } catch {
    return "[unserializable value]";
  }
}

function getDefaultColumnVisibility(columnKeys: string[], rows: Record<string, unknown>[]) {
  const visibility: ColumnVisibilityState = {};

  for (const key of columnKeys) {
    if (isDefaultHiddenColumn(key) || isEmptyColumn(key, rows)) {
      visibility[key] = false;
    }
  }

  // A log without fields of its own would otherwise show as blank rows.
  if (columnKeys.every((key) => visibility[key] === false)) {
    for (const key of ["message", "raw"]) {
      if (columnKeys.includes(key) && !isEmptyColumn(key, rows)) visibility[key] = true;
    }
  }

  return visibility;
}

function isDefaultHiddenColumn(key: string) {
  const normalizedKey = key.trim().toLowerCase();
  return (
    normalizedKey === "raw" ||
    normalizedKey === "id" ||
    normalizedKey === "parse_confidence" ||
    normalizedKey === "message" ||
    normalizedKey.startsWith("source") ||
    normalizedKey.endsWith("_id")
  );
}

function isEmptyColumn(key: string, rows: Record<string, unknown>[]) {
  if (rows.length === 0) {
    return false;
  }

  return rows.every((row) => row[key] === null || row[key] === undefined || row[key] === "");
}

/** Most parsers store numbers as text, so the values decide. An identifier made of digits is not a quantity. */
function isNumericColumn(key: string, rows: Record<string, unknown>[]) {
  if (/(^|_)id$/i.test(key)) {
    return false;
  }

  const values = rows.map((row) => row[key]).filter((value) => value !== null && value !== undefined && value !== "");
  return (
    values.length > 0 &&
    values.every(
      (value) => typeof value === "number" || (typeof value === "string" && /^-?\d+(\.\d+)?(e[+-]?\d+)?$/i.test(value)),
    )
  );
}

function getPreviewableJsonValue(value: unknown) {
  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value === "object") {
    return value;
  }

  if (typeof value !== "string") {
    return null;
  }

  const normalizedValue = value.trim();
  if (normalizedValue === "") {
    return null;
  }

  try {
    const parsed = JSON.parse(normalizedValue);
    return parsed !== null && typeof parsed === "object" ? parsed : null;
  } catch {
    return null;
  }
}

function isJsonRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function formatJsonPrimitive(value: unknown) {
  if (value === null) {
    return "null";
  }

  if (typeof value === "string") {
    return `"${value}"`;
  }

  if (typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }

  return "[unsupported value]";
}

function getJsonValueClassName(value: unknown) {
  if (value === null) {
    return "text-muted-foreground";
  }

  if (typeof value === "string") {
    return "text-blue-400";
  }

  if (typeof value === "number") {
    return "text-violet-400";
  }

  if (typeof value === "boolean") {
    return "text-emerald-400";
  }

  return "text-muted-foreground";
}

function formatTableCellValue(value: unknown) {
  if (value === null || value === undefined) {
    return "null";
  }

  if (typeof value === "object") {
    return safeSerialize(value);
  }

  return String(value);
}
