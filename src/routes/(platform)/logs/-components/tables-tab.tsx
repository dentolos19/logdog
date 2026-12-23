import { Link } from "@tanstack/react-router";
import { format } from "date-fns";
import { DatabaseZapIcon, DownloadIcon, FileTextIcon, InfoIcon } from "lucide-react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { toast } from "sonner";

import { Button } from "#/components/ui/button";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "#/components/ui/empty";
import { Spinner } from "#/components/ui/spinner";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "#/components/ui/table";
import { Tooltip, TooltipContent, TooltipTrigger } from "#/components/ui/tooltip";
import { saveFile } from "#/lib/download";
import { downloadLogFile, type LogFile, type LogProcess } from "#/lib/logs";
import { cn } from "#/lib/utils";
import { TableDetailsDialog } from "#/routes/(platform)/logs/-components/table-details-dialog";
import {
  formatFileSize,
  inferTablesFromProcesses,
  plural,
  type TableSummary,
} from "#/routes/(platform)/logs/-components/table-summaries";

type TablesTabProps = {
  entryId: string;
  files: LogFile[];
  highlightRequest: { key: number; fileId: string | null; tableIds: string[] } | null;
  onHighlightHandled: () => void;
  processes: LogProcess[];
};

type TableGroup = {
  id: string;
  label: string;
  sourceFile: LogFile | null;
  tables: TableSummary[];
};

export function TablesTab({ entryId, files, highlightRequest, onHighlightHandled, processes }: TablesTabProps) {
  const tables = useMemo(() => inferTablesFromProcesses(files, processes), [files, processes]);
  const tableGroups = useMemo(() => groupTablesBySourceFile(tables), [tables]);
  const tableGroupIdByTableId = useMemo(() => {
    const mapping = new Map<string, string>();

    for (const group of tableGroups) {
      for (const table of group.tables) {
        mapping.set(table.id, group.id);
      }
    }

    return mapping;
  }, [tableGroups]);
  const [selectedTable, setSelectedTable] = useState<TableSummary | null>(null);
  const [highlightedTableIds, setHighlightedTableIds] = useState<Set<string>>(new Set());
  const [highlightedGroupId, setHighlightedGroupId] = useState<string | null>(null);
  const groupElementsRef = useRef<Map<string, HTMLElement>>(new Map());
  const tableElementsRef = useRef<Map<string, HTMLTableRowElement>>(new Map());

  const setGroupElement = useCallback((groupId: string, element: HTMLElement | null) => {
    if (element === null) {
      groupElementsRef.current.delete(groupId);
      return;
    }

    groupElementsRef.current.set(groupId, element);
  }, []);

  const setTableElement = useCallback((tableId: string, element: HTMLTableRowElement | null) => {
    if (element === null) {
      tableElementsRef.current.delete(tableId);
      return;
    }

    tableElementsRef.current.set(tableId, element);
  }, []);

  useEffect(() => {
    if (highlightRequest === null) {
      return;
    }

    const matchedTableIds = highlightRequest.tableIds.filter((tableId) => tableElementsRef.current.has(tableId));
    const firstMatchedTableId = matchedTableIds[0] ?? null;
    const matchedGroupId =
      highlightRequest.fileId ??
      (firstMatchedTableId !== null ? (tableGroupIdByTableId.get(firstMatchedTableId) ?? null) : null);
    const targetElement =
      (matchedGroupId !== null ? groupElementsRef.current.get(matchedGroupId) : undefined) ??
      (firstMatchedTableId !== null ? tableElementsRef.current.get(firstMatchedTableId) : undefined);

    onHighlightHandled();

    if (targetElement !== undefined) {
      targetElement.scrollIntoView({
        behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth",
        block: "center",
      });
      setHighlightedGroupId(matchedGroupId);
      setHighlightedTableIds(new Set(matchedTableIds));

      const timeoutId = window.setTimeout(() => {
        setHighlightedGroupId((previous) => (previous === matchedGroupId ? null : previous));
        setHighlightedTableIds(new Set());
      }, 1700);

      return () => {
        window.clearTimeout(timeoutId);
      };
    }
  }, [highlightRequest, onHighlightHandled, tableGroupIdByTableId]);

  return (
    <>
      {tables.length === 0 ? (
        <Empty className={"border"}>
          <EmptyHeader>
            <EmptyMedia variant={"icon"}>
              <DatabaseZapIcon />
            </EmptyMedia>
            <EmptyTitle>No Tables Yet</EmptyTitle>
            <EmptyDescription>Upload log files above. Their tables appear here once they are parsed.</EmptyDescription>
          </EmptyHeader>
        </Empty>
      ) : (
        <div className={"overflow-hidden rounded-md border"}>
          {/* Small screens drop the columns and stack each file above its tables. */}
          <Table className={"max-md:block"}>
            <TableHeader className={"max-md:hidden"}>
              <TableRow className={"hover:bg-transparent"}>
                <TableHead className={"pl-4"}>Source File</TableHead>
                <TableHead className={"pl-6"}>Table</TableHead>
                <TableHead className={"text-right"}>Columns</TableHead>
                <TableHead className={"text-right"}>Rows</TableHead>
                <TableHead className={"pr-4"}>
                  <span className={"sr-only"}>Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody className={"max-md:block"}>
              {tableGroups.map((group) => (
                <TableGroupRows
                  entryId={entryId}
                  group={group}
                  highlightedTableIds={highlightedTableIds}
                  isHighlighted={highlightedGroupId === group.id}
                  key={group.id}
                  onInfoClick={(table) => setSelectedTable(table)}
                  setGroupElement={setGroupElement}
                  setTableElement={setTableElement}
                />
              ))}
            </TableBody>
          </Table>
        </div>
      )}

      {selectedTable !== null && <TableDetailsDialog onClose={() => setSelectedTable(null)} table={selectedTable} />}
    </>
  );
}

function TableGroupRows({
  entryId,
  group,
  highlightedTableIds,
  isHighlighted,
  onInfoClick,
  setGroupElement,
  setTableElement,
}: {
  entryId: string;
  group: TableGroup;
  highlightedTableIds: Set<string>;
  isHighlighted: boolean;
  onInfoClick: (table: TableSummary) => void;
  setGroupElement: (groupId: string, element: HTMLElement | null) => void;
  setTableElement: (tableId: string, element: HTMLTableRowElement | null) => void;
}) {
  const { sourceFile } = group;

  return (
    <>
      {group.tables.map((table, index) => (
        <TableRow
          className={cn(
            "duration-500 max-md:grid max-md:grid-cols-[minmax(0,1fr)_auto] max-md:items-center",
            // A file with several tables reads as one block.
            index < group.tables.length - 1 && "max-md:border-b-0",
            (isHighlighted || highlightedTableIds.has(table.id)) && "bg-primary/10 hover:bg-primary/10",
          )}
          key={table.id}
          ref={(element) => {
            setTableElement(table.id, element);
            if (index === 0) {
              setGroupElement(group.id, element);
            }
          }}
        >
          {index === 0 && (
            <TableCell
              className={"pl-4 align-top whitespace-normal max-md:col-span-full max-md:pr-2 max-md:pb-0 md:w-2/5"}
              rowSpan={group.tables.length}
            >
              <div className={"flex items-center gap-3"}>
                <FileTextIcon aria-hidden className={"size-4 shrink-0 text-muted-foreground"} />
                <div className={"flex min-w-0 flex-1 flex-col gap-0.5"}>
                  <span className={"font-mono text-[13px] wrap-anywhere"}>{group.label}</span>
                  {sourceFile !== null && (
                    <span className={"flex flex-wrap gap-x-3 text-xs text-muted-foreground tabular-nums"}>
                      <span>{formatFileSize(sourceFile.size)}</span>
                      <span>{format(new Date(sourceFile.created_at), "MMM d, yyyy 'at' h:mm a")}</span>
                    </span>
                  )}
                </div>
                {sourceFile !== null && <DownloadButton entryId={entryId} file={sourceFile} />}
              </div>
            </TableCell>
          )}
          <TableCell className={"whitespace-normal max-md:py-1 max-md:pl-11 md:pl-6"}>
            <Link
              className={
                "group/link rounded-sm font-medium wrap-anywhere outline-none focus-visible:ring-3 focus-visible:ring-ring/50 max-md:flex max-md:min-h-11 max-md:flex-col max-md:justify-center"
              }
              params={{ id: entryId, tableId: table.id }}
              to={"/logs/$id/$tableId"}
            >
              <span
                className={
                  "underline decoration-muted-foreground/50 underline-offset-4 transition-colors group-hover/link:decoration-primary"
                }
              >
                {table.name}
              </span>
              <span className={"text-xs font-normal text-muted-foreground tabular-nums md:hidden"}>
                {plural(table.rowCount, "row")}, {plural(table.columns.length, "column")}
              </span>
            </Link>
          </TableCell>
          <TableCell className={"text-right text-muted-foreground tabular-nums max-md:hidden"}>
            {table.columns.length.toLocaleString("en-US")}
          </TableCell>
          <TableCell className={"text-right tabular-nums max-md:hidden"}>
            {table.rowCount.toLocaleString("en-US")}
          </TableCell>
          <TableCell className={"text-right max-md:py-1 max-md:pr-2 md:w-32 md:pr-3"}>
            <Button
              aria-label={`Show Details of ${table.name}`}
              className={"max-md:w-11 max-md:px-0"}
              onClick={() => onInfoClick(table)}
              size={"sm"}
              variant={"ghost"}
            >
              <InfoIcon data-icon={"inline-start"} />
              <span className={"max-md:hidden"}>Details</span>
            </Button>
          </TableCell>
        </TableRow>
      ))}
    </>
  );
}

function DownloadButton({ entryId, file }: { entryId: string; file: LogFile }) {
  const [isDownloading, setIsDownloading] = useState(false);

  const onDownload = async () => {
    setIsDownloading(true);
    try {
      saveFile(await downloadLogFile(entryId, file.id), file.name);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not download the file.");
    } finally {
      setIsDownloading(false);
    }
  };

  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <Button
          aria-label={`Download ${file.name}`}
          disabled={isDownloading}
          onClick={() => void onDownload()}
          size={"icon-sm"}
          variant={"ghost"}
        >
          {isDownloading ? <Spinner /> : <DownloadIcon />}
        </Button>
      </TooltipTrigger>
      <TooltipContent>Download File</TooltipContent>
    </Tooltip>
  );
}

function groupTablesBySourceFile(tables: TableSummary[]) {
  const groupsById = new Map<string, TableGroup>();

  for (const table of tables) {
    const sourceFile = table.sourceFile;
    const groupId = sourceFile?.id ?? "unknown-source";
    const existingGroup = groupsById.get(groupId);

    if (existingGroup !== undefined) {
      existingGroup.tables.push(table);
      continue;
    }

    groupsById.set(groupId, {
      id: groupId,
      label: sourceFile?.name ?? "Unknown Source File",
      sourceFile,
      tables: [table],
    });
  }

  return [...groupsById.values()]
    .map((group) => ({
      ...group,
      tables: [...group.tables].sort((leftTable, rightTable) => leftTable.name.localeCompare(rightTable.name)),
    }))
    .sort((leftGroup, rightGroup) => leftGroup.label.localeCompare(rightGroup.label));
}
