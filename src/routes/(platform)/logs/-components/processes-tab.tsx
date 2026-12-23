import { format } from "date-fns";
import { AlertCircleIcon, ClockIcon, InfoIcon, RotateCcwIcon, Table2Icon, TriangleAlertIcon } from "lucide-react";
import { useMemo, useState } from "react";

import { Accordion, AccordionContent, AccordionItem, AccordionTrigger } from "#/components/ui/accordion";
import { Alert, AlertDescription, AlertTitle } from "#/components/ui/alert";
import { Button } from "#/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "#/components/ui/dialog";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "#/components/ui/empty";
import { Progress } from "#/components/ui/progress";
import { Skeleton } from "#/components/ui/skeleton";
import { Spinner } from "#/components/ui/spinner";
import type { LogFile, LogProcess } from "#/lib/logs";
import { cn } from "#/lib/utils";
import { getStatusLabel, ProcessStatusIcon } from "#/routes/(platform)/logs/-components/process-status";
import { getRowCount, plural } from "#/routes/(platform)/logs/-components/table-summaries";

type ProcessesTabProps = {
  files: LogFile[];
  processes: LogProcess[];
  isLoading: boolean;
  error: string | null;
  onReload: () => void;
  onRetryProcess: (process: LogProcess) => Promise<void>;
  onShowTables: (payload: { fileId: string | null; tableIds: string[] }) => void;
  retryingProcessIds: Set<string>;
};

type ProcessInsights = {
  classification: Record<string, unknown> | null;
  result: Record<string, unknown> | null;
  tableDefinitions: Record<string, unknown>[];
  fileClassifications: Record<string, unknown>[];
  tableSummaries: Array<{
    name: string;
    displayName: string;
    rowCount: number;
    columnCount: number;
    columns: Record<string, unknown>[];
  }>;
  dominantFormat: string | null;
  structuralClass: string | null;
  selectedParserKey: string | null;
  parserKey: string | null;
  classificationConfidence: number | null;
  resultConfidence: number | null;
  totalRowCount: number;
  tableCount: number;
  fileCount: number;
  classificationWarnings: string[];
  resultWarnings: string[];
};

export function ProcessesTab({
  files,
  processes,
  isLoading,
  error,
  onReload,
  onRetryProcess,
  onShowTables,
  retryingProcessIds,
}: ProcessesTabProps) {
  const [selectedProcessId, setSelectedProcessId] = useState<string | null>(null);

  const selectedProcess = useMemo(() => {
    if (selectedProcessId === null) {
      return null;
    }

    return processes.find((process) => process.id === selectedProcessId) ?? null;
  }, [processes, selectedProcessId]);

  if (isLoading && processes.length === 0) {
    return (
      <div className={"flex flex-col gap-2"}>
        <Skeleton className={"h-16 w-full"} />
        <Skeleton className={"h-16 w-full"} />
        <Skeleton className={"h-16 w-full"} />
      </div>
    );
  }

  const errorAlert = error !== null && (
    <Alert variant={"destructive"}>
      <AlertCircleIcon />
      <AlertTitle>Could Not Load Processes</AlertTitle>
      <AlertDescription className={"flex flex-col items-start gap-3"}>
        {error}
        <Button onClick={onReload} size={"sm"} variant={"outline"}>
          Try Again
        </Button>
      </AlertDescription>
    </Alert>
  );

  if (error !== null && processes.length === 0) {
    return errorAlert;
  }

  if (processes.length === 0) {
    return (
      <Empty className={"border"}>
        <EmptyHeader>
          <EmptyMedia variant={"icon"}>
            <ClockIcon />
          </EmptyMedia>
          <EmptyTitle>No Processes Yet</EmptyTitle>
          <EmptyDescription>Upload log files to start a parsing run.</EmptyDescription>
        </EmptyHeader>
      </Empty>
    );
  }

  return (
    <>
      <div className={"flex flex-col gap-3"}>
        {errorAlert}

        <ul className={"divide-y rounded-md border"}>
          {processes.map((process) => (
            <ProcessRow
              fileName={files.find((file) => file.id === process.file_id)?.name}
              key={process.id}
              onRetryProcess={onRetryProcess}
              onShowTables={onShowTables}
              onViewDetails={hasProcessDetails(process) ? () => setSelectedProcessId(process.id) : undefined}
              process={process}
              retrying={retryingProcessIds.has(process.id)}
            />
          ))}
        </ul>
      </div>

      {selectedProcess !== null && (
        <ProcessDetailsDialog
          fileName={files.find((file) => file.id === selectedProcess.file_id)?.name}
          onClose={() => setSelectedProcessId(null)}
          process={selectedProcess}
        />
      )}
    </>
  );
}

function ProcessRow({
  fileName,
  process,
  onViewDetails,
  onRetryProcess,
  onShowTables,
  retrying,
}: {
  fileName?: string;
  process: LogProcess;
  onViewDetails?: () => void;
  onRetryProcess: (process: LogProcess) => Promise<void>;
  onShowTables: (payload: { fileId: string | null; tableIds: string[] }) => void;
  retrying: boolean;
}) {
  const insights = getProcessInsights(process);
  const isInProgress = process.status === "queued" || process.status === "processing";
  const warningCount = insights.classificationWarnings.length + insights.resultWarnings.length;

  return (
    <li
      className={
        "grid grid-cols-[1rem_minmax(0,1fr)] items-center gap-x-3 gap-y-2 px-4 py-3 lg:grid-cols-[1rem_minmax(0,1fr)_18rem_14rem]"
      }
    >
      <ProcessStatusIcon status={process.status} />
      <div className={"flex flex-col gap-0.5"}>
        <span className={"font-medium wrap-anywhere"}>{getProcessName(process, insights, fileName)}</span>
        <span className={"flex flex-wrap gap-x-3 text-xs text-muted-foreground tabular-nums"}>
          <span>{getStatusLabel(process.status)}</span>
          <span>{format(new Date(process.created_at), "MMM d, yyyy 'at' h:mm a")}</span>
        </span>
      </div>

      <div
        className={
          "col-start-2 flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground tabular-nums empty:hidden lg:col-start-3"
        }
      >
        {process.status === "completed" && (
          <>
            <span className={"text-foreground"}>
              {plural(insights.tableCount, "table")}, {plural(insights.totalRowCount, "row")}
            </span>
            {insights.resultConfidence !== null && (
              <span>{Math.round(insights.resultConfidence * 100)}% confidence</span>
            )}
          </>
        )}
        {warningCount > 0 && <span className={"text-warning"}>{plural(warningCount, "warning")}</span>}
      </div>

      <div
        className={
          "col-start-2 -ml-2.5 flex flex-wrap items-center empty:hidden max-lg:order-last lg:col-start-4 lg:ml-0 lg:justify-end"
        }
      >
        {insights.tableCount > 0 && (
          <Button
            onClick={() => {
              onShowTables({
                fileId: process.file_id,
                tableIds: insights.tableSummaries.map((summary) => summary.name),
              });
            }}
            size={"sm"}
            variant={"ghost"}
          >
            <Table2Icon data-icon={"inline-start"} />
            Tables
          </Button>
        )}
        {process.status === "failed" && (
          <Button
            disabled={retrying || process.file_id === null}
            onClick={() => {
              void onRetryProcess(process);
            }}
            size={"sm"}
            variant={"ghost"}
          >
            {retrying ? <Spinner data-icon={"inline-start"} /> : <RotateCcwIcon data-icon={"inline-start"} />}
            Try Again
          </Button>
        )}
        {!isInProgress && onViewDetails !== undefined && (
          <Button onClick={onViewDetails} size={"sm"} variant={"ghost"}>
            <InfoIcon data-icon={"inline-start"} />
            Details
          </Button>
        )}
      </div>

      {process.status === "failed" && process.error !== null && (
        <p className={"col-start-2 text-sm wrap-anywhere text-destructive lg:col-end-5"}>{process.error}</p>
      )}
    </li>
  );
}

function ProcessDetailsDialog({
  fileName,
  process,
  onClose,
}: {
  fileName?: string;
  process: LogProcess;
  onClose: () => void;
}) {
  const insights = getProcessInsights(process);
  const createdAt = new Date(process.created_at);
  const updatedAt = new Date(process.updated_at);
  const warningEntries = [
    ...getWarningEntries("classification", insights.classificationWarnings),
    ...getWarningEntries("result", insights.resultWarnings),
  ];

  return (
    <Dialog
      onOpenChange={(open) => {
        if (!open) {
          onClose();
        }
      }}
      open
    >
      <DialogContent className={"flex max-h-[85dvh] flex-col gap-4 overflow-hidden sm:max-w-2xl"}>
        <DialogHeader className={"shrink-0 pr-10"}>
          <DialogTitle className={"leading-snug wrap-anywhere"}>
            {getProcessName(process, insights, fileName)}
          </DialogTitle>
          <DialogDescription>Process details</DialogDescription>
        </DialogHeader>
        <div className={"-mx-6 flex min-h-0 flex-1 flex-col gap-5 overflow-y-auto px-6"}>
          {process.error !== null && (
            <Alert variant={"destructive"}>
              <AlertCircleIcon />
              <AlertTitle>Processing Failed</AlertTitle>
              <AlertDescription className={"wrap-anywhere"}>{process.error}</AlertDescription>
            </Alert>
          )}

          {warningEntries.length > 0 && (
            <Alert>
              <TriangleAlertIcon className={"text-warning!"} />
              <AlertTitle>{plural(warningEntries.length, "Warning")}</AlertTitle>
              <AlertDescription>
                <ul className={"flex flex-col gap-1"}>
                  {warningEntries.map((entry) => (
                    <li key={entry.key}>{entry.message}</li>
                  ))}
                </ul>
              </AlertDescription>
            </Alert>
          )}

          <dl className={"grid grid-cols-2 gap-x-4 gap-y-3 sm:grid-cols-4"}>
            <DetailPair label={"Status"} value={getStatusLabel(process.status)} />
            <DetailPair label={"Duration"} value={getDurationLabel(process.status, createdAt, updatedAt)} />
            <DetailPair label={"Created"} value={format(createdAt, "MMM d, yyyy h:mm:ss a")} />
            <DetailPair label={"Updated"} value={format(updatedAt, "MMM d, yyyy h:mm:ss a")} />
            <DetailPair className={"col-span-full font-mono text-xs"} label={"Process ID"} value={process.id} />
          </dl>

          {insights.classification !== null && (
            <DetailSection title={"Classification"}>
              <dl className={"grid grid-cols-2 gap-x-4 gap-y-3"}>
                {insights.dominantFormat !== null && (
                  <DetailPair label={"Format"} value={formatKey(insights.dominantFormat)} />
                )}
                {insights.structuralClass !== null && (
                  <DetailPair label={"Structure"} value={formatKey(insights.structuralClass)} />
                )}
              </dl>
              {insights.classificationConfidence !== null && (
                <Confidence label={"Classification Confidence"} value={insights.classificationConfidence} />
              )}
              {insights.fileClassifications.length > 0 && (
                <ul className={"divide-y rounded-md border"}>
                  {insights.fileClassifications.map((fileClassification) => {
                    const formatConfidence = asFiniteNumber(fileClassification.format_confidence);

                    return (
                      <li
                        className={"flex flex-wrap items-center gap-x-4 gap-y-0.5 px-3 py-2"}
                        key={getFileClassificationKey(fileClassification)}
                      >
                        <span className={"min-w-40 flex-1 font-mono text-[13px] wrap-anywhere"}>
                          {asString(fileClassification.filename, "Unknown file")}
                        </span>
                        <span className={"flex gap-3 text-xs text-muted-foreground tabular-nums"}>
                          <span>{formatKey(asString(fileClassification.detected_format, "unknown"))}</span>
                          <span>{plural(asNumber(fileClassification.line_count, 0), "line")}</span>
                          {formatConfidence !== null && <span>{Math.round(formatConfidence * 100)}%</span>}
                        </span>
                      </li>
                    );
                  })}
                </ul>
              )}
            </DetailSection>
          )}

          {insights.result !== null && (
            <DetailSection
              title={`Output: ${plural(insights.tableCount, "Table")}, ${plural(insights.totalRowCount, "Row")}`}
            >
              {insights.resultConfidence !== null && (
                <Confidence label={"Parser Confidence"} value={insights.resultConfidence} />
              )}
              {insights.tableSummaries.length > 0 ? (
                <Accordion className={"rounded-md border"} collapsible type={"single"}>
                  {insights.tableSummaries.map((tableSummary) => (
                    <AccordionItem key={tableSummary.name} value={tableSummary.name}>
                      <AccordionTrigger className={"px-3 py-2 hover:no-underline max-md:min-h-11"}>
                        <span className={"flex min-w-0 flex-1 flex-wrap items-center gap-x-4"}>
                          <span className={"min-w-40 flex-1 wrap-anywhere"}>{tableSummary.displayName}</span>
                          <span className={"text-xs font-normal text-muted-foreground tabular-nums"}>
                            {plural(tableSummary.rowCount, "row")}, {plural(tableSummary.columnCount, "column")}
                          </span>
                        </span>
                      </AccordionTrigger>
                      <AccordionContent className={"px-3"}>
                        <ul className={"grid gap-x-6 gap-y-1 font-mono text-xs sm:grid-cols-2"}>
                          {tableSummary.columns.map((column) => (
                            <li
                              className={"flex justify-between gap-3"}
                              key={`${asString(column.name, "column")}-${asString(column.sql_type, "TEXT")}`}
                            >
                              <span className={"min-w-0 wrap-anywhere"}>{asString(column.name, "column")}</span>
                              <span className={"text-muted-foreground"}>{asString(column.sql_type, "TEXT")}</span>
                            </li>
                          ))}
                        </ul>
                      </AccordionContent>
                    </AccordionItem>
                  ))}
                </Accordion>
              ) : (
                <p className={"text-muted-foreground"}>This run produced no tables.</p>
              )}
            </DetailSection>
          )}
        </div>
      </DialogContent>
    </Dialog>
  );
}

function DetailSection({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <section className={"flex flex-col gap-3 border-t pt-4"}>
      <h3 className={"font-medium"}>{title}</h3>
      {children}
    </section>
  );
}

function Confidence({ label, value }: { label: string; value: number }) {
  const percent = Math.round(value * 100);

  return (
    <div className={"flex flex-col gap-1.5"}>
      <div className={"flex items-center justify-between text-xs"}>
        <span className={"text-muted-foreground"}>{label}</span>
        <span className={"tabular-nums"}>{percent}%</span>
      </div>
      <Progress aria-label={label} value={percent} />
    </div>
  );
}

function DetailPair({ label, value, className }: { label: string; value: string; className?: string }) {
  return (
    <div className={cn("flex flex-col gap-0.5", className)}>
      <dt className={"font-sans text-xs text-muted-foreground"}>{label}</dt>
      <dd className={"wrap-anywhere"}>{value}</dd>
    </div>
  );
}

/** A parser key such as `ai_universal` as words. */
function formatKey(key: string) {
  const words = key.replaceAll("_", " ").replace(/\bai\b/g, "AI");
  return words.charAt(0).toUpperCase() + words.slice(1);
}

function getProcessInsights(process: LogProcess): ProcessInsights {
  const classification = asRecord(process.classification);
  const result = asRecord(process.result);
  const tableDefinitions = asArrayOfRecords(result?.table_definitions);
  const fileClassifications = asArrayOfRecords(classification?.file_classifications);

  const tableSummaries = tableDefinitions.map((tableDefinition) => {
    const tableName = asString(tableDefinition.table_name, "unknown_table");
    const columns = asArrayOfRecords(tableDefinition.columns);
    const rowCount = getRowCount(result, tableName);

    const displayName = asString(tableDefinition.display_name, tableName);

    return {
      name: tableName,
      displayName,
      rowCount,
      columnCount: columns.length,
      columns,
    };
  });

  const totalRowCount = tableSummaries.reduce((runningTotal, tableSummary) => runningTotal + tableSummary.rowCount, 0);

  return {
    classification,
    result,
    tableDefinitions,
    fileClassifications,
    tableSummaries,
    dominantFormat: asNullableString(classification?.dominant_format),
    structuralClass: asNullableString(classification?.structural_class),
    selectedParserKey: asNullableString(classification?.selected_parser_key),
    parserKey: asNullableString(result?.parser_key),
    classificationConfidence: asFiniteNumber(classification?.confidence),
    resultConfidence: asFiniteNumber(result?.confidence),
    totalRowCount,
    tableCount: tableDefinitions.length,
    fileCount: fileClassifications.length,
    classificationWarnings: asStringArray(classification?.warnings),
    resultWarnings: asStringArray(result?.warnings),
  };
}

function getFileClassificationKey(fileClassification: Record<string, unknown>) {
  const fileId = asNullableString(fileClassification.file_id);
  if (fileId !== null && fileId !== "") {
    return fileId;
  }

  const filename = asString(fileClassification.filename, "unknown");
  const formatName = asString(fileClassification.detected_format, "unknown");
  const lineCount = asNumber(fileClassification.line_count, 0);
  return `${filename}:${formatName}:${lineCount}`;
}

function getWarningEntries(prefix: string, warnings: string[]) {
  const seen = new Map<string, number>();

  return warnings.map((warning) => {
    const currentCount = (seen.get(warning) ?? 0) + 1;
    seen.set(warning, currentCount);

    return {
      key: `${prefix}:${warning}:${currentCount}`,
      message: warning,
    };
  });
}

function getProcessName(process: LogProcess, insights: ProcessInsights, fileName?: string) {
  const filenames = insights.fileClassifications
    .map((classification) => asNullableString(classification.filename))
    .filter((name): name is string => name !== null && name.length > 0);
  const uniqueFilenames = Array.from(new Set(filenames));

  if (uniqueFilenames.length === 1) {
    return uniqueFilenames[0];
  }

  if (uniqueFilenames.length > 1) {
    return `${uniqueFilenames[0]} +${uniqueFilenames.length - 1} more`;
  }

  if (fileName !== undefined) {
    return fileName;
  }

  if (process.file_id !== null) {
    return `File ${process.file_id}`;
  }

  return "Batch Process";
}

function hasProcessDetails(process: LogProcess) {
  return process.classification !== null || process.result !== null || process.error !== null;
}

function getDurationLabel(status: string, createdAt: Date, updatedAt: Date) {
  if (status === "queued" || status === "processing") {
    return "In progress";
  }

  const milliseconds = updatedAt.getTime() - createdAt.getTime();
  if (!Number.isFinite(milliseconds) || milliseconds <= 0) {
    return "Unavailable";
  }
  if (milliseconds < 1000) {
    return "Under 1s";
  }

  const totalSeconds = Math.round(milliseconds / 1000);
  return `${totalSeconds}s`;
}

function asRecord(value: unknown): Record<string, unknown> | null {
  if (value !== null && typeof value === "object" && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return null;
}

function asArray(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function asArrayOfRecords(value: unknown) {
  return asArray(value)
    .map((item) => asRecord(item))
    .filter((item): item is Record<string, unknown> => item !== null);
}

function asString(value: unknown, fallback: string): string {
  return typeof value === "string" ? value : fallback;
}

function asNullableString(value: unknown): string | null {
  return typeof value === "string" ? value : null;
}

function asNumber(value: unknown, fallback: number): number {
  return typeof value === "number" && Number.isFinite(value) ? value : fallback;
}

function asFiniteNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function asStringArray(value: unknown) {
  return asArray(value).map((item) => String(item));
}
