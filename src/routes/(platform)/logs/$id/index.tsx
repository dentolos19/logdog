import { createFileRoute } from "@tanstack/react-router";
import {
  DownloadIcon,
  EllipsisVerticalIcon,
  FileSpreadsheetIcon,
  FileTextIcon,
  PencilIcon,
  Trash2Icon,
} from "lucide-react";
import { type FormEvent, useCallback, useEffect, useMemo, useState } from "react";
import { toast } from "sonner";
import { z } from "zod";

import { Alert, AlertDescription, AlertTitle } from "#/components/ui/alert";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "#/components/ui/alert-dialog";
import { Button } from "#/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "#/components/ui/dialog";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "#/components/ui/dropdown-menu";
import { Field, FieldContent, FieldError, FieldGroup, FieldLabel } from "#/components/ui/field";
import { Input } from "#/components/ui/input";
import { Skeleton } from "#/components/ui/skeleton";
import { Spinner } from "#/components/ui/spinner";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "#/components/ui/tabs";
import { Tooltip, TooltipContent, TooltipTrigger } from "#/components/ui/tooltip";
import { ApiError } from "#/lib/auth";
import { saveFile } from "#/lib/download";
import {
  createLogProcess,
  deleteLogGroup,
  downloadWorkbookReport,
  getGroupStats,
  getLogGroup,
  getLogReport,
  listLogFiles,
  listLogProcesses,
  type LogFile,
  type LogGroup,
  type LogProcess,
  updateLogGroup,
} from "#/lib/logs";
import { PageHeader } from "#/routes/(platform)/-components/page-header";
import { ChatbotTab } from "#/routes/(platform)/logs/-components/chatbot-tab";
import { ParseNotice } from "#/routes/(platform)/logs/-components/parse-notice";
import { ProcessesTab } from "#/routes/(platform)/logs/-components/processes-tab";
import { ReportTab } from "#/routes/(platform)/logs/-components/report-tab";
import { countLatestProcesses } from "#/routes/(platform)/logs/-components/table-summaries";
import { TablesTab } from "#/routes/(platform)/logs/-components/tables-tab";
import { UploadSection } from "#/routes/(platform)/logs/-components/upload-section";
import { saveWordReport } from "#/routes/(platform)/logs/-components/word-report";

const logGroupTabs = ["data", "processes", "chat", "report"] as const;
type LogGroupTab = (typeof logGroupTabs)[number];

type TableHighlightRequest = {
  key: number;
  fileId: string | null;
  tableIds: string[];
};

export const Route = createFileRoute("/(platform)/logs/$id/")({
  validateSearch: z
    .object({
      tab: z.enum(logGroupTabs).optional(),
    })
    .catch({}),
  head: () => ({ meta: [{ title: "Log Group - Logdog" }] }),
  component: LogGroupPage,
});

function LogGroupPage() {
  const { id } = Route.useParams();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();

  const [group, setGroup] = useState<LogGroup | null>(null);
  const [fetchError, setFetchError] = useState<string | null>(null);

  const [processes, setProcesses] = useState<LogProcess[]>([]);
  const [processesLoading, setProcessesLoading] = useState(false);
  const [processesLoaded, setProcessesLoaded] = useState(false);
  const [processesError, setProcessesError] = useState<string | null>(null);

  const [files, setFiles] = useState<LogFile[]>([]);
  const [filesError, setFilesError] = useState<string | null>(null);

  const [activeTab, setActiveTab] = useState<LogGroupTab>(search.tab ?? "data");
  const [tableHighlightRequest, setTableHighlightRequest] = useState<TableHighlightRequest | null>(null);

  const [isRenameDialogOpen, setIsRenameDialogOpen] = useState(false);
  const [isDeleteAlertOpen, setIsDeleteAlertOpen] = useState(false);
  const [isDeleting, setIsDeleting] = useState(false);
  const [renameName, setRenameName] = useState("");
  const [renameError, setRenameError] = useState<string | null>(null);
  const [isRenaming, setIsRenaming] = useState(false);
  const [isDownloading, setIsDownloading] = useState(false);
  const [retryingProcessIds, setRetryingProcessIds] = useState<Set<string>>(new Set());

  const fetchGroup = useCallback(async () => {
    setFetchError(null);
    try {
      const data = await getLogGroup(id);
      setGroup(data);
    } catch (error) {
      if (error instanceof ApiError && error.status === 404) {
        await navigate({ to: "/logs" });
        return;
      }
      setFetchError(error instanceof Error ? error.message : "Could not load the log group.");
    }
  }, [id, navigate]);

  const fetchProcesses = useCallback(async () => {
    setProcessesLoading(true);
    setProcessesError(null);
    try {
      const data = await listLogProcesses(id);
      setProcesses(data);
      setProcessesLoaded(true);
    } catch (error) {
      setProcessesError(error instanceof Error ? error.message : "Could not load the processes.");
    } finally {
      setProcessesLoading(false);
    }
  }, [id]);

  const fetchFiles = useCallback(async () => {
    setFilesError(null);
    try {
      const data = await listLogFiles(id);
      setFiles(data);
    } catch (error) {
      setFilesError(error instanceof Error ? error.message : "Could not load the files.");
    }
  }, [id]);

  const onUploadSuccess = useCallback(async () => {
    await Promise.all([fetchGroup(), fetchProcesses(), fetchFiles()]);
  }, [fetchGroup, fetchFiles, fetchProcesses]);

  const onRetryProcess = useCallback(
    async (process: LogProcess) => {
      if (process.file_id === null) {
        toast.error("This process cannot be retried because it is not linked to a file.");
        return;
      }

      setRetryingProcessIds((previous) => {
        const next = new Set(previous);
        next.add(process.id);
        return next;
      });

      try {
        const response = await createLogProcess(id, {
          file_ids: [process.file_id],
        });
        if (response.process_ids.length === 0) {
          throw new Error(response.errors[0] ?? "Could not process the file again.");
        }

        toast.success("The file is queued to be processed again.");
        await Promise.all([fetchProcesses(), fetchFiles()]);
      } catch (error) {
        const message = error instanceof Error ? error.message : "Could not process the file again.";
        toast.error(message);
      } finally {
        setRetryingProcessIds((previous) => {
          const next = new Set(previous);
          next.delete(process.id);
          return next;
        });
      }
    },
    [fetchFiles, fetchProcesses, id],
  );

  useEffect(() => {
    void fetchGroup();
    void fetchProcesses();
    void fetchFiles();
  }, [fetchGroup, fetchFiles, fetchProcesses]);

  useEffect(() => {
    const nextTab = search.tab ?? "data";
    setActiveTab((previous) => (previous === nextTab ? previous : nextTab));
  }, [search.tab]);

  const hasActiveProcesses = processes.some(
    (process) => process.status === "queued" || process.status === "processing",
  );

  useEffect(() => {
    if (!hasActiveProcesses) {
      return;
    }

    const interval = setInterval(() => {
      void fetchProcesses();
    }, 3000);

    return () => clearInterval(interval);
  }, [hasActiveProcesses, fetchProcesses]);

  const openRenameDialog = () => {
    setRenameName(group?.name ?? "");
    setRenameError(null);
    setIsRenameDialogOpen(true);
  };

  const localRenameValidation = useMemo(() => {
    if (!renameName.trim()) {
      return "Name is required.";
    }
    if (renameName.trim().length > 200) {
      return "Name must be 200 characters or less.";
    }
    return null;
  }, [renameName]);

  const onRename = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setRenameError(null);

    if (localRenameValidation !== null) {
      setRenameError(localRenameValidation);
      return;
    }

    setIsRenaming(true);
    try {
      const updated = await updateLogGroup(id, { name: renameName.trim() });
      setGroup(updated);
      setIsRenameDialogOpen(false);
      toast.success("Log group renamed.");
    } catch (error) {
      setRenameError(error instanceof Error ? error.message : "Could not rename the log group.");
    } finally {
      setIsRenaming(false);
    }
  };

  const onDelete = async () => {
    setIsDeleting(true);
    setIsDeleteAlertOpen(false);
    const deletingToastId = toast.loading("Deleting the log group…");
    try {
      await deleteLogGroup(id);
      toast.success("Log group deleted.", { id: deletingToastId });
      await navigate({ to: "/logs" });
    } catch (error) {
      const message = error instanceof Error ? error.message : "Could not delete the log group.";
      toast.error(message, { id: deletingToastId });
    } finally {
      setIsDeleting(false);
    }
  };

  const tables = useMemo(() => {
    const tableMap = new Map<string, string>();
    for (const process of processes) {
      const result = process.result;
      if (
        result !== null &&
        typeof result === "object" &&
        Array.isArray((result as Record<string, unknown>).table_definitions)
      ) {
        for (const table of (result as Record<string, unknown>).table_definitions as Array<Record<string, unknown>>) {
          const id = typeof table.table_name === "string" ? table.table_name.trim() : "";
          if (id.length === 0) {
            continue;
          }

          // Prefer the first occurrence's display_name.
          if (!tableMap.has(id)) {
            const displayName =
              typeof table.display_name === "string" && table.display_name.trim().length > 0
                ? table.display_name.trim()
                : id;
            tableMap.set(id, displayName);
          }
        }
      }
    }
    return [...tableMap.entries()].map(([id, name]) => ({ id, name }));
  }, [processes]);

  const hasTables = tables.length > 0;
  const processCounts = useMemo(() => countLatestProcesses(processes), [processes]);

  const onTabChange = useCallback(
    (nextTab: string) => {
      if (!logGroupTabs.includes(nextTab as LogGroupTab)) {
        return;
      }

      if (nextTab === "report" && !hasTables) {
        return;
      }

      const normalizedTab = nextTab as LogGroupTab;
      setActiveTab(normalizedTab);
      void navigate({
        replace: true,
        search: (previous) => ({
          ...previous,
          tab: normalizedTab,
        }),
      });
    },
    [navigate, hasTables],
  );

  const onShowProcessTables = useCallback(
    (payload: { fileId: string | null; tableIds: string[] }) => {
      if (payload.tableIds.length > 0 || payload.fileId !== null) {
        setTableHighlightRequest({
          key: Date.now(),
          fileId: payload.fileId,
          tableIds: payload.tableIds,
        });
      }

      onTabChange("data");
    },
    [onTabChange],
  );

  const onTableHighlightHandled = useCallback(() => {
    setTableHighlightRequest(null);
  }, []);

  const onDownloadWorkbook = async () => {
    setIsDownloading(true);
    try {
      saveFile(await downloadWorkbookReport(id), "logdog_workbook.xlsx");
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not download the workbook.");
    } finally {
      setIsDownloading(false);
    }
  };

  const onDownloadWord = async () => {
    setIsDownloading(true);
    try {
      const [report, stats] = await Promise.all([getLogReport(id), getGroupStats(id)]);
      if (report === null) {
        onTabChange("report");
        toast.info("Generate the report first, then download it.");
        return;
      }
      await saveWordReport(id, report, tables, stats);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not download the report.");
    } finally {
      setIsDownloading(false);
    }
  };

  return (
    <div className={"flex h-[calc(100dvh-3rem-var(--concept-notice-height))] flex-col"}>
      <PageHeader
        breadcrumbs={
          group
            ? [{ label: "Logs", href: "/logs" }, { label: group.name }]
            : fetchError
              ? [{ label: "Logs", href: "/logs" }]
              : undefined
        }
        loading={group === null && fetchError === null}
      >
        {group !== null && (
          <>
            <DropdownMenu>
              <Tooltip>
                <TooltipTrigger asChild>
                  <DropdownMenuTrigger asChild>
                    <Button aria-label={"Download"} disabled={isDownloading} size={"icon-sm"} variant={"ghost"}>
                      {isDownloading ? <Spinner /> : <DownloadIcon />}
                    </Button>
                  </DropdownMenuTrigger>
                </TooltipTrigger>
                <TooltipContent>Download</TooltipContent>
              </Tooltip>
              <DropdownMenuContent align={"end"} className={"w-56"}>
                <DropdownMenuItem onClick={() => void onDownloadWorkbook()}>
                  <FileSpreadsheetIcon />
                  Excel Workbook
                </DropdownMenuItem>
                <DropdownMenuItem disabled={!hasTables} onClick={() => void onDownloadWord()}>
                  <FileTextIcon />
                  Word Report
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
            <DropdownMenu>
              <Tooltip>
                <TooltipTrigger asChild>
                  <DropdownMenuTrigger asChild>
                    <Button aria-label={"More Actions"} size={"icon-sm"} variant={"ghost"}>
                      <EllipsisVerticalIcon />
                    </Button>
                  </DropdownMenuTrigger>
                </TooltipTrigger>
                <TooltipContent>More Actions</TooltipContent>
              </Tooltip>
              <DropdownMenuContent align={"end"} className={"w-44"}>
                <DropdownMenuItem onClick={openRenameDialog}>
                  <PencilIcon />
                  Rename Group
                </DropdownMenuItem>
                <DropdownMenuItem onClick={() => setIsDeleteAlertOpen(true)} variant={"destructive"}>
                  <Trash2Icon />
                  Delete Group
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </>
        )}
      </PageHeader>

      <div className={"flex min-h-0 min-w-0 flex-1 flex-col gap-6 overflow-hidden"}>
        {group === null && fetchError === null && (
          <div className={"flex flex-col gap-4"}>
            <Skeleton className={"h-9 w-full rounded-none max-md:h-[50px]"} />
            <div className={"flex flex-col gap-4 px-4"}>
              <Skeleton className={"h-16 w-full"} />
              <Skeleton className={"h-64 w-full"} />
            </div>
          </div>
        )}

        {fetchError !== null && (
          <div className={"p-4"}>
            <Alert variant={"destructive"}>
              <AlertTitle>Could Not Load the Log Group</AlertTitle>
              <AlertDescription className={"flex flex-col items-start gap-3"}>
                {fetchError}
                <Button onClick={() => void fetchGroup()} size={"sm"} variant={"outline"}>
                  Try Again
                </Button>
              </AlertDescription>
            </Alert>
          </div>
        )}

        {group !== null && (
          <Tabs className={"h-full gap-0"} onValueChange={onTabChange} value={activeTab}>
            <TabsList className={"w-full rounded-none border-b bg-sidebar"}>
              <TabsTrigger value={"data"}>Data</TabsTrigger>
              <TabsTrigger value={"processes"}>
                Processes
                {hasActiveProcesses && <Spinner aria-label={"Processing Files"} className={"size-3.5"} />}
              </TabsTrigger>
              <TabsTrigger value={"chat"}>Chat</TabsTrigger>
              {hasTables && <TabsTrigger value={"report"}>Report</TabsTrigger>}
            </TabsList>

            <TabsContent className={"flex flex-col gap-4 overflow-y-auto p-4"} value={"data"}>
              <UploadSection
                compact={hasTables}
                logGroupId={id}
                offerSample={processesLoaded && processes.length === 0}
                onUploadSuccess={onUploadSuccess}
              />

              <ParseNotice counts={processCounts} onShowProcesses={() => onTabChange("processes")} />

              <section className={"flex flex-col gap-3 empty:hidden"}>
                {(hasTables || !processesLoaded) && <h2 className={"text-sm font-semibold"}>Tables</h2>}
                {filesError !== null && (
                  <Alert variant={"destructive"}>
                    <AlertTitle>Could Not Load File Details</AlertTitle>
                    <AlertDescription className={"flex flex-col items-start gap-3"}>
                      {filesError}
                      <Button onClick={() => void fetchFiles()} size={"sm"} variant={"outline"}>
                        Try Again
                      </Button>
                    </AlertDescription>
                  </Alert>
                )}
                {!processesLoaded && processesError === null ? (
                  <Skeleton className={"h-48 w-full"} />
                ) : processes.length === 0 && processesError !== null ? (
                  <Alert variant={"destructive"}>
                    <AlertTitle>Could Not Load the Tables</AlertTitle>
                    <AlertDescription className={"flex flex-col items-start gap-3"}>
                      {processesError}
                      <Button onClick={() => void fetchProcesses()} size={"sm"} variant={"outline"}>
                        Try Again
                      </Button>
                    </AlertDescription>
                  </Alert>
                ) : hasTables ? (
                  <TablesTab
                    entryId={id}
                    files={files}
                    highlightRequest={tableHighlightRequest}
                    onHighlightHandled={onTableHighlightHandled}
                    processes={processes}
                  />
                ) : processes.length > 0 && processCounts.active === 0 && processCounts.failed === 0 ? (
                  <p className={"text-sm text-muted-foreground"}>No tables were found in the uploaded files.</p>
                ) : null}
              </section>
            </TabsContent>

            <TabsContent className={"flex flex-col gap-3 overflow-y-auto p-4"} value={"processes"}>
              <h2 className={"sr-only"}>Processes</h2>
              <ProcessesTab
                error={processesError}
                files={files}
                isLoading={processesLoading}
                onReload={() => void fetchProcesses()}
                onRetryProcess={onRetryProcess}
                onShowTables={onShowProcessTables}
                processes={processes}
                retryingProcessIds={retryingProcessIds}
              />
            </TabsContent>

            <TabsContent className={"flex flex-col overflow-hidden"} value={"chat"}>
              <ChatbotTab
                entryId={id}
                groupName={group?.name ?? "this log group"}
                onShowData={() => onTabChange("data")}
                tables={processesLoaded ? tables : null}
              />
            </TabsContent>

            <TabsContent className={"flex flex-col gap-6 overflow-y-auto p-4 md:p-6"} value={"report"}>
              <ReportTab logGroupId={id} tableNames={tables} />
            </TabsContent>
          </Tabs>
        )}
      </div>

      <Dialog onOpenChange={setIsRenameDialogOpen} open={isRenameDialogOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Rename Log Group</DialogTitle>
            <DialogDescription>Enter a new name for this log group.</DialogDescription>
          </DialogHeader>

          <form className={"flex flex-col gap-4"} onSubmit={onRename}>
            <FieldGroup>
              <Field>
                <FieldLabel htmlFor={"rename-log-group"}>Name</FieldLabel>
                <FieldContent>
                  <Input
                    aria-describedby={renameError === null ? undefined : "rename-log-group-error"}
                    aria-invalid={renameError !== null}
                    autoComplete={"off"}
                    id={"rename-log-group"}
                    onChange={(event) => setRenameName(event.target.value)}
                    placeholder={"e.g. Production API Logs"}
                    value={renameName}
                  />
                  {renameError !== null && <FieldError id={"rename-log-group-error"}>{renameError}</FieldError>}
                </FieldContent>
              </Field>

              <div className={"flex justify-end gap-2"}>
                <Button onClick={() => setIsRenameDialogOpen(false)} type={"button"} variant={"outline"}>
                  Cancel
                </Button>
                <Button disabled={isRenaming} type={"submit"}>
                  {isRenaming && <Spinner />}
                  Save Changes
                </Button>
              </div>
            </FieldGroup>
          </form>
        </DialogContent>
      </Dialog>

      <AlertDialog onOpenChange={setIsDeleteAlertOpen} open={isDeleteAlertOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Delete Log Group?</AlertDialogTitle>
            <AlertDialogDescription>
              This will permanently delete <strong className={"text-foreground"}>{group?.name}</strong> and all
              associated data. This action cannot be undone.
            </AlertDialogDescription>
          </AlertDialogHeader>

          <AlertDialogFooter>
            <AlertDialogCancel disabled={isDeleting}>Cancel</AlertDialogCancel>
            <AlertDialogAction disabled={isDeleting} onClick={() => void onDelete()} variant={"destructive"}>
              {isDeleting && <Spinner />}
              Delete
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
