import { AlertCircleIcon, FileTextIcon, TriangleAlertIcon, UploadIcon, XIcon } from "lucide-react";
import { useCallback, useRef, useState } from "react";
import { toast } from "sonner";

import { Alert, AlertDescription, AlertTitle } from "#/components/ui/alert";
import { Button } from "#/components/ui/button";
import { Spinner } from "#/components/ui/spinner";
import { type UploadFileOutcome, uploadLogFiles } from "#/lib/logs";
import { cn } from "#/lib/utils";
import { formatFileSize, plural } from "#/routes/(platform)/logs/-components/table-summaries";

type UploadSectionProps = {
  /** Takes less room, for a group that already has tables to show. */
  compact: boolean;
  logGroupId: string;
  /** Offers a sample log, for a group that has no files yet. */
  offerSample: boolean;
  onUploadSuccess: () => void;
};

export function UploadSection({ compact, logGroupId, offerSample, onUploadSuccess }: UploadSectionProps) {
  const [selectedFiles, setSelectedFiles] = useState<File[]>([]);
  const [isDragOver, setIsDragOver] = useState(false);
  const [isUploading, setIsUploading] = useState(false);
  const [uploadError, setUploadError] = useState<string | null>(null);
  const [queueOutcomes, setQueueOutcomes] = useState<UploadFileOutcome[]>([]);
  const fileInputRef = useRef<HTMLInputElement>(null);

  const addFiles = useCallback((incoming: FileList | File[]) => {
    const incomingArray = Array.from(incoming);
    setSelectedFiles((previous) => {
      const existing = new Set(previous.map((file) => file.name));
      return [...previous, ...incomingArray.filter((file) => !existing.has(file.name))];
    });
    setUploadError(null);
  }, []);

  const removeFile = (filename: string) => {
    setSelectedFiles((previous) => previous.filter((file) => file.name !== filename));
  };

  const onUpload = async (files: File[]) => {
    if (files.length === 0) {
      return;
    }

    setIsUploading(true);
    setUploadError(null);
    setQueueOutcomes([]);

    try {
      const response = await uploadLogFiles(logGroupId, files);
      const queuedOutcomes = response.outcomes.filter((outcome) => outcome.status === "queued");
      const failedOutcomes = response.outcomes.filter((outcome) => outcome.status !== "queued");

      setQueueOutcomes(response.outcomes);
      setSelectedFiles([]);

      if (failedOutcomes.length === 0) {
        toast.success(`${plural(queuedOutcomes.length, "file")} uploaded.`);
      } else {
        toast.warning(
          `${plural(queuedOutcomes.length, "file")} uploaded, ${failedOutcomes.length} could not be processed.`,
        );
      }

      await onUploadSuccess();
    } catch (error) {
      const message = error instanceof Error ? error.message : "Could not upload the files.";
      setUploadError(message);
    } finally {
      setIsUploading(false);
    }
  };

  const onUploadSample = async () => {
    setIsUploading(true);
    try {
      const { default: content } = await import("../../../../../samples/etch_sensor_trace.csv?raw");
      await onUpload([new File([content], "etch_sensor_trace.csv", { type: "text/csv" })]);
    } catch {
      toast.error("Could not load the sample file.");
    } finally {
      setIsUploading(false);
    }
  };

  const failedOutcomes = queueOutcomes.filter((outcome) => outcome.status !== "queued");

  return (
    <section className={"flex flex-col gap-3"}>
      <h2 className={cn("text-sm font-semibold", compact && "sr-only")}>Upload Logs</h2>

      <div
        className={cn(
          "flex cursor-pointer items-center gap-3 rounded-md border border-dashed border-muted-foreground/40 transition-colors outline-none focus-visible:border-ring focus-visible:ring-3 focus-visible:ring-ring/50",
          compact ? "px-4 py-3" : "min-h-64 flex-col justify-center p-8 text-center",
          isDragOver ? "border-primary bg-primary/5" : "hover:border-muted-foreground hover:bg-muted/40",
        )}
        onClick={() => fileInputRef.current?.click()}
        onDragLeave={() => setIsDragOver(false)}
        onDragOver={(event) => {
          event.preventDefault();
          setIsDragOver(true);
        }}
        onDrop={(event) => {
          event.preventDefault();
          setIsDragOver(false);
          if (event.dataTransfer.files.length > 0) {
            addFiles(event.dataTransfer.files);
          }
        }}
        onKeyDown={(event) => {
          if (event.key === "Enter" || event.key === " ") {
            event.preventDefault();
            fileInputRef.current?.click();
          }
        }}
        role={"button"}
        tabIndex={0}
      >
        <div className={"flex size-10 shrink-0 items-center justify-center rounded-lg bg-muted"}>
          <UploadIcon className={"size-4 text-muted-foreground"} />
        </div>
        <div className={"flex flex-col gap-0.5"}>
          <p className={"text-sm font-medium"}>
            <span className={"pointer-coarse:hidden"}>Drop Files Here or Click to Browse</span>
            <span className={"hidden pointer-coarse:inline"}>Choose Files to Upload</span>
          </p>
          <p className={"text-xs text-muted-foreground"}>
            Supports plain text, JSON Lines, CSV, syslog, and mixed files up to 25 MB in total.
          </p>
        </div>
      </div>

      <input
        className={"hidden"}
        multiple
        onChange={(event) => {
          if (event.target.files && event.target.files.length > 0) {
            addFiles(event.target.files);
            event.target.value = "";
          }
        }}
        ref={fileInputRef}
        type={"file"}
      />

      {offerSample && selectedFiles.length === 0 && (
        <div className={"flex flex-wrap items-center justify-center gap-x-2 gap-y-1 text-sm text-muted-foreground"}>
          <span>No log at hand?</span>
          <Button disabled={isUploading} onClick={() => void onUploadSample()} size={"sm"} variant={"outline"}>
            {isUploading ? <Spinner data-icon={"inline-start"} /> : <FileTextIcon data-icon={"inline-start"} />}
            {isUploading ? "Uploading…" : "Try a Sample File"}
          </Button>
        </div>
      )}

      {selectedFiles.length > 0 && (
        <ul className={"divide-y rounded-md border"}>
          {selectedFiles.map((file) => (
            <li className={"flex items-center gap-3 py-1.5 pr-2 pl-4"} key={file.name}>
              <FileTextIcon className={"size-4 shrink-0 text-muted-foreground"} />
              <span className={"min-w-0 flex-1 truncate font-mono text-[13px]"}>{file.name}</span>
              <span className={"shrink-0 text-xs text-muted-foreground tabular-nums"}>{formatFileSize(file.size)}</span>
              <Button
                aria-label={`Remove ${file.name}`}
                disabled={isUploading}
                onClick={() => removeFile(file.name)}
                size={"icon-sm"}
                variant={"ghost"}
              >
                <XIcon />
              </Button>
            </li>
          ))}
        </ul>
      )}

      {selectedFiles.length > 0 && (
        <div className={"flex items-center justify-between gap-3"}>
          <p className={"text-sm text-muted-foreground tabular-nums"}>
            {plural(selectedFiles.length, "file")},{" "}
            {formatFileSize(selectedFiles.reduce((total, file) => total + file.size, 0))}
          </p>
          <Button disabled={isUploading} onClick={() => void onUpload(selectedFiles)} size={"sm"}>
            {isUploading ? <Spinner /> : <UploadIcon />}
            {isUploading ? "Uploading…" : "Upload and Process"}
          </Button>
        </div>
      )}

      {uploadError !== null && (
        <Alert variant={"destructive"}>
          <AlertCircleIcon className={"size-4"} />
          <AlertTitle>Upload Failed</AlertTitle>
          <AlertDescription>{uploadError}</AlertDescription>
        </Alert>
      )}

      {failedOutcomes.length > 0 && (
        <Alert>
          <TriangleAlertIcon className={"text-warning!"} />
          <AlertTitle>
            {failedOutcomes.length} of {plural(queueOutcomes.length, "file")} could not be processed
          </AlertTitle>
          <AlertDescription>
            <ul className={"flex flex-col gap-1"}>
              {failedOutcomes.map((outcome) => (
                <li className={"wrap-anywhere"} key={outcome.file_id}>
                  <span className={"font-mono text-[13px] text-foreground"}>{outcome.filename}</span>:{" "}
                  {outcome.error ?? "Could not be queued."}
                </li>
              ))}
            </ul>
          </AlertDescription>
        </Alert>
      )}
    </section>
  );
}
