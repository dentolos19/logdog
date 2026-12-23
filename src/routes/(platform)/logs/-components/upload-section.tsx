import { AlertCircleIcon, CheckCircle2Icon, FileTextIcon, UploadIcon, XIcon } from "lucide-react";
import { useCallback, useRef, useState } from "react";
import { toast } from "sonner";

import { Alert, AlertDescription, AlertTitle } from "#/components/ui/alert";
import { Button } from "#/components/ui/button";
import { Spinner } from "#/components/ui/spinner";
import { type UploadFileOutcome, uploadLogFiles } from "#/lib/logs";

type UploadSectionProps = {
  logGroupId: string;
  onUploadSuccess: () => void;
  onNavigateToProcesses: () => void;
};

export function UploadSection({ logGroupId, onUploadSuccess, onNavigateToProcesses }: UploadSectionProps) {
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

  const onUpload = async () => {
    if (selectedFiles.length === 0) {
      return;
    }

    setIsUploading(true);
    setUploadError(null);
    setQueueOutcomes([]);

    try {
      const response = await uploadLogFiles(logGroupId, selectedFiles);
      const queuedOutcomes = response.outcomes.filter((outcome) => outcome.status === "queued");
      const failedOutcomes = response.outcomes.filter((outcome) => outcome.status !== "queued");

      setQueueOutcomes(response.outcomes);
      setSelectedFiles([]);

      if (failedOutcomes.length === 0) {
        toast.success(`Queued ${queuedOutcomes.length} ${queuedOutcomes.length === 1 ? "process" : "processes"}.`);
      } else {
        toast.warning(
          `Queued ${queuedOutcomes.length} ${queuedOutcomes.length === 1 ? "process" : "processes"}; ${failedOutcomes.length} failed.`,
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

  return (
    <section className={"flex flex-col gap-3"}>
      <h2 className={"text-sm font-semibold"}>Upload Logs</h2>

      <div
        className={[
          "flex cursor-pointer flex-col items-center justify-center gap-2 rounded-lg border border-dashed p-8 text-center transition-colors",
          isDragOver ? "border-primary bg-primary/5" : "hover:bg-muted/40",
          "outline-none focus-visible:border-ring focus-visible:ring-3 focus-visible:ring-ring/50",
        ].join(" ")}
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
          <p className={"text-sm font-medium"}>Drop Files Here or Click to Browse</p>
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

      {selectedFiles.length > 0 && (
        <ul className={"flex flex-col gap-1.5"}>
          {selectedFiles.map((file) => (
            <li className={"flex items-center gap-2 rounded-md border px-3 py-2"} key={file.name}>
              <FileTextIcon className={"size-4 shrink-0 text-muted-foreground"} />
              <span className={"flex-1 truncate font-mono text-sm"}>{file.name}</span>
              <span className={"shrink-0 text-xs text-muted-foreground"}>{(file.size / 1024).toFixed(1)} KB</span>
              <Button
                aria-label={`Remove ${file.name}`}
                disabled={isUploading}
                onClick={() => removeFile(file.name)}
                size={"icon-xs"}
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
          <p className={"text-xs text-muted-foreground"}>
            {selectedFiles.length} {selectedFiles.length === 1 ? "file" : "files"} selected
          </p>
          <Button disabled={isUploading} onClick={() => void onUpload()} size={"sm"}>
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

      {queueOutcomes.length > 0 && (
        <Alert>
          <CheckCircle2Icon className={"size-4 text-green-500"} />
          <AlertTitle>Queued for Processing</AlertTitle>
          <AlertDescription className={"flex flex-col gap-2"}>
            <span>
              {queueOutcomes.filter((outcome) => outcome.status === "queued").length} of {queueOutcomes.length}{" "}
              {queueOutcomes.length === 1 ? "file" : "files"} queued for processing.
              {queueOutcomes.some((outcome) => outcome.status !== "queued") && (
                <span className={"text-destructive"}>
                  {" "}
                  {queueOutcomes.filter((outcome) => outcome.status !== "queued").length} failed.
                </span>
              )}
            </span>
            <Button className={"w-fit"} onClick={onNavigateToProcesses} size={"sm"} variant={"outline"}>
              View Processes
            </Button>
          </AlertDescription>
        </Alert>
      )}
    </section>
  );
}
