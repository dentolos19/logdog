import { AlertCircleIcon, CheckCircle2Icon, ClockIcon } from "lucide-react";

import { Spinner } from "#/components/ui/spinner";

export function getStatusLabel(status: string) {
  if (status === "completed") {
    return "Completed";
  }
  if (status === "failed") {
    return "Failed";
  }
  if (status === "processing") {
    return "Parsing…";
  }
  return "Queued";
}

export function ProcessStatusIcon({ status }: { status: string }) {
  if (status === "completed") {
    return <CheckCircle2Icon aria-hidden className={"mt-0.5 size-4 self-start text-success"} />;
  }
  if (status === "failed") {
    return <AlertCircleIcon aria-hidden className={"mt-0.5 size-4 self-start text-destructive"} />;
  }
  if (status === "processing") {
    return <Spinner className={"mt-0.5 size-4 self-start"} />;
  }
  return <ClockIcon aria-hidden className={"mt-0.5 size-4 self-start text-muted-foreground"} />;
}
