import { TriangleAlertIcon } from "lucide-react";

import { Button } from "#/components/ui/button";
import { Spinner } from "#/components/ui/spinner";
import { plural, type ProcessCounts } from "#/routes/(platform)/logs/-components/table-summaries";

/** Says beside the tables which files are still being parsed and which could not be. */
export function ParseNotice({ counts, onShowProcesses }: { counts: ProcessCounts; onShowProcesses: () => void }) {
  const { active, failed } = counts;

  return (
    <div aria-live={"polite"} className={"empty:hidden"}>
      {(active > 0 || failed > 0) && (
        <div className={"flex flex-wrap items-center gap-x-3 gap-y-1 rounded-md border bg-card py-2 pr-2 pl-4"}>
          {active > 0 ? (
            <Spinner aria-hidden className={"shrink-0 text-primary"} />
          ) : (
            <TriangleAlertIcon aria-hidden className={"size-4 shrink-0 text-warning"} />
          )}
          <div className={"flex min-w-0 flex-1 basis-52 flex-col gap-0.5 py-1 text-sm"}>
            {active > 0 && (
              <p>
                Parsing {plural(active, "file")}…{" "}
                <span className={"text-muted-foreground max-md:block"}>Tables appear here as they are ready.</span>
              </p>
            )}
            {failed > 0 && <p>{plural(failed, "file")} could not be parsed.</p>}
          </div>
          <Button className={"max-md:ml-4"} onClick={onShowProcesses} size={"sm"} variant={"ghost"}>
            View Processes
          </Button>
        </div>
      )}
    </div>
  );
}
