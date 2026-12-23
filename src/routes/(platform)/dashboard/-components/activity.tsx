import { Link } from "@tanstack/react-router";
import { formatDistanceToNowStrict } from "date-fns";
import { ChevronRightIcon } from "lucide-react";
import type { ReactNode } from "react";

import type { DashboardFile, DashboardGroup } from "#/lib/logs";
import { getStatusLabel, ProcessStatusIcon } from "#/routes/(platform)/logs/-components/process-status";
import { plural } from "#/routes/(platform)/logs/-components/table-summaries";

const ROW =
  "group flex min-h-14 items-center gap-3 px-4 py-2.5 transition-colors outline-none hover:bg-muted/50 focus-visible:bg-muted/50 focus-visible:ring-3 focus-visible:ring-ring/50 focus-visible:ring-inset";

/** The newest files. Each opens its table, or its log group when there is no single table to open. */
export function RecentFiles({ files }: { files: DashboardFile[] }) {
  return (
    <ul className={"divide-y border-t"}>
      {files.map((file) => {
        const content = (
          <>
            <ProcessStatusIcon status={file.status ?? "queued"} />
            <span className={"flex min-w-0 flex-1 flex-col gap-0.5"}>
              <span className={"truncate font-mono text-[13px]"} title={file.name}>
                {file.name}
              </span>
              <span className={"truncate text-xs text-muted-foreground"}>{file.group_name}</span>
            </span>
            <span className={"flex shrink-0 flex-col items-end gap-0.5 text-xs text-muted-foreground tabular-nums"}>
              <span className={"text-[13px] text-foreground"}>
                {file.status === "completed" ? plural(file.row_count, "row") : getStatusLabel(file.status ?? "queued")}
              </span>
              <TimeAgo date={file.created_at} />
            </span>
            <RowArrow />
          </>
        );

        return (
          <li key={file.id}>
            {file.table_id === null ? (
              <Link className={ROW} params={{ id: file.group_id }} to={"/logs/$id"}>
                {content}
              </Link>
            ) : (
              <Link className={ROW} params={{ id: file.group_id, tableId: file.table_id }} to={"/logs/$id/$tableId"}>
                {content}
              </Link>
            )}
          </li>
        );
      })}
    </ul>
  );
}

/** Files whose latest run failed, with the reason. Each opens the Processes tab, where it can be tried again. */
export function FailedFiles({ files }: { files: DashboardFile[] }) {
  return (
    <ul className={"divide-y border-t"}>
      {files.map((file) => (
        <li key={file.id}>
          <Link className={ROW} params={{ id: file.group_id }} search={{ tab: "processes" }} to={"/logs/$id"}>
            <ProcessStatusIcon status={"failed"} />
            <span className={"flex min-w-0 flex-1 flex-col gap-0.5"}>
              <span className={"flex min-w-0 flex-wrap items-baseline gap-x-3"}>
                <span className={"font-mono text-[13px] wrap-anywhere"}>{file.name}</span>
                <span className={"min-w-0 truncate text-xs text-muted-foreground"}>{file.group_name}</span>
              </span>
              <span className={"line-clamp-2 text-[13px] wrap-anywhere text-destructive"}>
                {file.error ?? "Parsing failed."}
              </span>
            </span>
            <RowArrow />
          </Link>
        </li>
      ))}
    </ul>
  );
}

export function RecentGroups({ groups }: { groups: DashboardGroup[] }) {
  return (
    <ul className={"divide-y border-t"}>
      {groups.map((group) => (
        <li key={group.id}>
          <Link className={ROW} params={{ id: group.id }} to={"/logs/$id"}>
            <span className={"flex min-w-0 flex-1 flex-col gap-0.5"}>
              <span className={"truncate text-sm font-medium"} title={group.name}>
                {group.name}
              </span>
              <span className={"flex flex-wrap gap-x-3 text-xs text-muted-foreground tabular-nums"}>
                <span>{plural(group.file_count, "file")}</span>
                <span>{plural(group.table_count, "table")}</span>
                <TimeAgo date={group.active_at} />
              </span>
            </span>
            <RowArrow />
          </Link>
        </li>
      ))}
    </ul>
  );
}

function TimeAgo({ date }: { date: string }): ReactNode {
  const value = new Date(date);
  return (
    <time dateTime={date} title={value.toLocaleString("en-US")}>
      {formatDistanceToNowStrict(value, { addSuffix: true })}
    </time>
  );
}

function RowArrow() {
  return (
    <ChevronRightIcon
      aria-hidden
      className={"size-4 shrink-0 text-muted-foreground transition-transform group-hover:translate-x-0.5"}
    />
  );
}
