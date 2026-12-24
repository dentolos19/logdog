import { createFileRoute, Link, useNavigate } from "@tanstack/react-router";
import { ChevronRightIcon, PlusIcon, ScrollTextIcon } from "lucide-react";
import { type FormEvent, useCallback, useEffect, useMemo, useState } from "react";
import { toast } from "sonner";
import { z } from "zod";

import { Alert, AlertDescription, AlertTitle } from "#/components/ui/alert";
import { Button } from "#/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "#/components/ui/dialog";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "#/components/ui/empty";
import { Field, FieldContent, FieldError, FieldGroup, FieldLabel } from "#/components/ui/field";
import { Input } from "#/components/ui/input";
import { Skeleton } from "#/components/ui/skeleton";
import { Spinner } from "#/components/ui/spinner";
import { createLogGroup, listLogGroups, type LogGroup } from "#/lib/logs";
import { PageHeader } from "#/routes/(platform)/-components/page-header";
import { plural } from "#/routes/(platform)/logs/-components/table-summaries";

export const Route = createFileRoute("/(platform)/logs/")({
  // `create` opens the form for a new group.
  validateSearch: z.object({ create: z.literal(true).optional().catch(undefined) }),
  head: () => ({ meta: [{ title: "Logs - Logdog" }] }),
  component: LogsPage,
});

function LogsPage() {
  const navigate = useNavigate();
  const { create } = Route.useSearch();
  const [groups, setGroups] = useState<LogGroup[] | null>(null);
  const [fetchError, setFetchError] = useState<string | null>(null);
  const [isDialogOpen, setIsDialogOpen] = useState(create === true);
  const [name, setName] = useState("");
  const [createError, setCreateError] = useState<string | null>(null);
  const [isSubmitting, setIsSubmitting] = useState(false);

  const fetchGroups = useCallback(async () => {
    setFetchError(null);
    try {
      const data = await listLogGroups();
      setGroups(data);
    } catch (error) {
      setFetchError(error instanceof Error ? error.message : "Could not load log groups.");
    }
  }, []);

  useEffect(() => {
    void fetchGroups();
  }, [fetchGroups]);

  const localValidationError = useMemo(() => {
    if (!name.trim()) {
      return "Name is required.";
    }
    if (name.trim().length > 200) {
      return "Name must be 200 characters or less.";
    }
    return null;
  }, [name]);

  const onSubmit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setCreateError(null);

    if (localValidationError !== null) {
      setCreateError(localValidationError);
      return;
    }

    setIsSubmitting(true);
    try {
      const created = await createLogGroup({ name: name.trim() });
      setName("");
      setIsDialogOpen(false);
      toast.success("Log group created.");
      await navigate({ to: "/logs/$id", params: { id: created.id } });
    } catch (error) {
      setCreateError(error instanceof Error ? error.message : "Could not create the log group.");
    } finally {
      setIsSubmitting(false);
    }
  };

  const onOpenChange = (open: boolean) => {
    setIsDialogOpen(open);
    setName("");
    setCreateError(null);
    if (!open && create) void navigate({ replace: true, to: "/logs" });
  };

  return (
    <div className={"flex h-full flex-col"}>
      <Dialog onOpenChange={onOpenChange} open={isDialogOpen}>
        <PageHeader breadcrumbs={[{ label: "Logs" }]}>
          <DialogTrigger asChild>
            <Button size={"sm"}>
              <PlusIcon />
              New Log Group
            </Button>
          </DialogTrigger>
        </PageHeader>

        <DialogContent>
          <DialogHeader>
            <DialogTitle>New Log Group</DialogTitle>
            <DialogDescription>Create a new log group to organize and analyze your log files.</DialogDescription>
          </DialogHeader>

          <form className={"flex flex-col gap-4"} onSubmit={onSubmit}>
            <FieldGroup>
              <Field>
                <FieldLabel htmlFor={"log-group-name"}>Name</FieldLabel>
                <FieldContent>
                  <Input
                    aria-describedby={createError === null ? undefined : "log-group-name-error"}
                    aria-invalid={createError !== null}
                    autoComplete={"off"}
                    id={"log-group-name"}
                    onChange={(event) => setName(event.target.value)}
                    placeholder={"e.g. Production API Logs"}
                    value={name}
                  />
                  {createError !== null && <FieldError id={"log-group-name-error"}>{createError}</FieldError>}
                </FieldContent>
              </Field>

              <div className={"flex justify-end gap-2"}>
                <Button onClick={() => onOpenChange(false)} type={"button"} variant={"outline"}>
                  Cancel
                </Button>
                <Button disabled={isSubmitting} type={"submit"}>
                  {isSubmitting && <Spinner />}
                  Create
                </Button>
              </div>
            </FieldGroup>
          </form>
        </DialogContent>
      </Dialog>

      <div className={"flex flex-1 flex-col p-4 md:p-6"}>
        {groups === null && fetchError === null && (
          <div className={"flex flex-col gap-2"}>
            {[1, 2, 3].map((index) => (
              <div className={"flex h-[70px] flex-col justify-center gap-2 rounded-md border px-4"} key={index}>
                <Skeleton className={"h-4 w-40"} />
                <Skeleton className={"h-3 w-56 max-w-full"} />
              </div>
            ))}
          </div>
        )}

        {fetchError !== null && (
          <Alert variant={"destructive"}>
            <AlertTitle>Could Not Load the Log Groups</AlertTitle>
            <AlertDescription className={"flex flex-col items-start gap-3"}>
              {fetchError}
              <Button onClick={() => void fetchGroups()} size={"sm"} variant={"outline"}>
                Try Again
              </Button>
            </AlertDescription>
          </Alert>
        )}

        {groups !== null && groups.length === 0 && (
          <Empty className={"border"}>
            <EmptyHeader>
              <EmptyMedia variant={"icon"}>
                <ScrollTextIcon />
              </EmptyMedia>
              <EmptyTitle>No Log Groups Yet</EmptyTitle>
              <EmptyDescription>Create a log group to start organizing and analyzing your log files.</EmptyDescription>
            </EmptyHeader>
            <Button onClick={() => onOpenChange(true)}>
              <PlusIcon />
              New Log Group
            </Button>
          </Empty>
        )}

        {groups !== null && groups.length > 0 && (
          <div className={"flex flex-col gap-2"}>
            {groups.map((group) => (
              <Link
                className={
                  "group flex items-center gap-4 rounded-md border px-4 py-3 transition-colors outline-none hover:border-muted-foreground/50 hover:bg-muted/50 focus-visible:border-ring focus-visible:ring-3 focus-visible:ring-ring/50"
                }
                key={group.id}
                params={{ id: group.id }}
                to={"/logs/$id"}
              >
                <div className={"flex min-w-0 flex-1 flex-col gap-1"}>
                  <span className={"line-clamp-2 font-medium wrap-anywhere"}>{group.name}</span>
                  <span className={"flex flex-wrap gap-x-4 text-xs text-muted-foreground tabular-nums"}>
                    <span>{plural(group.file_count, "file")}</span>
                    <span>{plural(group.table_count, "table")}</span>
                    <span>
                      Created{" "}
                      {new Date(group.created_at).toLocaleDateString("en-US", {
                        month: "short",
                        day: "numeric",
                        year: "numeric",
                      })}
                    </span>
                  </span>
                </div>
                <ChevronRightIcon
                  aria-hidden
                  className={"size-4 shrink-0 text-muted-foreground transition-transform group-hover:translate-x-0.5"}
                />
              </Link>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}
