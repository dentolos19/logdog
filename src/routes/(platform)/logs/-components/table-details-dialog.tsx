import { Badge } from "#/components/ui/badge";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "#/components/ui/dialog";
import { plural, type TableColumn, type TableSummary } from "#/routes/(platform)/logs/-components/table-summaries";

export function TableDetailsDialog({ table, onClose }: { table: TableSummary; onClose: () => void }) {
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
          <DialogTitle className={"leading-snug wrap-anywhere"}>{table.name}</DialogTitle>
          <DialogDescription className={"wrap-anywhere"}>
            {plural(table.columns.length, "column")} and {plural(table.rowCount, "row")} from{" "}
            {table.sourceFile?.name ?? "an unknown source file"}.
          </DialogDescription>
        </DialogHeader>

        <ul className={"min-h-0 flex-1 divide-y overflow-y-auto rounded-md border"}>
          {table.columns.map((column) => (
            <ColumnDetailRow column={column} key={column.name} />
          ))}
        </ul>
      </DialogContent>
    </Dialog>
  );
}

function ColumnDetailRow({ column }: { column: TableColumn }) {
  return (
    <li className={"flex flex-col gap-1 px-3 py-2"}>
      <div className={"flex items-center gap-2"}>
        <span className={"min-w-0 font-mono text-sm wrap-anywhere"}>{column.name}</span>
        <div className={"ml-auto flex shrink-0 items-center gap-2"}>
          {column.primary_key && <Badge variant={"outline"}>Primary Key</Badge>}
          {!column.nullable && !column.primary_key && <Badge variant={"outline"}>Required</Badge>}
          <span className={"font-mono text-xs text-muted-foreground"}>{column.type}</span>
        </div>
      </div>
      {column.description !== "" && <p className={"text-xs text-muted-foreground"}>{column.description}</p>}
    </li>
  );
}
