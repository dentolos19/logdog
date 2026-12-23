import { type ReactNode, useState } from "react";

import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "#/components/ui/table";
import { cn } from "#/lib/utils";
import trace from "#/routes/(public)/-components/key-value-trace.json";

/** The column a raw field ends up in. Fields without a column of their own go to `extra`. */
function columnOf(field: string) {
  return trace.columns.includes(field) ? field : "extra";
}

/** A sample file before and after parsing. Pointing at a column marks the text it came from. */
export function SampleDemo() {
  const [column, setColumn] = useState("pressure_pa");
  const row = trace.rows[trace.rows.length - 1];

  return (
    <figure className={"overflow-hidden rounded-xl border bg-card"}>
      <PanelTitle detail={`${trace.lines.length} lines`} title={trace.file} />
      <ol className={"flex flex-col gap-4 px-4 py-5 font-mono text-[13px] leading-6 md:gap-2 md:px-6 md:text-sm"}>
        {trace.lines.map((line) => (
          <li className={"wrap-anywhere"} key={line}>
            {line.split(" ").map((token) => {
              const [field, value] = token.split("=");
              const active = columnOf(field) === column;
              return (
                <span key={field}>
                  <span
                    className={cn("rounded-xs", active && "bg-primary text-primary-foreground")}
                    onPointerEnter={() => setColumn(columnOf(field))}
                  >
                    <span className={cn(!active && "text-muted-foreground")}>{field}=</span>
                    {value}
                  </span>{" "}
                </span>
              );
            })}
          </li>
        ))}
      </ol>

      <PanelTitle
        className={"border-t"}
        detail={
          <>
            <span className={"md:hidden"}>{`Row ${trace.rows.length} of ${trace.rows.length}`}</span>
            <span className={"max-md:hidden"}>{`${trace.rows.length} rows`}</span>
          </>
        }
        title={"Parsed Table"}
      />
      <Table className={"font-mono text-[13px]"} containerClassName={"hidden md:block"}>
        <TableHeader>
          <TableRow className={"hover:bg-transparent"}>
            {trace.columns.map((name) => (
              <TableHead
                className={cn(
                  "px-2 first:pl-6 last:pr-6",
                  isNumeric(name) && "text-right",
                  name === column ? "bg-primary text-primary-foreground" : "text-muted-foreground",
                )}
                key={name}
                onPointerEnter={() => setColumn(name)}
              >
                {name}
              </TableHead>
            ))}
          </TableRow>
        </TableHeader>
        <TableBody>
          {trace.rows.map((values) => (
            <TableRow className={"hover:bg-transparent"} key={String(values[0])}>
              {values.map((value, index) => {
                const name = trace.columns[index];
                return (
                  <TableCell
                    className={cn(
                      "px-2 py-3 whitespace-nowrap first:pl-6 last:pr-6",
                      isNumeric(name) && "text-right tabular-nums",
                      name === column && "bg-primary/10",
                    )}
                    key={name}
                    onPointerEnter={() => setColumn(name)}
                  >
                    {value}
                  </TableCell>
                );
              })}
            </TableRow>
          ))}
        </TableBody>
      </Table>

      {/* Twelve columns do not fit a phone, so it shows the last row as a list. */}
      <dl className={"divide-y font-mono text-[13px] md:hidden"}>
        {trace.columns.map((name, index) => (
          <div
            className={cn("flex justify-between gap-4 px-4 py-2", name === column && "bg-primary/10")}
            key={name}
            onPointerEnter={() => setColumn(name)}
          >
            <dt className={name === column ? "text-primary" : "text-muted-foreground"}>{name}</dt>
            <dd className={"text-right wrap-anywhere"}>{row[index]}</dd>
          </div>
        ))}
      </dl>
    </figure>
  );
}

function isNumeric(column: string) {
  return typeof trace.rows[0][trace.columns.indexOf(column)] === "number";
}

function PanelTitle({ title, detail, className }: { title: string; detail: ReactNode; className?: string }) {
  return (
    <div className={cn("flex items-baseline justify-between gap-4 border-b px-4 py-3 text-sm md:px-6", className)}>
      <span className={"font-medium"}>{title}</span>
      <span className={"text-muted-foreground"}>{detail}</span>
    </div>
  );
}
