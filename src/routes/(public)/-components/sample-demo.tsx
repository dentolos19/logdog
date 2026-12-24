import { useEffect, useState } from "react";

import { Button } from "#/components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "#/components/ui/table";
import { cn } from "#/lib/utils";
import trace from "#/routes/(public)/-components/key-value-trace.json";

const STEP_MS = 90;
const line = trace.lines[trace.lines.length - 1];
const row = trace.rows[trace.rows.length - 1];

/** The column a raw field ends up in. Fields without a column of their own go to `extra`. */
function columnOf(field: string) {
  return trace.columns.includes(field) ? field : "extra";
}

/**
 * One line of a sample file, which visitors parse themselves. Its fields move into a table one at a time, and pointing
 * at a column afterwards marks the text it came from.
 */
export function SampleDemo() {
  const [found, setFound] = useState<number>();
  const [pointed, setPointed] = useState("pressure_pa");

  const started = found !== undefined;
  const finished = found === trace.columns.length;
  const column = finished ? pointed : started ? trace.columns[found - 1] : undefined;

  useEffect(() => {
    if (found === undefined || found === trace.columns.length) return;
    const timer = setTimeout(() => setFound(found + 1), STEP_MS);
    return () => clearTimeout(timer);
  }, [found]);

  const handleParse = () => {
    const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    setFound(still ? trace.columns.length : 0);
  };

  return (
    <figure className={"overflow-hidden rounded-xl border bg-card"}>
      <figcaption className={"px-4 pt-5 text-sm text-muted-foreground md:px-8 md:pt-7"}>
        One line from {trace.file}
      </figcaption>
      <p className={"px-4 pt-3 font-mono text-[15px] leading-7 wrap-anywhere md:px-8 md:text-xl md:leading-9"}>
        {line.split(" ").map((token) => {
          const [field, value] = token.split("=");
          const target = columnOf(field);
          const active = target === column;
          const read = started && trace.columns.indexOf(target) < found;
          return (
            <span key={field}>
              <span
                className={cn(
                  "rounded-xs transition-colors duration-200",
                  active ? "bg-primary text-primary-foreground" : !read && "text-muted-foreground",
                )}
                onPointerEnter={() => setPointed(target)}
              >
                <span className={cn(!active && "text-muted-foreground")}>{field}=</span>
                {value}
              </span>{" "}
            </span>
          );
        })}
      </p>
      <div className={"flex min-h-20 items-center px-4 md:min-h-24 md:px-8"}>
        {started ? (
          <p className={"text-sm text-muted-foreground"} role={"status"}>
            {finished
              ? `${trace.columns.length} columns found. Point at one to see where it came from.`
              : "Finding the fields…"}
          </p>
        ) : (
          <Button className={"h-11 px-5"} onClick={handleParse} variant={"outline"}>
            Parse This Line
          </Button>
        )}
      </div>

      <div
        className={cn(
          "grid transition-[grid-template-rows] duration-300 ease-out",
          started ? "grid-rows-[1fr]" : "invisible grid-rows-[0fr]",
        )}
      >
        <div className={"min-h-0 overflow-hidden"}>
          <Table className={"border-t font-mono text-[13px]"} containerClassName={"hidden md:block"}>
            <TableHeader>
              <TableRow className={"hover:bg-transparent"}>
                {trace.columns.map((name, index) => (
                  <TableHead
                    className={cn(
                      "px-2 transition duration-200 first:pl-8 last:pr-8",
                      isNumeric(name) && "text-right",
                      name === column ? "bg-primary text-primary-foreground" : "text-muted-foreground",
                      index >= (found ?? 0) && "opacity-0",
                    )}
                    key={name}
                    onPointerEnter={() => setPointed(name)}
                  >
                    {name}
                  </TableHead>
                ))}
              </TableRow>
            </TableHeader>
            <TableBody>
              <TableRow className={"hover:bg-transparent"}>
                {trace.columns.map((name, index) => (
                  <TableCell
                    className={cn(
                      "px-2 py-4 whitespace-nowrap transition duration-300 first:pl-8 last:pr-8",
                      isNumeric(name) && "text-right tabular-nums",
                      name === column && "bg-primary/10",
                      index >= (found ?? 0) && "-translate-y-3 opacity-0",
                    )}
                    key={name}
                    onPointerEnter={() => setPointed(name)}
                  >
                    {row[index]}
                  </TableCell>
                ))}
              </TableRow>
            </TableBody>
          </Table>

          {/* Twelve columns do not fit a phone, so it shows the row as a list. */}
          <dl className={"divide-y border-t font-mono text-[13px] md:hidden"}>
            {trace.columns.map((name, index) => (
              <div
                className={cn(
                  "flex justify-between gap-4 px-4 py-2 transition duration-200",
                  name === column && "bg-primary/10",
                  index >= (found ?? 0) && "opacity-0",
                )}
                key={name}
                onPointerEnter={() => setPointed(name)}
              >
                <dt className={name === column ? "text-primary" : "text-muted-foreground"}>{name}</dt>
                <dd className={"text-right wrap-anywhere"}>{row[index]}</dd>
              </div>
            ))}
          </dl>
        </div>
      </div>
    </figure>
  );
}

function isNumeric(column: string) {
  return typeof row[trace.columns.indexOf(column)] === "number";
}
