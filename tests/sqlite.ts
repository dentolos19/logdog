import { Database as SQLite, type SQLQueryBindings } from "bun:sqlite";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

import type { Executor, Row, Statement } from "../src/lib/database/sqlite";

const root = join(import.meta.dirname, "..");

/** An in-memory SQLite database with a directory's migrations applied, standing in for D1. */
export function sqlite(migrations: "migrations" | "migrations-megabase" = "migrations") {
  const database = new SQLite(":memory:", { strict: true });
  // D1 enforces foreign keys.
  database.run("PRAGMA foreign_keys = ON");
  for (const name of readdirSync(join(root, migrations)).sort())
    for (const statement of readFileSync(join(root, migrations, name, "migration.sql"), "utf8").split(
      "--> statement-breakpoint",
    ))
      if (statement.trim()) database.run(statement);
  return database;
}

export function executor(database: SQLite): Executor {
  // D1 reports the rows a statement changed, so a SELECT reports none.
  const total = () => (database.query("SELECT total_changes() AS n").get() as { n: number }).n;
  const run = ({ sql, params }: Statement) => {
    const before = total();
    const rows = database.query(sql).all(...(params as SQLQueryBindings[])) as Row[];
    return { rows, changes: total() - before };
  };
  return {
    all: async (statement) => run(statement),
    batch: async (statements) => database.transaction(() => statements.map(run))(),
  };
}
