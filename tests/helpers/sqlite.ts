import { Database as SQLite, type SQLQueryBindings } from "bun:sqlite";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

import type { Executor, Row, Statement } from "#/lib/database/sqlite";

const root = join(import.meta.dirname, "../..");

/** An in-memory SQLite database with the migrations applied, standing in for D1. */
export function sqlite() {
  const database = new SQLite(":memory:", { strict: true });
  // D1 enforces foreign keys.
  database.run("PRAGMA foreign_keys = ON");
  for (const name of readdirSync(join(root, "migrations")).sort())
    for (const statement of readFileSync(join(root, "migrations", name, "migration.sql"), "utf8").split(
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

/** A Durable Object's storage on in-memory SQLite, covering the calls Logdog makes. */
export function objectStorage() {
  let database = new SQLite(":memory:");
  const storage = {
    sql: {
      exec(sql: string, ...params: SQLQueryBindings[]) {
        const rows = database.query(sql).all(...params) as Record<string, unknown>[];
        // Durable Objects return binary values as an `ArrayBuffer`.
        for (const row of rows)
          for (const [key, value] of Object.entries(row))
            if (value instanceof Uint8Array) row[key] = value.slice().buffer;
        return { one: () => rows[0], toArray: () => rows };
      },
    },
    transactionSync: <T>(callback: () => T) => database.transaction(callback)(),
    deleteAll: async () => void (database = new SQLite(":memory:")),
  };
  return storage as unknown as DurableObjectStorage;
}
