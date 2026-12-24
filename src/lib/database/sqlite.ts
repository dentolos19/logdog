export type Row = Record<string, unknown>;
export type Value = string | number | null;
export type Statement = { sql: string; params: Value[] };

/** One SQLite database, in D1 or a Durable Object: statements run one at a time and a batch is atomic. */
export interface Executor {
  all(statement: Statement): Promise<{ rows: Row[]; changes: number }>;
  batch(statements: readonly Statement[]): Promise<{ rows: Row[]; changes: number }[]>;
}

/** Binds a JSON value as a SQLite parameter; booleans become `0` and `1`. */
export function bind(value: unknown): Value {
  if (value === null || value === undefined) return null;
  if (typeof value === "boolean") return value ? 1 : 0;
  if (typeof value === "string" || typeof value === "number") return value;
  throw new Error("Unsupported SQL parameter.");
}

export function d1Executor(database: D1Database): Executor {
  const prepare = (statement: Statement) => database.prepare(statement.sql).bind(...statement.params);
  const result = (value: D1Result<Row>) => ({ rows: value.results ?? [], changes: value.meta.changes ?? 0 });
  return {
    all: async (statement) => result(await prepare(statement).all<Row>()),
    batch: async (statements) =>
      statements.length ? (await database.batch<Row>(statements.map(prepare))).map(result) : [],
  };
}

/** A Durable Object's own SQLite storage, answering as D1 does. */
export function objectExecutor(storage: DurableObjectStorage): Executor {
  const total = () => storage.sql.exec<{ n: number }>("SELECT total_changes() AS n").one().n;
  const plain = (row: Record<string, SqlStorageValue>) =>
    Object.fromEntries(
      Object.entries(row).map(([key, value]) => [
        key,
        value instanceof ArrayBuffer ? Array.from(new Uint8Array(value)) : value,
      ]),
    );
  const run = ({ sql, params }: Statement) => {
    const before = total();
    const rows = storage.sql
      .exec(sql, ...params)
      .toArray()
      .map(plain);
    return { rows, changes: total() - before };
  };
  return {
    all: async (statement) => run(statement),
    batch: async (statements) => storage.transactionSync(() => statements.map(run)),
  };
}
