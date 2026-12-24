import { expect, test } from "bun:test";

import { serveData } from "#/lib/data-bridge.server";

import { MemoryBucket } from "./helpers/bucket";
import { executor, sqlite } from "./helpers/sqlite";

function bridge() {
  const main = sqlite("migrations");
  const megabase = sqlite("migrations-megabase");
  const bucket = new MemoryBucket();
  const send = (path: string, init?: RequestInit) =>
    serveData(new Request(`http://192.0.2.1/${path}`, init), path.split("?")[0], {
      databases: { main: executor(main), megabase: executor(megabase) },
      bucket: bucket.binding(),
    });
  const post = (path: string, body: unknown) => send(path, { method: "POST", body: JSON.stringify(body) });
  return { bucket, send, post };
}

test("queries bind parameters and report changed rows", async () => {
  const { post } = bridge();
  const inserted = await post("main/query", {
    sql: "INSERT INTO users (id, email, password) VALUES (?, ?, ?) RETURNING email",
    params: ["0b3f8c1e-0000-4000-8000-000000000001", "analyst@example.com", "hash"],
  });
  expect(await inserted.json()).toEqual({ rows: [{ email: "analyst@example.com" }], changes: 1 });
  const selected = await post("main/query", { sql: "SELECT ? AS flag, created_at FROM users", params: [true] });
  const { rows, changes } = (await selected.json()) as {
    rows: { flag: number; created_at: string }[];
    changes: number;
  };
  expect(changes).toBe(0);
  expect(rows[0].flag).toBe(1);
  expect(rows[0].created_at).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/);
});

test("the databases are separate", async () => {
  const { post } = bridge();
  await post("megabase/batch", {
    statements: [
      { sql: 'CREATE TABLE "parsed" ("id" TEXT PRIMARY KEY NOT NULL, "message" TEXT)' },
      { sql: "INSERT INTO tables (table_name, schema_json) VALUES (?, ?)", params: ["parsed", "{}"] },
    ],
  });
  const parsed = await post("megabase/query", { sql: "SELECT table_name FROM tables" });
  expect(await parsed.json()).toEqual({ rows: [{ table_name: "parsed" }], changes: 0 });
  // Accounts live only in the main database, so parsed-table SQL can never reach them.
  const hidden = await post("megabase/query", { sql: "SELECT * FROM users" });
  expect(hidden.status).toBe(500);
  expect(((await hidden.json()) as { error: string }).error).toContain("no such table");
});

test("batches apply atomically", async () => {
  const { post } = bridge();
  const user = ["0b3f8c1e-0000-4000-8000-000000000002", "dup@example.com", "hash"];
  const failed = await post("main/batch", {
    statements: [
      { sql: "INSERT INTO users (id, email, password) VALUES (?, ?, ?)", params: user },
      { sql: "INSERT INTO users (id, email, password) VALUES (?, ?, ?)", params: user },
    ],
  });
  expect(failed.status).toBe(500);
  expect(((await failed.json()) as { error: string }).error).toContain("UNIQUE");
  const count = await post("main/query", { sql: "SELECT count(*) AS n FROM users" });
  expect(((await count.json()) as { rows: unknown[] }).rows).toEqual([{ n: 0 }]);
});

test("invalid requests are rejected", async () => {
  const { send, post } = bridge();
  expect((await post("main/query", { params: [] })).status).toBe(400);
  expect((await post("main/query", { sql: "SELECT ?", params: [{ nested: true }] })).status).toBe(400);
  expect((await send("main/query")).status).toBe(405);
  expect((await post("other/query", { sql: "SELECT 1" })).status).toBe(404);
  expect((await send("tables")).status).toBe(404);
});

test("objects round-trip with metadata, listing, and deletion", async () => {
  const { send } = bridge();
  const key = "uploads/a%20b/sensor.csv";
  const put = await send(`objects/${key}`, {
    method: "PUT",
    body: "time,value\n1,2\n",
    headers: { "Content-Type": "text/csv" },
  });
  const { etag } = (await put.json()) as { etag: string };
  expect(etag).toMatch(/^[0-9a-f]{32}$/);

  const whole = await send(`objects/${key}`);
  expect(await whole.text()).toBe("time,value\n1,2\n");
  expect(whole.headers.get("Content-Type")).toBe("text/csv");
  expect(whole.headers.get("ETag")).toBe(`"${etag}"`);

  const head = await send(`objects/${key}`, { method: "HEAD" });
  expect(head.headers.get("Content-Length")).toBe("15");

  const listed = await send("objects?prefix=uploads/");
  expect(await listed.json()).toMatchObject({
    objects: [{ key: "uploads/a b/sensor.csv", size: 15, etag }],
    cursor: null,
    truncated: false,
  });

  expect((await send(`objects/${key}`, { method: "DELETE" })).status).toBe(204);
  expect((await send(`objects/${key}`)).status).toBe(404);
  expect((await send(`objects/${key}`, { method: "HEAD" })).status).toBe(404);
});
