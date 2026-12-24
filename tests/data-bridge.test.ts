import { expect, test } from "bun:test";

import { serveData, serveMegabase } from "#/lib/data-bridge.server";
import { objectExecutor } from "#/lib/database/sqlite";

import { MemoryBucket } from "./helpers/bucket";
import { executor, objectStorage, sqlite } from "./helpers/sqlite";

const GROUP = "0b3f8c1e-0000-4000-8000-00000000000a";
const OTHER_GROUP = "0b3f8c1e-0000-4000-8000-00000000000b";

function bridge() {
  const database = executor(sqlite());
  const objects = new Map<string, DurableObjectStorage>();
  const megabase = (groupId: string) => {
    const storage = objects.get(groupId) ?? objectStorage();
    objects.set(groupId, storage);
    const fetch = (request: Request) => serveMegabase(request, objectExecutor(storage), () => storage.deleteAll());
    return { fetch: fetch as Fetcher["fetch"] };
  };
  const bucket = new MemoryBucket();
  const send = (path: string, init?: RequestInit) =>
    serveData(new Request(`http://192.0.2.1/${path}`, init), path.split("?")[0], {
      database,
      megabase,
      bucket: bucket.binding(),
    });
  const post = (path: string, body: unknown) => send(path, { method: "POST", body: JSON.stringify(body) });
  return { bucket, objects, send, post };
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

test("each log group has its own database", async () => {
  const { objects, post, send } = bridge();
  const url = `megabase/${GROUP}`;
  await post(`${url}/batch`, {
    statements: [
      { sql: 'CREATE TABLE "parsed" ("id" TEXT PRIMARY KEY NOT NULL, "message" TEXT)' },
      { sql: 'INSERT INTO "parsed" VALUES (?, ?)', params: ["1", "started"] },
    ],
  });
  const parsed = await post(`${url}/query`, { sql: "SELECT message, CAST('ab' AS BLOB) AS bytes FROM parsed" });
  expect(await parsed.json()).toEqual({ rows: [{ message: "started", bytes: [97, 98] }], changes: 0 });
  // Parsed-table SQL can never reach accounts or another group's tables.
  for (const [group, table] of [
    [GROUP, "users"],
    [OTHER_GROUP, "parsed"],
  ]) {
    const hidden = await post(`megabase/${group}/query`, { sql: `SELECT * FROM ${table}` });
    expect(hidden.status).toBe(500);
    expect(((await hidden.json()) as { error: string }).error).toContain("no such table");
  }

  const failed = await post(`${url}/batch`, {
    statements: [
      { sql: 'INSERT INTO "parsed" VALUES (?, ?)', params: ["2", "stopped"] },
      { sql: 'INSERT INTO "parsed" VALUES (?, ?)', params: ["1", "again"] },
    ],
  });
  expect(((await failed.json()) as { error: string }).error).toContain("UNIQUE");
  const count = await post(`${url}/query`, { sql: "SELECT count(*) AS n FROM parsed" });
  expect(((await count.json()) as { rows: unknown[] }).rows).toEqual([{ n: 1 }]);

  expect((await send(url)).status).toBe(405);
  expect((await send(url, { method: "DELETE" })).status).toBe(204);
  expect((await post(`${url}/query`, { sql: "SELECT * FROM parsed" })).status).toBe(500);
  expect((await post("megabase/not-a-group/query", { sql: "SELECT 1" })).status).toBe(404);
  expect((await post(`${url}/other`, { sql: "SELECT 1" })).status).toBe(404);
  expect(objects.size).toBe(2);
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
