import { sql } from "drizzle-orm";
import { index, integer, sqliteTable, text, uniqueIndex } from "drizzle-orm/sqlite-core";

// The main database: accounts, log groups, uploads, and parsing results. Parsed rows live in the megabase.
// Identifiers are lowercase text UUIDs, timestamps are UTC ISO 8601 text with milliseconds, and JSON is stored as
// text. The Python server writes every row through the data bridge (decision 0004).
export const now = sql`(strftime('%Y-%m-%dT%H:%M:%fZ','now'))`;

const timestamp = (name: string) => text(name);
const json = (name: string) => text(name, { mode: "json" });

export const user = sqliteTable(
  "users",
  {
    id: text().primaryKey(),
    email: text().notNull(),
    password: text().notNull(),
    createdAt: timestamp("created_at").default(now).notNull(),
  },
  (table) => [uniqueIndex("users_email_idx").on(table.email)],
);

export const revokedRefreshToken = sqliteTable(
  "revoked_refresh_tokens",
  {
    tokenHash: text("token_hash").primaryKey(),
    expiresAt: timestamp("expires_at"),
  },
  (table) => [index("revoked_refresh_tokens_expires_at_idx").on(table.expiresAt)],
);

export const asset = sqliteTable(
  "assets",
  {
    id: text().primaryKey(),
    name: text().notNull(),
    size: integer().notNull(),
    type: text().notNull(),
    hash: text(),
    createdAt: timestamp("created_at").default(now).notNull(),
  },
  (table) => [index("assets_hash_idx").on(table.hash)],
);

export const logGroup = sqliteTable(
  "log_groups",
  {
    id: text().primaryKey(),
    userId: text("user_id")
      .notNull()
      .references(() => user.id),
    name: text().notNull(),
    profileName: text("profile_name").default("default"),
    createdAt: timestamp("created_at").default(now).notNull(),
  },
  (table) => [index("log_groups_user_id_idx").on(table.userId)],
);

export const logFile = sqliteTable(
  "log_files",
  {
    id: text().primaryKey(),
    userId: text("user_id")
      .notNull()
      .references(() => user.id),
    assetId: text("asset_id")
      .notNull()
      .references(() => asset.id),
    groupId: text("group_id")
      .notNull()
      .references(() => logGroup.id, { onDelete: "cascade" }),
    createdAt: timestamp("created_at").default(now).notNull(),
  },
  (table) => [
    index("log_files_group_id_idx").on(table.groupId),
    index("log_files_asset_id_idx").on(table.assetId),
    index("log_files_user_id_idx").on(table.userId),
  ],
);

// `table` names the parsed table in the megabase.
export const logTable = sqliteTable(
  "log_tables",
  {
    id: text().primaryKey(),
    groupId: text("group_id")
      .notNull()
      .references(() => logGroup.id, { onDelete: "cascade" }),
    name: text().notNull(),
    table: text().notNull(),
    schema: text().notNull(),
    createdAt: timestamp("created_at").default(now).notNull(),
  },
  (table) => [index("log_tables_group_id_idx").on(table.groupId), uniqueIndex("log_tables_table_idx").on(table.table)],
);

export const logMessage = sqliteTable(
  "log_messages",
  {
    id: text().primaryKey(),
    groupId: text("group_id")
      .notNull()
      .references(() => logGroup.id, { onDelete: "cascade" }),
    role: text().notNull(),
    content: text().notNull(),
    payload: text(),
    createdAt: timestamp("created_at").default(now).notNull(),
  },
  (table) => [index("log_messages_group_id_idx").on(table.groupId)],
);

export const logProcess = sqliteTable(
  "log_processes",
  {
    id: text().primaryKey(),
    groupId: text("group_id")
      .notNull()
      .references(() => logGroup.id, { onDelete: "cascade" }),
    fileId: text("file_id").references(() => logFile.id, { onDelete: "set null" }),
    status: text().default("queued").notNull(),
    classification: text(),
    result: text(),
    error: text(),
    createdAt: timestamp("created_at").default(now).notNull(),
    updatedAt: timestamp("updated_at").default(now).notNull(),
  },
  (table) => [
    index("log_processes_group_id_idx").on(table.groupId),
    index("log_processes_file_id_idx").on(table.fileId),
  ],
);

export const logReport = sqliteTable(
  "log_reports",
  {
    id: text().primaryKey(),
    groupId: text("group_id")
      .notNull()
      .references(() => logGroup.id, { onDelete: "cascade" }),
    content: json("content").notNull(),
    createdAt: timestamp("created_at").default(now).notNull(),
  },
  (table) => [index("log_reports_group_id_idx").on(table.groupId)],
);

export const logTableSummary = sqliteTable(
  "log_table_summaries",
  {
    id: text().primaryKey(),
    groupId: text("group_id")
      .notNull()
      .references(() => logGroup.id, { onDelete: "cascade" }),
    tableName: text("table_name").notNull(),
    content: json("content").notNull(),
    createdAt: timestamp("created_at").default(now).notNull(),
  },
  (table) => [index("log_table_summaries_group_id_idx").on(table.groupId, table.tableName)],
);
