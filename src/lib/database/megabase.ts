import { sqliteTable, text } from "drizzle-orm/sqlite-core";

import { now } from "./schema";

// The megabase holds the tables parsed from uploaded logs. The Python server creates one table per parsed table at
// runtime and records its column schema here; only this registry is migrated (decision 0004).
export const registeredTable = sqliteTable("tables", {
  tableName: text("table_name").primaryKey(),
  schemaJson: text("schema_json").notNull(),
  createdAt: text("created_at").default(now).notNull(),
});
