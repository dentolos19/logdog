import { defineConfig } from "drizzle-kit";

export default defineConfig({
  schema: "src/lib/database/megabase.ts",
  out: "migrations-megabase",
  dialect: "sqlite",
});
