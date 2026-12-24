import { defineConfig } from "drizzle-kit";

export default defineConfig({
  dialect: "sqlite",
  out: "migrations-megabase",
  schema: "src/lib/database/megabase.ts",
});
