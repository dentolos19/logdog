import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";

test("deployment secrets combine both services and reject missing values", () => {
  const root = resolve(import.meta.dir, "../../..");
  const temp = join(root, ".tmp");
  mkdirSync(temp, { recursive: true });
  const dir = mkdtempSync(join(temp, "deploy-secrets-"));
  try {
    const server = join(dir, "server.env");
    const app = join(dir, "app.env");
    const keys = [
      "AWS_ACCESS_KEY_ID",
      "AWS_ENDPOINT_URL_S3",
      "AWS_REGION",
      "AWS_SECRET_ACCESS_KEY",
      "DATABASE_URL",
      "MEGABASE_URL",
      "OPENROUTER_API_KEY",
      "OPENROUTER_MODEL",
      "OPENROUTER_REFERER",
      "OPENROUTER_TITLE",
      "SECRET_KEY",
    ];
    writeFileSync(server, `${keys.map((key) => `${key}=server`).join("\n")}\nCLOUDFLARE_API_TOKEN=exclude\n`);
    writeFileSync(app, 'OPENROUTER_MODEL="app value"\n');
    const run = () =>
      Bun.spawnSync({
        cmd: ["uv", "run", "--frozen", "python", "../app/scripts/deploy-secrets.py", server, app],
        cwd: join(root, "src/server"),
      });
    const result = run();
    expect(result.exitCode).toBe(0);
    const values: unknown = JSON.parse(result.stdout.toString());
    expect(values).toEqual({
      ...Object.fromEntries(keys.map((key) => [key, "server"])),
      OPENROUTER_MODEL: "app value",
    });
    expect(values).not.toHaveProperty("CLOUDFLARE_API_TOKEN");

    writeFileSync(
      server,
      keys
        .filter((key) => key !== "SECRET_KEY")
        .map((key) => `${key}=server`)
        .join("\n"),
    );
    const missing = run();
    expect(missing.exitCode).not.toBe(0);
    expect(missing.stdout.toString()).toBe("");
    expect(missing.stderr.toString()).toContain("SECRET_KEY");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
