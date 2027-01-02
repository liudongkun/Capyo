import { existsSync } from "node:fs";
import { createPool, createPoolDatabase } from "../apps/server/src/db.ts";
import { applySchemaMigrations } from "../apps/server/src/db-schema.ts";

if (existsSync(".env")) process.loadEnvFile(".env");

async function migrate() {
  const directUrl = process.env.DIRECT_URL?.trim();
  const runtimeUrl = process.env.DATABASE_URL?.trim();
  const url = directUrl || runtimeUrl;
  const source = directUrl ? "DIRECT_URL" : "DATABASE_URL";

  if (!url) {
    console.error("Migration skipped: neither DIRECT_URL nor DATABASE_URL is set.");
    process.exitCode = 1;
    return;
  }

  const t0 = Date.now();
  const pool = createPool(url);
  const db = createPoolDatabase(pool);
  try {
    await db.query("SELECT 1");
    await db.query("CREATE EXTENSION IF NOT EXISTS vector;");
    const migrationResult = await applySchemaMigrations(db);
    const extRes = await db.query<{ installed_version: string | null }>(
      "SELECT installed_version FROM pg_available_extensions WHERE name = 'vector'",
    );
    const countRes = await db.query<{ count: string }>(
      "SELECT count(*)::text AS count FROM records",
    );
    console.log("MIGRATE: OK", {
      source,
      latencyMs: Date.now() - t0,
      pgvectorVersion: extRes.rows[0]?.installed_version ?? null,
      recordsCount: Number(countRes.rows[0]?.count ?? 0),
      appliedMigrations: migrationResult.applied,
      currentSchemaVersion: migrationResult.currentVersion,
    });
  } finally {
    await db.close();
  }
}

await migrate();
