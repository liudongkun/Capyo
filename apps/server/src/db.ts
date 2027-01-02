import { mkdir } from "node:fs/promises";
import { dirname } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import pg from "pg";
import { applySchemaMigrations } from "./db-schema.ts";
import { backgroundFailure } from "./log.ts";

export interface QueryResult<R = Record<string, unknown>> {
  rows: R[];
  rowCount?: number | null;
}

export interface QueryExecutor {
  query<R = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<QueryResult<R>>;
}

export interface Database extends QueryExecutor {
  transaction<T>(fn: (tx: QueryExecutor) => Promise<T>): Promise<T>;
  close(): Promise<void>;
}

type RecordRow = { data: Record<string, unknown> };

const RETRYABLE_PG_CODES = new Set(["40P01", "40001"]);

function isRetryableTransactionError(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const code = (error as { code?: unknown }).code;
  return typeof code === "string" && RETRYABLE_PG_CODES.has(code);
}

let savepointSeq = 0;

function createNestedTransactionDatabase(tx: QueryExecutor): Database {
  return {
    query: <R = Record<string, unknown>>(sql: string, params?: unknown[]) =>
      tx.query<R>(sql, params),
    transaction: async <T>(fn: (nested: QueryExecutor) => Promise<T>) => {
      const savepoint = `sp_${++savepointSeq}`;
      await tx.query(`SAVEPOINT ${savepoint}`);
      try {
        const result = await fn(tx);
        await tx.query(`RELEASE SAVEPOINT ${savepoint}`);
        return result;
      } catch (error) {
        await tx.query(`ROLLBACK TO SAVEPOINT ${savepoint}`).catch(() => undefined);
        throw error;
      }
    },
    close: async () => undefined,
  };
}

export class Store {
  constructor(protected readonly db: Database) {}

  rawQuery<R = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<QueryResult<R>> {
    return this.db.query<R>(sql, params);
  }

  transaction<T>(fn: (tx: TxStore) => Promise<T>): Promise<T> {
    return this.db.transaction((txExec) => fn(new TxStore(txExec)));
  }

  async transactionWithRetry<T>(
    fn: (tx: TxStore) => Promise<T>,
    options: { maxAttempts?: number; baseDelayMs?: number } = {},
  ): Promise<T> {
    const maxAttempts = Math.max(1, options.maxAttempts ?? 3);
    const baseDelayMs = Math.max(1, options.baseDelayMs ?? 15);
    let lastError: unknown;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        return await this.transaction(fn);
      } catch (error) {
        lastError = error;
        if (!isRetryableTransactionError(error) || attempt >= maxAttempts) {
          throw error;
        }
        const delayMs = baseDelayMs * 2 ** (attempt - 1);
        await new Promise((resolve) => setTimeout(resolve, delayMs));
      }
    }
    throw lastError;
  }

  async get<T = Record<string, unknown>>(
    owner: string,
    kind: string,
    id: string,
  ): Promise<T | null> {
    const result = await this.db.query<RecordRow>(
      "SELECT data FROM records WHERE owner=$1 AND kind=$2 AND id=$3",
      [owner, kind, id],
    );
    return (result.rows[0]?.data as T | undefined) ?? null;
  }

  async list<T = Record<string, unknown>>(owner: string, kind: string): Promise<T[]> {
    const result = await this.db.query<RecordRow>(
      "SELECT data FROM records WHERE owner=$1 AND kind=$2 ORDER BY updated_at DESC,id",
      [owner, kind],
    );
    return result.rows.map((row) => row.data as T);
  }

  async listByGoalId<T = Record<string, unknown>>(
    owner: string,
    kind: string,
    goalId: string,
  ): Promise<T[]> {
    const result = await this.db.query<RecordRow>(
      "SELECT data FROM records WHERE owner=$1 AND kind=$2 AND data->>'goalId'=$3 ORDER BY updated_at DESC,id",
      [owner, kind, goalId],
    );
    return result.rows.map((row) => row.data as T);
  }

  async listByTaskId<T = Record<string, unknown>>(
    owner: string,
    kind: string,
    taskId: string,
  ): Promise<T[]> {
    const result = await this.db.query<RecordRow>(
      "SELECT data FROM records WHERE owner=$1 AND kind=$2 AND data->>'taskId'=$3 ORDER BY updated_at DESC,id",
      [owner, kind, taskId],
    );
    return result.rows.map((row) => row.data as T);
  }

  /** Rows of one kind named by id, in the same order `list` returns them. */
  async listByIds<T = Record<string, unknown>>(
    owner: string,
    kind: string,
    ids: readonly string[],
  ): Promise<T[]> {
    if (ids.length === 0) return [];
    const result = await this.db.query<RecordRow>(
      "SELECT data FROM records WHERE owner=$1 AND kind=$2 AND id=ANY($3) ORDER BY updated_at DESC,id",
      [owner, kind, [...ids]],
    );
    return result.rows.map((row) => row.data as T);
  }

  async listByStatus<T = Record<string, unknown>>(
    owner: string,
    kind: string,
    status: string,
  ): Promise<T[]> {
    const result = await this.db.query<RecordRow>(
      "SELECT data FROM records WHERE owner=$1 AND kind=$2 AND data->>'status'=$3 ORDER BY updated_at DESC,id",
      [owner, kind, status],
    );
    return result.rows.map((row) => row.data as T);
  }

  async put<T extends { id: string }>(owner: string, kind: string, value: T): Promise<T> {
    await this.db.query(
      "INSERT INTO records(owner,kind,id,data) VALUES($1,$2,$3,$4::jsonb) ON CONFLICT(owner,kind,id) DO UPDATE SET data=excluded.data,updated_at=now()",
      [owner, kind, value.id, JSON.stringify(value)],
    );
    return value;
  }

  async remove(owner: string, kind: string, id: string): Promise<void> {
    await this.db.query("DELETE FROM records WHERE owner=$1 AND kind=$2 AND id=$3", [
      owner,
      kind,
      id,
    ]);
  }

  async compareAndSwap<T>(
    owner: string,
    kind: string,
    id: string,
    expected: Record<string, unknown>,
    patch: Record<string, unknown>,
  ): Promise<T | null> {
    const result = await this.db.query<RecordRow>(
      "UPDATE records SET data=data || $5::jsonb,updated_at=now() WHERE owner=$1 AND kind=$2 AND id=$3 AND data @> $4::jsonb RETURNING data",
      [owner, kind, id, JSON.stringify(expected), JSON.stringify(patch)],
    );
    return (result.rows[0]?.data as T | undefined) ?? null;
  }

  // Update only the selected checkbox against the current row, preserving concurrent
  // additions, renames, reordering and other milestones' completion state.
  async setMilestoneDone<T>(owner: string, goalId: string, milestoneId: string, done: boolean) {
    const result = await this.db.query<RecordRow>(
      `UPDATE records SET data=jsonb_set(data, '{milestones}', (
        SELECT jsonb_agg(CASE WHEN item->>'id'=$3
          THEN item || jsonb_build_object('done', $4::boolean) ELSE item END ORDER BY ordinal)
        FROM jsonb_array_elements(data->'milestones') WITH ORDINALITY AS milestones(item, ordinal)
      )), updated_at=now()
      WHERE owner=$1 AND kind='goals' AND id=$2
        AND EXISTS (SELECT 1 FROM jsonb_array_elements(data->'milestones') item WHERE item->>'id'=$3)
      RETURNING data`,
      [owner, goalId, milestoneId, done],
    );
    return (result.rows[0]?.data as T | undefined) ?? null;
  }

  async insertIfAbsent<T extends { id: string }>(
    owner: string,
    kind: string,
    value: T,
  ): Promise<T | null> {
    const result = await this.db.query<RecordRow>(
      "INSERT INTO records(owner,kind,id,data) VALUES($1,$2,$3,$4::jsonb) ON CONFLICT DO NOTHING RETURNING data",
      [owner, kind, value.id, JSON.stringify(value)],
    );
    return (result.rows[0]?.data as T | undefined) ?? null;
  }

  async scan<T>(kind: string): Promise<{ owner: string; value: T }[]> {
    const result = await this.db.query<RecordRow>(
      "SELECT jsonb_build_object('owner',owner,'value',data) AS data FROM records WHERE kind=$1 ORDER BY updated_at ASC",
      [kind],
    );
    return result.rows.map((row) => row.data as { owner: string; value: T });
  }

  async claim<T>(owner: string, id: string, status: string, now: string): Promise<T | null> {
    const result = await this.db.query<RecordRow>(
      `UPDATE records AS action SET data=jsonb_set(data,'{status}',$4::jsonb),updated_at=now()
       WHERE owner=$1 AND kind='actions' AND id=$2 AND data->>'status'='awaiting_review'
       AND (data->>'expiresAt')::timestamptz>$3::timestamptz
       AND ($4::jsonb <> '"executing"'::jsonb OR data->>'taskId' IS NULL OR EXISTS (
         SELECT 1 FROM records task WHERE task.owner=action.owner AND task.kind='tasks'
         AND task.id=action.data->>'taskId' AND task.data->>'status' IN ('running','waiting_approval')
       )) RETURNING data`,
      [owner, id, now, JSON.stringify(status)],
    );
    return (result.rows[0]?.data as T | undefined) ?? null;
  }

  async recoverInterruptedActions(): Promise<void> {
    await this.db.query(
      `UPDATE records SET data=data || '{"status":"outcome_unknown","error":"Server restarted during execution. Check the provider before creating another action."}'::jsonb WHERE kind='actions' AND data->>'status'='executing'`,
    );
  }

  async take<T>(owner: string, kind: string, id: string): Promise<T | null> {
    const result = await this.db.query<RecordRow>(
      "DELETE FROM records WHERE owner=$1 AND kind=$2 AND id=$3 RETURNING data",
      [owner, kind, id],
    );
    return (result.rows[0]?.data as T | undefined) ?? null;
  }

  close(): Promise<void> {
    return this.db.close();
  }

  async updateCredential(owner: string, connectionId: string, secret: string): Promise<boolean> {
    const result = await this.db.query<RecordRow>(
      "UPDATE records SET data=jsonb_set(data,'{secret}',$3::jsonb),updated_at=now() WHERE owner=$1 AND kind='credentials' AND id='google' AND data->>'connectionId'=$2 RETURNING data",
      [owner, connectionId, JSON.stringify(secret)],
    );
    return result.rows.length === 1;
  }
}

export class TxStore extends Store {
  constructor(tx: QueryExecutor) {
    super(createNestedTransactionDatabase(tx));
  }
}

/** Idle clients can be disconnected by a database restart; without a listener pg's `error` event crashes the process. */
export function createPool(connectionString: string) {
  const requiresSsl =
    /[?&]sslmode=(?:require|verify-full|verify-ca)\b/i.test(connectionString) ||
    /\.neon\.tech\b/i.test(connectionString);
  const pool = new pg.Pool({
    connectionString,
    max: 5,
    connectionTimeoutMillis: 15_000,
    idleTimeoutMillis: 30_000,
    ...(requiresSsl ? { ssl: { rejectUnauthorized: true } } : {}),
  });
  pool.on("error", (error) => backgroundFailure("postgres pool", error));
  return pool;
}

export function createPoolDatabase(pool: pg.Pool): Database {
  return {
    query: async <R = Record<string, unknown>>(sql: string, params?: unknown[]) => {
      const result = await pool.query(sql, params);
      return { rows: result.rows as R[], rowCount: result.rowCount };
    },
    transaction: async <T>(fn: (tx: QueryExecutor) => Promise<T>) => {
      const client = await pool.connect();
      try {
        await client.query("BEGIN");
        const executor: QueryExecutor = {
          query: async <R = Record<string, unknown>>(sql: string, params?: unknown[]) => {
            const result = await client.query(sql, params);
            return { rows: result.rows as R[], rowCount: result.rowCount };
          },
        };
        const value = await fn(executor);
        await client.query("COMMIT");
        return value;
      } catch (error) {
        await client.query("ROLLBACK").catch(() => undefined);
        throw error;
      } finally {
        client.release();
      }
    },
    close: () => pool.end(),
  };
}

export async function createStore(
  options: { dataDir?: string; databaseUrl?: string } = {},
): Promise<Store> {
  let database: Database;
  if (options.databaseUrl) {
    const pool = createPool(options.databaseUrl);
    database = createPoolDatabase(pool);
  } else {
    if (options.dataDir) await mkdir(dirname(options.dataDir), { recursive: true, mode: 0o700 });
    const embedded = new PGlite(options.dataDir);
    await embedded.waitReady;
    database = {
      query: async <R = Record<string, unknown>>(sql: string, params?: unknown[]) => {
        const result = await embedded.query<R>(sql, params);
        return { rows: result.rows, rowCount: result.affectedRows ?? result.rows.length };
      },
      transaction: <T>(fn: (tx: QueryExecutor) => Promise<T>) =>
        embedded.transaction(async (tx) =>
          fn({
            query: async <R = Record<string, unknown>>(sql: string, params?: unknown[]) => {
              const result = await tx.query<R>(sql, params);
              return { rows: result.rows, rowCount: result.affectedRows ?? result.rows.length };
            },
          }),
        ),
      close: () => embedded.close(),
    };
  }
  await applySchemaMigrations(database);
  return new Store(database);
}
