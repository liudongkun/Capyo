import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, test } from "node:test";
import { createStore } from "../apps/server/src/db.ts";
import {
  applySchemaMigrations,
  PHASE1_RELIABILITY_SEQUENCES,
  PHASE1_RELIABILITY_TABLES,
} from "../apps/server/src/db-schema.ts";
import {
  ReliabilityBreakerService,
  resolveNewTaskReliabilityMode,
  resolveReliabilityMode,
} from "../apps/server/src/engine/reliability/control.ts";
import { WritePausedError } from "../apps/server/src/engine/reliability/errors.ts";

describe("Phase 1A: transaction engine, schema migrations, and breaker controls", () => {
  test("schema migrations are idempotent and create all 12 tables, sequence, and budget overrun CHECK constraints", async () => {
    const db = await createStore();
    try {
      // createStore() already ran applySchemaMigrations; re-running must be a clean no-op.
      const second = await applySchemaMigrations({
        query: (sql, params) => db.rawQuery(sql, params),
      });
      assert.deepEqual(second.applied, []);
      assert.equal(second.currentVersion, 1);

      // Force re-executing every DDL statement must also be 100% idempotent.
      const forced = await applySchemaMigrations(
        { query: (sql, params) => db.rawQuery(sql, params) },
        { force: true },
      );
      assert.deepEqual(forced.applied, []);
      assert.equal(forced.currentVersion, 1);

      // Verify all 12 relational tables exist in public schema.
      const tablesRes = await db.rawQuery<{ tablename: string }>(
        "SELECT tablename FROM pg_tables WHERE schemaname = 'public'",
      );
      const tableSet = new Set(tablesRes.rows.map((r) => r.tablename));
      assert.ok(tableSet.has("records"), "records table should exist");
      for (const tableName of PHASE1_RELIABILITY_TABLES) {
        assert.ok(tableSet.has(tableName), `table ${tableName} should exist`);
      }

      // Verify resource_lock_fence_seq exists and is strictly monotonic.
      const seqRes = await db.rawQuery<{ sequencename: string }>(
        "SELECT sequencename FROM pg_sequences WHERE schemaname = 'public'",
      );
      const seqSet = new Set(seqRes.rows.map((r) => r.sequencename));
      for (const seqName of PHASE1_RELIABILITY_SEQUENCES) {
        assert.ok(seqSet.has(seqName), `sequence ${seqName} should exist`);
      }
      const next1 = await db.rawQuery<{ val: string }>(
        "SELECT nextval('resource_lock_fence_seq')::text AS val",
      );
      const next2 = await db.rawQuery<{ val: string }>(
        "SELECT nextval('resource_lock_fence_seq')::text AS val",
      );
      assert.ok(BigInt(next2.rows[0].val) > BigInt(next1.rows[0].val));

      // Verify task_budgets CHECK constraint: blocks normal oversubscription (overrun = 0),
      // while allowing safe settlement when provider actual > reserved via tokens_overrun / cost_micros_overrun.
      await db.rawQuery(
        `INSERT INTO task_budgets (owner, root_task_id, token_limit, cost_micros_limit, tokens_spent, tokens_reserved)
         VALUES ('u1', 'root-1', 1000, 50000, 400, 600)`,
      );

      await assert.rejects(
        () =>
          db.rawQuery(
            `UPDATE task_budgets SET tokens_reserved = 601 WHERE owner = 'u1' AND root_task_id = 'root-1'`,
          ),
        /check|constraint/i,
      );

      // Actual settlement exceeded reserved by 50 tokens -> record in tokens_overrun and preserve conservation.
      await db.rawQuery(
        `UPDATE task_budgets
         SET tokens_spent = 1050, tokens_reserved = 0, tokens_overrun = 50,
             cost_micros_spent = 52000, cost_micros_reserved = 0, cost_micros_overrun = 2000
         WHERE owner = 'u1' AND root_task_id = 'root-1'`,
      );
      const budgetRow = await db.rawQuery<{
        tokens_spent: string;
        tokens_overrun: string;
        cost_micros_overrun: string;
      }>(
        "SELECT tokens_spent::text, tokens_overrun::text, cost_micros_overrun::text FROM task_budgets WHERE owner = 'u1' AND root_task_id = 'root-1'",
      );
      assert.equal(Number(budgetRow.rows[0].tokens_spent), 1050);
      assert.equal(Number(budgetRow.rows[0].tokens_overrun), 50);
      assert.equal(Number(budgetRow.rows[0].cost_micros_overrun), 2000);
    } finally {
      await db.close();
    }
  });

  test("Store.transaction rolls back both records and relational tables atomically and supports retry on 40P01/40001", async () => {
    const db = await createStore();
    try {
      await assert.rejects(
        () =>
          db.transaction(async (tx) => {
            await tx.put("u1", "tasks", { id: "tx-task-1", status: "queued" });
            await tx.rawQuery(
              `INSERT INTO task_tree_nodes (owner, task_id, root_task_id, depth, spec_revision, lease_fence, reliability_mode, status)
               VALUES ('u1', 'tx-task-1', 'tx-task-1', 0, 1, 0, 'strict', 'queued')`,
            );
            throw new Error("simulated crash mid-transaction");
          }),
        /simulated crash mid-transaction/,
      );

      // Both writes must be rolled back.
      assert.equal(await db.get("u1", "tasks", "tx-task-1"), null);
      const nodeRes = await db.rawQuery(
        "SELECT task_id FROM task_tree_nodes WHERE owner = 'u1' AND task_id = 'tx-task-1'",
      );
      assert.equal(nodeRes.rows.length, 0);

      // Nested savepoint inside transaction rolls back inner write while preserving outer write.
      await db.transaction(async (tx) => {
        await tx.put("u1", "tasks", { id: "tx-outer", status: "queued" });
        await assert.rejects(
          () =>
            tx.transaction(async (nested) => {
              await nested.put("u1", "tasks", { id: "tx-inner", status: "queued" });
              throw new Error("inner failure");
            }),
          /inner failure/,
        );
      });
      assert.ok(await db.get("u1", "tasks", "tx-outer"));
      assert.equal(await db.get("u1", "tasks", "tx-inner"), null);

      // transactionWithRetry retries 40P01 and 40001 errors and commits on recovery.
      let attempts = 0;
      const result = await db.transactionWithRetry(
        async (tx) => {
          attempts++;
          if (attempts === 1) {
            const err = Object.assign(new Error("deadlock detected"), { code: "40P01" });
            throw err;
          }
          if (attempts === 2) {
            const err = Object.assign(new Error("could not serialize access"), { code: "40001" });
            throw err;
          }
          await tx.put("u1", "tasks", { id: "tx-retried", status: "queued" });
          return "ok";
        },
        { maxAttempts: 3, baseDelayMs: 2 },
      );
      assert.equal(result, "ok");
      assert.equal(attempts, 3);
      assert.ok(await db.get("u1", "tasks", "tx-retried"));

      // Non-retryable error fails immediately without extra attempts.
      let nonRetryAttempts = 0;
      await assert.rejects(
        () =>
          db.transactionWithRetry(
            async () => {
              nonRetryAttempts++;
              throw new Error("fatal logic error");
            },
            { maxAttempts: 3, baseDelayMs: 2 },
          ),
        /fatal logic error/,
      );
      assert.equal(nonRetryAttempts, 1);
    } finally {
      await db.close();
    }
  });

  test("resolveReliabilityMode handles off/opt_in/all + historical tasks, and ReliabilityBreakerService persists write pause", async () => {
    // Mode resolution matrix
    assert.equal(
      resolveReliabilityMode({ reliabilityMode: "off" }, { reliabilityMode: "strict" }),
      "legacy",
    );
    assert.equal(
      resolveReliabilityMode({ reliabilityMode: "opt_in" }, { reliabilityMode: "strict" }),
      "strict",
    );
    assert.equal(
      resolveReliabilityMode(
        { reliabilityMode: "opt_in" },
        { input: { reliabilityMode: "strict" } },
      ),
      "strict",
    );
    assert.equal(resolveReliabilityMode({ reliabilityMode: "opt_in" }, {}), "legacy");
    assert.equal(resolveReliabilityMode({ reliabilityMode: "all" }, {}), "strict");
    // Historical persisted task missing reliabilityMode stays legacy for zero-breakage compatibility.
    assert.equal(
      resolveReliabilityMode({ reliabilityMode: "all" }, { id: "legacy-task-42", input: {} }),
      "legacy",
    );
    assert.equal(
      resolveReliabilityMode(
        { reliabilityMode: "all" },
        { id: "strict-task-1", reliabilityMode: "strict" },
      ),
      "strict",
    );

    // New task resolution with parent inheritance
    assert.equal(
      resolveNewTaskReliabilityMode({ reliabilityMode: "off" }, "strict", "strict"),
      "legacy",
    );
    assert.equal(
      resolveNewTaskReliabilityMode({ reliabilityMode: "opt_in" }, undefined, undefined),
      "legacy",
    );
    assert.equal(
      resolveNewTaskReliabilityMode({ reliabilityMode: "opt_in" }, undefined, "strict"),
      "strict",
    );
    assert.equal(
      resolveNewTaskReliabilityMode({ reliabilityMode: "opt_in" }, "strict", undefined),
      "strict",
    );
    assert.equal(
      resolveNewTaskReliabilityMode({ reliabilityMode: "all" }, undefined, undefined),
      "strict",
    );
    assert.equal(
      resolveNewTaskReliabilityMode({ reliabilityMode: "all" }, "legacy", undefined),
      "legacy",
    );

    // Breaker persistence across store restarts + env override
    const dir = await mkdtemp(join(tmpdir(), "openfuse-breaker-"));
    try {
      const dataDir = join(dir, "db");
      let db = await createStore({ dataDir });
      try {
        const breaker = new ReliabilityBreakerService(db, { reliabilityWritePause: false });
        const initial = await breaker.getState();
        assert.equal(initial.pauseNewWrites, false);
        assert.equal(initial.effectiveSource, "default");
        await breaker.assertWritesAllowed("space.create");

        const paused = await breaker.setWritePause(true, {
          reason: "Incident mitigation",
          updatedBy: "admin",
        });
        assert.equal(paused.pauseNewWrites, true);
        assert.equal(paused.reason, "Incident mitigation");
        assert.equal(paused.effectiveSource, "persisted");
        await assert.rejects(
          () => breaker.assertWritesAllowed("space.create"),
          (err: unknown) => err instanceof WritePausedError && err.status === 503,
        );
      } finally {
        await db.close();
      }

      // Reopen store and verify write pause survived restart.
      db = await createStore({ dataDir });
      try {
        const breaker = new ReliabilityBreakerService(db, { reliabilityWritePause: false });
        assert.equal(await breaker.isWritePaused(), true);

        await breaker.setWritePause(false, { reason: "Recovered", updatedBy: "admin" });
        assert.equal(await breaker.isWritePaused(), false);
        await breaker.assertWritesAllowed("space.create");

        // Env override always enforces pause even when persisted flag is false.
        const envBreaker = new ReliabilityBreakerService(db, { reliabilityWritePause: true });
        const envState = await envBreaker.getState();
        assert.equal(envState.pauseNewWrites, true);
        assert.equal(envState.effectiveSource, "env");
        await assert.rejects(() => envBreaker.assertWritesAllowed("email.send"), WritePausedError);
      } finally {
        await db.close();
      }
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});
