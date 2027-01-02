import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, test } from "node:test";
import { createApp } from "../apps/server/src/app.ts";
import type { Config } from "../apps/server/src/config.ts";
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
import {
  SpecRevisionConflictError,
  StaleRunError,
  TaskCancelledError,
  WritePausedError,
} from "../apps/server/src/engine/reliability/errors.ts";
import { TaskWorker } from "../apps/server/src/engine/worker.ts";
import type { AgentTask } from "../packages/domain/src/agent.ts";
import type { TaskReliabilitySnapshot } from "../packages/domain/src/reliability.ts";
import { modelFixture } from "./helpers/model.ts";

async function createAuthHeaders(app: {
  request: (path: string, init?: RequestInit) => Response | Promise<Response>;
}): Promise<Record<string, string>> {
  const session = await app.request("/api/session", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: "{}",
  });
  assert.equal(session.status, 200);
  const { token } = (await session.json()) as { token: string };
  return {
    authorization: `Bearer ${token}`,
    "content-type": "application/json",
  };
}

function makeTestConfig(dataDir: string, overrides: Partial<Config> = {}): Config {
  return {
    mode: "sample",
    port: 8787,
    host: "127.0.0.1",
    publicUrl: "http://localhost:8787",
    dataDir,
    agentBackend: "sample",
    googleRedirectUri: "http://localhost:8787/api/google/callback",
    allowedOrigins: [],
    reliabilityMode: "opt_in",
    reliabilityWritePause: false,
    resourceLockTtlMs: 30_000,
    operationExecLeaseMs: 60_000,
    budgetDefaultMaxRetries: 3,
    ...overrides,
  };
}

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

describe("Phase 1B: spec revision gates, stale run isolation, and cancel intent propagation (R1)", () => {
  test("R1: revising parent spec to remove Company Beta isolates stale run across all 3 boundaries and excludes Beta from final board", async () => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-r1-"));
    const db = await createStore();
    const server = await createApp(db, makeTestConfig(dir));
    const owner = "local-user";
    let releaseBeta: (() => void) | undefined;
    let worker: TaskWorker | undefined;

    try {
      const parent = await server.agent.createTask(owner, {
        title: "Research Alpha and Beta companies",
        prompt: "Research Alpha and Beta and build a comparison space.",
        reliabilityMode: "strict",
        input: { targets: ["Alpha", "Beta"] },
      });
      assert.equal(parent.specRevision, 1);
      assert.equal(parent.reliabilityMode, "strict");
      assert.equal(parent.rootTaskId, parent.id);

      const childAlpha = await server.agent.createTask(owner, {
        title: "Research Alpha",
        prompt: "Gather verified facts for Company Alpha.",
        input: {
          parentTaskId: parent.id,
          parentSpecRevision: 1,
          profile: "researcher",
          company: "Alpha",
        },
      });
      const childBeta = await server.agent.createTask(owner, {
        title: "Research Beta",
        prompt: "Gather verified facts for Company Beta.",
        input: {
          parentTaskId: parent.id,
          parentSpecRevision: 1,
          profile: "researcher",
          company: "Beta",
        },
      });
      assert.equal(childAlpha.rootTaskId, parent.id);
      assert.equal(childAlpha.parentTaskId, parent.id);
      assert.equal(childAlpha.reliabilityMode, "strict");
      assert.equal(childBeta.rootTaskId, parent.id);
      assert.equal(childBeta.reliabilityMode, "strict");

      // Synchronization barriers to deterministically pause Beta mid-research.
      let betaCheckpointReached!: () => void;
      const betaReady = new Promise<void>((resolve) => {
        betaCheckpointReached = resolve;
      });
      const betaGate = new Promise<void>((resolve) => {
        releaseBeta = resolve;
      });

      const boundaryErrors: Record<string, string> = {};
      let betaRunId = "";
      let betaBoardWriteAttempts = 0;

      worker = new TaskWorker(
        db,
        async (_taskOwner, task, ctx) => {
          if (task.id === childAlpha.id) {
            await ctx.checkpoint({
              evidence: [
                {
                  id: "ev-alpha-1",
                  kind: "web",
                  title: "Alpha Q4 filing",
                  excerpt: "Alpha revenue grew 28% YoY.",
                  url: "https://example.test/alpha",
                },
              ],
            });
            return { status: "succeeded", result: "Alpha verified: revenue +28% YoY." };
          }
          if (task.id === childBeta.id) {
            betaRunId = ctx.runId;
            // Collect initial evidence under v1 and checkpoint BEFORE revision occurs.
            await ctx.checkpoint({
              evidence: [
                {
                  id: "ev-beta-1",
                  kind: "web",
                  title: "Beta draft note",
                  excerpt: "Beta preliminary report under v1.",
                  url: "https://example.test/beta",
                },
              ],
            });
            betaCheckpointReached();
            await betaGate;

            // Now Beta's old run attempts all 3 boundaries: tool_write, checkpoint, handoff.
            try {
              await ctx.assertFresh("tool_write");
              betaBoardWriteAttempts++;
            } catch (err) {
              boundaryErrors.tool_write = err instanceof StaleRunError ? err.code : String(err);
            }

            try {
              await ctx.checkpoint({ result: "Beta stale checkpoint overwrite" });
            } catch (err) {
              boundaryErrors.checkpoint = err instanceof StaleRunError ? err.code : String(err);
            }

            try {
              await ctx.assertFresh("handoff");
            } catch (err) {
              boundaryErrors.handoff = err instanceof StaleRunError ? err.code : String(err);
              // Re-throw StaleRunError so TaskWorker isolates the stale run cleanly.
              throw err;
            }
            return { status: "succeeded", result: "Beta should never succeed" };
          }
          // Parent waits while children run.
          return { status: "waiting_children" };
        },
        {
          specCancel: server.agent.specCancel,
          settled: (taskOwner, settledTask) => server.agent.publishOutcome(taskOwner, settledTask),
        },
      );

      // Start tick: parent -> waiting_children, Alpha -> succeeded, Beta -> paused at barrier.
      const tickPromise = worker.tick();
      await betaReady;

      // 2. Revise parent spec via HTTP API to v2: keep Alpha only, remove Beta.
      const authHeaders = await createAuthHeaders(server.app);
      const reviseRes = await server.app.request(`/api/agent/tasks/${parent.id}/revise`, {
        method: "POST",
        headers: authHeaders,
        body: JSON.stringify({
          expectedSpecRevision: 1,
          prompt: "Research Alpha only and build Alpha space.",
          removedTargets: ["Beta"],
          removedChildTaskIds: [childBeta.id],
          reason: "User narrowed scope to Alpha only",
        }),
      });
      assert.equal(reviseRes.status, 200);
      const revisedPayload = (await reviseRes.json()) as {
        task: AgentTask;
        revision: { revision: number; diff: { removedTargets: string[] } };
        cancelledTaskIds: string[];
      };
      assert.equal(revisedPayload.task.specRevision, 2);
      assert.equal(revisedPayload.revision.revision, 2);
      assert.deepEqual(revisedPayload.revision.diff.removedTargets, ["Beta"]);
      assert.ok(revisedPayload.cancelledTaskIds.includes(childBeta.id));

      // 3. Release Beta's stale v1 run and let the worker settle.
      releaseBeta?.();
      await tickPromise;

      // All 3 execution boundaries rejected Beta's stale run with STALE_RUN.
      assert.equal(betaBoardWriteAttempts, 0);
      assert.equal(boundaryErrors.tool_write, "STALE_RUN");
      assert.equal(boundaryErrors.checkpoint, "STALE_RUN");
      assert.equal(boundaryErrors.handoff, "STALE_RUN");

      // 4. Delivery boundary check: even if a stale succeeded snapshot of Beta reaches publishOutcome,
      // it is blocked and never emits a success notification or handoff card.
      await server.agent.publishOutcome(owner, {
        ...childBeta,
        status: "succeeded",
        specRevision: 1,
        result: "Beta leaked report",
      });

      const betaFinal = await server.agent.getTask(owner, childBeta.id);
      assert.equal(betaFinal.status, "cancelled");
      assert.notEqual(betaFinal.status, "succeeded");
      // Stale evidence is retained for audit and explicitly tagged `stale: true`.
      assert.equal(betaFinal.evidence.length, 1);
      assert.equal(betaFinal.evidence[0].id, "ev-beta-1");
      assert.equal(betaFinal.evidence[0].stale, true);
      assert.equal(betaFinal.evidence[0].appliedRevision, 1);

      // Inspect reliability API for Beta and Parent.
      const betaRelRes = await server.app.request(`/api/agent/tasks/${childBeta.id}/reliability`, {
        headers: authHeaders,
      });
      assert.equal(betaRelRes.status, 200);
      const betaRel = (await betaRelRes.json()) as TaskReliabilitySnapshot;
      assert.equal(betaRel.cancelIntent?.status, "completed");
      assert.ok(betaRel.cancelIntent?.reason.includes("Spec revised to v2"));
      const staleRun = betaRel.runs.find((r) => r.runId === betaRunId);
      assert.equal(staleRun?.status, "stale");
      assert.equal(staleRun?.appliedRevision, 1);
      assert.ok(staleRun?.staleReason);

      const parentRelRes = await server.app.request(`/api/agent/tasks/${parent.id}/reliability`, {
        headers: authHeaders,
      });
      assert.equal(parentRelRes.status, 200);
      const parentRel = (await parentRelRes.json()) as TaskReliabilitySnapshot;
      assert.equal(parentRel.specRevision, 2);
      assert.equal(parentRel.specRevisions.length, 2);
      assert.equal(parentRel.descendants.length, 2);

      // 5. Build the final v2 board using only active non-stale children of parent v2 -> Beta must not appear.
      const activeChildren = (
        await Promise.all(parentRel.descendants.map((d) => server.agent.getTask(owner, d.taskId)))
      ).filter(
        (t) =>
          t.status === "succeeded" &&
          t.state.removedByParentRevision === undefined &&
          t.evidence.some((e) => !e.stale),
      );
      assert.deepEqual(
        activeChildren.map((t) => t.id),
        [childAlpha.id],
      );

      const board = await server.agent.spaces.create(
        owner,
        {
          title: "Company Research Board v2",
          description: "Verified research board for revised scope",
          html: `<html><body>${activeChildren.map((c) => `<section>${c.result}</section>`).join("")}</body></html>`,
        },
        `board:${parent.id}:v2`,
      );
      assert.ok(board.html.includes("Alpha verified"));
      assert.equal(board.html.includes("Beta"), false);

      // Verify notifications & main chat handoffs contain zero Beta success deliveries.
      const notifications = await db.list<{ taskId?: string; body: string }>(
        owner,
        "notifications",
      );
      assert.equal(
        notifications.some((n) => n.taskId === childBeta.id && n.body.includes("Beta")),
        false,
      );

      // Verify write-pause HTTP endpoint works cleanly.
      const pauseRes = await server.app.request("/api/agent/reliability/write-pause", {
        method: "POST",
        headers: authHeaders,
        body: JSON.stringify({ pauseNewWrites: true, reason: "Drill" }),
      });
      assert.equal(pauseRes.status, 200);
      const pauseJson = (await pauseRes.json()) as { pauseNewWrites: boolean; reason: string };
      assert.equal(pauseJson.pauseNewWrites, true);
      assert.equal(pauseJson.reason, "Drill");
    } finally {
      releaseBeta?.();
      await worker?.stop();
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  test("cancel intent has highest priority over resume/retry/answer/steer/schedule and converges cancelling -> cancelled with observed_effects", async () => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-cancel-priority-"));
    const db = await createStore();
    const server = await createApp(db, makeTestConfig(dir));
    const owner = "local-user";

    try {
      const parent = await server.agent.createTask(owner, {
        title: "Parent workflow",
        prompt: "Coordinate child writes",
        reliabilityMode: "strict",
      });
      const child = await server.agent.createTask(owner, {
        title: "Child writer",
        prompt: "Write board",
        input: { parentTaskId: parent.id, parentSpecRevision: 1 },
      });

      // Seed an in-flight executing operation_intent on the child so cancellation must enter `cancelling`.
      const opKey = `op:v1:${parent.id}:${child.id}:space.create:board-1`;
      await db.rawQuery(
        `INSERT INTO operation_intents (
          owner, operation_key, task_id, root_task_id, spec_revision,
          resource_type, resource_id, operation_kind, payload_hash,
          idempotency_token, status, attempt_count
        )
        VALUES ($1, $2, $3, $4, 1, 'space', 'space-pending', 'space.create', 'hash-1', 'idem-1', 'executing', 1)`,
        [owner, opKey, child.id, parent.id],
      );

      // Cancel parent -> propagates to child; both must stay in `cancelling` while write is in-flight.
      const cancelRes = await server.agent.cancelTask(owner, parent.id, {
        requestedBy: "user",
        reason: "User aborted workflow",
      });
      assert.equal(cancelRes.task.status, "cancelling");
      assert.equal(cancelRes.cancelIntent.status, "reconciling");
      assert.ok(cancelRes.affectedTaskIds.includes(parent.id));
      assert.ok(cancelRes.affectedTaskIds.includes(child.id));

      const cancellingChild = await server.agent.getTask(owner, child.id);
      assert.equal(cancellingChild.status, "cancelling");
      assert.ok((cancellingChild.leaseFence ?? 0) >= 1);

      // While cancel intent is active/reconciling, EVERY revival pathway must be rejected:
      // 1) control("resume")
      await assert.rejects(
        () => server.agent.control(owner, parent.id, "resume"),
        TaskCancelledError,
      );
      // 2) control("retry")
      await assert.rejects(
        () => server.agent.control(owner, parent.id, "retry"),
        TaskCancelledError,
      );
      // 3) answer()
      await assert.rejects(
        () => server.agent.answer(owner, parent.id, "continue please"),
        TaskCancelledError,
      );
      // 4) steerTask()
      await assert.rejects(
        () => server.agent.steerTask(owner, parent.id, "keep going"),
        TaskCancelledError,
      );
      // 5) spawning a new child under a cancelling parent
      await assert.rejects(
        () =>
          server.agent.createTask(owner, {
            title: "Late child",
            prompt: "Should be blocked",
            input: { parentTaskId: parent.id },
          }),
        TaskCancelledError,
      );

      // 6) Scheduled / retry_wait wakeup must be rejected transactionally by TaskWorker!
      await db.compareAndSwap(
        owner,
        "tasks",
        child.id,
        {},
        { status: "scheduled", nextRunAt: "2020-01-01T00:00:00.000Z" },
      );
      let handlerCalls = 0;
      const worker = new TaskWorker(
        db,
        async () => {
          handlerCalls++;
          return { status: "succeeded" };
        },
        { specCancel: server.agent.specCancel },
      );
      await worker.tick();
      assert.equal(handlerCalls, 0);
      assert.equal((await server.agent.getTask(owner, child.id)).status, "cancelling");

      // Now the in-flight write finishes with a late receipt (`confirmed_applied`).
      await db.rawQuery(
        `UPDATE operation_intents
         SET status = 'confirmed_applied',
             resource_id = 'space-created-99',
             external_receipt = $3::jsonb,
             updated_at = now()
         WHERE owner = $1 AND operation_key = $2`,
        [owner, opKey, JSON.stringify({ spaceId: "space-created-99", revision: 1 })],
      );

      // Next worker maintenance tick reconciles cancelling tasks without executing handlers.
      await worker.tick();
      assert.equal(handlerCalls, 0);

      const finalChild = await server.agent.getTask(owner, child.id);
      const finalParent = await server.agent.getTask(owner, parent.id);
      assert.equal(finalChild.status, "cancelled");
      assert.equal(finalParent.status, "cancelled");

      const childIntent = await server.agent.specCancel.getCancelIntent(owner, child.id);
      const parentIntent = await server.agent.specCancel.getCancelIntent(owner, parent.id);
      assert.equal(childIntent?.status, "completed");
      assert.equal(parentIntent?.status, "completed");
      assert.equal(childIntent?.observedEffects.length, 1);
      assert.equal(childIntent?.observedEffects[0].resourceId, "space-created-99");
      assert.deepEqual(childIntent?.observedEffects[0].receipt, {
        spaceId: "space-created-99",
        revision: 1,
      });
      // Parent also retains the subtree's observed effect for audit transparency.
      assert.equal(parentIntent?.observedEffects.length, 1);
      assert.equal(parentIntent?.observedEffects[0].resourceId, "space-created-99");
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  test("reviseTaskSpec enforces CAS on expectedSpecRevision and rejects stale concurrent revisions with 409", async () => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-revise-cas-"));
    const db = await createStore();
    const server = await createApp(db, makeTestConfig(dir));
    const owner = "local-user";

    try {
      const task = await server.agent.createTask(owner, {
        title: "CAS revision target",
        prompt: "Initial prompt v1",
        reliabilityMode: "strict",
      });

      const first = await server.agent.reviseTaskSpec(owner, task.id, {
        expectedSpecRevision: 1,
        prompt: "Updated prompt v2",
        reason: "First edit",
      });
      assert.equal(first.task.specRevision, 2);

      // Direct service call with stale expectedSpecRevision=1 throws SpecRevisionConflictError (409).
      await assert.rejects(
        () =>
          server.agent.reviseTaskSpec(owner, task.id, {
            expectedSpecRevision: 1,
            prompt: "Stale concurrent edit",
          }),
        (err: unknown) =>
          err instanceof SpecRevisionConflictError &&
          err.status === 409 &&
          err.expectedRevision === 1 &&
          err.actualRevision === 2,
      );

      // HTTP endpoint also returns 409 on stale revision.
      const authHeaders = await createAuthHeaders(server.app);
      const res = await server.app.request(`/api/agent/tasks/${task.id}/revise`, {
        method: "POST",
        headers: authHeaders,
        body: JSON.stringify({
          expectedSpecRevision: 1,
          prompt: "Another stale edit",
        }),
      });
      assert.equal(res.status, 409);

      const revisions = await server.agent.specCancel.listSpecRevisions(owner, task.id);
      assert.equal(revisions.length, 2);
      assert.equal(revisions[1].prompt, "Updated prompt v2");
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  test("executeModelTask enforces ctx.assertFresh before write tools and isolates stale model run", async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-model-stale-"));
    const db = await createStore();
    let onModelRequest: (() => Promise<void>) | undefined;
    await modelFixture(t, async (index) => {
      if (index === 0 && onModelRequest) await onModelRequest();
      if (index === 0) {
        return {
          name: "create_space",
          arguments: {
            title: "Stale Beta Board",
            description: "Should never be created",
            html: "<html><body>Beta stale content</body></html>",
          },
        };
      }
      return undefined;
    });

    const server = await createApp(
      db,
      makeTestConfig(dir, {
        agentBackend: "model",
        model: "openai/fixture",
      }),
    );
    const owner = "local-user";

    try {
      const parent = await server.agent.createTask(owner, {
        title: "Parent",
        prompt: "Build space for Alpha and Beta",
        reliabilityMode: "strict",
      });
      const childBeta = await server.agent.createTask(owner, {
        title: "Beta Space Builder",
        prompt: "Create a space for Beta",
        input: {
          parentTaskId: parent.id,
          parentSpecRevision: 1,
          profile: "space_builder",
        },
      });
      // Pause parent so only childBeta runs in worker.tick().
      await server.agent.control(owner, parent.id, "pause");

      // The moment the model call starts for childBeta, revise parent to v2 removing childBeta.
      // Revise via specCancel directly (without aborting the HTTP stream mid-flight) so we
      // specifically prove `create_space` tool_write boundary throws StaleRunError before writing.
      let revisedOnce = false;
      onModelRequest = async () => {
        if (revisedOnce) return;
        revisedOnce = true;
        await server.agent.specCancel.reviseTaskSpec(owner, parent.id, {
          expectedSpecRevision: 1,
          prompt: "Alpha only",
          removedTargets: ["Beta"],
          removedChildTaskIds: [childBeta.id],
          reason: "Removed Beta while model was thinking",
        });
      };

      await server.agent.worker.tick();

      // Zero spaces created!
      const spaces = await server.agent.spaces.list(owner);
      assert.equal(spaces.length, 0);

      // Child run must be marked `stale` and child task `cancelled` (never `succeeded`).
      const runs = await server.agent.specCancel.listTaskRuns(owner, childBeta.id);
      assert.equal(runs.length, 1);
      assert.equal(runs[0].status, "stale");
      assert.equal(runs[0].appliedRevision, 1);

      const finalBeta = await server.agent.getTask(owner, childBeta.id);
      assert.equal(finalBeta.status, "cancelled");
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });
});
