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
  SCHEMA_MIGRATIONS,
} from "../apps/server/src/db-schema.ts";
import {
  BudgetLedgerService,
  classifyTaskError,
  computeRetryBackoffMs,
} from "../apps/server/src/engine/reliability/budget.ts";
import {
  ReliabilityBreakerService,
  resolveNewTaskReliabilityMode,
  resolveReliabilityMode,
  shouldAutoGuardWrite,
} from "../apps/server/src/engine/reliability/control.ts";
import {
  BudgetDeadlineExceededError,
  BudgetInsufficientError,
  FencingTokenRejectedError,
  OperationFrozenError,
  ResourceLockContendedError,
  ResourceVersionConflictError,
  SpecRevisionConflictError,
  StaleRunError,
  TaskCancelledError,
  WritePausedError,
} from "../apps/server/src/engine/reliability/errors.ts";
import {
  deriveLogicalSpaceKey,
  ResourceLockService,
} from "../apps/server/src/engine/reliability/locks.ts";
import {
  buildSpaceCreateOperationKey,
  OperationLedgerService,
} from "../apps/server/src/engine/reliability/operations.ts";
import { SpecCancelService } from "../apps/server/src/engine/reliability/spec-cancel.ts";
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
      const latestVersion = SCHEMA_MIGRATIONS.at(-1)?.version ?? 1;
      const second = await applySchemaMigrations({
        query: (sql, params) => db.rawQuery(sql, params),
      });
      assert.deepEqual(second.applied, []);
      assert.equal(second.currentVersion, latestVersion);

      // Force re-executing every DDL statement must also be 100% idempotent.
      const forced = await applySchemaMigrations(
        { query: (sql, params) => db.rawQuery(sql, params) },
        { force: true },
      );
      assert.deepEqual(forced.applied, []);
      assert.equal(forced.currentVersion, latestVersion);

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
    // Strict parent or strict root ancestor MUST NOT be downgraded to legacy by child request.
    assert.equal(
      resolveNewTaskReliabilityMode({ reliabilityMode: "opt_in" }, "legacy", "strict"),
      "strict",
    );
    assert.equal(
      resolveNewTaskReliabilityMode({ reliabilityMode: "all" }, "legacy", "strict"),
      "strict",
    );
    assert.equal(
      resolveNewTaskReliabilityMode({ reliabilityMode: "opt_in" }, "legacy", "legacy", "strict"),
      "strict",
    );
    // Risk-based auto write guardrail policy helper
    assert.equal(shouldAutoGuardWrite({ reliabilityMode: "off" }, "local_write"), false);
    assert.equal(shouldAutoGuardWrite({ reliabilityMode: "off" }, "external_write"), false);
    assert.equal(shouldAutoGuardWrite({ reliabilityMode: "off" }, "destructive"), false);
    assert.equal(shouldAutoGuardWrite({ reliabilityMode: "opt_in" }, "read_only"), false);
    assert.equal(shouldAutoGuardWrite({ reliabilityMode: "opt_in" }, "local_write"), true);
    assert.equal(shouldAutoGuardWrite({ reliabilityMode: "opt_in" }, "external_write"), true);
    assert.equal(shouldAutoGuardWrite({ reliabilityMode: "opt_in" }, "destructive"), true);
    assert.equal(shouldAutoGuardWrite({ reliabilityMode: "all" }, "read_only"), false);
    assert.equal(shouldAutoGuardWrite({ reliabilityMode: "all" }, "local_write"), true);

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

describe("Phase 1C: cross-process locks, fencing tokens, resource versions, and operation reconciliation (R2 + R3)", () => {
  test("R2: lost receipt after board creation freezes retries across new runIds, reconciles read-only once, and preserves observed_effects on cancel", async () => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-r2-"));
    const db = await createStore();
    const server = await createApp(db, makeTestConfig(dir));
    const owner = "local-user";

    try {
      const task = await server.agent.createTask(owner, {
        title: "Build Alpha board",
        prompt: "Create research board for Company Alpha",
        reliabilityMode: "strict",
      });

      // Claim a real run on the task so runId / leaseFence / appliedRevision are persisted.
      const nowIso = new Date().toISOString();
      const run1Id = "run-r2-1";
      await db.compareAndSwap(
        owner,
        "tasks",
        task.id,
        { status: "queued" },
        {
          status: "running",
          leaseId: run1Id,
          leaseFence: 1,
          leaseUntil: new Date(Date.now() + 60_000).toISOString(),
          updatedAt: nowIso,
        },
      );

      // Stub external board connector that creates 1 board and then drops the receipt.
      let createCount = 0;
      const remoteBoardsByToken = new Map<
        string,
        { id: string; title: string; revision: number }
      >();

      const logicalKey = deriveLogicalSpaceKey(task.id, "Alpha Board", "board:alpha-research");
      const opKey = buildSpaceCreateOperationKey(task.id, task.id, logicalKey);

      const began = await server.agent.operations.beginOperation({
        owner,
        operationKey: opKey,
        taskId: task.id,
        rootTaskId: task.id,
        runId: run1Id,
        leaseFence: 1,
        appliedRevision: 1,
        resourceType: "space_logical",
        resourceId: logicalKey,
        operationKind: "space.create",
        payloadHash: "payload-alpha-v1",
      });
      assert.equal(began.status, "executing");

      // Simulate remote write succeeding once, then losing receipt -> markUncertain.
      createCount++;
      remoteBoardsByToken.set(began.intent.idempotencyToken, {
        id: "space-remote-42",
        title: "Alpha Board",
        revision: 1,
      });
      const uncertainOp = await server.agent.operations.markUncertain(
        owner,
        opKey,
        "Socket closed before receipt arrived",
      );
      assert.equal(uncertainOp.status, "uncertain");
      assert.equal((await server.agent.getTask(owner, task.id)).status, "uncertain");

      // 1. User requests cancellation while operation is uncertain -> must stay uncertain & reconciling.
      const cancelRes = await server.agent.cancelTask(owner, task.id, {
        requestedBy: "user",
        reason: "User cancelled while write outcome was unknown",
      });
      assert.equal(cancelRes.task.status, "uncertain");
      assert.equal(cancelRes.cancelIntent.status, "reconciling");

      // 2. Manual retry via control("retry") MUST be frozen with OperationFrozenError (409).
      await assert.rejects(
        () => server.agent.control(owner, task.id, "retry"),
        (err: unknown) =>
          err instanceof OperationFrozenError &&
          err.status === 409 &&
          err.operationKey === opKey &&
          err.operationStatus === "uncertain",
      );

      // 3. Replaying the same logical operation from a brand-new runId MUST ALSO throw OperationFrozenError.
      await assert.rejects(
        () =>
          server.agent.operations.beginOperation({
            owner,
            operationKey: opKey,
            taskId: task.id,
            rootTaskId: task.id,
            runId: "run-r2-new-bypass-attempt",
            leaseFence: 2,
            appliedRevision: 1,
            resourceType: "space_logical",
            resourceId: logicalKey,
            operationKind: "space.create",
            payloadHash: "payload-alpha-v1",
          }),
        OperationFrozenError,
      );
      assert.equal(createCount, 1);

      // 4. Register read-only reconciler querying stub connector by idempotencyToken.
      let reconcileReads = 0;
      server.agent.operations.reconcilers.register({
        supportedKinds: ["space.create"],
        async reconcile(_owner, intent) {
          reconcileReads++;
          const found = remoteBoardsByToken.get(intent.idempotencyToken);
          if (found) {
            return {
              checkedAt: new Date().toISOString(),
              outcome: "confirmed_applied",
              externalId: found.id,
              resourceId: found.id,
              resourceVersion: found.revision,
              detail: `Confirmed remote space ${found.id} already exists`,
              evidenceComplete: true,
            };
          }
          return {
            checkedAt: new Date().toISOString(),
            outcome: "confirmed_not_applied",
            detail: "Remote space not found",
            evidenceComplete: true,
          };
        },
      });

      // Trigger reconciliation through authenticated HTTP endpoint POST /api/agent/tasks/:id/reconcile.
      const authHeaders = await createAuthHeaders(server.app);
      const reconcileRes = await server.app.request(`/api/agent/tasks/${task.id}/reconcile`, {
        method: "POST",
        headers: authHeaders,
      });
      assert.equal(reconcileRes.status, 200);
      assert.equal(reconcileReads, 1);
      assert.equal(createCount, 1);

      // Verify operation confirmed_applied with receipt & logical binding backfilled.
      const finalOp = await server.agent.operations.getOperation(owner, opKey);
      assert.equal(finalOp?.status, "confirmed_applied");
      assert.equal(finalOp?.externalReceipt?.resourceId, "space-remote-42");
      const binding = await server.agent.operations.getLogicalBinding(owner, "space", logicalKey);
      assert.equal(binding?.concreteResourceId, "space-remote-42");

      // Verify task converged to cancelled with observed_effects preserving the created board.
      const finalTask = await server.agent.getTask(owner, task.id);
      assert.equal(finalTask.status, "cancelled");
      const finalIntent = await server.agent.specCancel.getCancelIntent(owner, task.id);
      assert.equal(finalIntent?.status, "completed");
      assert.equal(finalIntent?.observedEffects.length, 1);
      assert.equal(finalIntent?.observedEffects[0].resourceId, "space-remote-42");
      assert.equal(finalIntent?.observedEffects[0].receipt?.externalId, "space-remote-42");

      // Subsequent beginOperation returns already_applied without re-creating.
      const replay = await server.agent.operations.beginOperation({
        owner,
        operationKey: opKey,
        taskId: task.id,
        rootTaskId: task.id,
        runId: "run-r2-after-confirm",
        leaseFence: 3,
        appliedRevision: 1,
        resourceType: "space_logical",
        resourceId: logicalKey,
        operationKind: "space.create",
        payloadHash: "payload-alpha-v1",
      });
      assert.equal(replay.status, "already_applied");
      assert.equal(createCount, 1);

      // Incomplete evidence must stay unknown and escalate to needs_manual_review after max attempts.
      const unknownTask = await server.agent.createTask(owner, {
        title: "Uncertain evidence task",
        prompt: "Test incomplete evidence",
        reliabilityMode: "strict",
      });
      await db.compareAndSwap(
        owner,
        "tasks",
        unknownTask.id,
        { status: "queued" },
        {
          status: "running",
          leaseId: "run-unk-1",
          leaseFence: 1,
          leaseUntil: new Date(Date.now() + 60_000).toISOString(),
        },
      );
      const unkOpKey = buildSpaceCreateOperationKey(
        unknownTask.id,
        unknownTask.id,
        "board:unknown",
      );
      await server.agent.operations.beginOperation({
        owner,
        operationKey: unkOpKey,
        taskId: unknownTask.id,
        rootTaskId: unknownTask.id,
        runId: "run-unk-1",
        leaseFence: 1,
        appliedRevision: 1,
        resourceType: "space_logical",
        resourceId: "board:unknown",
        operationKind: "space.create",
        payloadHash: "h-unk",
      });
      await server.agent.operations.markUncertain(owner, unkOpKey, "Timeout");
      server.agent.operations.reconcilers.register({
        supportedKinds: ["space.create"],
        async reconcile() {
          return {
            checkedAt: new Date().toISOString(),
            // Even if a reconciler claims not_applied, evidenceComplete=false forces still_unknown!
            outcome: "confirmed_not_applied",
            detail: "Paginated listing truncated",
            evidenceComplete: false,
          };
        },
      });
      await server.agent.operations.reconcileOperation(owner, unkOpKey);
      assert.equal(
        (await server.agent.operations.getOperation(owner, unkOpKey))?.status,
        "uncertain",
      );
      await server.agent.operations.reconcileOperation(owner, unkOpKey);
      assert.equal(
        (await server.agent.operations.getOperation(owner, unkOpKey))?.status,
        "uncertain",
      );
      await server.agent.operations.reconcileOperation(owner, unkOpKey);
      assert.equal(
        (await server.agent.operations.getOperation(owner, unkOpKey))?.status,
        "needs_manual_review",
      );
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  test("R3: expired lock holder cannot commit or release newer lock, user edits trigger conflict without overwrite, and logical binding prevents duplicate boards", async () => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-r3-"));
    const db = await createStore();
    const server = await createApp(db, makeTestConfig(dir));
    const owner = "local-user";

    try {
      let fakeNow = Date.parse("2027-01-02T10:00:00.000Z");
      const specCancel = new SpecCancelService(db, { now: () => fakeNow });
      const locks = new ResourceLockService(db, specCancel, {
        now: () => fakeNow,
        defaultTtlMs: 100,
      });

      // Create initial board (revision 1).
      const board = await server.agent.spaces.create(
        owner,
        { title: "Research Board", description: "v1", html: "<html><body>v1</body></html>" },
        "space-r3-main",
      );
      assert.equal(board.revision, 1);

      // Prepare two running tasks representing Worker 1 and Worker 2.
      const t1 = await server.agent.createTask(owner, {
        title: "Worker 1 updater",
        prompt: "Update board from W1",
        reliabilityMode: "strict",
      });
      const t2 = await server.agent.createTask(owner, {
        title: "Worker 2 updater",
        prompt: "Update board from W2",
        reliabilityMode: "strict",
      });
      const run1 = "run-w1";
      const run2 = "run-w2";
      const leaseUntil = new Date(fakeNow + 60_000).toISOString();
      await db.compareAndSwap(
        owner,
        "tasks",
        t1.id,
        { status: "queued" },
        { status: "running", leaseId: run1, leaseFence: 1, leaseUntil },
      );
      await db.compareAndSwap(
        owner,
        "tasks",
        t2.id,
        { status: "queued" },
        { status: "running", leaseId: run2, leaseFence: 1, leaseUntil },
      );

      const spaceKey = { resourceType: "space" as const, resourceId: board.id };

      // 1. W1 acquires lock (TTL = 100ms) -> fencingToken = T1.
      const w1Grants = await locks.acquireMany(
        owner,
        [spaceKey],
        { taskId: t1.id, runId: run1, leaseFence: 1 },
        100,
      );
      assert.equal(w1Grants.length, 1);
      const token1 = w1Grants[0].fencingToken;

      // While W1 holds active lock, W2 acquisition fails with ResourceLockContendedError.
      await assert.rejects(
        () =>
          locks.acquireMany(owner, [spaceKey], { taskId: t2.id, runId: run2, leaseFence: 1 }, 100),
        ResourceLockContendedError,
      );

      // 2. Advance clock by 150ms -> W1 lock expires; W2 acquires lock with strictly larger fencingToken T2 > T1.
      fakeNow += 150;
      const w2Grants = await locks.acquireMany(
        owner,
        [spaceKey],
        { taskId: t2.id, runId: run2, leaseFence: 1 },
        500,
      );
      const token2 = w2Grants[0].fencingToken;
      assert.ok(token2 > token1, `Expected token2 (${token2}) > token1 (${token1})`);

      // 3. Meanwhile, USER modifies the space via SpacesService.update (version 1 -> 2, last_actor_type='user').
      const userUpdated = await server.agent.spaces.update(owner, board.id, 1, {
        title: "Research Board",
        description: "User manual edit",
        html: "<html><body>User custom section</body></html>",
      });
      assert.equal(userUpdated.revision, 2);
      const rvAfterUser = await locks.getResourceVersion(owner, "space", board.id);
      assert.equal(rvAfterUser?.version, 2);
      assert.equal(rvAfterUser?.lastActorType, "user");

      // 4. W1 wakes up and attempts to commit with expired fencingToken T1 -> MUST be rejected!
      await assert.rejects(
        () =>
          server.agent.spaces.updateWithGuard(
            locks,
            {
              owner,
              taskId: t1.id,
              runId: run1,
              leaseFence: 1,
              appliedRevision: 1,
              locks: w1Grants,
            },
            board.id,
            1,
            {
              title: "Research Board",
              description: "W1 stale",
              html: "<html><body>W1 stale</body></html>",
            },
            { releaseOnFinish: false },
          ),
        FencingTokenRejectedError,
      );

      // W1 attempts to release its old lock -> affects 0 rows and MUST NOT release W2's lock!
      const w1Released = await locks.releaseMany(owner, w1Grants);
      assert.equal(w1Released, 0);
      const activeLock = await locks.getLock(owner, spaceKey);
      assert.equal(activeLock?.holderRunId, run2);
      assert.equal(activeLock?.fencingToken, token2);

      // 5. W2 attempts commit with valid fencingToken T2 but stale baseline version=1 -> ResourceVersionConflictError(user)!
      let conflictErr: ResourceVersionConflictError | null = null;
      try {
        await server.agent.spaces.updateWithGuard(
          locks,
          {
            owner,
            taskId: t2.id,
            runId: run2,
            leaseFence: 1,
            appliedRevision: 1,
            locks: w2Grants,
          },
          board.id,
          1,
          {
            title: "Research Board",
            description: "W2 overwrite",
            html: "<html><body>W2 clobber</body></html>",
          },
        );
      } catch (err) {
        if (err instanceof ResourceVersionConflictError) conflictErr = err;
        else throw err;
      }
      assert.ok(conflictErr, "Expected ResourceVersionConflictError");
      assert.equal(conflictErr.lastActorType, "user");
      assert.equal(conflictErr.expectedVersion, 1);
      assert.equal(conflictErr.currentVersion, 2);
      assert.equal(
        (conflictErr.snapshot as { html?: string } | undefined)?.html,
        "<html><body>User custom section</body></html>",
      );

      // User's edit is completely untouched and W2 released its lock before re-reading/thinking!
      const persistedAfterConflict = await server.agent.spaces.get(owner, board.id);
      assert.equal(persistedAfterConflict.revision, 2);
      assert.equal(persistedAfterConflict.html, "<html><body>User custom section</body></html>");
      assert.equal((await locks.listHeldLocksForRun(owner, run2)).length, 0);

      // 6. W2 re-reads version 2 (unlocked), acquires fresh lock T3 > T2, and merges cleanly -> version 3.
      const w2FreshGrants = await locks.acquireMany(
        owner,
        [spaceKey],
        { taskId: t2.id, runId: run2, leaseFence: 1 },
        500,
      );
      assert.ok(w2FreshGrants[0].fencingToken > token2);
      const merged = await server.agent.spaces.updateWithGuard(
        locks,
        {
          owner,
          taskId: t2.id,
          runId: run2,
          leaseFence: 1,
          appliedRevision: 1,
          locks: w2FreshGrants,
        },
        board.id,
        2,
        {
          title: "Research Board",
          description: "Merged with user edit",
          html: "<html><body>User custom section + W2 additions</body></html>",
        },
      );
      assert.equal(merged.revision, 3);
      assert.equal((await locks.listHeldLocksForRun(owner, run2)).length, 0);

      // 7. Logical placeholder lock prevents duplicate board creation across concurrent workers.
      const sharedLogicalKey = "board:r3-unique-company-board";
      const logicalLockKey = {
        resourceType: "space_logical" as const,
        resourceId: sharedLogicalKey,
      };
      const g1 = await locks.acquireMany(
        owner,
        [logicalLockKey],
        { taskId: t1.id, runId: run1, leaseFence: 1 },
        500,
      );
      const firstCreate = await locks.withResourceLockCommit(
        { owner, taskId: t1.id, runId: run1, leaseFence: 1, appliedRevision: 1, locks: g1 },
        (tx, { fencingTokens }) =>
          server.agent.spaces.createWithLogicalBinding(
            tx,
            owner,
            sharedLogicalKey,
            buildSpaceCreateOperationKey(t1.id, t1.id, sharedLogicalKey),
            { title: "Unique Board", description: "first", html: "<html><body>1</body></html>" },
            { fencingToken: Array.from(fencingTokens.values())[0] },
          ),
      );
      assert.equal(firstCreate.created, true);

      const g2 = await locks.acquireMany(
        owner,
        [logicalLockKey],
        { taskId: t2.id, runId: run2, leaseFence: 1 },
        500,
      );
      const secondCreate = await locks.withResourceLockCommit(
        { owner, taskId: t2.id, runId: run2, leaseFence: 1, appliedRevision: 1, locks: g2 },
        (tx, { fencingTokens }) =>
          server.agent.spaces.createWithLogicalBinding(
            tx,
            owner,
            sharedLogicalKey,
            buildSpaceCreateOperationKey(t2.id, t2.id, sharedLogicalKey),
            {
              title: "Unique Board",
              description: "duplicate",
              html: "<html><body>2</body></html>",
            },
            { fencingToken: Array.from(fencingTokens.values())[0] },
          ),
      );
      assert.equal(secondCreate.created, false);
      assert.equal(secondCreate.space.id, firstCreate.space.id);

      // Multi-lock acquisition sorts lexicographically (B, A) -> (A, B) without deadlocking.
      const multiGrants = await locks.acquireMany(
        owner,
        [
          { resourceType: "space", resourceId: "z-key" },
          { resourceType: "space", resourceId: "a-key" },
        ],
        { taskId: t1.id, runId: run1, leaseFence: 1 },
        500,
      );
      assert.deepEqual(
        multiGrants.map((g) => g.key.resourceId),
        ["a-key", "z-key"],
      );
      assert.equal(await locks.releaseMany(owner, multiGrants), 2);
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  test("write breaker blocks new writes while lease-expired recovery and read-only reconciliation continue converging", async () => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-breaker-reconcile-"));
    const db = await createStore();
    const server = await createApp(db, makeTestConfig(dir));
    const owner = "local-user";

    try {
      let fakeNow = Date.parse("2027-01-02T12:00:00.000Z");
      const breaker = new ReliabilityBreakerService(
        db,
        { reliabilityWritePause: false },
        () => fakeNow,
      );
      const specCancel = new SpecCancelService(db, { now: () => fakeNow });
      const operations = new OperationLedgerService(db, breaker, specCancel, {
        now: () => fakeNow,
        execLeaseMs: 1_000,
      });

      const taskExpired = await server.agent.createTask(owner, {
        title: "Expired executing op",
        prompt: "Create board before crash",
        reliabilityMode: "strict",
      });
      const taskLive = await server.agent.createTask(owner, {
        title: "Live sibling executing op",
        prompt: "Create second board on sibling worker",
        reliabilityMode: "strict",
      });
      const leaseUntil = new Date(fakeNow + 60_000).toISOString();
      await db.compareAndSwap(
        owner,
        "tasks",
        taskExpired.id,
        { status: "queued" },
        { status: "running", leaseId: "r-exp", leaseFence: 1, leaseUntil },
      );
      await db.compareAndSwap(
        owner,
        "tasks",
        taskLive.id,
        { status: "queued" },
        { status: "running", leaseId: "r-live", leaseFence: 1, leaseUntil },
      );

      const expiredKey = buildSpaceCreateOperationKey(taskExpired.id, taskExpired.id, "board:exp");
      const liveKey = buildSpaceCreateOperationKey(taskLive.id, taskLive.id, "board:live");

      await operations.beginOperation({
        owner,
        operationKey: expiredKey,
        taskId: taskExpired.id,
        rootTaskId: taskExpired.id,
        runId: "r-exp",
        leaseFence: 1,
        appliedRevision: 1,
        resourceType: "space_logical",
        resourceId: "board:exp",
        operationKind: "space.create",
        payloadHash: "h1",
        execLeaseMs: 500,
      });
      await operations.beginOperation({
        owner,
        operationKey: liveKey,
        taskId: taskLive.id,
        rootTaskId: taskLive.id,
        runId: "r-live",
        leaseFence: 1,
        appliedRevision: 1,
        resourceType: "space_logical",
        resourceId: "board:live",
        operationKind: "space.create",
        payloadHash: "h2",
        execLeaseMs: 5_000,
      });

      // Enable write breaker (`pauseNewWrites = true`)!
      await breaker.setWritePause(true, { reason: "Emergency freeze", updatedBy: "ops" });

      // 1. New write operations are immediately blocked with WritePausedError (503).
      await assert.rejects(
        () =>
          operations.beginOperation({
            owner,
            operationKey: buildSpaceCreateOperationKey(
              taskLive.id,
              taskLive.id,
              "board:new-blocked",
            ),
            taskId: taskLive.id,
            rootTaskId: taskLive.id,
            runId: "r-live",
            leaseFence: 1,
            appliedRevision: 1,
            resourceType: "space_logical",
            resourceId: "board:new-blocked",
            operationKind: "space.create",
            payloadHash: "h3",
          }),
        (err: unknown) => err instanceof WritePausedError && err.status === 503,
      );

      // 2. Advance clock +1000ms: only expiredKey's lease expires; liveKey stays executing!
      fakeNow += 1_000;
      const recovered = await operations.recoverExpiredExecutingOperations(fakeNow);
      assert.deepEqual(
        recovered.map((op) => op.operationKey),
        [expiredKey],
      );
      assert.equal((await operations.getOperation(owner, expiredKey))?.status, "uncertain");
      assert.equal((await operations.getOperation(owner, liveKey))?.status, "executing");

      // 3. Even while pauseNewWrites = true, read-only reconciliation converges expiredKey!
      operations.reconcilers.register({
        supportedKinds: ["space.create"],
        async reconcile() {
          return {
            checkedAt: new Date(fakeNow).toISOString(),
            outcome: "confirmed_applied",
            resourceId: "space-recovered-77",
            externalId: "space-recovered-77",
            detail: "Confirmed already applied during freeze",
            evidenceComplete: true,
          };
        },
      });
      const rec = await operations.reconcileOperation(owner, expiredKey);
      assert.equal(rec.intent.status, "confirmed_applied");
      assert.equal(rec.intent.resourceId, "space-recovered-77");
      assert.equal((await server.agent.getTask(owner, taskExpired.id)).status, "queued");
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });
});

describe("Phase 1D: tree-wide atomic budget ledger, overrun settlement, and transient retry backoff (R4)", () => {
  test("R4: concurrent 600+600 reservation under 800 limit approves at most one, duplicate settle accounts once, and doc/05 10k slice allocation prevents double-counting", async () => {
    const db = await createStore();
    try {
      let fakeNow = Date.parse("2027-01-02T14:00:00.000Z");
      const specCancel = new SpecCancelService(db, { now: () => fakeNow });
      const budget = new BudgetLedgerService(db, specCancel, { now: () => fakeNow });
      const owner = "local-user";

      // 1. Balance 800, two child tasks concurrently request 600 tokens -> strictly 1 approved, 1 rejected.
      await budget.initRootBudget(owner, "root-r4-race", {
        tokenLimit: 800,
        deadlineAt: new Date(fakeNow + 10_000).toISOString(),
      });

      const [resA, resB] = await Promise.allSettled([
        budget.reserve(owner, {
          rootTaskId: "root-r4-race",
          taskId: "child-a",
          runId: "run-a",
          callId: "llm-1",
          entryKind: "llm_call",
          tokens: 600,
        }),
        budget.reserve(owner, {
          rootTaskId: "root-r4-race",
          taskId: "child-b",
          runId: "run-b",
          callId: "llm-1",
          entryKind: "llm_call",
          tokens: 600,
        }),
      ]);

      const fulfilled = [resA, resB].filter((r) => r.status === "fulfilled");
      const rejected = [resA, resB].filter((r) => r.status === "rejected");
      assert.equal(fulfilled.length, 1);
      assert.equal(rejected.length, 1);
      assert.ok(
        rejected[0].status === "rejected" && rejected[0].reason instanceof BudgetInsufficientError,
      );

      const winner = fulfilled[0].status === "fulfilled" ? fulfilled[0].value : null;
      assert.ok(winner);

      // 2. Winner settles 500 tokens twice on the same (runId, callId) -> strictly recorded once!
      const settle1 = await budget.settle(owner, {
        runId: winner.entry.runId,
        callId: winner.entry.callId,
        actualTokens: 500,
        actualCostMicros: 0,
      });
      assert.equal(settle1.alreadySettled, false);
      assert.equal(settle1.budget.tokensSpent, 500);
      assert.equal(settle1.budget.tokensReserved, 0);

      const settle2 = await budget.settle(owner, {
        runId: winner.entry.runId,
        callId: winner.entry.callId,
        actualTokens: 500,
        actualCostMicros: 0,
      });
      assert.equal(settle2.alreadySettled, true);
      assert.equal(settle2.budget.tokensSpent, 500);
      assert.equal(settle2.budget.tokensReserved, 0);

      // Remaining 300 tokens are accurately available.
      const snapAfterRace = await budget.getRootBudget(owner, "root-r4-race");
      assert.equal(
        (snapAfterRace?.tokenLimit ?? 0) -
          (snapAfterRace?.tokensSpent ?? 0) -
          (snapAfterRace?.tokensReserved ?? 0),
        300,
      );

      // 3. Exact doc/05 anti-double-counting example: 10,000 total split into 3000 + 3000 + 2500 + 1500.
      await budget.initRootBudget(owner, "root-10k", { tokenLimit: 10_000, maxDepth: 2 });
      await budget.allocateChildSlice(owner, {
        rootTaskId: "root-10k",
        taskId: "alpha",
        parentTaskId: "root-10k",
        depth: 1,
        tokens: 3_000,
      });
      await budget.allocateChildSlice(owner, {
        rootTaskId: "root-10k",
        taskId: "beta",
        parentTaskId: "root-10k",
        depth: 1,
        tokens: 3_000,
      });
      await budget.allocateChildSlice(owner, {
        rootTaskId: "root-10k",
        taskId: "board",
        parentTaskId: "root-10k",
        depth: 1,
        tokens: 2_500,
      });
      const afterSlices = await budget.allocateChildSlice(owner, {
        rootTaskId: "root-10k",
        taskId: "root-10k",
        parentTaskId: null,
        depth: 0,
        tokens: 1_500,
      });
      assert.equal(afterSlices.budget.tokensReserved, 10_000);
      assert.equal(afterSlices.budget.tokensSpent, 0);

      // Alpha reserves 2,500 out of its 3,000 slice -> root.tokensReserved MUST stay 10,000 (no double-count).
      const alphaRes = await budget.reserve(owner, {
        rootTaskId: "root-10k",
        taskId: "alpha",
        runId: "run-alpha",
        callId: "call-1",
        entryKind: "llm_call",
        tokens: 2_500,
      });
      assert.equal(alphaRes.entry.fromSliceTokens, 2_500);
      assert.equal(alphaRes.budget.tokensReserved, 10_000);

      // Alpha actually uses 2,200 -> root.tokensSpent=2,200, root.tokensReserved=7,800.
      const alphaSettle = await budget.settle(owner, {
        runId: "run-alpha",
        callId: "call-1",
        actualTokens: 2_200,
        actualCostMicros: 0,
      });
      assert.equal(alphaSettle.budget.tokensSpent, 2_200);
      assert.equal(alphaSettle.budget.tokensReserved, 7_800);

      // Alpha completes and releases its unused 800 back to the root pool!
      const released = await budget.releaseTaskAllocation(owner, "alpha");
      assert.equal(released.releasedTokens, 800);
      assert.equal(released.budget?.tokensSpent, 2_200);
      assert.equal(released.budget?.tokensReserved, 7_000);
      // Root pool now has 10,000 - 2,200 - 7,000 = 800 available for retry/review/rework.
      assert.equal(
        (released.budget?.tokenLimit ?? 0) -
          (released.budget?.tokensSpent ?? 0) -
          (released.budget?.tokensReserved ?? 0),
        800,
      );

      // 4. Overrun safe settlement (actual > reserved) + pending_receipt holds reservation + pricing table.
      budget.setModelPrice("custom/test-model", {
        inputMicrosPerMillion: 50_000_000,
        outputMicrosPerMillion: 100_000_000,
      });
      assert.equal(budget.estimateCostMicros("custom/test-model", 500, 250), 50_000);
      // Unknown model defaults to 0 micro-USD.
      assert.equal(budget.estimateCostMicros("local/unknown-model", 10_000, 5_000), 0);

      await budget.initRootBudget(owner, "root-overrun", {
        tokenLimit: 1_000,
        costMicrosLimit: 50_000,
      });
      await budget.reserve(owner, {
        rootTaskId: "root-overrun",
        taskId: "root-overrun",
        runId: "run-ov",
        callId: "c1",
        entryKind: "llm_call",
        tokens: 1_000,
        costMicros: 50_000,
      });
      // Provider real bill exceeds estimate by 80 tokens & 4,000 micro-USD -> settles safely without CHECK failure.
      const ovSettled = await budget.settle(owner, {
        runId: "run-ov",
        callId: "c1",
        actualTokens: 1_080,
        actualCostMicros: 54_000,
      });
      assert.equal(ovSettled.budget.tokensSpent, 1_080);
      assert.equal(ovSettled.budget.tokensReserved, 0);
      assert.equal(ovSettled.budget.tokensOverrun, 80);
      assert.equal(ovSettled.budget.costMicrosSpent, 54_000);
      assert.equal(ovSettled.budget.costMicrosOverrun, 4_000);

      // Further reservation after overrun MUST still be rejected!
      await assert.rejects(
        () =>
          budget.reserve(owner, {
            rootTaskId: "root-overrun",
            taskId: "root-overrun",
            runId: "run-ov",
            callId: "c2",
            entryKind: "llm_call",
            tokens: 10,
          }),
        BudgetInsufficientError,
      );

      // 5. pending_receipt locks reservation even when releaseTaskAllocation is called!
      await budget.initRootBudget(owner, "root-pending", { tokenLimit: 1_000 });
      await budget.allocateChildSlice(owner, {
        rootTaskId: "root-pending",
        taskId: "child-pending",
        parentTaskId: "root-pending",
        depth: 1,
        tokens: 1_000,
      });
      await budget.reserve(owner, {
        rootTaskId: "root-pending",
        taskId: "child-pending",
        runId: "run-p",
        callId: "call-lost",
        entryKind: "llm_call",
        tokens: 600,
      });
      const pendingEntry = await budget.markReceiptPending(owner, "run-p", "call-lost");
      assert.equal(pendingEntry.status, "pending_receipt");
      const relPending = await budget.releaseTaskAllocation(owner, "child-pending");
      // Only the unused 400 is freed; the 600 pending_receipt stays locked in root.tokensReserved!
      assert.equal(relPending.releasedTokens, 400);
      assert.equal(relPending.budget?.tokensReserved, 600);

      // 6. allowShrink shrinks to available when >= minUsableTokens, rejects when < minUsableTokens.
      await budget.initRootBudget(owner, "root-shrink", { tokenLimit: 400 });
      const shrunk = await budget.reserve(owner, {
        rootTaskId: "root-shrink",
        taskId: "root-shrink",
        runId: "run-s",
        callId: "c1",
        entryKind: "llm_call",
        tokens: 600,
        allowShrink: true,
        minUsableTokens: 256,
      });
      assert.equal(shrunk.shrunk, true);
      assert.equal(shrunk.reservedTokens, 400);

      await budget.initRootBudget(owner, "root-too-small", { tokenLimit: 200 });
      await assert.rejects(
        () =>
          budget.reserve(owner, {
            rootTaskId: "root-too-small",
            taskId: "root-too-small",
            runId: "run-s2",
            callId: "c1",
            entryKind: "llm_call",
            tokens: 600,
            allowShrink: true,
            minUsableTokens: 256,
          }),
        BudgetInsufficientError,
      );

      // Keep fakeNow referenced for deadline tests below.
      fakeNow += 1;
    } finally {
      await db.close();
    }
  });

  test("R4: transient read failures schedule exponential backoff bounded by maxRetries/deadline/budget while permanent errors and budget exhaustion never retry verbatim", async () => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-r4-retry-"));
    const db = await createStore();
    const server = await createApp(db, makeTestConfig(dir));
    const owner = "local-user";

    try {
      let fakeNow = Date.parse("2027-01-02T15:00:00.000Z");
      const specCancel = new SpecCancelService(db, { now: () => fakeNow });
      const budget = new BudgetLedgerService(db, specCancel, {
        now: () => fakeNow,
        defaultMaxRetries: 2,
      });

      // Verify fault classification and deterministic monotonic backoff.
      assert.equal(
        classifyTaskError(Object.assign(new Error("503 Service Unavailable"), { status: 503 })),
        "transient_read",
      );
      assert.equal(
        classifyTaskError(Object.assign(new Error("403 Forbidden"), { status: 403 })),
        "permanent_spec_or_auth",
      );
      assert.equal(
        classifyTaskError(Object.assign(new Error("lost"), { outcomeUnknown: true })),
        "write_uncertain",
      );
      const b1 = computeRetryBackoffMs(1, {
        baseMs: 1_000,
        maxBackoffMs: 10_000,
        jitterSeed: "t1",
      });
      const b2 = computeRetryBackoffMs(2, {
        baseMs: 1_000,
        maxBackoffMs: 10_000,
        jitterSeed: "t1",
      });
      assert.ok(b1 >= 1_000 && b1 <= 1_250);
      assert.ok(b2 >= 2_000 && b2 <= 2_500);

      // Create 3 strict tasks:
      // (a) transient 503 task with maxRetries=2 and deadline=now+10_000
      // (b) permanent 403 task (must fail immediately with 0 retries)
      // (c) budget-insufficient task (must pause into waiting_input)
      const transientTask = await server.agent.createTask(owner, {
        title: "Transient reader",
        prompt: "Read flaky endpoint",
        reliabilityMode: "strict",
        input: {
          maxRetries: 2,
          retryBaseMs: 1_000,
          budget: {
            tokenLimit: 1_000,
            maxDepth: 1,
            maxNodes: 2,
            maxConcurrency: 2,
            deadlineAt: new Date(fakeNow + 10_000).toISOString(),
          },
        },
      });
      const permanentTask = await server.agent.createTask(owner, {
        title: "Forbidden reader",
        prompt: "Access denied resource",
        reliabilityMode: "strict",
      });
      const pausedBudgetTask = await server.agent.createTask(owner, {
        title: "Low budget task",
        prompt: "Needs more tokens",
        reliabilityMode: "strict",
        input: { budget: { tokenLimit: 100 } },
      });

      // Verify depth & maxNodes limits on createTask!
      const okChild = await server.agent.createTask(owner, {
        title: "Child 1",
        prompt: "Within maxNodes=2",
        input: { parentTaskId: transientTask.id },
      });
      // Pause child so it doesn't interfere with tick counts.
      await server.agent.control(owner, okChild.id, "pause");
      // Second child exceeds maxNodes=2 -> rejected atomically!
      await assert.rejects(
        () =>
          server.agent.createTask(owner, {
            title: "Child 2 overflow",
            prompt: "Exceeds maxNodes",
            input: { parentTaskId: transientTask.id },
          }),
        (err: unknown) =>
          err instanceof BudgetInsufficientError && err.details.dimension === "nodes",
      );

      let transientAttempts = 0;
      let permanentAttempts = 0;
      const worker = new TaskWorker(
        db,
        async (_o, task) => {
          if (task.id === transientTask.id) {
            transientAttempts++;
            throw Object.assign(new Error("503 Service Unavailable"), { status: 503 });
          }
          if (task.id === permanentTask.id) {
            permanentAttempts++;
            throw Object.assign(new Error("403 Forbidden"), { status: 403 });
          }
          if (task.id === pausedBudgetTask.id) {
            throw new BudgetInsufficientError({
              rootTaskId: task.id,
              dimension: "tokens",
              requested: 600,
              available: 100,
            });
          }
          return { status: "succeeded" };
        },
        { now: () => fakeNow, specCancel, budget },
      );

      // Tick 1: transient -> retry_wait (#1), permanent -> failed (0 retries), low-budget -> waiting_input!
      await worker.tick();
      assert.equal(transientAttempts, 1);
      assert.equal(permanentAttempts, 1);

      const permAfter = await server.agent.getTask(owner, permanentTask.id);
      assert.equal(permAfter.status, "failed");
      assert.equal(permAfter.retryCount, 0);

      const pausedAfter = await server.agent.getTask(owner, pausedBudgetTask.id);
      assert.equal(pausedAfter.status, "waiting_input");
      assert.ok(pausedAfter.question?.includes("额度"));

      const trans1 = await server.agent.getTask(owner, transientTask.id);
      assert.equal(trans1.status, "retry_wait");
      assert.equal(trans1.failureCount, 1);
      assert.ok(trans1.nextRunAt && Date.parse(trans1.nextRunAt) > fakeNow);

      // Before backoff expires -> must NOT run yet.
      await worker.tick();
      assert.equal(transientAttempts, 1);

      // Advance clock past retry #1 nextRunAt -> runs attempt #2 -> retry_wait (#2).
      fakeNow = Date.parse(trans1.nextRunAt ?? "") + 1;
      await worker.tick();
      assert.equal(transientAttempts, 2);
      const trans2 = await server.agent.getTask(owner, transientTask.id);
      assert.equal(trans2.status, "retry_wait");
      assert.equal(trans2.failureCount, 2);
      assert.equal(trans2.retryCount, 1);

      // Advance clock past retry #2 nextRunAt -> attempt #3 exceeds maxRetries=2 -> transitions to `failed`!
      fakeNow = Date.parse(trans2.nextRunAt ?? "") + 1;
      await worker.tick();
      assert.equal(transientAttempts, 3);
      const trans3 = await server.agent.getTask(owner, transientTask.id);
      assert.equal(trans3.status, "failed");
      assert.equal(trans3.failureCount, 3);
      assert.ok(trans3.error?.includes("retry limit exceeded"));
      // Active run slot must be released back to 0.
      assert.equal((await budget.getRootBudget(owner, transientTask.id))?.activeRuns, 0);
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });
});

describe("Pre-Muse reliability tuning: strict inheritance, per-step metering, auto write guardrails, and plain-language errors", () => {
  test("strict parent tree forces child tasks to remain strict even when reliabilityMode='legacy' is explicitly passed", async () => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-strict-inherit-"));
    const db = await createStore();
    const server = await createApp(db, makeTestConfig(dir, { reliabilityMode: "opt_in" }));
    const owner = "local-user";

    try {
      const strictParent = await server.agent.createTask(owner, {
        title: "Strict Root",
        prompt: "Protected parent task",
        reliabilityMode: "strict",
      });
      assert.equal(strictParent.reliabilityMode, "strict");

      const attemptedLegacyChild = await server.agent.createTask(owner, {
        title: "Child attempting downgrade",
        prompt: "Should stay strict",
        reliabilityMode: "legacy",
        input: {
          parentTaskId: strictParent.id,
          reliabilityMode: "legacy",
        },
      });
      assert.equal(attemptedLegacyChild.reliabilityMode, "strict");
      assert.equal(attemptedLegacyChild.input.reliabilityMode, "strict");
      const childNode = await server.agent.specCancel.getTaskTreeNode(
        owner,
        attemptedLegacyChild.id,
      );
      assert.equal(childNode?.reliabilityMode, "strict");

      // Grandchild referencing strict root cannot escape either.
      const grandChild = await server.agent.createTask(owner, {
        title: "Grandchild attempting downgrade",
        prompt: "Should also stay strict",
        reliabilityMode: "legacy",
        input: {
          parentTaskId: attemptedLegacyChild.id,
          rootTaskId: strictParent.id,
          reliabilityMode: "legacy",
        },
      });
      assert.equal(grandChild.reliabilityMode, "strict");

      // Root task under opt_in still allows explicit legacy or strict.
      const legacyRoot = await server.agent.createTask(owner, {
        title: "Legacy Root",
        prompt: "Normal lightweight root task",
        reliabilityMode: "legacy",
      });
      assert.equal(legacyRoot.reliabilityMode, "legacy");
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  test("executeModelTask meters multi-step LLM calls per step, accumulates total usage, blocks overspend before step 2, and marks missing usage pending_receipt", async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-per-step-budget-"));
    const db = await createStore();
    const owner = "local-user";

    let mode: "multi_ok" | "exhaust_step1" | "missing_receipt" = "multi_ok";
    const { requests } = await modelFixture(
      t,
      (index) => {
        if (mode === "multi_ok") {
          if (index === 0) return { name: "read_workspace", arguments: { section: "files" } };
          if (index === 1) return { name: "set_plan", arguments: { steps: ["Step 1", "Step 2"] } };
          if (index === 2) {
            return {
              name: "finish_task",
              arguments: { summary: "Finished after 3 metered model steps." },
            };
          }
          return undefined;
        }
        if (mode === "exhaust_step1") {
          if (index === 0) return { name: "read_workspace", arguments: { section: "files" } };
          return { name: "finish_task", arguments: { summary: "Should never reach step 2." } };
        }
        // missing_receipt
        if (index === 0) {
          return {
            name: "finish_task",
            arguments: { summary: "Done without usage receipt." },
          };
        }
        return undefined;
      },
      {
        usage: (index) => {
          if (mode === "multi_ok") {
            const perStep = [
              { input_tokens: 120, output_tokens: 30 },
              { input_tokens: 180, output_tokens: 40 },
              { input_tokens: 240, output_tokens: 50 },
            ];
            return perStep[index] ?? { input_tokens: 10, output_tokens: 5 };
          }
          if (mode === "exhaust_step1") {
            return { input_tokens: 700, output_tokens: 200 };
          }
          // missing_receipt -> omit usage completely
          return null;
        },
      },
    );

    const server = await createApp(
      db,
      makeTestConfig(dir, {
        agentBackend: "model",
        model: "openai/fixture",
      }),
    );

    try {
      // 1. Multi-step 3-round run: verify 3 separate ledger entries and exact cumulative totals.
      mode = "multi_ok";
      requests.length = 0;
      const multiTask = await server.agent.createTask(owner, {
        title: "Multi-step metered task",
        prompt: "Inspect files, set a plan, and finish.",
        reliabilityMode: "strict",
        input: {
          budget: { tokenLimit: 5_000 },
        },
      });
      await server.agent.worker.tick();

      const multiDone = await server.agent.getTask(owner, multiTask.id);
      assert.equal(multiDone.status, "succeeded", multiDone.error ?? multiDone.question);
      const multiWorkerReqs = requests.filter(
        (req) => !req.body.includes("main-brain handoff reviewer"),
      );
      assert.equal(multiWorkerReqs.length, 3);

      const multiRuns = await server.agent.specCancel.listTaskRuns(owner, multiTask.id);
      assert.equal(multiRuns.length, 1);
      const multiRunId = multiRuns[0].runId;

      const llmEntriesRes = await db.rawQuery<{
        call_id: string;
        status: string;
        actual_tokens: string | null;
      }>(
        `SELECT call_id, status, actual_tokens::text
         FROM budget_ledger_entries
         WHERE owner = $1 AND run_id = $2 AND entry_kind = 'llm_call'
         ORDER BY call_id ASC`,
        [owner, multiRunId],
      );
      assert.deepEqual(
        llmEntriesRes.rows.map((r) => ({
          callId: r.call_id,
          status: r.status,
          actualTokens: Number(r.actual_tokens),
        })),
        [
          { callId: `${multiRunId}:llm:step-0`, status: "settled", actualTokens: 150 },
          { callId: `${multiRunId}:llm:step-1`, status: "settled", actualTokens: 220 },
          { callId: `${multiRunId}:llm:step-2`, status: "settled", actualTokens: 290 },
        ],
      );

      const multiBudget = await server.agent.budget.getRootBudget(owner, multiTask.id);
      assert.equal(multiBudget?.tokensSpent, 660);
      assert.equal(multiBudget?.tokensReserved, 0);

      // 2. Balance runs out before step 1 -> hard-block step 1 before hitting the model provider!
      mode = "exhaust_step1";
      requests.length = 0;
      const tightTask = await server.agent.createTask(owner, {
        title: "Tight budget multi-step task",
        prompt: "Read files then try to continue.",
        reliabilityMode: "strict",
        input: {
          maxOutputTokens: 256,
          budget: { tokenLimit: 1_000 },
        },
      });
      await server.agent.worker.tick();

      const tightWorkerReqs = requests.filter(
        (req) => !req.body.includes("main-brain handoff reviewer"),
      );
      assert.equal(
        tightWorkerReqs.length,
        1,
        "Step 1 must be hard-blocked before any second HTTP request hits the model provider",
      );

      const tightAfter = await server.agent.getTask(owner, tightTask.id);
      assert.equal(tightAfter.status, "waiting_input");
      assert.ok(tightAfter.question?.includes("额度"));

      const tightRuns = await server.agent.specCancel.listTaskRuns(owner, tightTask.id);
      const tightRunId = tightRuns[0].runId;
      const tightEntries = await db.rawQuery<{
        call_id: string;
        status: string;
        actual_tokens: string | null;
      }>(
        `SELECT call_id, status, actual_tokens::text
         FROM budget_ledger_entries
         WHERE owner = $1 AND run_id = $2 AND entry_kind = 'llm_call'
         ORDER BY call_id ASC`,
        [owner, tightRunId],
      );
      assert.equal(tightEntries.rows.length, 1);
      assert.equal(tightEntries.rows[0].call_id, `${tightRunId}:llm:step-0`);
      assert.equal(tightEntries.rows[0].status, "settled");
      assert.equal(Number(tightEntries.rows[0].actual_tokens), 900);

      const tightBudget = await server.agent.budget.getRootBudget(owner, tightTask.id);
      assert.equal(tightBudget?.tokensSpent, 900);
      assert.equal(tightBudget?.tokensReserved, 0);
      assert.equal(tightBudget?.tokensOverrun, 0);

      // 3. Missing usage receipt marks that step's ledger entry as pending_receipt.
      mode = "missing_receipt";
      requests.length = 0;
      const missingTask = await server.agent.createTask(owner, {
        title: "Missing usage receipt task",
        prompt: "Finish without provider usage metadata.",
        reliabilityMode: "strict",
        input: {
          budget: { tokenLimit: 4_000 },
        },
      });
      await server.agent.worker.tick();

      const missingRuns = await server.agent.specCancel.listTaskRuns(owner, missingTask.id);
      const missingRunId = missingRuns[0].runId;
      const missingEntry = await server.agent.budget.getLedgerEntry(
        owner,
        missingRunId,
        `${missingRunId}:llm:step-0`,
      );
      assert.equal(missingEntry?.status, "pending_receipt");
      const missingBudget = await server.agent.budget.getRootBudget(owner, missingTask.id);
      assert.ok((missingBudget?.tokensReserved ?? 0) > 0);
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  test("default opt_in auto-guards spaceTools writes without manual strict mode while keeping read_only tools friction-free", async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "openfuse-auto-guard-"));
    const db = await createStore();
    const owner = "local-user";

    let stepCalls: ({ name: string; arguments: object } | undefined)[] = [];
    const { requests } = await modelFixture(t, (index) => stepCalls[index]);

    const server = await createApp(
      db,
      makeTestConfig(dir, {
        reliabilityMode: "opt_in",
        agentBackend: "model",
        model: "openai/fixture",
      }),
    );

    try {
      // Create a space first (revision 1), then user manually edits it to revision 2.
      const board = await server.agent.spaces.create(owner, {
        title: "My Board",
        description: "v1",
        html: "<html><body>Initial</body></html>",
      });
      await server.agent.spaces.update(owner, board.id, 1, {
        title: "My Board",
        description: "User edited",
        html: "<html><body>User manual edit</body></html>",
      });

      // Default opt_in task WITHOUT manually setting reliabilityMode: "strict".
      const legacyTask = await server.agent.createTask(owner, {
        title: "Update board with stale revision",
        prompt: "Update My Board",
        input: { profile: "space_builder" },
      });
      assert.equal(legacyTask.reliabilityMode, "legacy");

      stepCalls = [
        {
          name: "update_space",
          arguments: {
            id: board.id,
            revision: 1,
            title: "My Board",
            description: "Agent clobber attempt",
            html: "<html><body>Overwritten</body></html>",
          },
        },
        {
          name: "create_space",
          arguments: {
            logicalKey: "board:auto-idempotent",
            title: "Auto Guarded Board",
            description: "First create",
            html: "<html><body>Created once</body></html>",
          },
        },
        {
          name: "create_space",
          arguments: {
            logicalKey: "board:auto-idempotent",
            title: "Auto Guarded Board",
            description: "Duplicate create",
            html: "<html><body>Should dedupe</body></html>",
          },
        },
        {
          name: "finish_task",
          arguments: { summary: "Handled conflict and idempotent create." },
        },
      ];
      await server.agent.worker.tick();

      // User's edit must NOT be overwritten!
      const persisted = await server.agent.spaces.get(owner, board.id);
      assert.equal(persisted.revision, 2);
      assert.equal(persisted.html, "<html><body>User manual edit</body></html>");

      // Tool output returned to model must include plain-language Chinese conflict message.
      const toolOutputs = requests
        .filter((req) => !req.body.includes("main-brain handoff reviewer"))
        .flatMap((req) => {
          const parsed = JSON.parse(req.body) as {
            input?: { type?: string; output?: string }[];
          };
          return (parsed.input ?? [])
            .filter(
              (item) => item.type === "function_call_output" && typeof item.output === "string",
            )
            .map((item) => JSON.parse(item.output as string) as Record<string, unknown>);
        });
      const conflictOutput = toolOutputs.find((out) => out.conflict === true);
      assert.ok(conflictOutput, "Auto write guard must surface user-edit conflict");
      assert.equal(conflictOutput.lastActorType, "user");
      assert.ok(
        typeof conflictOutput.error === "string" &&
          conflictOutput.error.includes("你刚刚修改过这项内容"),
      );

      // Idempotent create_space created exactly one board for logicalKey.
      const allSpaces = await server.agent.spaces.list(owner);
      assert.equal(allSpaces.filter((s) => s.title === "Auto Guarded Board").length, 1);

      // Enable write pause breaker: read_space / list_spaces still work; create_space is blocked!
      await server.agent.breaker.setWritePause(true, { reason: "Pause drill", updatedBy: "ops" });

      requests.length = 0;
      const pausedWriteTask = await server.agent.createTask(owner, {
        title: "Read allowed, write paused",
        prompt: "List and read spaces, then attempt to create a space.",
        input: { profile: "space_builder" },
      });
      assert.equal(pausedWriteTask.reliabilityMode, "legacy");

      stepCalls = [
        { name: "list_spaces", arguments: {} },
        { name: "read_space", arguments: { id: board.id } },
        {
          name: "create_space",
          arguments: {
            logicalKey: "board:blocked-by-breaker",
            title: "Blocked Board",
            description: "Should be blocked",
            html: "<html><body>Blocked</body></html>",
          },
        },
        { name: "finish_task", arguments: { summary: "Read worked while write paused." } },
      ];
      await server.agent.worker.tick();

      const spacesAfterPause = await server.agent.spaces.list(owner);
      assert.equal(
        spacesAfterPause.some((s) => s.title === "Blocked Board"),
        false,
        "create_space must be blocked when write breaker is paused even on default opt_in task",
      );

      const pausedOutputs = requests
        .filter((req) => !req.body.includes("main-brain handoff reviewer"))
        .flatMap((req) => {
          const parsed = JSON.parse(req.body) as {
            input?: { type?: string; output?: string }[];
          };
          return (parsed.input ?? [])
            .filter(
              (item) => item.type === "function_call_output" && typeof item.output === "string",
            )
            .map((item) => item.output as string);
        });
      // list_spaces and read_space succeeded cleanly without write pause interference.
      assert.ok(pausedOutputs.some((out) => out.includes("User manual edit")));
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  test("all reliability errors provide plain-language Chinese userMessage free of internal jargon and map cleanly over HTTP", async () => {
    const errors = [
      new SpecRevisionConflictError("t-1", 1, 2),
      new StaleRunError("t-1", "r-1", 1, 2, "tool_write"),
      new TaskCancelledError("t-1", "cancelled"),
      new ResourceLockContendedError({ resourceType: "space", resourceId: "s-1" }, "r-other"),
      new FencingTokenRejectedError({ resourceType: "space", resourceId: "s-1" }, 1, 2),
      new ResourceVersionConflictError("space", "s-1", 1, 2, "user"),
      new ResourceVersionConflictError("space", "s-1", 1, 2, "agent"),
      new OperationFrozenError("op:v1:1", "uncertain"),
      new BudgetInsufficientError({
        rootTaskId: "t-1",
        dimension: "tokens",
        requested: 500,
        available: 100,
      }),
      new BudgetDeadlineExceededError("t-1", "2027-01-01T00:00:00.000Z"),
      new WritePausedError("maintenance", "space.create"),
    ];

    const forbiddenJargon = /\b(fencing|cas|uncertain|specrevision|idempotency|lease)\b/i;
    for (const err of errors) {
      assert.ok(err.userMessage.trim().length > 0, `${err.name} must have non-empty userMessage`);
      assert.equal(
        forbiddenJargon.test(err.userMessage),
        false,
        `${err.name}.userMessage must not contain internal jargon: "${err.userMessage}"`,
      );
      assert.ok(
        /[\u4e00-\u9fff]/.test(err.userMessage),
        `${err.name}.userMessage should be Chinese`,
      );
      assert.ok(err.code.length > 0);
      assert.equal(typeof err.getDiagnosticDetails(), "object");
    }

    // Verify specific expected plain-language user messages.
    assert.ok(new OperationFrozenError("op:1", "uncertain").userMessage.includes("避免重复操作"));
    assert.ok(
      new ResourceVersionConflictError("space", "s-1", 1, 2, "user").userMessage.includes(
        "不会覆盖你的改动",
      ),
    );
    assert.ok(new WritePausedError().userMessage.includes("暂停自动写入操作"));

    // Verify HTTP error mapping returns userMessage in `error` while retaining `code` & `details`.
    const dir = await mkdtemp(join(tmpdir(), "openfuse-error-map-"));
    const db = await createStore();
    const server = await createApp(db, makeTestConfig(dir));
    try {
      const authHeaders = await createAuthHeaders(server.app);
      const task = await server.agent.createTask("local-user", {
        title: "HTTP Error Map",
        prompt: "Initial",
        reliabilityMode: "strict",
      });
      await server.agent.reviseTaskSpec("local-user", task.id, {
        expectedSpecRevision: 1,
        prompt: "Revised v2",
      });

      const conflictRes = await server.app.request(`/api/agent/tasks/${task.id}/revise`, {
        method: "POST",
        headers: authHeaders,
        body: JSON.stringify({ expectedSpecRevision: 1, prompt: "Stale edit" }),
      });
      assert.equal(conflictRes.status, 409);
      const conflictJson = (await conflictRes.json()) as {
        error: string;
        code: string;
        details: { expectedRevision: number; actualRevision: number; technicalMessage: string };
      };
      assert.equal(conflictJson.code, "SPEC_REVISION_CONFLICT");
      assert.equal(forbiddenJargon.test(conflictJson.error), false);
      assert.ok(/[\u4e00-\u9fff]/.test(conflictJson.error));
      assert.equal(conflictJson.details.expectedRevision, 1);
      assert.equal(conflictJson.details.actualRevision, 2);
      assert.ok(conflictJson.details.technicalMessage.includes("expected v1"));
    } finally {
      await server.agent.stop();
      await db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });
});
