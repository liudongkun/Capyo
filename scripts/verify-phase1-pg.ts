import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { createPoolDatabase, Store } from "../apps/server/src/db.ts";
import { applySchemaMigrations } from "../apps/server/src/db-schema.ts";
import { BudgetLedgerService } from "../apps/server/src/engine/reliability/budget.ts";
import { ReliabilityBreakerService } from "../apps/server/src/engine/reliability/control.ts";
import {
  BudgetInsufficientError,
  FencingTokenRejectedError,
  OperationFrozenError,
  ResourceVersionConflictError,
} from "../apps/server/src/engine/reliability/errors.ts";
import { ResourceLockService } from "../apps/server/src/engine/reliability/locks.ts";
import {
  buildSpaceCreateOperationKey,
  OperationLedgerService,
} from "../apps/server/src/engine/reliability/operations.ts";
import { SpecCancelService } from "../apps/server/src/engine/reliability/spec-cancel.ts";
import { TaskWorker } from "../apps/server/src/engine/worker.ts";
import { SpacesService } from "../apps/server/src/spaces/service.ts";
import type { AgentTask } from "../packages/domain/src/agent.ts";

/**
 * Multi-process real PostgreSQL verification for Phase 1 Reliability (MP-R1..MP-R4).
 *
 * Isolation & Safety:
 * - Reads ONLY `TEST_DATABASE_URL` (never touches `.env` `DATABASE_URL` / `DIRECT_URL`).
 * - Creates a dedicated schema `phase1_verify_<timestamp>` and drops it on exit.
 * - 100% Windows compatible: uses HTTP barriers for cross-process coordination (zero `SIGSTOP`),
 *   and real `child.kill("SIGKILL")` for crash recovery (MP-R2).
 *
 * Quick start:
 *   docker compose -f docker-compose.test.yml up -d
 *   $env:TEST_DATABASE_URL="postgres://capyo_test:capyo_test@127.0.0.1:55432/capyo_phase1_test"
 *   pnpm.cmd exec tsx scripts/verify-phase1-pg.ts
 */

interface TraceEntry {
  timestamp: string;
  processId: number;
  workerId: string;
  scenario: string;
  taskId: string;
  rootTaskId: string;
  runId?: string;
  specRevision?: number;
  appliedRevision?: number;
  leaseFence?: number;
  fencingToken?: number;
  operationKey?: string;
  decision: string;
}

function createSchemaPool(databaseUrl: string, schema: string): pg.Pool {
  const pool = new pg.Pool({
    connectionString: databaseUrl,
    max: 5,
    connectionTimeoutMillis: 15_000,
    idleTimeoutMillis: 30_000,
  });
  pool.on("connect", (client) => {
    void client.query(`SET search_path TO "${schema}", public`);
  });
  return pool;
}

async function openSchemaStore(databaseUrl: string, schema: string): Promise<Store> {
  const pool = createSchemaPool(databaseUrl, schema);
  const db = createPoolDatabase(pool);
  // Ensure search_path is active on first connection immediately.
  await db.query(`SET search_path TO "${schema}", public`);
  await applySchemaMigrations(db);
  return new Store(db);
}

function makeTask(id: string, overrides: Partial<AgentTask> = {}): AgentTask {
  const nowIso = new Date().toISOString();
  return {
    id,
    title: id,
    prompt: `Task ${id}`,
    kind: "agent",
    status: "queued",
    plan: [],
    evidence: [],
    input: {},
    state: {},
    createdAt: nowIso,
    updatedAt: nowIso,
    attempts: 0,
    runCount: 0,
    resumeCount: 0,
    retryCount: 0,
    specRevision: 1,
    leaseFence: 0,
    rootTaskId: id,
    cancelRequestedAt: null,
    failureCount: 0,
    reworkCount: 0,
    reliabilityMode: "strict",
    leaseId: null,
    leaseUntil: null,
    artifactIds: [],
    ...overrides,
  };
}

async function httpJson<T = Record<string, unknown>>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init);
  const text = await res.text();
  if (!res.ok) {
    throw new Error(`HTTP ${res.status} for ${url}: ${text}`);
  }
  return text ? (JSON.parse(text) as T) : ({} as T);
}

function spawnWorkerProcess(args: string[]): Promise<{
  code: number | null;
  signal: NodeJS.Signals | null;
  stdout: string;
  stderr: string;
}> {
  const scriptPath = fileURLToPath(import.meta.url);
  return new Promise((resolve) => {
    const child = spawn(process.execPath, ["--import", "tsx", scriptPath, "--worker", ...args], {
      stdio: ["ignore", "pipe", "pipe"],
      env: { ...process.env },
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => {
      stdout += String(d);
    });
    child.stderr.on("data", (d) => {
      stderr += String(d);
    });
    child.on("close", (code, signal) => resolve({ code, signal, stdout, stderr }));
  });
}

function startWorkerProcessHandle(args: string[]) {
  const scriptPath = fileURLToPath(import.meta.url);
  const child = spawn(process.execPath, ["--import", "tsx", scriptPath, "--worker", ...args], {
    stdio: ["ignore", "pipe", "pipe"],
    env: { ...process.env },
  });
  let stdout = "";
  let stderr = "";
  child.stdout.on("data", (d) => {
    stdout += String(d);
  });
  child.stderr.on("data", (d) => {
    stderr += String(d);
  });
  const done = new Promise<{
    code: number | null;
    signal: NodeJS.Signals | null;
    stdout: string;
    stderr: string;
  }>((resolve) => {
    child.on("close", (code, signal) => resolve({ code, signal, stdout, stderr }));
  });
  return { child, done };
}

/**
 * Worker sub-process entry point (executed in a completely separate OS process with its own pg.Pool).
 */
async function runWorkerMode(argv: string[]): Promise<void> {
  const getArg = (name: string) => {
    const idx = argv.indexOf(name);
    return idx >= 0 ? argv[idx + 1] : undefined;
  };
  const scenario = getArg("--scenario") ?? "";
  const workerId = getArg("--worker-id") ?? "worker";
  const schema = getArg("--schema") ?? "";
  const controlUrl = getArg("--control-url") ?? "";
  const databaseUrl = process.env.TEST_DATABASE_URL?.trim() ?? "";
  assert.ok(databaseUrl, "TEST_DATABASE_URL required in worker");
  assert.ok(schema, "--schema required in worker");

  const db = await openSchemaStore(databaseUrl, schema);
  const owner = "mp-owner";
  const specCancel = new SpecCancelService(db);
  const breaker = new ReliabilityBreakerService(db, { reliabilityWritePause: false });
  const locks = new ResourceLockService(db, specCancel, { defaultTtlMs: 300 });
  const operations = new OperationLedgerService(db, breaker, specCancel, { execLeaseMs: 400 });
  const budget = new BudgetLedgerService(db, specCancel);
  const spaces = new SpacesService(db);

  try {
    if (scenario === "mp-r1-beta") {
      const betaTaskId = getArg("--task-id") ?? "";
      const worker = new TaskWorker(
        db,
        async (_o, task, ctx) => {
          if (task.id !== betaTaskId) return { status: "waiting_children" };
          await ctx.checkpoint({
            evidence: [
              {
                id: "mp-ev-beta",
                kind: "web",
                title: "Beta cross-process evidence",
                excerpt: "Beta draft collected before parent revision",
              },
            ],
          });
          // Notify coordinator and wait on HTTP barrier (zero SIGSTOP).
          await httpJson(`${controlUrl}/barrier/mp-r1-paused/arrive`, { method: "POST" });
          await httpJson(`${controlUrl}/barrier/mp-r1-release/wait`);
          // Attempt stale tool write -> must throw StaleRunError from DB gate!
          await ctx.assertFresh("tool_write");
          return { status: "succeeded", result: "Beta leaked" };
        },
        { specCancel },
      );
      await worker.tick();
      console.log(JSON.stringify({ workerId, scenario, pid: process.pid, ok: true }));
      return;
    }

    if (scenario === "mp-r2-crasher") {
      const taskId = getArg("--task-id") ?? "";
      const logicalKey = getArg("--logical-key") ?? "";
      const opKey = buildSpaceCreateOperationKey(taskId, taskId, logicalKey);
      const began = await operations.beginOperation({
        owner,
        operationKey: opKey,
        taskId,
        rootTaskId: taskId,
        runId: "mp-r2-run-1",
        leaseFence: 1,
        appliedRevision: 1,
        resourceType: "space_logical",
        resourceId: logicalKey,
        operationKind: "space.create",
        payloadHash: "mp-r2-hash",
        execLeaseMs: 400,
      });
      assert.equal(began.status, "executing");
      // Call remote HTTP connector which persists the board, signals coordinator, and holds
      // the response open until coordinator executes real SIGKILL on this process!
      await httpJson(`${controlUrl}/connector/boards`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          idempotencyToken: began.intent.idempotencyToken,
          logicalKey,
          title: "MP-R2 Board",
          hangAfterPersist: true,
        }),
      });
      return;
    }

    if (scenario === "mp-r2-reconciler") {
      const taskId = getArg("--task-id") ?? "";
      const logicalKey = getArg("--logical-key") ?? "";
      const opKey = buildSpaceCreateOperationKey(taskId, taskId, logicalKey);
      const recovered = await operations.recoverExpiredExecutingOperations(Date.now());
      assert.ok(recovered.some((op) => op.operationKey === opKey));

      // Verify a fresh runId attempting the same logical write is frozen!
      let frozenCaught = false;
      try {
        await operations.beginOperation({
          owner,
          operationKey: opKey,
          taskId,
          rootTaskId: taskId,
          runId: "mp-r2-run-2-retry",
          leaseFence: 2,
          appliedRevision: 1,
          resourceType: "space_logical",
          resourceId: logicalKey,
          operationKind: "space.create",
          payloadHash: "mp-r2-hash",
        });
      } catch (err) {
        if (err instanceof OperationFrozenError) frozenCaught = true;
        else throw err;
      }
      assert.equal(frozenCaught, true);

      // Register read-only HTTP connector reconciler and reconcile!
      operations.reconcilers.register({
        supportedKinds: ["space.create"],
        async reconcile(_o, intent) {
          const lookup = await httpJson<{
            found: boolean;
            board?: { id: string; revision: number };
          }>(`${controlUrl}/connector/boards/${encodeURIComponent(intent.idempotencyToken)}`);
          if (lookup.found && lookup.board) {
            return {
              checkedAt: new Date().toISOString(),
              outcome: "confirmed_applied",
              externalId: lookup.board.id,
              resourceId: lookup.board.id,
              resourceVersion: lookup.board.revision,
              detail: `Connector confirmed board ${lookup.board.id}`,
              evidenceComplete: true,
            };
          }
          return {
            checkedAt: new Date().toISOString(),
            outcome: "confirmed_not_applied",
            detail: "Not found",
            evidenceComplete: true,
          };
        },
      });

      const res = await operations.reconcileOperation(owner, opKey);
      assert.equal(res.intent.status, "confirmed_applied");
      console.log(
        JSON.stringify({
          workerId,
          scenario,
          pid: process.pid,
          frozenCaught,
          reconciledStatus: res.intent.status,
          resourceId: res.intent.resourceId,
        }),
      );
      return;
    }

    if (scenario === "mp-r3-worker-a") {
      const taskId = getArg("--task-id") ?? "";
      const spaceId = getArg("--space-id") ?? "";
      const grants = await locks.acquireMany(
        owner,
        [{ resourceType: "space", resourceId: spaceId }],
        { taskId, runId: "mp-r3-run-a", leaseFence: 1 },
        300,
      );
      const token1 = grants[0].fencingToken;
      // Pause via HTTP barrier (Windows-compatible alternative to SIGSTOP) until TTL expires and B takes over.
      await httpJson(`${controlUrl}/barrier/mp-r3-a-locked/arrive`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ token1 }),
      });
      await httpJson(`${controlUrl}/barrier/mp-r3-a-resume/wait`);

      let fencingRejected = false;
      try {
        await spaces.updateWithGuard(
          locks,
          {
            owner,
            taskId,
            runId: "mp-r3-run-a",
            leaseFence: 1,
            appliedRevision: 1,
            locks: grants,
          },
          spaceId,
          1,
          {
            title: "MP-R3 Board",
            description: "Stale A",
            html: "<html><body>Stale A</body></html>",
          },
          { releaseOnFinish: false },
        );
      } catch (err) {
        if (err instanceof FencingTokenRejectedError) fencingRejected = true;
        else throw err;
      }
      const releasedCount = await locks.releaseMany(owner, grants);
      console.log(
        JSON.stringify({
          workerId,
          scenario,
          pid: process.pid,
          token1,
          fencingRejected,
          releasedCount,
        }),
      );
      return;
    }

    if (scenario === "mp-r3-worker-b") {
      const taskId = getArg("--task-id") ?? "";
      const spaceId = getArg("--space-id") ?? "";
      const grants = await locks.acquireMany(
        owner,
        [{ resourceType: "space", resourceId: spaceId }],
        { taskId, runId: "mp-r3-run-b", leaseFence: 1 },
        5_000,
      );
      const token2 = grants[0].fencingToken;
      await httpJson(`${controlUrl}/barrier/mp-r3-b-locked/arrive`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ token2 }),
      });
      await httpJson(`${controlUrl}/barrier/mp-r3-b-commit/wait`);

      let userConflict = false;
      let lastActorType = "";
      try {
        await spaces.updateWithGuard(
          locks,
          {
            owner,
            taskId,
            runId: "mp-r3-run-b",
            leaseFence: 1,
            appliedRevision: 1,
            locks: grants,
          },
          spaceId,
          1,
          {
            title: "MP-R3 Board",
            description: "B clobber",
            html: "<html><body>B clobber</body></html>",
          },
        );
      } catch (err) {
        if (err instanceof ResourceVersionConflictError) {
          userConflict = true;
          lastActorType = err.lastActorType;
        } else {
          throw err;
        }
      }
      console.log(
        JSON.stringify({
          workerId,
          scenario,
          pid: process.pid,
          token2,
          userConflict,
          lastActorType,
        }),
      );
      return;
    }

    if (scenario === "mp-r4-racer") {
      const rootTaskId = getArg("--root-task-id") ?? "";
      const taskId = getArg("--task-id") ?? "";
      const runId = getArg("--run-id") ?? "";
      const callId = getArg("--call-id") ?? "call-1";
      // Wait on synchronized barrier so both OS processes hit PG FOR UPDATE simultaneously.
      await httpJson(`${controlUrl}/barrier/mp-r4-ready/arrive`, { method: "POST" });
      await httpJson(`${controlUrl}/barrier/mp-r4-go/wait`);

      let approved = false;
      let rejected = false;
      try {
        await budget.reserve(owner, {
          rootTaskId,
          taskId,
          runId,
          callId,
          entryKind: "llm_call",
          tokens: 600,
          costMicros: 0,
        });
        approved = true;
        // Winner settles twice concurrently across calls to verify strict idempotency.
        await Promise.all([
          budget.settle(owner, { runId, callId, actualTokens: 500, actualCostMicros: 0 }),
          budget.settle(owner, { runId, callId, actualTokens: 500, actualCostMicros: 0 }),
        ]);
      } catch (err) {
        if (err instanceof BudgetInsufficientError) rejected = true;
        else throw err;
      }
      console.log(JSON.stringify({ workerId, scenario, pid: process.pid, approved, rejected }));
      return;
    }

    throw new Error(`Unknown worker scenario: ${scenario}`);
  } finally {
    await db.close();
  }
}

/**
 * Main coordinator orchestrating MP-R1..MP-R4 across 2 independent OS worker processes.
 */
async function runCoordinator(): Promise<void> {
  const databaseUrl = process.env.TEST_DATABASE_URL?.trim();
  if (!databaseUrl) {
    console.error(
      "TEST_DATABASE_URL is not set. Refusing to connect to .env DATABASE_URL.\n" +
        "Start isolated test Postgres with:\n" +
        "  docker compose -f docker-compose.test.yml up -d\n" +
        '  $env:TEST_DATABASE_URL="postgres://capyo_test:capyo_test@127.0.0.1:55432/capyo_phase1_test"\n' +
        "  pnpm.cmd exec tsx scripts/verify-phase1-pg.ts",
    );
    process.exitCode = 1;
    return;
  }

  const schema = `phase1_verify_${Date.now()}`;
  const adminPool = new pg.Pool({ connectionString: databaseUrl, max: 2 });
  await adminPool.query(`CREATE SCHEMA "${schema}"`);

  // Local HTTP fixture server: barriers + stub external board connector.
  const barriers = new Map<
    string,
    { arrived: number; payloads: unknown[]; released: boolean; waiters: Array<() => void> }
  >();
  const getBarrier = (name: string) => {
    let b = barriers.get(name);
    if (!b) {
      b = { arrived: 0, payloads: [], released: false, waiters: [] };
      barriers.set(name, b);
    }
    return b;
  };
  let connectorCreateCount = 0;
  const connectorBoards = new Map<string, { id: string; title: string; revision: number }>();

  const fixtureServer = createServer(async (req, res) => {
    const url = req.url ?? "/";
    let rawBody = "";
    for await (const chunk of req) rawBody += String(chunk);
    const body = rawBody ? (JSON.parse(rawBody) as Record<string, unknown>) : {};

    const arriveMatch = url.match(/^\/barrier\/([^/]+)\/arrive$/);
    if (arriveMatch && req.method === "POST") {
      const b = getBarrier(arriveMatch[1]);
      b.arrived++;
      b.payloads.push(body);
      res.writeHead(200, { "content-type": "application/json", connection: "close" });
      res.end(JSON.stringify({ arrived: b.arrived }));
      return;
    }

    const waitMatch = url.match(/^\/barrier\/([^/]+)\/wait$/);
    if (waitMatch && req.method === "GET") {
      const b = getBarrier(waitMatch[1]);
      if (!b.released) {
        await new Promise<void>((resolve) => b.waiters.push(resolve));
      }
      res.writeHead(200, { "content-type": "application/json", connection: "close" });
      res.end(JSON.stringify({ released: true }));
      return;
    }

    if (url === "/connector/boards" && req.method === "POST") {
      const token = String(body.idempotencyToken ?? "");
      if (!connectorBoards.has(token)) {
        connectorCreateCount++;
        connectorBoards.set(token, {
          id: `mp-board-${connectorCreateCount}`,
          title: String(body.title ?? "Board"),
          revision: 1,
        });
      }
      const b = getBarrier("mp-r2-persisted");
      b.arrived++;
      b.payloads.push({ token, board: connectorBoards.get(token) });
      if (body.hangAfterPersist) {
        // Hold open until coordinator kills the worker process with SIGKILL.
        return;
      }
      res.writeHead(200, { "content-type": "application/json", connection: "close" });
      res.end(JSON.stringify({ board: connectorBoards.get(token) }));
      return;
    }

    const lookupMatch = url.match(/^\/connector\/boards\/([^/]+)$/);
    if (lookupMatch && req.method === "GET") {
      const token = decodeURIComponent(lookupMatch[1]);
      const board = connectorBoards.get(token);
      res.writeHead(200, { "content-type": "application/json", connection: "close" });
      res.end(JSON.stringify({ found: Boolean(board), board: board ?? null }));
      return;
    }

    res.writeHead(404, { "content-type": "application/json", connection: "close" });
    res.end(JSON.stringify({ error: "Not found" }));
  });

  await new Promise<void>((resolve) => fixtureServer.listen(0, "127.0.0.1", resolve));
  const controlPort = (fixtureServer.address() as AddressInfo).port;
  const controlUrl = `http://127.0.0.1:${controlPort}`;

  const waitForArrivals = async (name: string, expected: number, timeoutMs = 15_000) => {
    const start = Date.now();
    while (getBarrier(name).arrived < expected) {
      if (Date.now() - start > timeoutMs) {
        throw new Error(`Timed out waiting for ${expected} arrival(s) at barrier ${name}`);
      }
      await new Promise((r) => setTimeout(r, 25));
    }
    return getBarrier(name);
  };
  const releaseBarrier = (name: string) => {
    const b = getBarrier(name);
    b.released = true;
    for (const w of b.waiters.splice(0)) w();
  };

  const db = await openSchemaStore(databaseUrl, schema);
  const owner = "mp-owner";
  const specCancel = new SpecCancelService(db);
  const locks = new ResourceLockService(db, specCancel, { defaultTtlMs: 300 });
  const budget = new BudgetLedgerService(db, specCancel);
  const spaces = new SpacesService(db);
  const traces: TraceEntry[] = [];

  try {
    // ── MP-R1: Cross-process spec revision & stale isolation ────────────────────────────────
    const r1Parent = makeTask("mp-r1-parent");
    const r1Beta = makeTask("mp-r1-beta", {
      rootTaskId: r1Parent.id,
      parentTaskId: r1Parent.id,
      input: { parentTaskId: r1Parent.id, parentSpecRevision: 1 },
    });
    await db.put(owner, "tasks", r1Parent);
    await specCancel.registerTaskNode(owner, r1Parent);
    await db.put(owner, "tasks", r1Beta);
    await specCancel.registerTaskNode(owner, r1Beta, {
      rootTaskId: r1Parent.id,
      parentTaskId: r1Parent.id,
      depth: 1,
    });

    const r1Worker = startWorkerProcessHandle([
      "--scenario",
      "mp-r1-beta",
      "--worker-id",
      "proc-a",
      "--schema",
      schema,
      "--control-url",
      controlUrl,
      "--task-id",
      r1Beta.id,
    ]);
    await waitForArrivals("mp-r1-paused", 1);
    await specCancel.reviseTaskSpec(owner, r1Parent.id, {
      expectedSpecRevision: 1,
      prompt: "Alpha only",
      removedTargets: ["Beta"],
      removedChildTaskIds: [r1Beta.id],
      reason: "Cross-process scope change",
    });
    releaseBarrier("mp-r1-release");
    const r1Res = await r1Worker.done;
    assert.equal(r1Res.code, 0, `MP-R1 worker failed: ${r1Res.stderr}`);
    const r1Runs = await specCancel.listTaskRuns(owner, r1Beta.id);
    assert.equal(r1Runs[0]?.status, "stale");
    const r1FinalBeta = await db.get<AgentTask>(owner, "tasks", r1Beta.id);
    assert.equal(r1FinalBeta?.status, "cancelled");
    assert.equal(r1FinalBeta?.evidence[0]?.stale, true);
    traces.push({
      timestamp: new Date().toISOString(),
      processId: process.pid,
      workerId: "coordinator",
      scenario: "MP-R1",
      taskId: r1Beta.id,
      rootTaskId: r1Parent.id,
      runId: r1Runs[0]?.runId,
      specRevision: 2,
      appliedRevision: 1,
      decision: "PASS: stale isolated across OS processes",
    });

    // ── MP-R2: Real SIGKILL after persist, lease expiry recovery & read-only reconcile ──────
    const r2Task = makeTask("mp-r2-task", {
      status: "running",
      leaseId: "mp-r2-run-1",
      leaseFence: 1,
      leaseUntil: new Date(Date.now() + 60_000).toISOString(),
    });
    await db.put(owner, "tasks", r2Task);
    await specCancel.registerTaskNode(owner, r2Task);

    const r2LogicalKey = "board:mp-r2-unique";
    const r2Crasher = startWorkerProcessHandle([
      "--scenario",
      "mp-r2-crasher",
      "--worker-id",
      "proc-a-crash",
      "--schema",
      schema,
      "--control-url",
      controlUrl,
      "--task-id",
      r2Task.id,
      "--logical-key",
      r2LogicalKey,
    ]);
    await waitForArrivals("mp-r2-persisted", 1);
    // Execute genuine OS SIGKILL after the connector persisted board #1!
    r2Crasher.child.kill("SIGKILL");
    await r2Crasher.done;

    // Request cancellation while op is executing/uncertain.
    await specCancel.requestCancellation(owner, r2Task.id, {
      requestedBy: "user",
      reason: "Cancel during crash recovery",
    });
    // Wait for executor_lease_until (400ms) to expire.
    await new Promise((r) => setTimeout(r, 550));

    const r2Reconciler = await spawnWorkerProcess([
      "--scenario",
      "mp-r2-reconciler",
      "--worker-id",
      "proc-b-reconcile",
      "--schema",
      schema,
      "--control-url",
      controlUrl,
      "--task-id",
      r2Task.id,
      "--logical-key",
      r2LogicalKey,
    ]);
    assert.equal(r2Reconciler.code, 0, `MP-R2 reconciler failed: ${r2Reconciler.stderr}`);
    assert.equal(connectorCreateCount, 1);
    const r2FinalTask = await db.get<AgentTask>(owner, "tasks", r2Task.id);
    assert.equal(r2FinalTask?.status, "cancelled");
    const r2Intent = await specCancel.getCancelIntent(owner, r2Task.id);
    assert.equal(r2Intent?.observedEffects.length, 1);
    traces.push({
      timestamp: new Date().toISOString(),
      processId: process.pid,
      workerId: "coordinator",
      scenario: "MP-R2",
      taskId: r2Task.id,
      rootTaskId: r2Task.id,
      operationKey: buildSpaceCreateOperationKey(r2Task.id, r2Task.id, r2LogicalKey),
      decision: `PASS: SIGKILL recovered, createCount=${connectorCreateCount}, observedEffects=1`,
    });

    // ── MP-R3: Cross-process lock expiry via HTTP barrier + fencing + user version conflict ─
    const r3Space = await spaces.create(
      owner,
      { title: "MP-R3 Board", description: "v1", html: "<html><body>v1</body></html>" },
      "mp-r3-space",
    );
    const r3TaskA = makeTask("mp-r3-a", {
      status: "running",
      leaseId: "mp-r3-run-a",
      leaseFence: 1,
      leaseUntil: new Date(Date.now() + 60_000).toISOString(),
    });
    const r3TaskB = makeTask("mp-r3-b", {
      status: "running",
      leaseId: "mp-r3-run-b",
      leaseFence: 1,
      leaseUntil: new Date(Date.now() + 60_000).toISOString(),
    });
    await db.put(owner, "tasks", r3TaskA);
    await specCancel.registerTaskNode(owner, r3TaskA);
    await db.put(owner, "tasks", r3TaskB);
    await specCancel.registerTaskNode(owner, r3TaskB);

    const r3WorkerA = startWorkerProcessHandle([
      "--scenario",
      "mp-r3-worker-a",
      "--worker-id",
      "proc-a-lock",
      "--schema",
      schema,
      "--control-url",
      controlUrl,
      "--task-id",
      r3TaskA.id,
      "--space-id",
      r3Space.id,
    ]);
    const aLocked = await waitForArrivals("mp-r3-a-locked", 1);
    const token1 = Number((aLocked.payloads[0] as { token1: number }).token1);

    // Wait past Process A's 300ms lock TTL (zero SIGSTOP!).
    await new Promise((r) => setTimeout(r, 450));

    const r3WorkerB = startWorkerProcessHandle([
      "--scenario",
      "mp-r3-worker-b",
      "--worker-id",
      "proc-b-lock",
      "--schema",
      schema,
      "--control-url",
      controlUrl,
      "--task-id",
      r3TaskB.id,
      "--space-id",
      r3Space.id,
    ]);
    const bLocked = await waitForArrivals("mp-r3-b-locked", 1);
    const token2 = Number((bLocked.payloads[0] as { token2: number }).token2);
    assert.ok(token2 > token1);

    // Coordinator applies a user edit (`version 1 -> 2, last_actor_type = 'user'`).
    await spaces.update(owner, r3Space.id, 1, {
      title: "MP-R3 Board",
      description: "User edit",
      html: "<html><body>User edit preserved</body></html>",
    });

    // Release Process A first: must get FencingTokenRejectedError and release 0 rows!
    releaseBarrier("mp-r3-a-resume");
    const resA = await r3WorkerA.done;
    assert.equal(resA.code, 0, `MP-R3 worker A failed: ${resA.stderr}`);
    const outA = JSON.parse(resA.stdout.trim()) as {
      fencingRejected: boolean;
      releasedCount: number;
    };
    assert.equal(outA.fencingRejected, true);
    assert.equal(outA.releasedCount, 0);

    // Verify Process B still holds its lock after Process A attempted release!
    const lockAfterA = await locks.getLock(owner, {
      resourceType: "space",
      resourceId: r3Space.id,
    });
    assert.equal(lockAfterA?.holderRunId, "mp-r3-run-b");
    assert.equal(lockAfterA?.fencingToken, token2);

    // Release Process B: must hit ResourceVersionConflictError(lastActorType='user')!
    releaseBarrier("mp-r3-b-commit");
    const resB = await r3WorkerB.done;
    assert.equal(resB.code, 0, `MP-R3 worker B failed: ${resB.stderr}`);
    const outB = JSON.parse(resB.stdout.trim()) as {
      userConflict: boolean;
      lastActorType: string;
    };
    assert.equal(outB.userConflict, true);
    assert.equal(outB.lastActorType, "user");
    const spaceFinal = await spaces.get(owner, r3Space.id);
    assert.equal(spaceFinal.html, "<html><body>User edit preserved</body></html>");
    traces.push({
      timestamp: new Date().toISOString(),
      processId: process.pid,
      workerId: "coordinator",
      scenario: "MP-R3",
      taskId: r3TaskB.id,
      rootTaskId: r3TaskB.id,
      fencingToken: token2,
      decision: `PASS: token1=${token1} rejected, token2=${token2} preserved user edit`,
    });

    // ── MP-R4: Cross-process synchronized budget race (800 limit, 2x 600 reserve + dup settle)
    const r4Root = makeTask("mp-r4-root");
    await db.put(owner, "tasks", r4Root);
    await budget.initRootBudget(owner, r4Root.id, { tokenLimit: 800, maxConcurrency: 4 });

    const racerA = startWorkerProcessHandle([
      "--scenario",
      "mp-r4-racer",
      "--worker-id",
      "proc-a-budget",
      "--schema",
      schema,
      "--control-url",
      controlUrl,
      "--root-task-id",
      r4Root.id,
      "--task-id",
      "mp-r4-child-a",
      "--run-id",
      "mp-r4-run-a",
      "--call-id",
      "llm-1",
    ]);
    const racerB = startWorkerProcessHandle([
      "--scenario",
      "mp-r4-racer",
      "--worker-id",
      "proc-b-budget",
      "--schema",
      schema,
      "--control-url",
      controlUrl,
      "--root-task-id",
      r4Root.id,
      "--task-id",
      "mp-r4-child-b",
      "--run-id",
      "mp-r4-run-b",
      "--call-id",
      "llm-1",
    ]);
    await waitForArrivals("mp-r4-ready", 2);
    releaseBarrier("mp-r4-go");
    const [raceResA, raceResB] = await Promise.all([racerA.done, racerB.done]);
    assert.equal(raceResA.code, 0, `MP-R4 racer A failed: ${raceResA.stderr}`);
    assert.equal(raceResB.code, 0, `MP-R4 racer B failed: ${raceResB.stderr}`);

    const parsedA = JSON.parse(raceResA.stdout.trim()) as { approved: boolean; rejected: boolean };
    const parsedB = JSON.parse(raceResB.stdout.trim()) as { approved: boolean; rejected: boolean };
    assert.equal(Number(parsedA.approved) + Number(parsedB.approved), 1);
    assert.equal(Number(parsedA.rejected) + Number(parsedB.rejected), 1);

    const finalBudget = await budget.getRootBudget(owner, r4Root.id);
    assert.equal(finalBudget?.tokensSpent, 500);
    assert.equal(finalBudget?.tokensReserved, 0);
    traces.push({
      timestamp: new Date().toISOString(),
      processId: process.pid,
      workerId: "coordinator",
      scenario: "MP-R4",
      taskId: r4Root.id,
      rootTaskId: r4Root.id,
      decision: `PASS: 1/2 approved, tokensSpent=${finalBudget?.tokensSpent}, tokensReserved=${finalBudget?.tokensReserved}`,
    });

    console.log("PHASE1_PG_VERIFY: ALL 4 MULTI-PROCESS SCENARIOS PASSED (MP-R1..MP-R4)");
    console.log(JSON.stringify({ schema, traces }, null, 2));
  } finally {
    fixtureServer.closeAllConnections();
    await new Promise<void>((resolve) => fixtureServer.close(() => resolve()));
    await db.close();
    await adminPool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => undefined);
    await adminPool.end();
  }
}

if (process.argv.includes("--worker")) {
  await runWorkerMode(process.argv.slice(2));
} else {
  await runCoordinator();
}
