import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { createApp } from "../apps/server/src/app.ts";
import { createStore } from "../apps/server/src/db.ts";
import { analyzeSpending } from "../apps/server/src/engine/finance.ts";
import { formatHandoffCard } from "../apps/server/src/engine/loop/subagents.ts";
import { LostLeaseError, TaskWorker } from "../apps/server/src/engine/worker.ts";
import type { AgentTask, TaskClaimKind } from "../packages/domain/src/agent.ts";

function task(id = "task1"): AgentTask {
  return {
    id,
    title: "Check a source",
    prompt: "Check a source",
    kind: "agent",
    status: "queued",
    plan: [],
    evidence: [],
    input: {},
    state: {},
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
    attempts: 0,
    leaseId: null,
    leaseUntil: null,
    artifactIds: [],
  };
}
test("two workers claim one task only once", async () => {
  const db = await createStore();
  try {
    await db.put("owner", "tasks", task());
    let calls = 0;
    const handle = async () => {
      calls++;
      return { status: "succeeded" as const, result: "actual result" };
    };
    await Promise.all([new TaskWorker(db, handle).tick(), new TaskWorker(db, handle).tick()]);
    assert.equal(calls, 1);
    assert.equal((await db.get<AgentTask>("owner", "tasks", "task1"))?.status, "succeeded");
  } finally {
    await db.close();
  }
});
test("cancellation invalidates a stale worker before its next effect", async () => {
  const db = await createStore();
  try {
    await db.put("owner", "tasks", task());
    let effects = 0;
    const worker = new TaskWorker(db, async (owner, value, ctx) => {
      await db.compareAndSwap(
        owner,
        "tasks",
        value.id,
        { status: "running" },
        { status: "cancelled", leaseId: null, leaseUntil: null },
      );
      await ctx.guard();
      effects++;
      return { status: "succeeded" };
    });
    await worker.tick();
    assert.equal(effects, 0);
    assert.equal((await db.get<AgentTask>("owner", "tasks", "task1"))?.status, "cancelled");
  } finally {
    await db.close();
  }
});
test("expired leases recover saved checkpoints after the database restarts", async () => {
  const directory = await mkdtemp(join(tmpdir(), "openfuse-engine-"));
  try {
    let db = await createStore({ dataDir: join(directory, "db") });
    await db.put("owner", "tasks", {
      ...task(),
      status: "running",
      leaseId: "dead-worker",
      leaseUntil: "2020-01-01T00:00:00Z",
      state: { completedStep: "imported", fileId: "persisted-file" },
    });
    await db.close();
    db = await createStore({ dataDir: join(directory, "db") });
    try {
      let observed: unknown;
      const worker = new TaskWorker(db, async (_owner, value, ctx) => {
        observed = value.state;
        await ctx.event("step", "Resumed at the checkpoint");
        return { status: "succeeded", result: "Recovered" };
      });
      await worker.tick();
      assert.deepEqual(observed, { completedStep: "imported", fileId: "persisted-file" });
      assert.equal((await db.get<AgentTask>("owner", "tasks", "task1"))?.status, "succeeded");
    } finally {
      await db.close();
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
test("scheduled tasks wait for due time and approvals wait for a recorded outcome", async () => {
  const db = await createStore();
  try {
    let now = 1000,
      calls = 0;
    const worker = new TaskWorker(
      db,
      async () => {
        calls++;
        return { status: "succeeded" };
      },
      { now: () => now },
    );
    await db.put("owner", "tasks", {
      ...task("later"),
      status: "scheduled",
      nextRunAt: new Date(2000).toISOString(),
    });
    await worker.tick();
    assert.equal(calls, 0);
    now = 3000;
    await worker.tick();
    assert.equal(calls, 1);
    await db.put("owner", "tasks", {
      ...task("review"),
      status: "waiting_approval",
      actionId: "a",
    });
    await db.put("owner", "actions", { id: "a", status: "awaiting_review" });
    await worker.tick();
    assert.equal(calls, 1);
    await db.put("owner", "actions", { id: "a", status: "succeeded" });
    await worker.tick();
    assert.equal(calls, 2);
  } finally {
    await db.close();
  }
});
test("finance artifacts compute cents exactly and reject ambiguous CSV", () => {
  const report = analyzeSpending(
    'date,description,amount,category\n2026-09-01,Salary,-1000,Income\n2026-09-02,"Coffee, local",10.10,Food\n2026-09-03,Lunch,20.20,Food',
  );
  assert.equal(report.spending, 30.3);
  assert.equal(report.saved, 969.7);
  assert.equal(report.categories[0].amount, 30.3);
  assert.throws(() =>
    analyzeSpending("date,description,amount,category\n2026-02-31,Purchase,10,Food"),
  );
  assert.throws(() =>
    analyzeSpending("date,description,amount,category\n2026-09-01,Purchase,1.234,Food"),
  );
});

test("pending reviews do not starve queued work", async () => {
  const db = await createStore();
  try {
    for (let i = 0; i < 4; i++) {
      await db.put("owner", "tasks", {
        ...task(`review-${i}`),
        status: "waiting_approval",
        actionId: `action-${i}`,
      });
      await db.put("owner", "actions", { id: `action-${i}`, status: "awaiting_review" });
    }
    await db.put("owner", "tasks", task("ready"));
    await new TaskWorker(db, async () => ({ status: "succeeded" })).tick();
    assert.equal((await db.get<AgentTask>("owner", "tasks", "ready"))?.status, "succeeded");
  } finally {
    await db.close();
  }
});
test("a long-running task does not starve queued work", async () => {
  const db = await createStore();
  let finish: () => void = () => {};
  const finished = new Promise<void>((resolve) => {
    finish = resolve;
  });
  let started: () => void = () => {};
  const running = new Promise<void>((resolve) => {
    started = resolve;
  });
  const worker = new TaskWorker(db, async (_owner, current) => {
    if (current.id === "long") {
      started();
      await finished;
    }
    return { status: "succeeded" };
  });
  await db.put("owner", "tasks", task("long"));
  const first = worker.tick();
  try {
    await running;
    await db.put("owner", "tasks", task("ready"));
    await worker.tick();
    assert.equal((await db.get<AgentTask>("owner", "tasks", "ready"))?.status, "succeeded");
    assert.equal((await db.get<AgentTask>("owner", "tasks", "long"))?.status, "running");
  } finally {
    finish();
    await first;
    await db.close();
  }
});
test("run history keeps the time the run started", async () => {
  const db = await createStore();
  try {
    await db.put("owner", "tasks", task());
    let clock = Date.parse("2026-01-01T00:00:00.000Z");
    await new TaskWorker(
      db,
      async () => {
        clock += 60000;
        return { status: "succeeded" };
      },
      { now: () => clock },
    ).tick();
    const [run] = (await db.scan<{ startedAt: string; finishedAt: string }>("runs")).map(
      ({ value }) => value,
    );
    assert.equal(run?.startedAt, "2026-01-01T00:00:00.000Z");
    assert.equal(run?.finishedAt, "2026-01-01T00:01:00.000Z");
  } finally {
    await db.close();
  }
});
test("a failed run record does not leave the task stuck in the worker", async () => {
  const db = await createStore();
  try {
    await db.put("owner", "tasks", task());
    const flaky = Object.create(db) as typeof db;
    flaky.put = (async (owner: string, kind: string, value: { id: string }) => {
      if (kind === "runs") throw new Error("database unavailable");
      return db.put(owner, kind, value);
    }) as typeof db.put;
    const worker = new TaskWorker(flaky, async () => ({ status: "succeeded" }));
    await worker.tick().catch(() => {});
    const stopped = await Promise.race([
      worker.stop().then(() => true),
      new Promise((r) => setTimeout(() => r(false), 500)),
    ]);
    assert.equal(stopped, true);
    assert.equal((await db.get<AgentTask>("owner", "tasks", "task1"))?.status, "failed");
  } finally {
    await db.close();
  }
});

test("idle worker backs off exponentially, keeps backoff on poke, and wakes immediately for queued work", async () => {
  const db = await createStore();
  let calls = 0;
  const worker = new TaskWorker(
    db,
    async () => {
      calls++;
      return { status: "succeeded" };
    },
    { pollMs: 500, idlePollMs: 2_000 },
  );
  try {
    worker.start();
    const waitUntil = async (fn: () => boolean, timeoutMs = 1_500) => {
      const start = Date.now();
      while (!fn()) {
        if (Date.now() - start > timeoutMs) throw new Error("Timed out waiting for worker state");
        await new Promise((r) => setTimeout(r, 15));
      }
    };
    await waitUntil(() => worker.currentDelayMs === 500);
    await worker.tick();
    assert.equal(worker.currentDelayMs, 1_000);
    await worker.tick();
    assert.equal(worker.currentDelayMs, 2_000);

    // Maintenance poke checks once without resetting idle backoff.
    worker.wake({ resetBackoff: false });
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(worker.currentDelayMs, 2_000);

    // Newly queued work wakes immediately and resets delay back to pollMs after the follow-up tick.
    await db.put("owner", "tasks", task("wake-task"));
    worker.wake();
    await waitUntil(() => calls === 1 && worker.currentDelayMs === 500);
    assert.equal(worker.currentDelayMs, 500);
  } finally {
    await worker.stop();
    await db.close();
  }
});

test("idle worker sleeps until the next scheduled task instead of polling every second", async () => {
  const db = await createStore();
  const baseNow = Date.parse("2026-12-25T08:00:00.000Z");
  const worker = new TaskWorker(db, async () => ({ status: "succeeded" }), {
    now: () => baseNow,
    pollMs: 1_000,
    idlePollMs: 1_800_000,
  });
  try {
    await db.put("owner", "tasks", {
      ...task("future"),
      status: "scheduled",
      nextRunAt: new Date(baseNow + 12_000).toISOString(),
    });
    worker.start();
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(worker.currentDelayMs, 12_000);
  } finally {
    await worker.stop();
    await db.close();
  }
});

test("claim counters separate normal resumes and schedules from retries and lease recovery", async () => {
  const dir = await mkdtemp(join(tmpdir(), "openfuse-claim-counters-"));
  const db = await createStore();
  const server = await createApp(db, {
    mode: "sample",
    port: 8787,
    host: "127.0.0.1",
    publicUrl: "http://localhost:8787",
    dataDir: dir,
    agentBackend: "sample",
    googleRedirectUri: "http://localhost:8787/api/google/callback",
    allowedOrigins: [],
  });
  try {
    let clock = Date.parse("2026-12-26T00:00:00.000Z");
    const observedStates: Record<string, unknown>[] = [];
    let step = 0;
    const worker = new TaskWorker(
      db,
      async (_owner, current) => {
        observedStates.push({ ...current.state });
        step++;
        if (step === 1) return { status: "waiting_input", question: "Need detail" };
        if (step === 2) return { status: "paused" };
        if (step === 3) return { status: "paused" };
        if (step === 4) {
          await db.put("local-user", "actions", { id: "act-ok", status: "awaiting_review" });
          return { status: "waiting_approval", actionId: "act-ok" };
        }
        if (step === 5) {
          return {
            status: "scheduled",
            actionId: null,
            nextRunAt: new Date(clock + 60_000).toISOString(),
          };
        }
        if (step === 6) throw new Error("boom");
        if (step === 7) throw new LostLeaseError();
        return { status: "succeeded", result: "All done" };
      },
      { now: () => clock },
    );

    const created = await server.agent.createTask("local-user", {
      title: "Lifecycle counter check",
      prompt: "Run multi-step task",
    });
    assert.equal(created.attempts, 0);
    assert.equal(created.runCount, 0);
    assert.equal(created.resumeCount, 0);
    assert.equal(created.retryCount, 0);

    // 1. Initial claim -> waiting_input
    await worker.tick();
    let saved = await server.agent.getTask("local-user", created.id);
    assert.equal(saved.status, "waiting_input");
    assert.equal(saved.attempts, 1);
    assert.equal(saved.runCount, 1);
    assert.equal(saved.resumeCount, 0);
    assert.equal(saved.retryCount, 0);

    // 2. answer() -> resume (must NOT increment retryCount)
    await server.agent.answer("local-user", created.id, "Here is the detail");
    clock += 1_000;
    await worker.tick();
    saved = await server.agent.getTask("local-user", created.id);
    assert.equal(saved.status, "paused");
    assert.equal(saved.attempts, 2);
    assert.equal(saved.runCount, 2);
    assert.equal(saved.resumeCount, 1);
    assert.equal(saved.retryCount, 0);

    // 3. control("resume") -> resume
    await server.agent.control("local-user", created.id, "resume");
    clock += 1_000;
    await worker.tick();
    saved = await server.agent.getTask("local-user", created.id);
    assert.equal(saved.status, "paused");
    assert.equal(saved.attempts, 3);
    assert.equal(saved.runCount, 3);
    assert.equal(saved.resumeCount, 2);
    assert.equal(saved.retryCount, 0);

    // 4. steerTask() on paused -> resume -> waiting_approval
    await server.agent.steerTask("local-user", created.id, "Proceed with plan B");
    clock += 1_000;
    await worker.tick();
    saved = await server.agent.getTask("local-user", created.id);
    assert.equal(saved.status, "waiting_approval");
    assert.equal(saved.attempts, 4);
    assert.equal(saved.runCount, 4);
    assert.equal(saved.resumeCount, 3);
    assert.equal(saved.retryCount, 0);

    // 5. Approval completes -> resume -> scheduled
    await db.put("local-user", "actions", { id: "act-ok", status: "succeeded" });
    clock += 1_000;
    await worker.tick();
    saved = await server.agent.getTask("local-user", created.id);
    assert.equal(saved.status, "scheduled");
    assert.equal(saved.attempts, 5);
    assert.equal(saved.runCount, 5);
    assert.equal(saved.resumeCount, 4);
    assert.equal(saved.retryCount, 0);

    // 6. Scheduled continuation -> schedule -> throws -> failed
    clock += 61_000;
    await worker.tick();
    saved = await server.agent.getTask("local-user", created.id);
    assert.equal(saved.status, "failed");
    assert.equal(saved.attempts, 6);
    assert.equal(saved.runCount, 6);
    assert.equal(saved.resumeCount, 5);
    assert.equal(saved.retryCount, 0);

    // 7. control("retry") -> retry -> throws LostLeaseError -> requeued with lease_recovery
    await server.agent.control("local-user", created.id, "retry");
    clock += 1_000;
    await worker.tick();
    saved = await server.agent.getTask("local-user", created.id);
    assert.equal(saved.status, "queued");
    assert.equal(saved.attempts, 7);
    assert.equal(saved.runCount, 7);
    assert.equal(saved.resumeCount, 5);
    assert.equal(saved.retryCount, 1);

    // 8. Next tick claims the LostLeaseError requeue as lease_recovery -> succeeds
    clock += 1_000;
    await worker.tick();
    saved = await server.agent.getTask("local-user", created.id);
    assert.equal(saved.status, "succeeded");
    assert.equal(saved.attempts, 8);
    assert.equal(saved.runCount, 8);
    assert.equal(saved.resumeCount, 5);
    assert.equal(saved.retryCount, 2);
    assert.equal("pendingClaimKind" in saved.state, false);

    // `pendingClaimKind` must never leak into any worker execution state.
    for (const st of observedStates) {
      assert.equal("pendingClaimKind" in st, false);
    }

    // Verify runs history records accurate claimKind for every run.
    const runs = (
      await db.scan<{ taskId: string; startedAt: string; claimKind?: TaskClaimKind }>("runs")
    )
      .map((r) => r.value)
      .filter((r) => r.taskId === created.id)
      .sort((a, b) => a.startedAt.localeCompare(b.startedAt));
    assert.deepEqual(
      runs.map((r) => r.claimKind),
      ["initial", "resume", "resume", "resume", "resume", "schedule", "retry", "lease_recovery"],
    );

    // Dedupe key stays bound to monotonic `attempts`.
    const card = formatHandoffCard(saved);
    assert.equal(card?.dedupeKey, `handoff:${created.id}:succeeded:8`);
  } finally {
    await server.agent.stop();
    await db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("expired lease takeover and legacy tasks without new counters remain backward compatible", async () => {
  const db = await createStore();
  try {
    let clock = Date.parse("2026-12-26T01:00:00.000Z");
    const worker = new TaskWorker(db, async () => ({ status: "succeeded", result: "ok" }), {
      now: () => clock,
    });

    // Legacy running task (no runCount/resumeCount/retryCount fields) with expired lease.
    await db.put("owner", "tasks", {
      ...task("legacy-expired"),
      status: "running",
      attempts: 3,
      leaseId: "dead-lease",
      leaseUntil: "2026-01-01T00:00:00.000Z",
    });

    // Legacy scheduled task (no new counter fields) due for continuation.
    await db.put("owner", "tasks", {
      ...task("legacy-scheduled"),
      status: "scheduled",
      attempts: 2,
      nextRunAt: "2026-12-26T00:30:00.000Z",
    });

    clock += 1_000;
    await worker.tick();

    const expired = await db.get<AgentTask>("owner", "tasks", "legacy-expired");
    assert.equal(expired?.status, "succeeded");
    assert.equal(expired?.attempts, 4);
    assert.equal(expired?.runCount, 4);
    assert.equal(expired?.resumeCount, 0);
    assert.equal(expired?.retryCount, 1);

    const scheduled = await db.get<AgentTask>("owner", "tasks", "legacy-scheduled");
    assert.equal(scheduled?.status, "succeeded");
    assert.equal(scheduled?.attempts, 3);
    assert.equal(scheduled?.runCount, 3);
    assert.equal(scheduled?.resumeCount, 1);
    assert.equal(scheduled?.retryCount, 0);

    const runs = (await db.scan<{ taskId: string; claimKind?: TaskClaimKind }>("runs")).map(
      (r) => r.value,
    );
    assert.equal(runs.find((r) => r.taskId === "legacy-expired")?.claimKind, "lease_recovery");
    assert.equal(runs.find((r) => r.taskId === "legacy-scheduled")?.claimKind, "schedule");
  } finally {
    await db.close();
  }
});
