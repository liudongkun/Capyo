import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, test } from "node:test";
import { createApp } from "../apps/server/src/app.ts";
import { type Config, readConfig } from "../apps/server/src/config.ts";
import { createStore } from "../apps/server/src/db.ts";
import {
  applySchemaMigrations,
  M2_CONTINUITY_TABLES,
  SCHEMA_MIGRATIONS,
} from "../apps/server/src/db-schema.ts";
import {
  buildFinalDeliveryKey,
  routeAttention,
} from "../apps/server/src/engine/continuity/inbox.ts";
import { artifactRef, runRef, taskRef } from "../apps/server/src/engine/continuity/transcript.ts";
import type { AgentTask } from "../packages/domain/src/agent.ts";
import { modelFixture } from "./helpers/model.ts";

function makeConfig(dataDir: string, overrides: Partial<Config> = {}): Config {
  return {
    mode: "sample",
    port: 8787,
    host: "127.0.0.1",
    publicUrl: "http://localhost:8787",
    dataDir,
    agentBackend: "sample",
    googleRedirectUri: "http://localhost:8787/api/google/callback",
    allowedOrigins: ["http://localhost:8081"],
    webSearchEnabled: false,
    continuityMode: "smart",
    inboxActiveChatWindowMs: 60_000,
    ...overrides,
  };
}

describe("M2 Step 2A: Durable Inbox, Attention Router, Dual-Channel & Isolated Run Transcripts", () => {
  test("Migration v2 is idempotent, enforces UNIQUE(owner, dedupe_key) under concurrency, and validates config", async (t) => {
    const db = await createStore();
    t.after(async () => {
      await db.close();
    });

    // Migration v2 was applied by createStore(); re-running and forcing must be 100% idempotent.
    const latestVersion = SCHEMA_MIGRATIONS.at(-1)?.version ?? 2;
    assert.ok(latestVersion >= 2);
    const second = await applySchemaMigrations({
      query: (sql, params) => db.rawQuery(sql, params),
    });
    assert.deepEqual(second.applied, []);
    assert.equal(second.currentVersion, latestVersion);

    const forced = await applySchemaMigrations(
      { query: (sql, params) => db.rawQuery(sql, params) },
      { force: true },
    );
    assert.deepEqual(forced.applied, []);
    assert.equal(forced.currentVersion, latestVersion);

    const tablesRes = await db.rawQuery<{ tablename: string }>(
      "SELECT tablename FROM pg_tables WHERE schemaname = 'public'",
    );
    const tableSet = new Set(tablesRes.rows.map((r) => r.tablename));
    for (const name of M2_CONTINUITY_TABLES) {
      assert.ok(tableSet.has(name), `Expected table ${name} to exist`);
    }

    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-inbox-dedupe-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const server = await createApp(db, makeConfig(dir));

    // Concurrent & repeated enqueue with identical (owner, dedupe_key) inserts strictly once.
    const dedupeKey = buildFinalDeliveryKey("owner-a", "root-42", 1);
    assert.equal(dedupeKey, "final:owner-a:root-42:v1");
    const attempts = await Promise.all(
      Array.from({ length: 6 }, (_, idx) =>
        server.agent.inbox.enqueue({
          owner: "owner-a",
          rootTaskId: "root-42",
          specRevision: 1,
          source: "task",
          dedupeKey,
          summary: `Attempt ${idx}`,
          refs: [taskRef("task-1")],
          urgency: "normal",
        }),
      ),
    );
    assert.equal(attempts.filter((a) => a.inserted).length, 1);
    assert.equal(new Set(attempts.map((a) => a.event.id)).size, 1);

    // Different owner with the same dedupe_key is strictly tenant-isolated.
    const otherOwner = await server.agent.inbox.enqueue({
      owner: "owner-b",
      rootTaskId: "root-42",
      specRevision: 1,
      source: "task",
      dedupeKey,
      summary: "Owner B event",
      urgency: "normal",
    });
    assert.equal(otherOwner.inserted, true);
    assert.equal(await server.agent.inbox.get("owner-b", attempts[0].event.id), null);

    // Spec revision staleness marks older pending rows stale without touching newer revisions.
    await server.agent.inbox.enqueue({
      owner: "owner-a",
      rootTaskId: "root-42",
      specRevision: 2,
      source: "task",
      dedupeKey: buildFinalDeliveryKey("owner-a", "root-42", 2),
      summary: "v2 result",
      urgency: "normal",
    });
    const markedStale = await server.agent.inbox.markStaleBySpecRevision("owner-a", "root-42", 2);
    assert.equal(markedStale, 1);
    const v1Row = await server.agent.inbox.getByDedupeKey("owner-a", dedupeKey);
    const v2Row = await server.agent.inbox.getByDedupeKey(
      "owner-a",
      buildFinalDeliveryKey("owner-a", "root-42", 2),
    );
    assert.equal(v1Row?.status, "stale");
    assert.equal(v2Row?.status, "pending");

    // Config parsing for CONTINUITY_MODE & INBOX_ACTIVE_CHAT_WINDOW_MS.
    const prev = { ...process.env };
    t.after(() => {
      process.env = prev;
    });
    process.env.WORKSPACE_MODE = "sample";
    process.env.AGENT_BACKEND = "sample";
    process.env.HOST = "127.0.0.1";
    delete process.env.CONTINUITY_MODE;
    delete process.env.INBOX_ACTIVE_CHAT_WINDOW_MS;
    const defaults = readConfig();
    assert.equal(defaults.continuityMode, "smart");
    assert.equal(defaults.inboxActiveChatWindowMs, 60_000);

    process.env.CONTINUITY_MODE = "legacy";
    process.env.INBOX_ACTIVE_CHAT_WINDOW_MS = "15000";
    const custom = readConfig();
    assert.equal(custom.continuityMode, "legacy");
    assert.equal(custom.inboxActiveChatWindowMs, 15_000);

    process.env.CONTINUITY_MODE = "invalid";
    assert.throws(() => readConfig(), /CONTINUITY_MODE/);
  });

  test("Parallel subtasks: A settles quietly into Inbox + process channel (0 main-chat spam), B completes consolidated final delivery once", async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-parallel-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(db, makeConfig(dir));
    const owner = "local-user";

    // Create a coordinator parent + 2 parallel leaf subtasks A & B.
    const parent = await server.agent.createTask(owner, {
      title: "Compare hotels and flights",
      prompt: "Split into two leaf subtasks",
      input: { profile: "coordinator" },
    });
    const subA = await server.agent.createTask(owner, {
      title: "Check flights",
      prompt: "Find best flights",
      input: {
        profile: "researcher",
        parentTaskId: parent.id,
        rootTaskId: parent.id,
        parentSpecRevision: 1,
      },
    });
    const subB = await server.agent.createTask(owner, {
      title: "Check hotels",
      prompt: "Find best hotels",
      input: {
        profile: "researcher",
        parentTaskId: parent.id,
        rootTaskId: parent.id,
        parentSpecRevision: 1,
      },
    });

    // Subtask A finishes while B is still running.
    const subADone: AgentTask = {
      ...subA,
      status: "succeeded",
      result: "Flight CA123 costs 1800 CNY.",
      attempts: 1,
    };
    const subBRunning: AgentTask = {
      ...subB,
      status: "running",
      attempts: 1,
    };
    await db.put(owner, "tasks", subADone);
    await db.put(owner, "tasks", subBRunning);

    await server.agent.publishOutcome(owner, subADone);

    // Process channel (notifications) received A's update, Inbox holds A as pending, main chat has 0 spam!
    const snapshotAfterA = await server.agent.snapshot(owner);
    assert.ok(
      snapshotAfterA.notifications.some((n) => n.taskId === subA.id),
      "Process channel notification should record subtask A completion",
    );
    const pendingAfterA = await server.agent.inbox.listPending(owner, { rootTaskId: parent.id });
    assert.equal(pendingAfterA.length, 1);
    assert.equal(pendingAfterA[0].status, "pending");
    assert.ok(pendingAfterA[0].refs.includes(taskRef(subA.id)));

    const main = await server.threads.ensureMainThread(owner);
    let thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(
      thread.messages.filter((m) => m.role === "assistant" && m.name === "handoff").length,
      0,
      "Intermediate sibling completion must NOT spam main chat",
    );

    // Subtask B finishes -> all siblings settled -> single consolidated final delivery in main chat!
    const subBDone: AgentTask = {
      ...subBRunning,
      status: "succeeded",
      result: "Hotel Grand costs 900 CNY/night.",
    };
    await db.put(owner, "tasks", subBDone);
    await server.agent.publishOutcome(owner, subBDone);

    const expectedFinalKey = buildFinalDeliveryKey(owner, parent.id, 1);
    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    const handoffMsgs = thread.messages.filter(
      (m) => m.role === "assistant" && m.name === "handoff",
    );
    assert.equal(
      handoffMsgs.length,
      1,
      "All-settled sibling group must post exactly 1 final reply",
    );
    assert.equal(handoffMsgs[0].id, expectedFinalKey);
    assert.match(String(handoffMsgs[0].content), /进度 2\/2（全部已齐，可汇总）/);

    // Earlier pending sibling event A is now merged; final delivery event is delivered; 0 pending left!
    const pendingAfterB = await server.agent.inbox.listPending(owner, { rootTaskId: parent.id });
    assert.equal(pendingAfterB.length, 0);
    const finalEvent = await server.agent.inbox.getByDedupeKey(owner, expectedFinalKey);
    assert.equal(finalEvent?.status, "delivered");
    assert.ok(finalEvent?.refs.includes(taskRef(subA.id)));
    assert.ok(finalEvent?.refs.includes(taskRef(subB.id)));

    // Replaying publishOutcome on A and B (including concurrently) produces strictly 0 duplicates.
    await Promise.all([
      server.agent.publishOutcome(owner, subADone),
      server.agent.publishOutcome(owner, subBDone),
      server.agent.publishOutcome(owner, subBDone),
    ]);
    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(
      thread.messages.filter((m) => m.role === "assistant" && m.name === "handoff").length,
      1,
      "Replaying publishOutcome must never duplicate final main-chat delivery",
    );
  });

  test("Attention Router: active user chat suppresses low/normal schedule & proactive events while high/decision interrupts", async (t) => {
    // Pure Attention Router unit checks.
    assert.equal(
      routeAttention(
        { source: "schedule", urgency: "low", needsDecision: false },
        { isUserActiveInChat: true, isFinalOrStandalone: true },
      ),
      "merge_next_turn",
    );
    assert.equal(
      routeAttention(
        { source: "proactive", urgency: "low", needsDecision: false },
        { isUserActiveInChat: false, isRoutineDigest: true },
      ),
      "fold_digest",
    );
    assert.equal(
      routeAttention(
        { source: "task", urgency: "normal", needsDecision: true },
        { isUserActiveInChat: true, hasPendingSiblings: true },
      ),
      "interrupt",
    );
    assert.equal(
      routeAttention(
        { source: "proactive", urgency: "high", needsDecision: false },
        { isUserActiveInChat: true },
      ),
      "interrupt",
    );

    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-active-chat-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(db, makeConfig(dir, { inboxActiveChatWindowMs: 60_000 }));
    const owner = "local-user";
    const now = Date.now();

    // User just sent a message in main chat 5 seconds ago -> inside active 60s window!
    const main = await server.threads.ensureMainThread(owner);
    await server.threads.saveMessages(owner, main.threadId, [
      {
        id: "u-active-1",
        role: "user",
        content: "正在写方案，先别打断我",
        createdAt: new Date(now - 5_000).toISOString(),
      },
    ]);
    assert.equal(
      await server.agent.inbox.isUserActiveInChat(owner, server.threads, 60_000, now),
      true,
    );

    // 1) Low-urgency scheduled reminder collides with active chat -> merge_next_turn (0 interruption).
    const reminder = await server.agent.createSchedule(owner, {
      title: "喝水提醒",
      prompt: "起来喝杯水",
      delayMinutes: 1,
      autoDeleteOnComplete: true,
      runWithModel: false,
    });
    await db.compareAndSwap(
      owner,
      "tasks",
      reminder.id,
      { status: "scheduled" },
      { nextRunAt: new Date(now - 1_000).toISOString() },
    );
    await server.agent.worker.tick();

    let thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(
      thread.messages.length,
      1,
      "Scheduled pure reminder must NOT barge into active user chat",
    );
    const pendingSched = await server.agent.inbox.listPending(owner);
    assert.ok(pendingSched.some((e) => e.source === "schedule" && e.summary.includes("喝杯水")));

    // 2) Proactive digest item -> folded (0 interruption).
    await server.agent.proactive.pushEvents(
      owner,
      [
        {
          source: "mail",
          type: "mail.received",
          title: "园区物业停水通知",
          summary: "周日凌晨例行检修",
          fingerprint: "fp-m2-digest-1",
          payload: {},
        },
      ],
      now,
    );
    const foldedDigest = await server.agent.inbox.getByDedupeKey(
      owner,
      "proactive:digest:fp-m2-digest-1",
    );
    assert.equal(foldedDigest?.status, "folded");

    // 3) Proactive normal notify during active chat -> merge_next_turn (stays pending, 0 interruption).
    await server.agent.proactive.pushEvents(
      owner,
      [
        {
          source: "mail",
          type: "mail.interview_change",
          title: "星河科技面试提醒",
          summary: "请提前测试麦克风",
          fingerprint: "fp-m2-notify-active-1",
          payload: { action: "update", company: "星河科技" },
        },
      ],
      now,
    );
    const pendingNotify = await server.agent.inbox.getByDedupeKey(
      owner,
      "proactive:notify:fp-m2-notify-active-1",
    );
    assert.equal(pendingNotify?.status, "pending");
    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(
      thread.messages.length,
      1,
      "Non-urgent proactive notify must NOT interrupt active user chat",
    );

    // 4) High-urgency approval proposal (needsDecision=true) -> interrupts immediately even in active chat!
    await server.agent.proactive.pushEvents(
      owner,
      [
        {
          source: "mail",
          type: "mail.interview_change",
          title: "星河科技一面紧急改期",
          summary: "改期至明天 14:00-15:00",
          fingerprint: "fp-m2-urgent-proposal-1",
          payload: {
            action: "reschedule",
            company: "星河科技",
            round: "一面",
            reference: "XH-M2-URG",
            start: "2026-11-26T14:00:00+08:00",
            end: "2026-11-26T15:00:00+08:00",
            timeZone: "Asia/Shanghai",
            location: "线上会议",
          },
        },
      ],
      now,
    );
    const proposalInbox = await server.agent.inbox.getByDedupeKey(
      owner,
      "proactive:proposal:fp-m2-urgent-proposal-1",
    );
    assert.equal(proposalInbox?.status, "delivered");
    assert.equal(proposalInbox?.needsDecision, true);
    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(thread.messages.length, 2, "Decision-needed proposal MUST interrupt active chat");
    assert.ok(String(thread.messages[1].content).includes("待确认操作"));

    // 5) Task waiting_input blocker during active chat -> interrupts immediately!
    const blockedTask = await server.agent.createTask(owner, {
      title: "Book venue",
      prompt: "Need confirmation",
      input: { profile: "general" },
    });
    const waitingTask: AgentTask = {
      ...blockedTask,
      status: "waiting_input",
      question: "预算上限是多少？",
      attempts: 1,
    };
    await db.put(owner, "tasks", waitingTask);
    await server.agent.publishOutcome(owner, waitingTask);
    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(thread.messages.length, 3, "waiting_input blocker MUST interrupt active chat");
    assert.ok(String(thread.messages[2].content).includes("预算上限是多少"));

    // 6) Once active window expires (now + 120s), normal proactive notify interrupts normally.
    const laterNow = now + 120_000;
    await server.agent.proactive.pushEvents(
      owner,
      [
        {
          source: "mail",
          type: "mail.interview_change",
          title: "星河科技面试空闲提醒",
          summary: "面试链接已更新",
          fingerprint: "fp-m2-notify-idle-1",
          payload: { action: "update", company: "星河科技" },
        },
      ],
      laterNow,
    );
    const idleNotify = await server.agent.inbox.getByDedupeKey(
      owner,
      "proactive:notify:fp-m2-notify-idle-1",
    );
    assert.equal(idleNotify?.status, "delivered");
    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(thread.messages.length, 4);
  });

  test("Crash recovery: maintain() compensates overdue pending high-urgency/decision items once and marks stale revisions stale", async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-recover-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(db, makeConfig(dir));
    const owner = "local-user";
    const oldCreatedAt = new Date(Date.now() - 120_000).toISOString();

    // Simulate process crash after writing overdue high-urgency final delivery & decision blocker.
    const finalKey = buildFinalDeliveryKey(owner, "root-crash-1", 1);
    const { event: crashFinal } = await server.agent.inbox.enqueue({
      owner,
      rootTaskId: "root-crash-1",
      specRevision: 1,
      source: "task",
      dedupeKey: finalKey,
      summary: "崩溃恢复后的唯一终结汇总",
      refs: [taskRef("task-crash-a"), taskRef("task-crash-b")],
      needsDecision: false,
      urgency: "high",
      createdAt: oldCreatedAt,
      payload: {
        finalDeliveryKey: finalKey,
        renderedContent: "[已完成] 崩溃恢复终结汇总：A 与 B 均已完成。",
      },
    });
    const { event: crashDecision } = await server.agent.inbox.enqueue({
      owner,
      source: "proactive",
      dedupeKey: "proactive:crash-decision-1",
      summary: "高优审批等待确认",
      needsDecision: true,
      urgency: "high",
      createdAt: oldCreatedAt,
      payload: {
        renderedContent: "待确认：请核对改期日程。",
      },
    });

    // Also enqueue a stale task event whose task moved to specRevision v2 -> must be marked stale, NOT delivered.
    const revisedTask = await server.agent.createTask(owner, {
      title: "Revised task",
      prompt: "Original v1 prompt",
      input: { profile: "general" },
    });
    await db.put(owner, "tasks", { ...revisedTask, specRevision: 2 });
    const { event: staleEvent } = await server.agent.inbox.enqueue({
      owner,
      rootTaskId: revisedTask.id,
      specRevision: 1,
      source: "task",
      dedupeKey: `task:${revisedTask.id}:failed:1:v1`,
      summary: "旧版本 v1 告警",
      needsDecision: true,
      urgency: "high",
      createdAt: oldCreatedAt,
      payload: {
        taskId: revisedTask.id,
        renderedContent: "旧版本 v1 不应投递",
      },
    });

    // Trigger maintain() (simulating restart recovery).
    await (server.agent as unknown as { maintain: () => Promise<void> }).maintain();

    const main = await server.threads.ensureMainThread(owner);
    let thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(thread.messages.length, 2, "Only the 2 valid overdue high-urgency items deliver");
    assert.ok(thread.messages.some((m) => m.id === finalKey));
    assert.ok(thread.messages.some((m) => String(m.content).includes("请核对改期日程")));
    assert.equal(
      thread.messages.some((m) => String(m.content).includes("旧版本 v1 不应投递")),
      false,
      "Stale specRevision inbox item must not be delivered",
    );

    assert.equal((await server.agent.inbox.get(owner, crashFinal.id))?.status, "delivered");
    assert.equal((await server.agent.inbox.get(owner, crashDecision.id))?.status, "delivered");
    assert.equal((await server.agent.inbox.get(owner, staleEvent.id))?.status, "stale");

    // Second maintain() run must be a complete no-op (strictly 0 duplicates).
    await (server.agent as unknown as { maintain: () => Promise<void> }).maintain();
    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(thread.messages.length, 2);
  });

  test("Isolated per-run transcripts: sibling A/B isolation, zero raw tool noise in main chat, secret redaction, and ref:// reads with owner isolation", async (t) => {
    const secret = "sk-transcript-secret-must-redact-999";
    let callStep = 0;
    const scripts = [
      // Sibling A: calls set_plan with unique marker A + secret, then finishes
      {
        name: "set_plan",
        arguments: { steps: ["STEP_ALPHA_ONLY_MARKER", `Bearer ${secret}`] },
      },
      {
        name: "finish_task",
        arguments: {
          summary: "Alpha summary concise.",
          evidence: ["https://alpha.example.com/report"],
        },
      },
      // Sibling B: calls set_plan with unique marker B, then finishes
      {
        name: "set_plan",
        arguments: { steps: ["STEP_BETA_ONLY_MARKER"] },
      },
      {
        name: "finish_task",
        arguments: {
          summary: "Beta summary concise.",
          evidence: ["https://beta.example.com/report"],
        },
      },
      // Final consolidated reviewHandoff call (returns clean text without raw tool steps)
      undefined,
    ];
    await modelFixture(t, () => scripts[callStep++]);
    process.env.OPENAI_API_KEY = secret;

    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-transcripts-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(
      db,
      makeConfig(dir, {
        agentBackend: "model",
        model: "openai/fixture-model",
      }),
    );
    const owner = "local-user";

    const parent = await server.agent.createTask(owner, {
      title: "Root research",
      prompt: "Coordinate A and B",
      input: { profile: "coordinator" },
    });
    // Mark parent succeeded so worker only claims sibling A and B.
    await db.put(owner, "tasks", { ...parent, status: "succeeded", result: "Dispatched A and B" });

    const taskA = await server.agent.createTask(owner, {
      title: "Subtask Alpha",
      prompt: "Investigate Alpha",
      input: {
        profile: "researcher",
        parentTaskId: parent.id,
        rootTaskId: parent.id,
        parentSpecRevision: 1,
      },
    });
    const taskB = await server.agent.createTask(owner, {
      title: "Subtask Beta",
      prompt: "Investigate Beta",
      input: {
        profile: "researcher",
        parentTaskId: parent.id,
        rootTaskId: parent.id,
        parentSpecRevision: 1,
      },
    });

    // Execute A and B cleanly one at a time via worker.tick() so script ordering is deterministic.
    await db.compareAndSwap(owner, "tasks", taskB.id, { status: "queued" }, { status: "paused" });
    await server.agent.worker.tick();
    await db.compareAndSwap(owner, "tasks", taskB.id, { status: "paused" }, { status: "queued" });
    await server.agent.worker.tick();
    await server.agent.transcripts.flush();

    const settledA = await server.agent.getTask(owner, taskA.id);
    const settledB = await server.agent.getTask(owner, taskB.id);
    assert.equal(settledA.status, "succeeded");
    assert.equal(settledB.status, "succeeded");

    const transcriptsA = await server.agent.transcripts.listByTask(owner, taskA.id);
    const transcriptsB = await server.agent.transcripts.listByTask(owner, taskB.id);
    assert.equal(transcriptsA.length, 1);
    assert.equal(transcriptsB.length, 1);

    const runA = transcriptsA[0];
    const runB = transcriptsB[0];
    assert.notEqual(runA.id, runB.id);
    assert.equal(runA.taskId, taskA.id);
    assert.equal(runA.rootTaskId, parent.id);
    assert.equal(runA.specRevision, 1);
    assert.equal(runA.roleLabel, "researcher");
    assert.equal(runA.stopReason, "completed");

    // Sibling isolation: A's transcript has Alpha tool steps only; B's has Beta only; secrets redacted.
    const rawA = JSON.stringify(runA);
    const rawB = JSON.stringify(runB);
    assert.ok(rawA.includes("STEP_ALPHA_ONLY_MARKER"));
    assert.equal(rawA.includes("STEP_BETA_ONLY_MARKER"), false);
    assert.equal(rawA.includes(secret), false, "Transcript must never persist raw secrets");
    assert.ok(rawB.includes("STEP_BETA_ONLY_MARKER"));
    assert.equal(rawB.includes("STEP_ALPHA_ONLY_MARKER"), false);

    // Main chat contains NO raw tool noise from A or B!
    const main = await server.threads.ensureMainThread(owner);
    const thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    const chatSerialized = JSON.stringify(thread.messages);
    assert.equal(chatSerialized.includes("STEP_ALPHA_ONLY_MARKER"), false);
    assert.equal(chatSerialized.includes("STEP_BETA_ONLY_MARKER"), false);

    // readByRef supports ref://run/, ref://task/, ref://artifact/ with untrustedData: true + truncation.
    const readRun = await server.agent.transcripts.readByRef(owner, runRef(runA.id));
    assert.ok(readRun);
    assert.equal(readRun.kind, "run");
    assert.equal(readRun.untrustedData, true);
    assert.equal(readRun.truncated, false);
    assert.ok(readRun.content.includes("STEP_ALPHA_ONLY_MARKER"));
    assert.equal(readRun.content.includes(secret), false);

    const readRunTruncated = await server.agent.transcripts.readByRef(owner, runRef(runA.id), 80);
    assert.ok(readRunTruncated);
    assert.equal(readRunTruncated.truncated, true);
    assert.ok(readRunTruncated.content.length <= 80);

    const readTask = await server.agent.transcripts.readByRef(owner, taskRef(taskB.id));
    assert.ok(readTask);
    assert.equal(readTask.kind, "task");
    assert.equal(readTask.untrustedData, true);
    assert.ok(readTask.content.includes(runRef(runB.id)));
    assert.ok(readTask.content.includes("STEP_BETA_ONLY_MARKER"));

    assert.ok(settledA.artifactIds.length >= 1);
    const artId = settledA.artifactIds[0];
    const readArtifact = await server.agent.transcripts.readByRef(owner, artifactRef(artId));
    assert.ok(readArtifact);
    assert.equal(readArtifact.kind, "artifact");
    assert.equal(readArtifact.untrustedData, true);
    assert.ok(readArtifact.content.includes("Alpha summary concise."));

    // Cross-tenant isolation: another owner cannot read any ref://run, ref://task, or ref://artifact.
    assert.equal(await server.agent.transcripts.readByRef("other-owner", runRef(runA.id)), null);
    assert.equal(await server.agent.transcripts.readByRef("other-owner", taskRef(taskB.id)), null);
    assert.equal(await server.agent.transcripts.readByRef("other-owner", artifactRef(artId)), null);
  });
});
