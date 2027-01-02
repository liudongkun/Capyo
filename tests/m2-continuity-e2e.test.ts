import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, test } from "node:test";
import { lastValueFrom, toArray } from "rxjs";
import { createApp } from "../apps/server/src/app.ts";
import type { Config } from "../apps/server/src/config.ts";
import { createStore } from "../apps/server/src/db.ts";
import { buildFinalDeliveryKey } from "../apps/server/src/engine/continuity/inbox.ts";
import { artifactRef, runRef, taskRef } from "../apps/server/src/engine/continuity/transcript.ts";
import { ConversationAgent } from "../apps/server/src/engine/conversation.ts";
import { SUBAGENT_ROLES } from "../apps/server/src/engine/loop/subagents.ts";
import { assertToolPermission } from "../apps/server/src/governance/policy.ts";
import type { AgentTask } from "../packages/domain/src/agent.ts";
import { EventType, type Message } from "../packages/domain/src/chat.ts";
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

describe("M2 Step 2B: Continuity E2E (All 10 Acceptance Scenarios)", () => {
  test("Scenario 1 & 5 & 7: parallel subtasks silent intermediate + single final delivery + duplicate handoff 0 repeats + process steps never spam chat", async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-e2e-s157-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(db, makeConfig(dir));
    const owner = "local-user";
    const main = await server.threads.ensureMainThread(owner);

    // Verify coordinator prompt softened without changing SUBAGENT_ROLES keys or tool allowlist.
    assert.deepEqual(Object.keys(SUBAGENT_ROLES).sort(), [
      "browser",
      "coordinator",
      "general",
      "proactive",
      "researcher",
      "schedule",
      "space_builder",
    ]);
    assert.match(SUBAGENT_ROLES.coordinator.prompt, /rootTaskId/);

    const parent = await server.agent.createTask(owner, {
      title: "Travel planning",
      prompt: "Split flight and hotel checks",
      input: { profile: "coordinator", threadId: main.threadId },
    });
    const subA = await server.agent.createTask(owner, {
      title: "Check flights",
      prompt: "Find flights",
      input: {
        profile: "researcher",
        parentTaskId: parent.id,
        rootTaskId: parent.id,
        parentSpecRevision: 1,
        threadId: main.threadId,
      },
    });
    const subB = await server.agent.createTask(owner, {
      title: "Check hotels",
      prompt: "Find hotels",
      input: {
        profile: "researcher",
        parentTaskId: parent.id,
        rootTaskId: parent.id,
        parentSpecRevision: 1,
        threadId: main.threadId,
      },
    });

    // Scenario 7: emit step/observation progress events -> process channel only, 0 main chat spam.
    await db.put(owner, "run-events", {
      id: "ev-step-a-1",
      taskId: subA.id,
      date: new Date().toISOString(),
      kind: "step",
      title: "Searching flights",
      detail: "RAW_STEP_NOISE_FLIGHT",
    });
    await db.put(owner, "run-events", {
      id: "ev-obs-b-1",
      taskId: subB.id,
      date: new Date().toISOString(),
      kind: "observation",
      title: "Checking hotel rates",
      detail: "RAW_OBS_NOISE_HOTEL",
    });
    let thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(thread.messages.length, 0, "Process events must never spam main chat");

    // Scenario 1: A finishes while B is still running -> quiet Inbox + Ledger done[], 0 main chat spam.
    const subADone: AgentTask = {
      ...subA,
      status: "succeeded",
      result: "CA123 direct 1800 CNY",
      attempts: 1,
    };
    const subBRunning: AgentTask = { ...subB, status: "running", attempts: 1 };
    await db.put(owner, "tasks", subADone);
    await db.put(owner, "tasks", subBRunning);
    await server.agent.publishOutcome(owner, subADone);

    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(thread.messages.length, 0, "Subtask A alone must not spam main chat");
    const ledgerAfterA = await server.agent.ledger.get(owner, parent.id);
    assert.ok(ledgerAfterA);
    assert.equal(ledgerAfterA.status, "active");
    assert.equal(ledgerAfterA.done.length, 1);
    assert.equal(ledgerAfterA.waiting.length, 1);

    // B finishes -> single consolidated final delivery in main chat!
    const subBDone: AgentTask = {
      ...subBRunning,
      status: "succeeded",
      result: "Grand Hotel 900 CNY",
    };
    await db.put(owner, "tasks", subBDone);
    await server.agent.publishOutcome(owner, subBDone);

    const finalKey = buildFinalDeliveryKey(owner, parent.id, 1);
    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(thread.messages.length, 1);
    assert.equal(thread.messages[0].id, finalKey);
    assert.equal(JSON.stringify(thread.messages).includes("RAW_STEP_NOISE_FLIGHT"), false);
    assert.equal(JSON.stringify(thread.messages).includes("RAW_OBS_NOISE_HOTEL"), false);

    // Scenario 5: duplicate handoff replays (concurrent + sequential) produce 0 duplicate Inbox/chat rows.
    await Promise.all([
      server.agent.publishOutcome(owner, subADone),
      server.agent.publishOutcome(owner, subBDone),
      server.agent.publishOutcome(owner, subBDone),
    ]);
    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(thread.messages.length, 1);
    const inboxRows = await server.agent.inbox.listByRootTask(owner, parent.id);
    assert.equal(inboxRows.filter((r) => r.dedupeKey === finalKey).length, 1);
  });

  test("Scenario 2: reopen after closing app restores Ledger + Pending Inbox via Context Pack while preserving static KV-Cache prefix", async (t) => {
    const { requests } = await modelFixture(t, () => undefined);
    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-e2e-s2-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const owner = "local-user";
    // Session 1: populate durable Ledger & Pending Inbox, then discard the app instance completely.
    const app1 = await createApp(
      db,
      makeConfig(dir, { agentBackend: "model", model: "openai/fixture-model" }),
    );
    const main = await app1.threads.ensureMainThread(owner);
    await app1.agent.ledger.getOrCreateForTask(owner, {
      rootTaskId: "root-reopen-1",
      threadId: main.threadId,
      goal: "整理新加坡访学行程与机票比价",
      next: "等待酒店报价完成后汇总",
    });
    await app1.agent.ledger.recordChildSpawned(owner, {
      rootTaskId: "root-reopen-1",
      threadId: main.threadId,
      taskId: "task-hotel-2",
      title: "比价酒店",
      profile: "researcher",
      status: "running",
    });
    await app1.agent.ledger.syncChildOutcome(owner, {
      rootTaskId: "root-reopen-1",
      threadId: main.threadId,
      taskId: "task-flight-1",
      title: "比价机票",
      profile: "researcher",
      status: "succeeded",
      summary: "国航直飞往返 3200 元",
      refs: [taskRef("task-flight-1"), artifactRef("art-flight-1")],
    });
    await app1.agent.inbox.enqueue({
      owner,
      threadId: main.threadId,
      rootTaskId: "root-reopen-1",
      source: "schedule",
      dedupeKey: "sched:reopen-reminder-1",
      summary: "记得在周五前确认签证材料",
      refs: [taskRef("task-visa-rem")],
      urgency: "normal",
    });
    await app1.agent.stop();

    // Session 2: brand new app & ConversationAgent (zero frontend or in-memory state!).
    const app2 = await createApp(
      db,
      makeConfig(dir, { agentBackend: "model", model: "openai/fixture-model" }),
    );
    t.after(() => app2.agent.stop());

    // Read-only recovery projection works without invoking LLM or needing frontend state.
    const recovery = await app2.agent.getThreadContinuitySnapshot(owner, main.threadId);
    assert.equal(recovery.activeLedgers.length, 1);
    assert.equal(recovery.pendingInbox.length, 1);
    assert.ok(recovery.summaryText.includes("整理新加坡访学行程与机票比价"));
    assert.ok(recovery.summaryText.includes("记得在周五前确认签证材料"));

    // Next chat turn injects Ledger + Pending Inbox into trailing <turn_context> while keeping systemPrompt static.
    const chat = new ConversationAgent(app2.agent.config, app2.agent, owner);
    const turn1Msg: Message = {
      id: "u-reopen-1",
      role: "user",
      content: "刚才做到哪了？",
    };
    await lastValueFrom(
      chat
        .run({
          threadId: main.threadId,
          runId: "run-reopen-1",
          messages: [turn1Msg],
          state: {},
          tools: [],
          context: [],
          forwardedProps: {},
        })
        .pipe(toArray()),
    );

    assert.equal(requests.length, 1);
    const req1 = JSON.parse(requests[0].body) as { instructions?: string; input?: unknown[] };
    const serialized1 = JSON.stringify(req1.input);
    assert.ok(serialized1.includes("[Active Task Ledger]"));
    assert.ok(serialized1.includes("整理新加坡访学行程与机票比价"));
    assert.ok(serialized1.includes("ref://artifact/art-flight-1"));
    assert.ok(serialized1.includes("[Pending Inbox Events]"));
    assert.ok(serialized1.includes("记得在周五前确认签证材料"));
    // System prompt must NOT contain volatile ledger or inbox content (KV-Cache prefix stability!).
    assert.equal(req1.instructions?.includes("整理新加坡访学行程与机票比价"), false);
    assert.equal(req1.instructions?.includes("记得在周五前确认签证材料"), false);

    // Non-blocking pending inbox event was automatically marked `merged` upon turn completion!
    const consumed = await app2.agent.inbox.getByDedupeKey(owner, "sched:reopen-reminder-1");
    assert.equal(consumed?.status, "merged");

    // Turn 2: systemPrompt remains 100% byte-identical and merged reminder is NOT repeated!
    await lastValueFrom(
      chat
        .run({
          threadId: main.threadId,
          runId: "run-reopen-2",
          messages: [
            turn1Msg,
            { id: "a-reopen-1", role: "assistant", content: "机票已完成，正在等酒店报价。" },
            { id: "u-reopen-2", role: "user", content: "好的，继续盯着" },
          ],
          state: {},
          tools: [],
          context: [],
          forwardedProps: {},
        })
        .pipe(toArray()),
    );
    assert.equal(requests.length, 2);
    const req2 = JSON.parse(requests[1].body) as { instructions?: string; input?: unknown[] };
    assert.equal(req1.instructions, req2.instructions, "System prompt must stay byte-identical");
    const serialized2 = JSON.stringify(req2.input);
    assert.equal(
      serialized2.includes("记得在周五前确认签证材料"),
      false,
      "Merged inbox reminder must not repeat on subsequent turns",
    );
  });

  test("Scenario 3: mid-flight reviseTaskSpec increments specRevision, marks stale Inbox & Ledger items stale, and blocks stale delivery", async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-e2e-s3-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(db, makeConfig(dir));
    const owner = "local-user";
    const main = await server.threads.ensureMainThread(owner);

    const rootTask = await server.agent.createTask(owner, {
      title: "Compare flights (v1: economy)",
      prompt: "Find flights under 3000 CNY",
      reliabilityMode: "strict",
      input: { profile: "coordinator", threadId: main.threadId },
    });
    const childV1 = await server.agent.createTask(owner, {
      title: "Search economy fares",
      prompt: "Search economy fares",
      reliabilityMode: "strict",
      input: {
        profile: "researcher",
        parentTaskId: rootTask.id,
        rootTaskId: rootTask.id,
        parentSpecRevision: 1,
        threadId: main.threadId,
      },
    });

    // Seed a pending v1 inbox item & a v1 done ledger item.
    const v1Inbox = await server.agent.inbox.enqueue({
      owner,
      threadId: main.threadId,
      rootTaskId: rootTask.id,
      specRevision: 1,
      source: "task",
      dedupeKey: `task:${childV1.id}:v1-partial`,
      summary: "v1 economy draft",
      urgency: "normal",
    });
    assert.equal(v1Inbox.event.status, "pending");

    // User revises the spec mid-flight to v2!
    const revised = await server.agent.reviseTaskSpec(owner, rootTask.id, {
      expectedSpecRevision: 1,
      title: "Compare flights (v2: direct only)",
      prompt: "Only direct flights under 2500 CNY",
      reason: "只看直飞且预算降到 2500",
      removedChildTaskIds: [childV1.id],
    });
    assert.equal(revised.revision.revision, 2);

    // 1) Old v1 inbox row is marked `stale`.
    const v1InboxAfter = await server.agent.inbox.get(owner, v1Inbox.event.id);
    assert.equal(v1InboxAfter?.status, "stale");

    // 2) Ledger advanced to v2 and dropped cancelled child from waiting[].
    const ledgerV2 = await server.agent.ledger.get(owner, rootTask.id);
    assert.equal(ledgerV2?.specRevision, 2);
    assert.equal(
      ledgerV2?.waiting.some((w) => w.taskId === childV1.id),
      false,
    );

    // 3) Stale v1 snapshot attempting publishOutcome is blocked and NEVER reaches main chat!
    await server.agent.publishOutcome(owner, {
      ...childV1,
      status: "succeeded",
      result: "STALE_V1_ECONOMY_RESULT",
      specRevision: 1,
    });
    let thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(
      JSON.stringify(thread.messages).includes("STALE_V1_ECONOMY_RESULT"),
      false,
      "Stale v1 outcome must be blocked from main chat",
    );

    // 4) New v2 task delivers cleanly under v2 final key!
    const v2Done: AgentTask = {
      ...(await server.agent.getTask(owner, rootTask.id)),
      status: "succeeded",
      result: "Direct flight v2: 2200 CNY",
      specRevision: 2,
      attempts: 1,
    };
    await db.put(owner, "tasks", v2Done);
    await server.agent.publishOutcome(owner, v2Done);
    thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(thread.messages.length, 1);
    assert.equal(thread.messages[0].id, buildFinalDeliveryKey(owner, rootTask.id, 2));
    assert.ok(String(thread.messages[0].content).includes("Direct flight v2"));
  });

  test("Scenario 4: selective rework delegates B2 under shared rootTaskId while preserving valid sibling A refs without rerunning A", async (t) => {
    let chatActive = false;
    let chatCallStep = 0;
    let targetRootId = "";
    await modelFixture(t, () => {
      if (!chatActive) return undefined;
      const step = chatCallStep++;
      if (step === 0) {
        return {
          name: "delegate_task",
          arguments: {
            title: "补查酒店报价 B2",
            prompt: "补充三家酒店的官方链接与含税总价",
            input: { profile: "researcher", rootTaskId: targetRootId },
          },
        };
      }
      if (step === 1) {
        return {
          name: "update_task_ledger",
          arguments: {
            rootTaskId: targetRootId,
            next: "已保留机票 A 成果，等待酒店补缺任务 B2 完成",
          },
        };
      }
      return undefined;
    });

    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-e2e-s4-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(
      db,
      makeConfig(dir, { agentBackend: "model", model: "openai/fixture-model" }),
    );
    const owner = "local-user";
    const main = await server.threads.ensureMainThread(owner);

    // Seed sibling A (valid & done with artifact ref) and sibling B (failed / missing evidence).
    const root = await server.agent.createTask(owner, {
      title: "Trip comparison",
      prompt: "Compare flights and hotels",
      input: { profile: "coordinator", threadId: main.threadId },
    });
    targetRootId = root.id;
    const taskA = await server.agent.createTask(owner, {
      title: "Flight research A",
      prompt: "Check flights",
      input: {
        profile: "researcher",
        parentTaskId: root.id,
        rootTaskId: root.id,
        threadId: main.threadId,
      },
    });
    const artA = await server.agent.artifact(
      owner,
      taskA,
      "report",
      "Flight Report A",
      "Direct flight 1800 CNY",
      { price: 1800 },
      "final",
    );
    const taskADone: AgentTask = {
      ...taskA,
      status: "succeeded",
      result: "Direct flight 1800 CNY (verified)",
      artifactIds: [artA.id],
      attempts: 1,
      runCount: 1,
    };
    await db.put(owner, "tasks", taskADone);
    await server.agent.publishOutcome(owner, taskADone);

    const taskB = await server.agent.createTask(owner, {
      title: "Hotel research B",
      prompt: "Check hotels",
      input: {
        profile: "researcher",
        parentTaskId: root.id,
        rootTaskId: root.id,
        threadId: main.threadId,
      },
    });
    const taskBFailed: AgentTask = {
      ...taskB,
      status: "failed",
      error: "Missing official hotel pricing URL",
      attempts: 1,
    };
    await db.put(owner, "tasks", taskBFailed);
    await server.agent.publishOutcome(owner, taskBFailed);

    // Main chat runs selective rework: delegates ONLY B2 under shared rootTaskId & updates ledger!
    chatActive = true;
    const chat = new ConversationAgent(server.agent.config, server.agent, owner);
    await lastValueFrom(
      chat
        .run({
          threadId: main.threadId,
          runId: "run-rework-1",
          messages: [
            { id: "u-rework-1", role: "user", content: "酒店缺链接，只补查酒店，机票不用重跑" },
          ],
          state: {},
          tools: [],
          context: [],
          forwardedProps: {},
        })
        .pipe(toArray()),
    );

    const ledgerAfterRework = await server.agent.ledger.get(owner, root.id);
    assert.ok(ledgerAfterRework);
    assert.equal(ledgerAfterRework.status, "active");
    // A's completed entry and artifact ref are preserved untouched!
    const doneA = ledgerAfterRework.done.find((d) => d.taskId === taskA.id);
    assert.ok(doneA, "Valid sibling A must remain in ledger.done[]");
    assert.ok(doneA.refs.includes(artifactRef(artA.id)), "Sibling A artifact ref must be reused");
    // B2 is queued under the exact same rootTaskId!
    const waitingB2 = ledgerAfterRework.waiting.find((w) => w.title.includes("补查酒店报价 B2"));
    assert.ok(waitingB2, "Selective rework child B2 must be registered in ledger.waiting[]");
    const taskB2 = await server.agent.getTask(owner, waitingB2.taskId);
    assert.equal(taskB2.rootTaskId, root.id);
    // Sibling A was NEVER rerun!
    const reloadedA = await server.agent.getTask(owner, taskA.id);
    assert.equal(reloadedA.runCount, 1);
    assert.equal(reloadedA.attempts, 1);
    assert.ok(ledgerAfterRework.next.includes("等待酒店补缺任务 B2 完成"));
  });

  test("Scenario 6: low-priority schedule/proactive hitting active user chat merges on next turn and transitions to merged", async (t) => {
    const { requests } = await modelFixture(t, () => undefined);
    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-e2e-s6-"));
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
        inboxActiveChatWindowMs: 60_000,
      }),
    );
    const owner = "local-user";
    const now = Date.now();
    const main = await server.threads.ensureMainThread(owner);

    // User actively chatting in main thread 5s ago.
    const activeUserMsg: Message = {
      id: "u-chat-active",
      role: "user",
      content: "我在专注写周报",
      createdAt: new Date(now - 5_000).toISOString(),
    };
    await server.threads.saveMessages(owner, main.threadId, [activeUserMsg]);

    // Low-priority scheduled reminder arrives during active chat -> merge_next_turn (0 interruption).
    const reminder = await server.agent.createSchedule(owner, {
      title: "伸展提醒",
      prompt: "站起来活动 2 分钟",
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

    const threadBeforeNextTurn = await server.threads.getOrCreate(
      owner,
      main.threadId,
      "Main chat",
    );
    assert.equal(threadBeforeNextTurn.messages.length, 1, "No interruption during active chat");
    const pendingBefore = await server.agent.inbox.listPending(owner);
    assert.ok(pendingBefore.some((e) => e.summary.includes("站起来活动")));

    // Next user turn naturally consumes the pending reminder via Context Pack and marks it `merged`!
    const chat = new ConversationAgent(server.agent.config, server.agent, owner);
    await lastValueFrom(
      chat
        .run({
          threadId: main.threadId,
          runId: "run-s6-next",
          messages: [
            activeUserMsg,
            { id: "a-1", role: "assistant", content: "好的，你专心写。" },
            { id: "u-2", role: "user", content: "周报写完了，刚有什么事吗？" },
          ],
          state: {},
          tools: [],
          context: [],
          forwardedProps: {},
        })
        .pipe(toArray()),
    );
    assert.equal(requests.length, 1);
    assert.ok(JSON.stringify(requests[0].body).includes("站起来活动"));
    const pendingAfter = await server.agent.inbox.listPending(owner);
    assert.equal(
      pendingAfter.some((e) => e.summary.includes("站起来活动")),
      false,
      "Consumed merge_next_turn reminder must be marked merged",
    );
  });

  test("Scenario 8: crash restart via maintain() produces strictly one final delivery for (owner, rootTaskId, specRevision, final)", async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-e2e-s8-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const owner = "local-user";
    const finalKey = buildFinalDeliveryKey(owner, "root-restart-8", 1);

    // Process 1 writes pending final delivery and crashes before appending to main chat.
    const app1 = await createApp(db, makeConfig(dir));
    await app1.agent.inbox.enqueue({
      owner,
      rootTaskId: "root-restart-8",
      specRevision: 1,
      source: "task",
      dedupeKey: finalKey,
      summary: "崩溃前落盘的最终汇总",
      refs: [taskRef("sub-8a"), taskRef("sub-8b")],
      urgency: "high",
      createdAt: new Date(Date.now() - 120_000).toISOString(),
      payload: {
        finalDeliveryKey: finalKey,
        renderedContent: "[已完成] 重启补偿唯一最终汇总",
      },
    });
    await app1.agent.stop();

    // Process 2 boots cleanly and runs maintain() twice -> strictly 1 main chat message!
    const app2 = await createApp(db, makeConfig(dir));
    t.after(() => app2.agent.stop());
    await (app2.agent as unknown as { maintain: () => Promise<void> }).maintain();
    await (app2.agent as unknown as { maintain: () => Promise<void> }).maintain();

    const main = await app2.threads.ensureMainThread(owner);
    const thread = await app2.threads.getOrCreate(owner, main.threadId, "Main chat");
    const matching = thread.messages.filter((m) => m.id === finalKey);
    assert.equal(matching.length, 1);
    assert.equal((await app2.agent.inbox.getByDedupeKey(owner, finalKey))?.status, "delivered");
  });

  test("Scenario 9 & 10: isolated transcripts (A/B isolated, 0 raw tool noise in chat) and main chat verifies via read_task_transcript(ref://run/...)", async (t) => {
    // Verify governance policy registration for new continuity tools.
    assert.equal(
      assertToolPermission("read_task_transcript", { surface: "chat" }).tier,
      "read_only",
    );
    assert.equal(
      assertToolPermission("update_task_ledger", { surface: "chat" }).tier,
      "local_write",
    );

    let scriptStep = 0;
    let runARefForChat = "";
    const { requests } = await modelFixture(t, () => {
      const step = scriptStep++;
      // Worker task A (researcher): calls set_plan + finish_task
      if (step === 0) {
        return { name: "set_plan", arguments: { steps: ["ISOLATED_TOOL_EVIDENCE_ALPHA_777"] } };
      }
      if (step === 1) {
        return {
          name: "finish_task",
          arguments: {
            summary: "Alpha completed cleanly.",
            evidence: ["https://alpha.example.com/spec"],
          },
        };
      }
      // Worker task B (researcher): calls set_plan + finish_task
      if (step === 2) {
        return { name: "set_plan", arguments: { steps: ["ISOLATED_TOOL_EVIDENCE_BETA_888"] } };
      }
      if (step === 3) {
        return {
          name: "finish_task",
          arguments: {
            summary: "Beta completed cleanly.",
            evidence: ["https://beta.example.com/spec"],
          },
        };
      }
      // reviewHandoff after B settles (returns plain summary without tool noise)
      if (step === 4) {
        return undefined;
      }
      // Main chat Scenario 10: calls read_task_transcript(ref://run/<runA>) then responds!
      if (step === 5) {
        return {
          name: "read_task_transcript",
          arguments: { ref: runARefForChat, maxChars: 2000 },
        };
      }
      return undefined;
    });

    const dir = await mkdtemp(join(tmpdir(), "capymate-m2-e2e-s910-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(
      db,
      makeConfig(dir, { agentBackend: "model", model: "openai/fixture-model" }),
    );
    const owner = "local-user";
    const main = await server.threads.ensureMainThread(owner);

    const parent = await server.agent.createTask(owner, {
      title: "Dual verification root",
      prompt: "Coordinate A and B",
      input: { profile: "coordinator", threadId: main.threadId },
    });
    await db.put(owner, "tasks", { ...parent, status: "succeeded", result: "Dispatched A & B" });

    const taskA = await server.agent.createTask(owner, {
      title: "Verify A",
      prompt: "Check Alpha",
      input: {
        profile: "researcher",
        parentTaskId: parent.id,
        rootTaskId: parent.id,
        threadId: main.threadId,
      },
    });
    const taskB = await server.agent.createTask(owner, {
      title: "Verify B",
      prompt: "Check Beta",
      input: {
        profile: "researcher",
        parentTaskId: parent.id,
        rootTaskId: parent.id,
        threadId: main.threadId,
      },
    });

    // Run A then B cleanly.
    await db.compareAndSwap(owner, "tasks", taskB.id, { status: "queued" }, { status: "paused" });
    await server.agent.worker.tick();
    await db.compareAndSwap(owner, "tasks", taskB.id, { status: "paused" }, { status: "queued" });
    await server.agent.worker.tick();
    await server.agent.transcripts.flush();

    const [runA] = await server.agent.transcripts.listByTask(owner, taskA.id);
    const [runB] = await server.agent.transcripts.listByTask(owner, taskB.id);
    assert.ok(runA && runB);
    runARefForChat = runRef(runA.id);

    // Scenario 9: strict A/B transcript isolation & zero raw tool output in main chat.
    assert.ok(JSON.stringify(runA).includes("ISOLATED_TOOL_EVIDENCE_ALPHA_777"));
    assert.equal(JSON.stringify(runA).includes("ISOLATED_TOOL_EVIDENCE_BETA_888"), false);
    assert.ok(JSON.stringify(runB).includes("ISOLATED_TOOL_EVIDENCE_BETA_888"));
    assert.equal(JSON.stringify(runB).includes("ISOLATED_TOOL_EVIDENCE_ALPHA_777"), false);
    const thread = await server.threads.getOrCreate(owner, main.threadId, "Main chat");
    assert.equal(
      JSON.stringify(thread.messages).includes("ISOLATED_TOOL_EVIDENCE_ALPHA_777"),
      false,
    );
    assert.equal(
      JSON.stringify(thread.messages).includes("ISOLATED_TOOL_EVIDENCE_BETA_888"),
      false,
    );

    // Scenario 10: Main chat invokes `read_task_transcript(ref://run/...)` and receives `untrustedData: true`!
    const chat = new ConversationAgent(server.agent.config, server.agent, owner);
    const events = await lastValueFrom(
      chat
        .run({
          threadId: main.threadId,
          runId: "run-s10-verify",
          messages: [
            { id: "u-verify-1", role: "user", content: "请帮我核对 Alpha 的原始执行证据" },
          ],
          state: {},
          tools: [],
          context: [],
          forwardedProps: {},
        })
        .pipe(toArray()),
    );
    const toolResultEv = events.find(
      (ev) => ev.type === EventType.TOOL_CALL_RESULT && "content" in ev,
    ) as { content?: string } | undefined;
    assert.ok(toolResultEv?.content, "Expected read_task_transcript tool result event");
    const parsedToolResult = JSON.parse(toolResultEv.content) as {
      found: boolean;
      kind: string;
      untrustedData: boolean;
      content: string;
    };
    assert.equal(parsedToolResult.found, true);
    assert.equal(parsedToolResult.kind, "run");
    assert.equal(parsedToolResult.untrustedData, true);
    assert.ok(parsedToolResult.content.includes("ISOLATED_TOOL_EVIDENCE_ALPHA_777"));
    // Model's follow-up turn received the verified transcript tool output!
    assert.ok(requests.length >= 6);
    assert.ok(
      JSON.stringify(requests.at(-1)?.body).includes("ISOLATED_TOOL_EVIDENCE_ALPHA_777"),
      "Follow-up LLM turn should receive read_task_transcript output to answer accurately",
    );
  });
});
