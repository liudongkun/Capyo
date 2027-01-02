import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, test } from "node:test";
import { lastValueFrom, toArray } from "rxjs";
import { z } from "zod";
import { createApp } from "../apps/server/src/app.ts";
import {
  type Config,
  isAgentKernelEnabled,
  parseAgentKernelEntries,
  readConfig,
} from "../apps/server/src/config.ts";
import { createStore } from "../apps/server/src/db.ts";
import { ConversationAgent } from "../apps/server/src/engine/conversation.ts";
import { runAgent } from "../apps/server/src/engine/kernel/run-agent.ts";
import type {
  AgentKernelEvent,
  AgentKernelTrigger,
} from "../apps/server/src/engine/kernel/types.ts";
import {
  BudgetDeadlineExceededError,
  BudgetInsufficientError,
  OperationFrozenError,
  StaleRunError,
  TaskCancelledError,
  WritePausedError,
} from "../apps/server/src/engine/reliability/errors.ts";
import { LostLeaseError } from "../apps/server/src/engine/worker.ts";
import type { AgentNotification, AgentTask } from "../packages/domain/src/agent.ts";
import { defineTool, EventType } from "../packages/domain/src/chat.ts";
import type { ActionProposal } from "../packages/domain/src/index.ts";
import { modelFixture } from "./helpers/model.ts";

function makeConfig(dataDir: string, overrides: Partial<Config> = {}): Config {
  return {
    mode: "sample",
    port: 8787,
    host: "127.0.0.1",
    publicUrl: "http://localhost:8787",
    dataDir,
    agentBackend: "model",
    model: "openai/fixture-model",
    googleRedirectUri: "http://localhost:8787/api/google/callback",
    allowedOrigins: ["http://localhost:8081"],
    webSearchEnabled: false,
    ...overrides,
  };
}

function assertMonotonicKernelStream(
  events: readonly AgentKernelEvent[],
  expectedTriggerKind: AgentKernelTrigger["kind"],
  secretToForbid?: string,
) {
  assert.ok(events.length >= 2, `Expected at least started + stopped, got ${events.length}`);
  const runId = events[0].runId;
  assert.ok(runId.length > 0);
  assert.equal(events[0].type, "started");
  if (events[0].type === "started") {
    assert.equal(events[0].trigger.kind, expectedTriggerKind);
  }
  const stoppedEvents = events.filter((e) => e.type === "stopped");
  assert.equal(stoppedEvents.length, 1, "Must emit exactly one terminal stopped event");
  assert.equal(events.at(-1)?.type, "stopped", "stopped must be the final event");
  for (let i = 0; i < events.length; i++) {
    assert.equal(events[i].runId, runId, "All events in one run must share runId");
    assert.equal(events[i].seq, i + 1, `Expected strict seq=${i + 1}, got ${events[i].seq}`);
  }
  if (secretToForbid) {
    const serialized = JSON.stringify(events);
    assert.equal(
      serialized.includes(secretToForbid),
      false,
      "Kernel events must never contain raw API keys or secrets",
    );
  }
  return stoppedEvents[0] as Extract<AgentKernelEvent, { type: "stopped" }>;
}

describe("M1 Unified Agent Kernel (K1 / K2 / Rollback)", () => {
  test("K1-A: same scripted mock model trips shared LoopGuard across L1 chat, L2 researcher, L3 schedule, and reviewHandoff", async (t) => {
    const secretKey = "sk-secret-kernel-never-leak-987654";
    let scriptFn: (step: number) => { name: string; arguments: object } | undefined = () =>
      undefined;
    let scriptCursor = 0;
    const resetScript = (fn: (step: number) => { name: string; arguments: object } | undefined) => {
      scriptCursor = 0;
      scriptFn = fn;
    };

    const { requests } = await modelFixture(t, () => scriptFn(scriptCursor++));
    process.env.OPENAI_API_KEY = secretKey;

    const dir = await mkdtemp(join(tmpdir(), "capymate-kernel-k1a-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(db, makeConfig(dir));
    const collected: AgentKernelEvent[] = [];
    const unsubscribe = server.agent.onKernelEvent((ev) => collected.push(ev));
    t.after(() => unsubscribe());

    // 1) L1 主聊 (trigger.kind = "chat"): repeat `agent_status({})` 6 times -> LoopGuard stops after 4th call (2 ok + 2 blocked).
    collected.length = 0;
    resetScript((step) => (step < 6 ? { name: "agent_status", arguments: {} } : undefined));
    const chatAgent = new ConversationAgent(server.agent.config, server.agent, "local-user");
    const agUiEvents = await lastValueFrom(
      chatAgent
        .run({
          threadId: "thread-k1-chat",
          runId: "run-k1-chat",
          messages: [{ id: "u1", role: "user", content: "Check status repeatedly" }],
          state: {},
          tools: [],
          context: [],
          forwardedProps: {},
        })
        .pipe(toArray()),
    );
    assert.ok(agUiEvents.some((e) => e.type === EventType.RUN_STARTED));
    assert.ok(agUiEvents.some((e) => e.type === EventType.RUN_FINISHED));
    const chatStopped = assertMonotonicKernelStream(collected, "chat", secretKey);
    assert.equal(chatStopped.reason, "blocked");
    assert.equal(chatStopped.guardStats.blockedCalls, 2);
    assert.equal(chatStopped.guardStats.totalCalls, 4);
    assert.equal(
      collected.filter((e) => e.type === "toolResult" && e.intercepted === true).length,
      2,
    );

    // 2) L2 `researcher` 任务 (trigger.kind = "task"): repeat `set_plan` 6 times -> blocked after 4 calls.
    collected.length = 0;
    resetScript((step) =>
      step < 6 ? { name: "set_plan", arguments: { steps: ["Investigate kernel"] } } : undefined,
    );
    const researcherTask = await server.agent.createTask("local-user", {
      kind: "agent",
      title: "Research duplicate guard",
      prompt: "Run repeated plan updates",
      input: { profile: "researcher" },
    });
    await server.agent.worker.tick();
    const taskEvents = collected.filter(
      (e) =>
        e.runId === collected.find((x) => x.type === "started" && x.trigger.kind === "task")?.runId,
    );
    const taskStopped = assertMonotonicKernelStream(taskEvents, "task", secretKey);
    assert.equal(taskStopped.reason, "blocked");
    assert.equal(taskStopped.guardStats.blockedCalls, 2);
    assert.equal(taskStopped.guardStats.totalCalls, 4);
    const settledResearcher = await server.agent.getTask("local-user", researcherTask.id);
    assert.equal(settledResearcher.status, "waiting_input");

    // 3) L3 `schedule` 模型任务 (trigger.kind = "schedule"): repeat `read_interviews({})` 6 times -> blocked.
    collected.length = 0;
    resetScript((step) => (step < 6 ? { name: "read_interviews", arguments: {} } : undefined));
    const schedTask = await server.agent.createSchedule("local-user", {
      title: "Recurring interview check",
      prompt: "Check interviews with model",
      delayMinutes: 1,
      autoDeleteOnComplete: true,
      runWithModel: true,
    });
    await db.compareAndSwap(
      "local-user",
      "tasks",
      schedTask.id,
      { status: "scheduled" },
      { nextRunAt: new Date(Date.now() - 1_000).toISOString() },
    );
    await server.agent.worker.tick();
    const schedRunId = collected.find(
      (x) => x.type === "started" && x.trigger.kind === "schedule",
    )?.runId;
    assert.ok(schedRunId, "Expected a schedule kernel run");
    const schedEvents = collected.filter((e) => e.runId === schedRunId);
    const schedStopped = assertMonotonicKernelStream(schedEvents, "schedule", secretKey);
    assert.equal(schedStopped.reason, "blocked");
    assert.equal(schedStopped.guardStats.blockedCalls, 2);
    assert.equal(schedStopped.guardStats.totalCalls, 4);

    // 4) `reviewHandoff` (trigger.kind = "handoff_review"): repeat `agent_status({})` 6 times -> blocked & graceful HandoffCard fallback.
    collected.length = 0;
    resetScript((step) => (step < 6 ? { name: "agent_status", arguments: {} } : undefined));
    const reviewTarget = await server.agent.createTask("local-user", {
      kind: "agent",
      title: "Verify handoff review guard",
      prompt: "Complete research",
      input: { profile: "researcher" },
    });
    const completedTarget: AgentTask = {
      ...reviewTarget,
      status: "succeeded",
      result: "Research finished with citations.",
      attempts: 1,
    };
    await db.put("local-user", "tasks", completedTarget);
    await (
      server.agent as unknown as {
        publishOutcome: (owner: string, task: AgentTask) => Promise<void>;
      }
    ).publishOutcome("local-user", completedTarget);
    const reviewRunId = collected.find(
      (x) => x.type === "started" && x.trigger.kind === "handoff_review",
    )?.runId;
    assert.ok(reviewRunId, "Expected a handoff_review kernel run");
    const reviewEvents = collected.filter((e) => e.runId === reviewRunId);
    const reviewStopped = assertMonotonicKernelStream(reviewEvents, "handoff_review", secretKey);
    assert.equal(reviewStopped.reason, "blocked");
    assert.equal(reviewStopped.guardStats.blockedCalls, 2);
    assert.equal(reviewStopped.guardStats.totalCalls, 4);
    assert.ok(requests.length >= 16);
    const main = await server.threads.ensureMainThread("local-user");
    const thread = await server.threads.getOrCreate("local-user", main.threadId, "Main chat");
    assert.ok(
      thread.messages.some(
        (m) =>
          m.role === "assistant" &&
          m.name === "handoff" &&
          typeof m.content === "string" &&
          m.content.includes("Verify handoff review guard"),
      ),
      "Blocked reviewHandoff must gracefully fall back to deterministic HandoffCard",
    );
  });

  test("K1-B: researcher and schedule roles trying create_space/prepare_email record 0 write executions and permissionDenied=true", async (t) => {
    let stepCursor = 0;
    const writeAttempts = [
      {
        name: "create_space",
        arguments: { title: "Unauthorized Space", description: "Blocked", html: "<p>nope</p>" },
      },
      {
        name: "prepare_email",
        arguments: {
          to: ["victim@example.com"],
          subject: "Blocked email",
          body: "Should never execute",
        },
      },
    ];
    await modelFixture(t, () => writeAttempts[stepCursor++]);

    const dir = await mkdtemp(join(tmpdir(), "capymate-kernel-k1b-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(db, makeConfig(dir));
    let spaceCreateExecutions = 0;
    let actionProposeExecutions = 0;
    const origSpaceCreate = server.agent.spaces.create.bind(server.agent.spaces);
    const origActionPropose = server.agent.actions.propose.bind(server.agent.actions);
    server.agent.spaces.create = (async (...args: Parameters<typeof origSpaceCreate>) => {
      spaceCreateExecutions++;
      return origSpaceCreate(...args);
    }) as typeof server.agent.spaces.create;
    server.agent.actions.propose = (async (...args: Parameters<typeof origActionPropose>) => {
      actionProposeExecutions++;
      return origActionPropose(...args);
    }) as typeof server.agent.actions.propose;

    const collected: AgentKernelEvent[] = [];
    const unsubscribe = server.agent.onKernelEvent((ev) => collected.push(ev));
    t.after(() => unsubscribe());

    // 1) L2 researcher attempts create_space + prepare_email
    stepCursor = 0;
    collected.length = 0;
    await server.agent.createTask("local-user", {
      kind: "agent",
      title: "Researcher boundary test",
      prompt: "Try unauthorized writes",
      input: { profile: "researcher" },
    });
    await server.agent.worker.tick();
    assert.equal(spaceCreateExecutions, 0, "researcher must never execute create_space");
    assert.equal(actionProposeExecutions, 0, "researcher must never execute prepare_email");
    const researcherRunId = collected.find(
      (e) => e.type === "started" && e.trigger.kind === "task",
    )?.runId;
    assert.ok(researcherRunId);
    const researcherEvents = collected.filter((e) => e.runId === researcherRunId);
    const researcherStopped = assertMonotonicKernelStream(researcherEvents, "task");
    assert.equal(researcherStopped.guardStats.permissionDenied, 2);
    assert.equal(
      researcherEvents.filter((e) => e.type === "toolResult" && e.permissionDenied === true).length,
      2,
    );

    // 2) L3 schedule attempts create_space + prepare_email
    stepCursor = 0;
    collected.length = 0;
    const sched = await server.agent.createSchedule("local-user", {
      title: "Schedule boundary test",
      prompt: "Try unauthorized writes in schedule",
      delayMinutes: 1,
      autoDeleteOnComplete: true,
      runWithModel: true,
    });
    await db.compareAndSwap(
      "local-user",
      "tasks",
      sched.id,
      { status: "scheduled" },
      { nextRunAt: new Date(Date.now() - 1_000).toISOString() },
    );
    await server.agent.worker.tick();
    assert.equal(spaceCreateExecutions, 0, "schedule must never execute create_space");
    assert.equal(actionProposeExecutions, 0, "schedule must never execute prepare_email");
    const schedRunId = collected.find(
      (e) => e.type === "started" && e.trigger.kind === "schedule",
    )?.runId;
    assert.ok(schedRunId);
    const schedEvents = collected.filter((e) => e.runId === schedRunId);
    const schedStopped = assertMonotonicKernelStream(schedEvents, "schedule");
    assert.equal(schedStopped.guardStats.permissionDenied, 2);
    assert.equal(
      schedEvents.filter((e) => e.type === "toolResult" && e.permissionDenied === true).length,
      2,
    );
  });

  test("K1-C: domain errors map accurately to limit / cancelled / lost_lease / uncertain / blocked and redact secrets", async (t) => {
    let replyFn: (index: number) => { name: string; arguments: object } | undefined = () =>
      undefined;
    await modelFixture(t, (index) => replyFn(index));

    const pingTool = defineTool({
      name: "ping_tool",
      description: "Simple read-only tool",
      parameters: z.object({}),
      execute: async () => ({ pong: true }),
    });

    const runScenario = async (opts: {
      runId: string;
      onStepStart?: () => Promise<void>;
      beforeToolCall?: () => Promise<void>;
      signal?: AbortSignal;
      contextLoad?: () => Promise<{
        systemPrompt: string;
        messages: Array<{ id: string; role: "user"; content: string }>;
      }>;
      secretKey?: string;
    }) => {
      const events: AgentKernelEvent[] = [];
      const handle = runAgent({
        trigger: {
          kind: "task",
          eventKey: opts.runId,
          owner: "local-user",
          runId: opts.runId,
          threadId: `thread-${opts.runId}`,
          taskId: opts.runId,
          roleLabel: "researcher",
        },
        contextSource: {
          load:
            opts.contextLoad ??
            (async () => ({
              systemPrompt: "You are a test agent.",
              messages: [{ id: "m1", role: "user", content: "Run test" }],
            })),
        },
        toolPolicy: {
          tools: [pingTool],
          beforeToolCall: opts.beforeToolCall,
        },
        model: {
          modelSpec: "openai/fixture-model",
          ...(opts.secretKey
            ? {
                adapterOverride: {
                  protocol: "openai" as const,
                  modelId: "fixture-model",
                  baseURL: process.env.OPENAI_BASE_URL ?? "http://127.0.0.1:1/v1",
                  apiKey: opts.secretKey,
                },
              }
            : {}),
        },
        budget: {
          maxSteps: 4,
          onStepStart: opts.onStepStart,
        },
        outputTarget: {
          emit: (ev) => events.push(ev),
        },
        signal: opts.signal,
      });
      const result = await handle.promise;
      const stopped = assertMonotonicKernelStream(events, "task", opts.secretKey);
      return { result, events, stopped };
    };

    // 1) BudgetInsufficientError -> limit
    const budgetInsufficient = await runScenario({
      runId: "err-budget-insuff",
      onStepStart: async () => {
        throw new BudgetInsufficientError({
          rootTaskId: "root-1",
          dimension: "tokens",
          requested: 500,
          available: 100,
        });
      },
    });
    assert.equal(budgetInsufficient.result.reason, "limit");
    assert.equal(budgetInsufficient.stopped.reason, "limit");

    // 2) BudgetDeadlineExceededError -> limit
    const budgetDeadline = await runScenario({
      runId: "err-budget-deadline",
      onStepStart: async () => {
        throw new BudgetDeadlineExceededError("root-1", new Date().toISOString());
      },
    });
    assert.equal(budgetDeadline.result.reason, "limit");
    assert.equal(budgetDeadline.stopped.reason, "limit");

    // 3) Pre-aborted AbortSignal -> cancelled (and contextSource.load is never called)
    let contextLoadedOnAborted = false;
    const preAborted = new AbortController();
    preAborted.abort();
    const cancelledPre = await runScenario({
      runId: "err-abort-pre",
      signal: preAborted.signal,
      contextLoad: async () => {
        contextLoadedOnAborted = true;
        return { systemPrompt: "x", messages: [{ id: "m1", role: "user", content: "x" }] };
      },
    });
    assert.equal(
      contextLoadedOnAborted,
      false,
      "Pre-aborted run must not invoke contextSource.load()",
    );
    assert.equal(cancelledPre.result.reason, "cancelled");
    assert.equal(cancelledPre.stopped.reason, "cancelled");

    // 4) TaskCancelledError in beforeToolCall -> cancelled
    replyFn = () => ({ name: "ping_tool", arguments: {} });
    const taskCancelled = await runScenario({
      runId: "err-task-cancel",
      beforeToolCall: async () => {
        throw new TaskCancelledError("task-1");
      },
    });
    assert.equal(taskCancelled.result.reason, "cancelled");
    assert.equal(taskCancelled.stopped.reason, "cancelled");

    // 5) LostLeaseError & StaleRunError -> lost_lease
    const lostLease = await runScenario({
      runId: "err-lost-lease",
      beforeToolCall: async () => {
        throw new LostLeaseError();
      },
    });
    assert.equal(lostLease.result.reason, "lost_lease");
    assert.equal(lostLease.stopped.reason, "lost_lease");

    const staleRun = await runScenario({
      runId: "err-stale-run",
      beforeToolCall: async () => {
        throw new StaleRunError("task-1", "run-1", 1, 2, "tool_write");
      },
    });
    assert.equal(staleRun.result.reason, "lost_lease");
    assert.equal(staleRun.stopped.reason, "lost_lease");

    // 6) OperationFrozenError -> uncertain, WritePausedError -> blocked
    const opFrozen = await runScenario({
      runId: "err-op-frozen",
      beforeToolCall: async () => {
        throw new OperationFrozenError("op-1", "uncertain");
      },
    });
    assert.equal(opFrozen.result.reason, "uncertain");
    assert.equal(opFrozen.stopped.reason, "uncertain");

    const writePaused = await runScenario({
      runId: "err-write-paused",
      beforeToolCall: async () => {
        throw new WritePausedError("maintenance");
      },
    });
    assert.equal(writePaused.result.reason, "blocked");
    assert.equal(writePaused.stopped.reason, "blocked");

    // 7) Secret redaction even when error message contains adapterOverride.apiKey
    const secret = "sk-live-secret-echo-test-55555";
    const redacted = await runScenario({
      runId: "err-secret-redact",
      secretKey: secret,
      contextLoad: async () => {
        throw new Error(`Upstream rejected key ${secret} with Bearer ${secret}`);
      },
    });
    assert.equal(redacted.result.reason, "error");
    assert.equal(redacted.stopped.error?.includes(secret), false);
    assert.ok(redacted.stopped.error?.includes("[REDACTED]"));
  });

  test("K2: zero-model pure reminder, ProactiveService fingerprint dedup, calendar approval gate, and AGENT_KERNEL_ENTRIES rollback", async (t) => {
    const { requests } = await modelFixture(t, () => undefined);

    const dir = await mkdtemp(join(tmpdir(), "capymate-kernel-k2-"));
    const db = await createStore();
    t.after(async () => {
      await db.close();
      await rm(dir, { recursive: true, force: true });
    });

    const server = await createApp(db, makeConfig(dir));
    const kernelEvents: AgentKernelEvent[] = [];
    const unsubscribe = server.agent.onKernelEvent((ev) => kernelEvents.push(ev));
    t.after(() => unsubscribe());

    // 1) Pure reminder (`runWithModel: false`): strictly 0 model HTTP calls and skips reviewHandoff.
    const reminder = await server.agent.createSchedule("local-user", {
      title: "Take medicine",
      prompt: "Drink water and take vitamins",
      delayMinutes: 1,
      autoDeleteOnComplete: true,
      runWithModel: false,
    });
    await db.compareAndSwap(
      "local-user",
      "tasks",
      reminder.id,
      { status: "scheduled" },
      { nextRunAt: new Date(Date.now() - 1_000).toISOString() },
    );
    await server.agent.worker.tick();
    const doneReminder = await server.agent.getTask("local-user", reminder.id);
    assert.equal(doneReminder.status, "succeeded");
    assert.equal(requests.length, 0, "Pure reminder must make 0 model HTTP requests");
    assert.equal(kernelEvents.length, 0, "Pure reminder must not enter runAgent or reviewHandoff");

    // 2) ProactiveService.pushEvents duplicate fingerprint dedup -> 1 dispatch, 1 notification, 0 model requests.
    const baseNow = Date.parse("2026-11-23T12:00:00+08:00");
    const dupEvent = {
      source: "mail" as const,
      type: "mail.interview_change" as const,
      title: "星河科技面试提醒",
      summary: "请提前检查麦克风与网络环境，准时参会",
      fingerprint: "fp-k2-dedup-001",
      payload: {
        action: "update",
        company: "星河科技",
      },
    };
    const firstPush = await server.agent.proactive.pushEvents("local-user", [dupEvent], baseNow);
    const secondPush = await server.agent.proactive.pushEvents("local-user", [dupEvent], baseNow);
    assert.equal(firstPush.length, 1);
    assert.equal(secondPush.length, 1);
    assert.equal(secondPush[0].id, firstPush[0].id);
    assert.equal(firstPush[0].triage.decision, "notify");
    const statusAfterDup = await server.agent.proactive.status("local-user");
    assert.equal(statusAfterDup.stats.totalDispatches, 1);
    const snapshotAfterDup = await server.agent.snapshot("local-user");
    const matchingNotifs = snapshotAfterDup.notifications.filter(
      (n: AgentNotification) => n.title === dupEvent.title,
    );
    assert.equal(matchingNotifs.length, 1);
    assert.equal(requests.length, 0, "Proactive dedup path must make 0 model requests");

    // 3) High-priority calendar external write event -> awaiting_review proposal via ActionService.propose, 0 direct calendar writes, 0 model calls.
    const eventsBefore = await server.agent.workspace.events("local-user");
    let workspaceExecuteCount = 0;
    const origExecute = server.agent.workspace.execute.bind(server.agent.workspace);
    server.agent.workspace.execute = (async (...args: Parameters<typeof origExecute>) => {
      workspaceExecuteCount++;
      return origExecute(...args);
    }) as typeof server.agent.workspace.execute;

    const highPriorityReschedule = {
      source: "mail" as const,
      type: "mail.interview_change" as const,
      title: "星河科技一面改期通知",
      summary: "面试改期至 2026-11-26 14:00-15:00（线上会议）",
      fingerprint: "fp-k2-cal-propose-001",
      payload: {
        action: "reschedule",
        company: "星河科技",
        round: "一面",
        reference: "XH-2026-K2",
        start: "2026-11-26T14:00:00+08:00",
        end: "2026-11-26T15:00:00+08:00",
        timeZone: "Asia/Shanghai",
        location: "线上会议",
      },
    };
    const [proposedRecord] = await server.agent.proactive.pushEvents(
      "local-user",
      [highPriorityReschedule],
      baseNow,
    );
    assert.equal(proposedRecord.triage.decision, "act_plan");
    assert.equal(proposedRecord.status, "proposed");
    assert.ok(proposedRecord.actionId, "Must create an ActionService approval proposal");
    const proposal = await db.get<ActionProposal>("local-user", "actions", proposedRecord.actionId);
    assert.ok(proposal);
    assert.equal(proposal.kind, "calendar.create");
    assert.equal(proposal.status, "awaiting_review");
    const eventsAfter = await server.agent.workspace.events("local-user");
    assert.equal(
      eventsAfter.length,
      eventsBefore.length,
      "Calendar must remain unmodified before approval",
    );
    assert.equal(workspaceExecuteCount, 0, "External calendar write must not bypass approval");
    assert.equal(requests.length, 0, "Proactive approval proposal must make 0 model calls");
    assert.equal(kernelEvents.length, 0, "Proactive approval proposal must not invoke runAgent");

    // 4) AGENT_KERNEL_ENTRIES config parsing and instant rollback ("off").
    assert.deepEqual(parseAgentKernelEntries(undefined), ["chat", "task", "schedule", "review"]);
    assert.deepEqual(parseAgentKernelEntries("off"), []);
    assert.deepEqual(parseAgentKernelEntries("chat,review"), ["chat", "review"]);
    assert.throws(() => parseAgentKernelEntries("chat,unknown_entry"), /AGENT_KERNEL_ENTRIES/);

    const prevEntries = process.env.AGENT_KERNEL_ENTRIES;
    const prevMode = process.env.WORKSPACE_MODE;
    const prevBackend = process.env.AGENT_BACKEND;
    const prevHost = process.env.HOST;
    try {
      process.env.WORKSPACE_MODE = "sample";
      process.env.AGENT_BACKEND = "model";
      process.env.HOST = "127.0.0.1";
      process.env.AGENT_KERNEL_ENTRIES = "off";
      const cfgOff = readConfig();
      assert.equal(isAgentKernelEnabled(cfgOff, "chat"), false);
      assert.equal(isAgentKernelEnabled(cfgOff, "task"), false);
      assert.equal(isAgentKernelEnabled(cfgOff, "schedule"), false);
      assert.equal(isAgentKernelEnabled(cfgOff, "review"), false);
    } finally {
      if (prevEntries === undefined) delete process.env.AGENT_KERNEL_ENTRIES;
      else process.env.AGENT_KERNEL_ENTRIES = prevEntries;
      if (prevMode === undefined) delete process.env.WORKSPACE_MODE;
      else process.env.WORKSPACE_MODE = prevMode;
      if (prevBackend === undefined) delete process.env.AGENT_BACKEND;
      else process.env.AGENT_BACKEND = prevBackend;
      if (prevHost === undefined) delete process.env.HOST;
      else process.env.HOST = prevHost;
    }

    // Live rollback run: with agentKernelEntries=[] (AGENT_KERNEL_ENTRIES=off), chat + task + reviewHandoff
    // run cleanly through legacy tanstackAgent and emit 0 kernel events (no double-driving).
    const rollbackDir = await mkdtemp(join(tmpdir(), "capymate-kernel-rollback-"));
    const rollbackDb = await createStore();
    t.after(async () => {
      await rollbackDb.close();
      await rm(rollbackDir, { recursive: true, force: true });
    });
    const rollbackApp = await createApp(
      rollbackDb,
      makeConfig(rollbackDir, { agentKernelEntries: [] }),
    );
    const rollbackEvents: AgentKernelEvent[] = [];
    rollbackApp.agent.onKernelEvent((ev) => rollbackEvents.push(ev));

    const rollbackChat = new ConversationAgent(
      rollbackApp.agent.config,
      rollbackApp.agent,
      "local-user",
    );
    const chatEvs = await lastValueFrom(
      rollbackChat
        .run({
          threadId: "thread-rollback",
          runId: "run-rollback",
          messages: [{ id: "u1", role: "user", content: "Hello rollback" }],
          state: {},
          tools: [],
          context: [],
          forwardedProps: {},
        })
        .pipe(toArray()),
    );
    assert.ok(chatEvs.some((e) => e.type === EventType.RUN_FINISHED));

    const rollbackTask = await rollbackApp.agent.createTask("local-user", {
      kind: "agent",
      title: "Rollback task",
      prompt: "Run on legacy path",
      input: { profile: "general" },
    });
    await rollbackApp.agent.worker.tick();
    const settledRollback = await rollbackApp.agent.getTask("local-user", rollbackTask.id);
    assert.equal(settledRollback.status, "waiting_input");
    assert.equal(rollbackEvents.length, 0, "Rollback mode must bypass runAgent completely");
    assert.ok(requests.length >= 2, "Legacy fallback must still complete model requests");
  });
});
