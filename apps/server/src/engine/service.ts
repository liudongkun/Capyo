import { createHash, randomUUID } from "node:crypto";
import { z } from "zod";
import {
  type AgentArtifact,
  type AgentIdentity,
  type AgentNotification,
  type AgentTask,
  type AgentWorkspace,
  createTaskSchema,
  type Evidence,
  type Goal,
  goalInputSchema,
  type Idea,
  type Monitor,
  monitorInputSchema,
  type RunEvent,
} from "../../../../packages/domain/src/agent.ts";
import { defineTool, EventType } from "../../../../packages/domain/src/chat.ts";
import type {
  ActionProposal,
  Artifact,
  BrowserSession,
  Mail,
  ProposalInput,
  ReliabilityMode,
} from "../../../../packages/domain/src/index.ts";
import {
  budgetLimitSpecSchema,
  reviseTaskSpecInputSchema,
} from "../../../../packages/domain/src/reliability.ts";
import type { ActionService } from "../actions.ts";
import type { BrowserService } from "../browser.ts";
import { ComputerService } from "../computer.ts";
import { type Config, isAgentKernelEnabled } from "../config.ts";
import type { Store } from "../db.ts";
import { AppError } from "../errors.ts";
import { EvalService } from "../evals/service.ts";
import { FeedService } from "../feed/service.ts";
import type { Files } from "../files.ts";
import { InterviewService } from "../interviews/service.ts";
import { UserLlmService } from "../llm/user-config.ts";
import { LocalizationService } from "../localization/service.ts";
import { backgroundFailure } from "../log.ts";
import { MemoryService } from "../memory/service.ts";
import { PersonaService } from "../persona/service.ts";
import { ProactiveService } from "../proactive/service.ts";
import { SearchService } from "../search.ts";
import { SpacesService } from "../spaces/service.ts";
import { ThreadService } from "../threads.ts";
import { WikiService } from "../wiki/service.ts";
import type { WorkspaceService } from "../workspace.ts";
import {
  buildFinalDeliveryKey,
  DurableInboxService,
  type InboxUrgency,
} from "./continuity/inbox.ts";
import {
  SoftTaskLedgerService,
  type ThreadContinuityRecoverySummary,
} from "./continuity/ledger.ts";
import { artifactRef, RunTranscriptService, runRef, taskRef } from "./continuity/transcript.ts";
import { analyzeSpending } from "./finance.ts";
import { runAgent } from "./kernel/run-agent.ts";
import type { AgentKernelEvent } from "./kernel/types.ts";
import {
  buildScheduleSpec,
  type ScheduleReminderInput,
  settleScheduleRun,
} from "./loop/schedules.ts";
import {
  buildHandoffReviewPrompt,
  formatHandoffCard,
  summarizeSiblingProgress,
} from "./loop/subagents.ts";
import type { HandoffCard, SiblingProgress } from "./loop/types.ts";
import { executeModelTask, taskAnswers } from "./model.ts";
import {
  countPageDiff,
  describePageDiff,
  diffPage,
  pageLines,
  withoutRelativeTimes,
} from "./page-diff.ts";
import { BudgetLedgerService } from "./reliability/budget.ts";
import {
  ReliabilityBreakerService,
  resolveNewTaskReliabilityMode,
  resolveReliabilityMode,
} from "./reliability/control.ts";
import { TaskCancelledError } from "./reliability/errors.ts";
import { ResourceLockService } from "./reliability/locks.ts";
import {
  ActionOperationReconciler,
  OperationLedgerService,
  SpaceOperationReconciler,
} from "./reliability/operations.ts";
import { SpecCancelService } from "./reliability/spec-cancel.ts";
import { tanstackAgent } from "./tanstack-agent.ts";
import { LostLeaseError, type TaskContext, TaskWorker } from "./worker.ts";

const hash = (text: string) => createHash("sha256").update(text).digest("hex");
/** A change watch's last saved page: its hash, relative-time-free fingerprint and lines. */
type MonitorPage = { id: string; hash?: string; timelessHash?: string; lines: string[] };
const date = () => new Date().toISOString();
const terminal = new Set(["succeeded", "failed", "cancelled"]);
export class AgentService {
  readonly worker: TaskWorker;
  readonly search: SearchService;
  readonly memory: MemoryService;
  readonly interviews: InterviewService;
  readonly spaces: SpacesService;
  readonly feed: FeedService;
  readonly proactive: ProactiveService;
  readonly localization: LocalizationService;
  readonly evals: EvalService;
  readonly wiki: WikiService;
  readonly persona: PersonaService;
  readonly threads: ThreadService;
  readonly inbox: DurableInboxService;
  readonly ledger: SoftTaskLedgerService;
  readonly transcripts: RunTranscriptService;
  readonly userLlm: UserLlmService;
  readonly breaker: ReliabilityBreakerService;
  readonly specCancel: SpecCancelService;
  readonly locks: ResourceLockService;
  readonly operations: OperationLedgerService;
  readonly budget: BudgetLedgerService;
  private maintenance?: ReturnType<typeof setInterval>;
  private refreshing = false;
  private readonly kernelListeners = new Set<(event: AgentKernelEvent) => void>();
  onKernelEvent(listener: (event: AgentKernelEvent) => void): () => void {
    this.kernelListeners.add(listener);
    return () => {
      this.kernelListeners.delete(listener);
    };
  }
  emitKernelEvent(event: AgentKernelEvent): void {
    if (!this.kernelListeners.size) return;
    for (const listener of this.kernelListeners) {
      try {
        listener(event);
      } catch {
        // Observer exceptions must never interrupt agent execution.
      }
    }
  }
  constructor(
    readonly db: Store,
    readonly config: Config,
    readonly workspace: WorkspaceService,
    readonly files: Files,
    readonly actions: ActionService,
    readonly browser: BrowserService,
    readonly computer: ComputerService = new ComputerService(db, config),
  ) {
    this.userLlm = new UserLlmService(db, config);
    this.search = new SearchService(db);
    this.memory = new MemoryService(db, config);
    this.spaces = new SpacesService(db);
    this.threads = new ThreadService(db);
    this.inbox = new DurableInboxService(db, config);
    this.ledger = new SoftTaskLedgerService(db);
    this.transcripts = new RunTranscriptService(db);
    this.onKernelEvent((event) => this.transcripts.handleKernelEvent(event));
    this.feed = new FeedService(this);
    this.proactive = new ProactiveService(this);
    this.interviews = new InterviewService(db, workspace, (owner, mails, now) =>
      this.proactive.onInterviewMailsIngested(owner, mails, now).then(() => undefined),
    );
    this.localization = new LocalizationService(this);
    this.evals = new EvalService(db);
    this.wiki = new WikiService(db, config, (owner) => this.userLlm.resolveForOwner(owner));
    this.persona = new PersonaService(db, config);
    this.breaker = new ReliabilityBreakerService(db, config);
    this.specCancel = new SpecCancelService(db);
    this.locks = new ResourceLockService(db, this.specCancel, {
      defaultTtlMs: config.resourceLockTtlMs,
    });
    this.operations = new OperationLedgerService(db, this.breaker, this.specCancel, {
      execLeaseMs: config.operationExecLeaseMs,
    });
    this.budget = new BudgetLedgerService(db, this.specCancel, {
      defaultMaxRetries: config.budgetDefaultMaxRetries,
    });
    this.operations.reconcilers.register(new SpaceOperationReconciler(db));
    this.operations.reconcilers.register(
      new ActionOperationReconciler(db, (owner, proposal) => workspace.reconcile(owner, proposal)),
    );
    this.worker = new TaskWorker(db, (owner, task, context) => this.execute(owner, task, context), {
      pollMs: config.taskWorkerPollMs,
      idlePollMs: config.taskWorkerIdleMs,
      specCancel: this.specCancel,
      operations: this.operations,
      budget: this.budget,
      settled: (owner, task) => this.publishOutcome(owner, task),
    });
  }
  start() {
    this.worker.start();
    // Maintenance is independent of the HTTP response and reconciles durable records.
    void this.maintain().catch((error) => backgroundFailure("initial maintenance", error));
    this.maintenance = setInterval(() => {
      void this.maintain().catch((error) => backgroundFailure("maintenance", error));
    }, this.config.maintenanceIntervalMs ?? 60000);
  }
  async trackInterviewMail(owner: string) {
    const connection = await this.interviews.connection(owner);
    const task = await this.createTask(
      owner,
      {
        kind: "interview",
        title: "Track interview mail",
        prompt:
          "Keep my interview arrangements and in-app reminders up to date from source emails.",
      },
      `interviews:${connection.id}`,
    );
    if (["scheduled", "paused", "cancelled", "failed"].includes(task.status)) {
      const { pendingClaimKind: _prevClaim, ...cleanState } = task.state;
      const hasRun = (task.runCount ?? task.attempts) > 0;
      const pendingClaimKind = task.status === "failed" ? "retry" : hasRun ? "resume" : undefined;
      await this.db.compareAndSwap(
        owner,
        "tasks",
        task.id,
        { status: task.status, leaseId: task.leaseId ?? null },
        {
          status: "queued",
          error: null,
          question: null,
          nextRunAt: null,
          ...(pendingClaimKind
            ? { state: { ...cleanState, pendingClaimKind } }
            : Object.hasOwn(task.state, "pendingClaimKind")
              ? { state: cleanState }
              : {}),
        },
      );
      this.worker.wake();
    }
    return this.getTask(owner, task.id);
  }
  async stop() {
    if (this.maintenance) clearInterval(this.maintenance);
    this.maintenance = undefined;
    await this.worker.stop();
    while (this.refreshing) await new Promise((resolve) => setTimeout(resolve, 10));
    await this.transcripts.flush().catch(() => undefined);
  }
  async recoverPendingInbox(options: { nowMs?: number; overdueMs?: number } = {}): Promise<number> {
    if (this.config.continuityMode === "legacy") return 0;
    const nowMs = options.nowMs ?? Date.now();
    const overdueMs = Math.max(0, options.overdueMs ?? 30_000);
    const cutoffIso = new Date(nowMs - overdueMs).toISOString();
    const overdue = await this.inbox.scanOverdueHighUrgency(cutoffIso, 100);
    let deliveredCount = 0;

    for (const event of overdue) {
      const taskId = typeof event.payload.taskId === "string" ? event.payload.taskId : undefined;
      if (event.source === "task" && taskId) {
        const task = await this.db.get<AgentTask>(event.owner, "tasks", taskId);
        if (task) {
          const check = await this.specCancel.verifyDeliveryBoundary(event.owner, task, task);
          if (!check.allow || event.specRevision < (task.specRevision ?? 1)) {
            await this.inbox.markStatusIfPending(event.owner, event.id, "stale");
            continue;
          }
        }
      }

      const messageId = event.dedupeKey.startsWith("final:")
        ? event.dedupeKey
        : typeof event.payload.finalDeliveryKey === "string"
          ? event.payload.finalDeliveryKey
          : typeof event.payload.cardDedupeKey === "string"
            ? event.payload.cardDedupeKey
            : `inbox:${event.dedupeKey}`;

      const rendered =
        typeof event.payload.renderedContent === "string" &&
        event.payload.renderedContent.trim().length > 0
          ? event.payload.renderedContent
          : event.refs.length > 0
            ? `${event.summary}\nRefs: ${event.refs.join(", ")}`
            : event.summary;

      try {
        const appended = await this.threads.appendToMainChat(event.owner, {
          id: messageId,
          content: rendered,
          name: event.source === "proactive" ? "proactive" : "handoff",
        });
        await this.inbox.markStatusIfPending(event.owner, event.id, "delivered");
        if (appended.appended) deliveredCount++;
        if (event.rootTaskId && event.dedupeKey.startsWith("final:")) {
          await this.inbox.markRootPendingHandled(
            event.owner,
            event.rootTaskId,
            event.specRevision,
            "merged",
            event.id,
          );
        }
      } catch (error) {
        backgroundFailure("recover pending inbox event", error);
      }
    }

    return deliveredCount;
  }
  private async maintain() {
    if (this.refreshing) return;
    this.refreshing = true;
    try {
      await this.feed.scheduleDue();
      await this.proactive.scheduleDue();
      // Recover publications if the process exited after committing an outcome.
      for (const { owner, value } of await this.db.scan<AgentTask>("tasks"))
        await this.publishOutcome(owner, value);
      await this.recoverPendingInbox();
      for (const { owner, value } of await this.db.scan<Monitor>("monitors"))
        await this.activateMonitor(owner, value);
      for (const { owner, value } of await this.db.scan<Idea>("ideas"))
        if (
          value.status === "accepted" &&
          value.taskId &&
          !(await this.db.get(owner, "tasks", value.taskId))
        )
          await this.decideIdea(owner, value.id, "accept").catch(async (error) => {
            backgroundFailure("recover accepted idea", error);
            await this.notify(
              owner,
              "Accepted idea needs attention",
              "Open the idea again after making room for another task.",
              undefined,
              `idea-recovery:${value.id}`,
            );
          });
      for (const { owner, value } of await this.db.scan<{ id: string; lastIdeasAt?: string }>(
        "agent-settings",
      )) {
        if (value.id !== "identity") continue;
        if (!value.lastIdeasAt || Date.now() - Date.parse(value.lastIdeasAt) > 15 * 60000)
          await this.refreshIdeas(owner).catch(async () => {
            await this.notify(
              owner,
              "Source refresh needs attention",
              "Reconnect the source or refresh Ideas to see the error.",
              undefined,
              `source-error:${Math.floor(Date.now() / 3600000)}`,
            );
          });
      }
    } finally {
      this.refreshing = false;
      // Poke once without resetting idle backoff so managed Postgres can still scale to zero.
      this.worker.wake({ resetBackoff: false });
    }
  }
  async ensure(owner: string) {
    await this.db.insertIfAbsent(owner, "agent-settings", {
      id: "identity",
      name: "Capyo",
      tone: "warm",
    });
  }
  async snapshot(owner: string): Promise<AgentWorkspace> {
    await this.ensure(owner);
    const [tasks, goals, monitors, ideas, memories, artifacts, notifications, identity] =
      await Promise.all([
        this.db.list<AgentTask>(owner, "tasks"),
        this.db.list<Goal>(owner, "goals"),
        this.db.list<Monitor>(owner, "monitors"),
        this.db.list<Idea>(owner, "ideas"),
        this.memory.list(owner),
        this.db.list<AgentArtifact>(owner, "agent-artifacts"),
        this.db.list<AgentNotification>(owner, "notifications"),
        this.db.get<AgentIdentity>(owner, "agent-settings", "identity"),
      ]);
    const heartbeat = await this.db.get<{ lastTickAt: string }>("system", "worker-status", "tasks");
    return {
      tasks,
      goals,
      monitors,
      ideas,
      memories,
      artifacts,
      notifications,
      identity: identity ?? { name: "Capyo", tone: "warm" },
      worker: {
        running:
          this.worker.running ||
          Boolean(heartbeat && Date.now() - Date.parse(heartbeat.lastTickAt) < 15000),
        lastTickAt: heartbeat?.lastTickAt ?? this.worker.lastTickAt,
      },
    };
  }
  async getTask(owner: string, id: string) {
    const task = await this.db.get<AgentTask>(owner, "tasks", id);
    if (!task) throw new AppError("Task not found", 404);
    return task;
  }
  async detail(owner: string, id: string) {
    const task = await this.getTask(owner, id);
    // Scoped by the ids the task already names, so a long-lived workspace does not read
    // every file, browser, event and artifact it has ever stored to show one task.
    const browserIds = [task.state.browserId, task.state.sessionId].filter(
      (value): value is string => typeof value === "string" && value.length > 0,
    );
    const [files, browsers, events, artifacts] = await Promise.all([
      this.db.listByIds<Artifact>(owner, "files", task.artifactIds ?? []),
      this.db.listByIds<BrowserSession>(owner, "browsers", browserIds),
      this.db.listByTaskId<RunEvent>(owner, "run-events", id),
      this.db.listByTaskId<AgentArtifact>(owner, "agent-artifacts", id),
    ]);
    return {
      task,
      files: files.map((file) => this.files.signed(owner, file)),
      browsers: browsers.map((browser) => this.browser.decorate(owner, browser)),
      events: events.sort((a, b) => a.date.localeCompare(b.date)),
      artifacts,
    };
  }
  async createTask(owner: string, raw: unknown, idempotencyKey?: string, held = false) {
    const input = createTaskSchema.parse(raw);
    const id = idempotencyKey ? hash(`task:${idempotencyKey}`) : randomUUID();
    const existing = await this.db.get<AgentTask>(owner, "tasks", id);
    if (existing) return existing;
    if (input.milestoneId && !input.goalId) throw new AppError("A milestone requires a goal", 422);
    const goal = input.goalId ? await this.db.get<Goal>(owner, "goals", input.goalId) : null;
    if (input.goalId && !goal) throw new AppError("Goal not found", 404);
    if (input.milestoneId && !goal?.milestones.some((m) => m.id === input.milestoneId))
      throw new AppError("Milestone not found in this goal", 404);
    if (
      (await this.db.list<AgentTask>(owner, "tasks")).filter((t) => !terminal.has(t.status))
        .length >= 100
    )
      throw new AppError("Finish or cancel some tasks before adding more", 409);
    const titles =
      input.kind === "proactive"
        ? [
            "Sense mail, feed and calendar changes",
            "Score importance with personal memory",
            "Dispatch reminders and planned tasks",
          ]
        : input.kind === "feed"
          ? ["Discover updates"]
          : input.kind === "interview"
            ? [
                "Read interview mail",
                "Reconcile arrangements and evidence",
                "Update interview reminders",
              ]
            : input.kind === "document"
              ? [
                  "Find the source document",
                  "Fill a new copy",
                  "Prepare a reply",
                  "Wait for your decision",
                  "Record the outcome",
                ]
              : input.kind === "monitor"
                ? [
                    "Check the source",
                    "Compare with the last observation",
                    "Report a meaningful change",
                  ]
                : input.kind === "finance"
                  ? ["Validate transactions", "Calculate the summary", "Save your tracker"]
                  : [
                      "Understand the outcome",
                      "Plan the work",
                      "Use connected tools",
                      "Return a result",
                    ];
    const parentTaskId =
      typeof input.input.parentTaskId === "string" && input.input.parentTaskId.trim().length > 0
        ? input.input.parentTaskId.trim()
        : undefined;
    const parentTask = parentTaskId
      ? await this.db.get<AgentTask>(owner, "tasks", parentTaskId)
      : null;
    if (parentTaskId) {
      await this.specCancel.assertNotCancelled(owner, parentTaskId);
    }
    const parentNode = parentTaskId
      ? await this.specCancel.getTaskTreeNode(owner, parentTaskId)
      : null;
    const rootTaskId =
      (typeof input.input.rootTaskId === "string" && input.input.rootTaskId.trim().length > 0
        ? input.input.rootTaskId.trim()
        : undefined) ??
      parentNode?.rootTaskId ??
      parentTask?.rootTaskId ??
      parentTaskId ??
      id;
    const rootTask =
      rootTaskId !== id && rootTaskId !== parentTaskId
        ? await this.db.get<AgentTask>(owner, "tasks", rootTaskId)
        : null;
    const rootNode =
      rootTaskId !== id && rootTaskId !== parentTaskId
        ? await this.specCancel.getTaskTreeNode(owner, rootTaskId)
        : null;
    const requestedReliabilityMode: ReliabilityMode | undefined =
      input.reliabilityMode ??
      (input.input.reliabilityMode === "strict" || input.input.reliabilityMode === "legacy"
        ? input.input.reliabilityMode
        : undefined);
    const parentReliabilityMode: ReliabilityMode | undefined =
      parentNode?.reliabilityMode === "strict"
        ? "strict"
        : parentTask
          ? resolveReliabilityMode(this.config, parentTask)
          : parentNode?.reliabilityMode;
    const rootReliabilityMode: ReliabilityMode | undefined =
      rootNode?.reliabilityMode === "strict"
        ? "strict"
        : rootTask
          ? resolveReliabilityMode(this.config, rootTask)
          : rootNode?.reliabilityMode;
    const reliabilityMode = resolveNewTaskReliabilityMode(
      this.config,
      requestedReliabilityMode,
      parentReliabilityMode,
      rootReliabilityMode,
    );
    const nodeDepth = parentNode
      ? parentNode.depth + 1
      : parentTaskId
        ? typeof input.input.parentDepth === "number"
          ? input.input.parentDepth + 1
          : 1
        : 0;
    const parentSpecRevision =
      typeof input.input.parentSpecRevision === "number"
        ? input.input.parentSpecRevision
        : parentTask
          ? (parentTask.specRevision ?? 1)
          : undefined;
    const task: AgentTask = {
      id,
      title: input.title ?? input.prompt.slice(0, 90),
      prompt: input.prompt,
      kind: input.kind,
      goalId: input.goalId,
      milestoneId: input.milestoneId,
      status: held || goal?.status === "paused" ? "paused" : "queued",
      plan: titles.map((title, i) => ({ id: String(i), title, status: "pending" })),
      evidence: [],
      input: {
        ...input.input,
        ...(input.brief ? { brief: input.brief } : {}),
        ...(parentSpecRevision !== undefined ? { parentSpecRevision } : {}),
        ...(reliabilityMode === "strict" && input.input.reliabilityMode === "legacy"
          ? { reliabilityMode: "strict" }
          : {}),
      },
      state: {
        connectionId: (await this.workspace.connection(owner))?.id ?? null,
        ...(held && input.kind === "monitor" ? { initializingMonitor: true } : {}),
      },
      createdAt: date(),
      updatedAt: date(),
      attempts: 0,
      runCount: 0,
      resumeCount: 0,
      retryCount: 0,
      specRevision: 1,
      leaseFence: 0,
      rootTaskId,
      ...(parentTaskId ? { parentTaskId } : {}),
      cancelRequestedAt: null,
      failureCount: 0,
      reworkCount: 0,
      reliabilityMode,
      leaseId: null,
      leaseUntil: null,
      artifactIds: [],
    };
    await this.ensure(owner);
    const saved = await this.db.transactionWithRetry(async (tx) => {
      if (parentTaskId) {
        await this.specCancel.assertNotCancelled(owner, parentTaskId, tx);
      }
      const inserted = await tx.insertIfAbsent(owner, "tasks", task);
      const current = inserted ?? (await tx.get<AgentTask>(owner, "tasks", id)) ?? task;
      await this.specCancel.registerTaskNode(owner, current, {
        rootTaskId,
        parentTaskId: parentTaskId ?? null,
        depth: nodeDepth,
        reliabilityMode: current.reliabilityMode ?? reliabilityMode,
        tx,
      });
      if (inserted && (current.reliabilityMode ?? reliabilityMode) === "strict") {
        if (!parentTaskId && input.input.budget && typeof input.input.budget === "object") {
          const budgetSpec = budgetLimitSpecSchema.parse(input.input.budget);
          await this.budget.initRootBudget(owner, current.id, budgetSpec, tx);
        } else if (parentTaskId) {
          await this.budget.registerChildNode(owner, rootTaskId, nodeDepth, tx);
        }
        if (input.input.budgetAllocation && typeof input.input.budgetAllocation === "object") {
          const alloc = input.input.budgetAllocation as Record<string, unknown>;
          await this.budget.allocateChildSlice(
            owner,
            {
              rootTaskId,
              taskId: current.id,
              parentTaskId: parentTaskId ?? null,
              depth: nodeDepth,
              tokens: typeof alloc.tokens === "number" ? alloc.tokens : undefined,
              costMicros: typeof alloc.costMicros === "number" ? alloc.costMicros : undefined,
              toolCalls: typeof alloc.toolCalls === "number" ? alloc.toolCalls : undefined,
            },
            tx,
          );
        }
      }
      return current;
    });
    if (
      this.config.continuityMode !== "legacy" &&
      !saved.input.schedule &&
      ["agent", "document", "finance", "plan"].includes(saved.kind)
    ) {
      await this.ledger
        .recordChildSpawned(owner, {
          rootTaskId: saved.rootTaskId ?? saved.id,
          threadId: typeof saved.input.threadId === "string" ? saved.input.threadId : null,
          goal:
            typeof saved.input.ledgerGoal === "string"
              ? saved.input.ledgerGoal
              : (parentTask?.title ?? rootTask?.title ?? saved.title),
          taskId: saved.id,
          title: saved.title,
          profile: typeof saved.input.profile === "string" ? saved.input.profile : saved.kind,
          status: saved.status,
          specRevision:
            typeof saved.input.parentSpecRevision === "number"
              ? saved.input.parentSpecRevision
              : (saved.specRevision ?? 1),
        })
        .catch(() => undefined);
    }
    if (saved.status === "queued") this.worker.wake();
    return saved;
  }
  async createSchedule(owner: string, raw: ScheduleReminderInput, idempotencyKey?: string) {
    const id = idempotencyKey ? hash(`schedule:${idempotencyKey}`) : randomUUID();
    const spec = buildScheduleSpec(raw, id);
    const task = await this.createTask(
      owner,
      {
        kind: "agent",
        title: spec.title,
        prompt: spec.prompt,
        input: {
          schedule: spec,
          runWithModel: raw.runWithModel === true,
          profile: "schedule",
        },
      },
      `schedule:${id}`,
      true,
    );
    await this.db.compareAndSwap(
      owner,
      "tasks",
      task.id,
      { status: "paused" },
      { status: "scheduled", nextRunAt: spec.nextRunAt },
    );
    this.worker.wake();
    return (await this.db.get<AgentTask>(owner, "tasks", task.id)) ?? task;
  }
  async reviseTaskSpec(owner: string, id: string, raw: unknown) {
    const parsed = reviseTaskSpecInputSchema.parse(raw);
    const result = await this.specCancel.reviseTaskSpec(owner, id, parsed);
    for (const affectedId of result.affectedTaskIds) {
      this.worker.abort(affectedId);
    }
    for (const cancelledId of result.cancelledTaskIds) {
      const child = await this.db.get<AgentTask>(owner, "tasks", cancelledId);
      if (child?.actionId) {
        const proposal = await this.db.get<ActionProposal>(owner, "actions", child.actionId);
        if (proposal?.status === "awaiting_review") {
          await this.actions
            .decide(owner, proposal.id, proposal.hash, "deny")
            .catch(() => undefined);
        }
      }
    }
    if (this.config.continuityMode !== "legacy") {
      const rootTaskId = result.task.rootTaskId ?? result.task.id;
      const newRev = result.revision.revision;
      await this.inbox.markStaleBySpecRevision(owner, rootTaskId, newRev).catch(() => undefined);
      await this.ledger
        .advanceSpecRevision(owner, {
          rootTaskId,
          newSpecRevision: newRev,
          invalidatedTaskIds: result.revision.diff.invalidatedChildTaskIds,
          cancelledTaskIds: result.cancelledTaskIds,
          goal: result.task.title,
          reason: parsed.reason,
        })
        .catch(() => undefined);
    }
    if (result.task.status === "queued") this.worker.wake();
    return result;
  }

  /** Read-only recovery projection for reopening a closed chat thread (no frontend memory state). */
  async getThreadContinuitySnapshot(
    owner: string,
    threadId?: string,
  ): Promise<ThreadContinuityRecoverySummary> {
    const resolvedThreadId =
      threadId?.trim() || (await this.threads.ensureMainThread(owner)).threadId;
    return this.ledger.buildRecoverySummary(owner, resolvedThreadId, this.inbox);
  }

  async cancelTask(
    owner: string,
    id: string,
    options: { requestedBy?: string; reason?: string } = {},
  ) {
    const result = await this.specCancel.requestCancellation(owner, id, options);
    for (const affectedId of result.affectedTaskIds) {
      this.worker.abort(affectedId);
      const node = await this.db.get<AgentTask>(owner, "tasks", affectedId);
      if (!node) continue;
      if (node.kind === "monitor" && node.input.monitorId) {
        await this.db.compareAndSwap(
          owner,
          "monitors",
          String(node.input.monitorId),
          {},
          { status: "stopped", nextCheckAt: date() },
        );
      }
      if (node.actionId) {
        const proposal = await this.db.get<ActionProposal>(owner, "actions", node.actionId);
        if (proposal?.status === "awaiting_review") {
          await this.actions.decide(owner, proposal.id, proposal.hash, "deny");
        }
      }
      await this.db.put(owner, "run-events", {
        id: randomUUID(),
        taskId: affectedId,
        kind: "status",
        date: date(),
        title: `Task ${node.status}`,
        detail: options.reason ?? "Changed by you",
      });
    }
    return result;
  }

  async getTaskReliability(owner: string, id: string) {
    return this.specCancel.getTaskReliabilitySnapshot(owner, id, this.breaker);
  }

  async reconcileTaskOperations(owner: string, id: string) {
    const result = await this.operations.reconcileTaskOperations(owner, id);
    if (result.task.status === "queued") this.worker.wake();
    return result;
  }

  async control(owner: string, id: string, action: "pause" | "resume" | "cancel" | "retry") {
    const task = await this.getTask(owner, id);
    if (action === "cancel") {
      const cancelled = await this.cancelTask(owner, id, {
        requestedBy: "user",
        reason: "Stopped by you.",
      });
      return cancelled.task;
    }
    if (action === "retry") {
      await this.operations.assertNoFrozenOperations(owner, id);
    }
    if (action === "resume" || action === "retry") {
      await this.specCancel.assertNotCancelled(owner, id);
    }
    if (action === "retry" && task.status !== "failed")
      throw new AppError("Only failed tasks can be retried", 409);
    if (action === "resume" && task.status !== "paused")
      throw new AppError("Only paused tasks can be resumed", 409);
    if (action === "pause" && (terminal.has(task.status) || task.status === "paused")) return task;
    if (task.kind === "monitor" && action === "resume") {
      // Both UI entry points must activate the monitor before a worker can claim its task.
      await this.controlMonitor(owner, String(task.input.monitorId), "resume");
      const resumed = await this.getTask(owner, id);
      await this.db.put(owner, "run-events", {
        id: randomUUID(),
        taskId: id,
        kind: "status",
        date: date(),
        title: `Task ${resumed.status}`,
        detail: "Changed by you",
      });
      return resumed;
    }
    const status = action === "pause" ? "paused" : task.actionId ? "waiting_approval" : "queued";
    if (action === "retry" && task.actionId) {
      const a = await this.db.get<ActionProposal>(owner, "actions", task.actionId);
      if (a && a.status !== "succeeded")
        throw new AppError(
          "Check the reviewed action before retrying; its outcome may be uncertain. Start a new task when reconciled.",
          409,
        );
    }
    const { pendingClaimKind: _prevClaim, ...cleanState } = task.state;
    const nextPendingClaimKind =
      action === "retry"
        ? "retry"
        : action === "resume" && (task.runCount ?? task.attempts) > 0
          ? "resume"
          : undefined;
    const nextState = nextPendingClaimKind
      ? { ...cleanState, pendingClaimKind: nextPendingClaimKind }
      : Object.hasOwn(task.state, "pendingClaimKind")
        ? cleanState
        : undefined;
    const updated = await this.db.transactionWithRetry(async (tx) => {
      if (action === "resume" || action === "retry") {
        const intent = await this.specCancel.getCancelIntent(owner, id, tx);
        if (intent) throw new TaskCancelledError(id, intent.reason);
      }
      const next = await tx.compareAndSwap<AgentTask>(
        owner,
        "tasks",
        id,
        { status: task.status, leaseId: task.leaseId ?? null },
        {
          status,
          leaseId: null,
          leaseUntil: null,
          error: null,
          updatedAt: date(),
          ...(nextState ? { state: nextState } : {}),
          result: action === "pause" ? "Paused. Resume when you're ready." : "",
        },
      );
      if (next) {
        await tx.rawQuery(
          `UPDATE task_tree_nodes SET status = $3, updated_at = $4::timestamptz WHERE owner = $1 AND task_id = $2`,
          [owner, id, status, date()],
        );
      }
      return next;
    });
    if (!updated) throw new AppError("Task changed; refresh and try again", 409);
    this.worker.abort(id);
    if (task.kind === "monitor")
      await this.db.compareAndSwap(
        owner,
        "monitors",
        String(task.input.monitorId),
        {},
        {
          status: action === "pause" ? "paused" : "active",
          nextCheckAt: date(),
          // Clearing the error fences out a failure reconcile that read the task before this.
          ...(action === "resume" || action === "retry" ? { error: null } : {}),
        },
      );
    await this.db.put(owner, "run-events", {
      id: randomUUID(),
      taskId: id,
      kind: "status",
      date: date(),
      title: `Task ${status}`,
      detail: "Changed by you",
    });
    if (status === "queued" || status === "waiting_approval") this.worker.wake();
    return updated;
  }
  async answer(
    owner: string,
    id: string,
    answer: string,
    fields?: Record<string, string | boolean>,
  ) {
    await this.specCancel.assertNotCancelled(owner, id);
    const task = await this.getTask(owner, id);
    if (task.status !== "waiting_input")
      throw new AppError("This task is not waiting for input", 409);
    // Each run starts fresh, so keep every reply with its question, not just the latest.
    const { answer: _latest, pendingClaimKind: _prevClaim, ...state } = task.state;
    const answers = [
      ...taskAnswers(task.state),
      { ...(task.question ? { question: task.question } : {}), answer },
    ];
    const next = await this.db.transactionWithRetry(async (tx) => {
      const intent = await this.specCancel.getCancelIntent(owner, id, tx);
      if (intent) throw new TaskCancelledError(id, intent.reason);
      const updated = await tx.compareAndSwap<AgentTask>(
        owner,
        "tasks",
        id,
        { status: "waiting_input" },
        {
          status: "queued",
          question: null,
          input: { ...task.input, ...(fields ? { fields } : {}) },
          state: { ...state, answers, pendingClaimKind: "resume" },
          updatedAt: date(),
        },
      );
      if (updated) {
        await tx.rawQuery(
          `UPDATE task_tree_nodes SET status = 'queued', updated_at = $3::timestamptz WHERE owner = $1 AND task_id = $2`,
          [owner, id, date()],
        );
      }
      return updated;
    });
    if (!next) throw new AppError("Task changed; refresh and try again", 409);
    this.worker.wake();
    return next;
  }
  /** Answer a `waiting_input` question, or attach steering guidance to a `paused` task and resume it. */
  async steerTask(owner: string, id: string, message: string) {
    await this.specCancel.assertNotCancelled(owner, id);
    const task = await this.getTask(owner, id);
    if (task.status === "waiting_input") {
      return this.answer(owner, id, message);
    }
    if (task.status === "paused") {
      const { answer: _latest, pendingClaimKind: _prevClaim, ...state } = task.state;
      const answers = [
        ...taskAnswers(task.state),
        { question: "Parent steering instruction", answer: message },
      ];
      const hasRun = (task.runCount ?? task.attempts) > 0;
      const next = await this.db.transactionWithRetry(async (tx) => {
        const intent = await this.specCancel.getCancelIntent(owner, id, tx);
        if (intent) throw new TaskCancelledError(id, intent.reason);
        const updated = await tx.compareAndSwap<AgentTask>(
          owner,
          "tasks",
          id,
          { status: "paused" },
          {
            status: "queued",
            state: { ...state, answers, ...(hasRun ? { pendingClaimKind: "resume" } : {}) },
            updatedAt: date(),
          },
        );
        if (updated) {
          await tx.rawQuery(
            `UPDATE task_tree_nodes SET status = 'queued', updated_at = $3::timestamptz WHERE owner = $1 AND task_id = $2`,
            [owner, id, date()],
          );
        }
        return updated;
      });
      if (!next) throw new AppError("Task changed; refresh and try again", 409);
      this.worker.wake();
      return next;
    }
    throw new AppError(
      `Task is currently "${task.status}". Pause it first with control_task before sending steering instructions.`,
      409,
    );
  }
  async createGoal(owner: string, raw: unknown, id?: string) {
    const input = goalInputSchema.parse(raw);
    const goal: Goal = {
      id: id ?? randomUUID(),
      title: input.title,
      description: input.description,
      category: input.category,
      status: "active",
      milestones: input.milestones.map((title) => ({ id: randomUUID(), title, done: false })),
      createdAt: date(),
    };
    await this.db.insertIfAbsent(owner, "goals", goal);
    return (await this.db.get<Goal>(owner, "goals", goal.id)) ?? goal;
  }
  async updateGoal(
    owner: string,
    id: string,
    patch: { status?: Goal["status"]; milestones?: Goal["milestones"] },
  ) {
    const saved = await this.db.compareAndSwap<Goal>(owner, "goals", id, {}, patch);
    if (!saved) throw new AppError("Goal not found", 404);
    if (patch.status === "paused")
      for (const task of await this.db.listByGoalId<AgentTask>(owner, "tasks", id))
        if (!terminal.has(task.status) && task.status !== "paused")
          await this.control(owner, task.id, "pause");
    return saved;
  }
  async setMilestoneDone(owner: string, goalId: string, milestoneId: string, done: boolean) {
    const saved = await this.db.setMilestoneDone<Goal>(owner, goalId, milestoneId, done);
    if (!saved) throw new AppError("Goal or milestone not found", 404);
    return saved;
  }
  async createMonitor(owner: string, raw: unknown, idempotencyKey?: string) {
    const input = monitorInputSchema.parse(raw);
    const url = new URL(input.url);
    if (url.protocol === "sample:" && this.config.mode !== "sample")
      throw new AppError("Sample sources are unavailable in live workspaces", 422);
    if (!["https:", "http:", "sample:"].includes(url.protocol) || url.username || url.password)
      throw new AppError("Use a public HTTP(S) page", 422);
    if (url.protocol === "sample:" && input.url !== "sample://availability")
      throw new AppError("Unknown sample source", 422);
    const id = idempotencyKey ? hash(`monitor:${idempotencyKey}`) : randomUUID();
    const existing = await this.db.get<Monitor>(owner, "monitors", id);
    if (existing) {
      await this.activateMonitor(owner, existing);
      return existing;
    }
    const task = await this.createTask(
      owner,
      {
        kind: "monitor",
        title: input.title,
        prompt: `Watch ${input.url} for ${input.condition}${input.value ? `: ${input.value}` : ""}`,
        input: { monitorId: id },
      },
      `monitor:${id}`,
      true,
    );
    const monitor: Monitor = {
      id,
      taskId: task.id,
      ...input,
      status: "active",
      nextCheckAt: date(),
      checks: 0,
    };
    await this.db.insertIfAbsent(owner, "monitors", monitor);
    await this.activateMonitor(owner, monitor);
    return monitor;
  }
  private async activateMonitor(owner: string, monitor: Monitor) {
    if (monitor.status !== "active") return null;
    const task = await this.getTask(owner, monitor.taskId);
    if (task.status !== "paused") return null;
    if (task.state.resumingMonitor) {
      const { pendingClaimKind: _prevClaim, ...cleanState } = task.state;
      const hasRun = (task.runCount ?? task.attempts) > 0;
      const resumed = await this.db.compareAndSwap(
        owner,
        "tasks",
        task.id,
        { status: "paused", state: { resumingMonitor: true } },
        {
          status: "queued",
          nextRunAt: date(),
          leaseId: null,
          leaseUntil: null,
          error: null,
          state: {
            ...cleanState,
            resumingMonitor: false,
            failures: 0,
            notice: null,
            ...(hasRun ? { pendingClaimKind: "resume" } : {}),
          },
        },
      );
      if (resumed) this.worker.wake();
      return resumed;
    }
    if (!task.state.initializingMonitor) return null;
    const initialized = await this.db.compareAndSwap(
      owner,
      "tasks",
      task.id,
      { status: "paused", attempts: 0, state: { initializingMonitor: true } },
      {
        status: "queued",
        state: { ...task.state, initializingMonitor: false },
      },
    );
    if (initialized) this.worker.wake();
    return initialized;
  }
  async controlMonitor(owner: string, id: string, action: "pause" | "resume" | "stop" | "check") {
    const monitor = await this.db.get<Monitor>(owner, "monitors", id);
    if (!monitor) throw new AppError("Monitor not found", 404);
    if (monitor.status === "stopped" && action !== "stop")
      throw new AppError("Create a new watch to restart this stopped monitor", 409);
    if (action === "pause" || action === "stop") {
      const status = action === "pause" ? "paused" : "stopped";
      const saved = await this.db.compareAndSwap<Monitor>(
        owner,
        "monitors",
        id,
        {},
        { status, nextCheckAt: date() },
      );
      const task = await this.getTask(owner, monitor.taskId);
      await this.control(owner, task.id, action === "pause" ? "pause" : "cancel");
      return saved ?? monitor;
    }
    let monitorStatus = monitor.status;
    for (let attempt = 0; attempt < 2; attempt++) {
      const task = await this.getTask(owner, monitor.taskId);
      if (task.status === "cancelled") break;
      if (task.status === "paused") {
        // Mark the paused task before activating the monitor so no worker can claim it in between.
        const marked = await this.db.compareAndSwap(
          owner,
          "tasks",
          task.id,
          { status: "paused", leaseId: task.leaseId ?? null },
          { state: { ...task.state, resumingMonitor: true } },
        );
        if (!marked) break;
        const activated = await this.db.compareAndSwap<Monitor>(
          owner,
          "monitors",
          id,
          { status: monitor.status },
          { status: "active", nextCheckAt: date(), error: null },
        );
        const saved = activated ?? (await this.db.get<Monitor>(owner, "monitors", id));
        if (saved?.status === "active" && (await this.activateMonitor(owner, saved))) return saved;
        const unmarked = await this.db.compareAndSwap(
          owner,
          "tasks",
          task.id,
          { status: "paused", state: { resumingMonitor: true } },
          { state: { ...task.state, resumingMonitor: false } },
        );
        // Another request or maintenance may have finished this resume first.
        if (!unmarked && saved?.status === "active") {
          const latest = await this.getTask(owner, task.id);
          if (["queued", "running", "scheduled"].includes(latest.status)) return saved;
        }
        if (activated)
          await this.db.compareAndSwap(
            owner,
            "monitors",
            id,
            { status: "active" },
            { status: monitor.status, error: monitor.error ?? null },
          );
        break;
      }
      // Only activate the monitor we read, so a concurrent stop is never undone.
      const saved = await this.db.compareAndSwap<Monitor>(
        owner,
        "monitors",
        id,
        { status: monitorStatus },
        { status: "active", nextCheckAt: date() },
      );
      if (!saved) break;
      monitorStatus = "active";
      this.worker.abort(task.id);
      const { pendingClaimKind: _prevClaim, ...cleanState } = task.state;
      const hasRun = (task.runCount ?? task.attempts) > 0;
      const queued = await this.db.compareAndSwap(
        owner,
        "tasks",
        task.id,
        // updatedAt fences out a whole run finishing in between, which would move the baseline.
        { status: task.status, leaseId: task.leaseId ?? null, updatedAt: task.updatedAt },
        {
          status: "queued",
          nextRunAt: date(),
          leaseId: null,
          leaseUntil: null,
          error: null,
          state: {
            ...cleanState,
            failures: 0,
            notice: null,
            ...(hasRun ? { pendingClaimKind: "resume" } : {}),
          },
        },
      );
      if (queued) {
        this.worker.wake();
        return saved;
      }
    }
    throw new AppError("The watch changed while updating. Try again.", 409);
  }
  async refreshIdeas(owner: string) {
    const w = await this.workspace.snapshot(owner);
    const sentIds = new Set(
      w.mail.filter((mail) => /^Sent\b/i.test(mail.label)).map((mail) => mail.id),
    );
    const completedSources = new Set(
      (await this.db.listByStatus<AgentTask>(owner, "tasks", "succeeded"))
        .filter((task) => typeof task.input.messageId === "string")
        .map((task) => `${task.kind}:${task.input.messageId}`),
    );
    const obsolete = (kind: AgentTask["kind"], messageId: unknown) =>
      typeof messageId === "string" &&
      (sentIds.has(messageId) || completedSources.has(`${kind}:${messageId}`));
    // Retire earlier suggestions as well as preventing new duplicates. A concurrent
    // acceptance wins its own compare-and-swap and is never overwritten here.
    for (const idea of await this.db.listByStatus<Idea>(owner, "ideas", "new"))
      if (obsolete(idea.kind, idea.input.messageId))
        await this.db.compareAndSwap(
          owner,
          "ideas",
          idea.id,
          { status: "new" },
          { status: "dismissed" },
        );
    for (const mail of w.mail
      .filter(
        (m) =>
          !obsolete("document", m.id) &&
          m.attachments.length &&
          /form|permission|complete|fill|sign/i.test(`${m.subject} ${m.body}`),
      )
      .slice(0, 5)) {
      const id = hash(`document:${mail.id}:${mail.body}`);
      const idea: Idea = {
        id,
        title: `I can help with ${mail.subject}`,
        reason: `${mail.sender} sent a document that may need your attention. I can prepare it and a reply for your review.`,
        evidence: [this.mailEvidence(mail)],
        prompt: `Help complete the PDF from “${mail.subject}” and prepare a reply for review.`,
        kind: "document",
        input: { messageId: mail.id },
        status: "new",
        createdAt: date(),
      };
      await this.db.insertIfAbsent(owner, "ideas", idea);
    }
    for (const mail of w.mail
      .filter(
        (m) =>
          !obsolete("agent", m.id) &&
          /coffee|meet|available|schedule/i.test(`${m.subject} ${m.body}`),
      )
      .slice(0, 5)) {
      await this.db.insertIfAbsent(owner, "ideas", {
        id: hash(`coordination:${mail.id}`),
        title: `I can help coordinate ${mail.subject}`,
        reason: `${mail.sender} mentioned getting together. I can check your calendar and prepare a response for review.`,
        evidence: [this.mailEvidence(mail)],
        prompt: `Review the email “${mail.subject}”, check my calendar, and propose a next step. Ask me about missing preferences before preparing a reply.`,
        kind: "agent",
        input: { messageId: mail.id },
        status: "new",
        createdAt: date(),
      } satisfies Idea);
    }
    for (const goal of await this.db.listByStatus<Goal>(owner, "goals", "active"))
      if (!goal.milestones.length) {
        const id = hash(`goal:${goal.id}:${goal.description}`);
        await this.db.insertIfAbsent(owner, "ideas", {
          id,
          title: `Let's make a plan for ${goal.title}`,
          reason: "This goal has no milestones yet. A concrete plan will give it a next step.",
          evidence: [{ id: goal.id, kind: "user", title: goal.title, excerpt: goal.description }],
          prompt: `Create an actionable plan for ${goal.title}. ${goal.description}`,
          kind: "plan",
          input: { goalId: goal.id },
          status: "new",
          createdAt: date(),
        } satisfies Idea);
      }
    await this.ensure(owner);
    await this.db.compareAndSwap(owner, "agent-settings", "identity", {}, { lastIdeasAt: date() });
    return this.db.list<Idea>(owner, "ideas");
  }
  async decideIdea(owner: string, id: string, action: "accept" | "dismiss", prompt?: string) {
    let idea = await this.db.get<Idea>(owner, "ideas", id);
    if (!idea) throw new AppError("Idea not found", 404);
    if (idea.status === "dismissed" || (idea.status === "accepted" && action === "dismiss"))
      return idea;
    if (action === "dismiss")
      return this.db.compareAndSwap<Idea>(
        owner,
        "ideas",
        id,
        { status: "new" },
        { status: "dismissed" },
      );
    if (idea.status === "new") {
      // A task already working on (or done with) the same email is opened instead of copied.
      const { kind, input } = idea;
      const handling =
        typeof input.messageId === "string"
          ? (await this.db.list<AgentTask>(owner, "tasks")).find(
              (task) =>
                task.kind === kind &&
                task.input.messageId === input.messageId &&
                task.status !== "failed" &&
                task.status !== "cancelled",
            )
          : undefined;
      if (handling)
        return (
          (await this.db.compareAndSwap<Idea>(
            owner,
            "ideas",
            id,
            { status: "new" },
            { status: "accepted", taskId: handling.id },
          )) ?? this.db.get<Idea>(owner, "ideas", id)
        );
      const claimed = await this.db.compareAndSwap<Idea>(
        owner,
        "ideas",
        id,
        { status: "new" },
        {
          status: "accepted",
          taskId: hash(`task:idea:${id}`),
          prompt: prompt ?? idea.prompt,
        },
      );
      idea = claimed ?? (await this.db.get<Idea>(owner, "ideas", id));
      if (idea?.status !== "accepted") return idea;
    }
    if (idea.taskId && (await this.db.get(owner, "tasks", idea.taskId))) return idea;
    const goalId =
      typeof idea.input.goalId === "string"
        ? idea.input.goalId
        : (
            await this.createGoal(
              owner,
              { title: idea.title, description: idea.reason },
              hash(`idea-goal:${id}`),
            )
          ).id;
    const task = await this.createTask(
      owner,
      {
        title: idea.title,
        prompt: idea.prompt,
        kind: idea.kind,
        input: idea.input,
        goalId,
      },
      `idea:${id}`,
    );
    await this.db.compareAndSwap(
      owner,
      "ideas",
      id,
      { status: "new" },
      { status: "accepted", taskId: task.id },
    );
    return this.db.get<Idea>(owner, "ideas", id);
  }
  async notify(owner: string, title: string, body: string, taskId?: string, key?: string) {
    const value: AgentNotification = {
      id: key ? hash(key) : randomUUID(),
      taskId,
      title,
      body,
      createdAt: date(),
      read: false,
    };
    await this.db.insertIfAbsent(owner, "notifications", value);
  }
  mailEvidence(mail: Mail): Evidence {
    return { id: mail.id, kind: "mail", title: mail.subject, excerpt: mail.body.slice(0, 400) };
  }
  async artifact(
    owner: string,
    task: AgentTask,
    kind: AgentArtifact["kind"],
    title: string,
    summary: string,
    data: Record<string, unknown>,
    key: string = kind,
  ) {
    const value: AgentArtifact = {
      id: hash(`${task.id}:${key}`),
      taskId: task.id,
      kind,
      title,
      summary,
      data,
      createdAt: date(),
    };
    await this.db.put(owner, "agent-artifacts", value);
    return value;
  }
  async prepare(
    owner: string,
    task: AgentTask,
    input: ProposalInput,
    key: string,
    context: TaskContext,
  ) {
    await context.guard();
    const connection = await this.workspace.connection(owner);
    if (connection?.id !== task.state.connectionId)
      throw new AppError(
        "Google connection changed during this task. Start a new task using the current account.",
        409,
      );
    const proposal = await this.actions.propose(owner, input, `${task.id}:${key}`, task.id);
    if (proposal.status === "succeeded") return proposal;
    if (proposal.status !== "awaiting_review" && proposal.status !== "executing")
      throw new AppError(
        `Reviewed action ${proposal.status}: ${proposal.error ?? "No further action was taken"}`,
        409,
      );
    try {
      await context.checkpoint({ actionId: proposal.id });
    } catch (error) {
      const current = await this.db.get<AgentTask>(owner, "tasks", task.id);
      if (
        proposal.status === "awaiting_review" &&
        (current?.status === "paused" || current?.status === "cancelled")
      )
        await this.actions.decide(owner, proposal.id, proposal.hash, "deny");
      throw error;
    }
    if (proposal.status === "awaiting_review")
      await context.event(
        "approval",
        proposal.title,
        `Review prepared for ${proposal.account ?? "the connected account"}`,
      );
    return proposal;
  }
  private async execute(
    owner: string,
    task: AgentTask,
    context: TaskContext,
  ): Promise<Partial<AgentTask>> {
    await context.event(
      "status",
      (task.runCount ?? task.attempts) === 1 ? "Started working" : "Resumed work",
      task.prompt,
    );
    if (task.actionId) {
      const action = await this.db.get<ActionProposal>(owner, "actions", task.actionId);
      if (!action) throw new Error("The linked review could not be found");
      if (action.status === "succeeded") {
        await context.event("result", "Approved action completed", action.result);
        if (task.kind === "document")
          return this.finish(task, context, action.result ?? "Reply completed");
        task = await context.checkpoint({
          state: { ...task.state, approvalResult: action.result },
          actionId: null,
        });
      } else if (action.status !== "awaiting_review" && action.status !== "executing")
        throw new Error(
          `Reviewed action ${action.status}: ${action.error ?? "No further action was taken"}`,
        );
      else return { status: "waiting_approval" };
    }
    if (task.kind === "proactive") return this.proactive.run(owner, task, context);
    if (task.kind === "feed") return this.feed.run(owner, task, context);
    if (task.input?.schedule) {
      await context.guard();
      let summary = task.prompt;
      if (task.input.runWithModel === true) {
        const subResult = await executeModelTask(this, owner, task, context);
        if (subResult.status === "waiting_input" || subResult.status === "waiting_approval") {
          return subResult;
        }
        summary = subResult.result ?? subResult.error ?? task.prompt;
      }
      await context.event("result", "Scheduled run completed", summary);
      return settleScheduleRun(task, summary);
    }
    if (task.kind === "interview") {
      await context.guard();
      const book = await this.interviews.sync(owner, String(task.state.connectionId), () =>
        context.guard(),
      );
      const unresolved =
        book.issues.length +
        book.items.reduce(
          (count, item) =>
            count + item.history.filter((change) => change.outcome === "needs_review").length,
          0,
        );
      await context.event(
        "result",
        "Interview inbox checked",
        `${book.items.length} interviews · ${unresolved} notices to review`,
      );
      return {
        status: "scheduled",
        nextRunAt: new Date(Date.now() + 60000).toISOString(),
        result: `${book.items.length} interviews · ${unresolved} notices to review`,
        plan: task.plan.map((step) => ({ ...step, status: "succeeded" })),
      };
    }
    if (task.kind === "document") return this.document(owner, task, context);
    if (task.kind === "monitor") {
      try {
        return await this.observe(owner, task, context);
      } catch (error) {
        if (error instanceof LostLeaseError || context.signal.aborted) throw error;
        await context.guard();
        const failures = Number(task.state.failures ?? 0) + 1;
        // Each streak of failures (after a success or a resume) gets its own alerts.
        const failureStreak = Number(task.state.failureStreak ?? 0) + (failures === 1 ? 1 : 0);
        const detail = error instanceof Error ? error.message : "Page check failed";
        const nextCheckAt = new Date(
          Date.now() + Math.min(60, 2 ** failures) * 60000,
        ).toISOString();
        await this.db.compareAndSwap(
          owner,
          "monitors",
          String(task.input.monitorId),
          { status: "active" },
          { error: detail, nextCheckAt },
        );
        await context.event(
          "error",
          failures >= 5 ? "Watch paused after repeated failures" : "Check failed; retry scheduled",
          detail,
        );
        return {
          status: failures >= 5 ? "paused" : "scheduled",
          error: detail,
          nextRunAt: nextCheckAt,
          state: {
            ...task.state,
            failures,
            resumingMonitor: false,
            failureStreak,
            notice: {
              title: "Watch needs attention",
              body: detail,
              key: `watch-error:${task.id}:${failureStreak}:${failures >= 5 ? "paused" : "retry"}`,
            },
          },
        };
      }
    }
    if (task.kind === "finance") {
      await context.event("step", "Analyzing the imported transactions");
      const csv = z.string().parse(task.input.csv);
      const data = analyzeSpending(csv);
      const artifact = await this.artifact(
        owner,
        task,
        "finance",
        "Spending tracker",
        `${data.count} transactions · ${data.spending.toFixed(2)} spent`,
        data,
      );
      task = await context.checkpoint({
        artifactIds: [artifact.id],
        evidence: [
          {
            id: task.id,
            kind: "user",
            title: "Your transaction CSV",
            excerpt: `${data.count} rows; ${data.period.from} through ${data.period.to}`,
          },
        ],
      });
      return this.finish(task, context, artifact.summary);
    }
    return executeModelTask(this, owner, task, context);
  }
  async finish(task: AgentTask, context: TaskContext, result: string) {
    await context.assertFresh("handoff");
    await context.event("result", "Work completed", result);
    return {
      status: "succeeded" as const,
      result,
      plan: task.plan.map((s) => ({ ...s, status: "succeeded" as const })),
    };
  }
  private summarizeRootGroupProgress(
    task: AgentTask,
    allTasks: readonly AgentTask[],
  ): SiblingProgress | null {
    const rootTaskId = task.rootTaskId;
    if (!rootTaskId) return null;
    const settledStatuses = new Set(["succeeded", "failed", "waiting_input", "cancelled"]);
    const group = allTasks.filter(
      (c) =>
        c.rootTaskId === rootTaskId && !(c.id === rootTaskId && c.input?.profile === "coordinator"),
    );
    const byId = new Map(group.map((t) => [t.id, t]));
    if (!(task.id === rootTaskId && task.input?.profile === "coordinator")) {
      byId.set(task.id, task);
    }
    const siblingsRaw = [...byId.values()].sort((a, b) => a.createdAt.localeCompare(b.createdAt));
    if (siblingsRaw.length < 2) return null;
    const parentTask = allTasks.find((t) => t.id === rootTaskId);
    const settled = siblingsRaw.filter((t) => settledStatuses.has(t.status)).length;
    const total = siblingsRaw.length;
    const pending = total - settled;
    return {
      groupId: rootTaskId,
      groupKind: "coordinator",
      ...(parentTask?.title ? { parentTitle: parentTask.title } : {}),
      total,
      settled,
      pending,
      allSettled: pending === 0,
      siblings: siblingsRaw.map((s) => {
        const body =
          s.status === "failed"
            ? (s.error ?? undefined)
            : s.status === "waiting_input"
              ? (s.question ?? undefined)
              : (s.result ?? undefined);
        return {
          shortId: s.id.slice(0, 8),
          profile: typeof s.input?.profile === "string" ? s.input.profile : "general",
          title: s.title,
          status: s.status,
          ...(body ? { summary: body.replace(/\s+/g, " ").trim().slice(0, 180) } : {}),
          unresolvedCount: 0,
        };
      }),
    };
  }
  async publishOutcome(owner: string, saved: AgentTask) {
    const task = await this.getTask(owner, saved.id);
    const deliveryCheck = await this.specCancel.verifyDeliveryBoundary(owner, saved, task);
    if (!deliveryCheck.allow) {
      await this.db.put(owner, "run-events", {
        id: randomUUID(),
        taskId: task.id,
        date: date(),
        kind: "status",
        title: "Stale delivery blocked",
        detail: deliveryCheck.reason ?? "Blocked by delivery spec/cancel gate",
      });
      if (this.config.continuityMode !== "legacy") {
        await this.inbox
          .markStaleBySpecRevision(owner, task.rootTaskId ?? task.id, task.specRevision ?? 1)
          .catch(() => undefined);
      }
      return;
    }
    if (task.status === "succeeded") {
      await this.notify(
        owner,
        task.title,
        task.result ?? "Work completed",
        task.id,
        `task-done:${task.id}`,
      );
      if (task.goalId && !task.milestoneId) {
        for (let attempt = 0; attempt < 8; attempt++) {
          const goal = await this.db.get<Goal>(owner, "goals", task.goalId);
          if (!goal || goal.milestones.some((m) => m.id === task.id)) break;
          if (
            await this.db.compareAndSwap(
              owner,
              "goals",
              goal.id,
              { milestones: goal.milestones },
              {
                milestones: [...goal.milestones, { id: task.id, title: task.title, done: true }],
              },
            )
          )
            break;
        }
      }
    } else if (task.status === "failed") {
      await this.notify(
        owner,
        "Task needs attention",
        task.error ?? task.title,
        task.id,
        `task-error:${task.id}:${task.attempts}`,
      );
    } else if (task.status === "waiting_input") {
      await this.notify(
        owner,
        "Your details are needed",
        task.question ?? task.title,
        task.id,
        `input:${task.id}:${hash(task.question ?? "")}`,
      );
    } else if (task.status === "waiting_approval") {
      await this.notify(
        owner,
        "Ready for your review",
        task.title,
        task.id,
        `review:${task.actionId}`,
      );
    }
    const notice = z
      .object({ title: z.string(), body: z.string(), key: z.string() })
      .safeParse(task.state.notice);
    if ((task.status === "scheduled" || (task.status === "paused" && task.error)) && notice.success)
      await this.notify(owner, notice.data.title, notice.data.body, task.id, notice.data.key);
    // A watch pauses after repeated failures only once that task outcome has committed.
    if (task.kind === "monitor" && task.status === "paused" && task.error)
      await this.db.compareAndSwap(
        owner,
        "monitors",
        String(task.input.monitorId),
        { status: "active", error: task.error },
        { status: "paused" },
      );
    // Hand settled Layer-2/Layer-3 outcomes through Durable Inbox + Attention Router (or legacy
    // direct handoff when `continuityMode === "legacy"`), keeping `reviewHandoff` as the single
    // interrupt-channel renderer.
    if (task.kind !== "proactive") {
      const hasExplicitRootGroup = Boolean(task.rootTaskId && task.rootTaskId !== task.id);
      const existingLedger =
        !hasExplicitRootGroup && task.rootTaskId && this.config.continuityMode !== "legacy"
          ? await this.ledger.get(owner, task.rootTaskId).catch(() => null)
          : null;
      const hasLedgerGroup = Boolean(
        existingLedger && existingLedger.done.length + existingLedger.waiting.length >= 2,
      );
      const hasGroup =
        typeof task.input.parentTaskId === "string" ||
        typeof task.input.fanoutGroupId === "string" ||
        hasExplicitRootGroup ||
        hasLedgerGroup;
      const allTasks = hasGroup ? await this.db.list<AgentTask>(owner, "tasks") : [];
      const siblingProgress = hasGroup
        ? (summarizeSiblingProgress(task, allTasks) ??
          (hasExplicitRootGroup || hasLedgerGroup
            ? this.summarizeRootGroupProgress(task, allTasks)
            : null))
        : null;
      const card = formatHandoffCard(task, {
        superseded: Boolean(task.state.supersededByTaskId),
        siblingProgress,
      });

      if (this.config.continuityMode === "legacy") {
        if (card) {
          const isPureReminder = Boolean(task.input.schedule) && task.input.runWithModel !== true;
          const reviewKey = `handoff-review:${task.id}:${task.status}:${task.attempts}`;
          const reviewed =
            !isPureReminder && task.status !== "cancelled"
              ? await this.reviewHandoff(owner, task, card, reviewKey, siblingProgress).catch(
                  () => null,
                )
              : null;
          if (reviewed === "duplicate") return;
          await this.threads
            .appendToMainChat(owner, {
              id: reviewed ? reviewKey : card.dedupeKey,
              content: reviewed ?? card.text,
              name: "handoff",
            })
            .catch(() => undefined);
        }
        return;
      }

      if (!card && task.status !== "waiting_approval") return;

      const isSchedule = Boolean(task.input.schedule);
      const isPureReminder = isSchedule && task.input.runWithModel !== true;
      const isSupersededOrCancelled =
        task.status === "cancelled" || Boolean(task.state.supersededByTaskId);
      const needsDecision = task.status === "waiting_input" || task.status === "waiting_approval";
      const hasPendingSiblings = Boolean(siblingProgress && !siblingProgress.allSettled);
      const isFinalOrStandalone = !hasPendingSiblings;
      const groupRootId =
        task.rootTaskId && task.rootTaskId !== task.id
          ? task.rootTaskId
          : (siblingProgress?.groupId ?? task.rootTaskId ?? task.id);
      const effectiveSpecRevision =
        typeof task.input.parentSpecRevision === "number"
          ? task.input.parentSpecRevision
          : (task.specRevision ?? 1);
      const isFinalSuccess = task.status === "succeeded" && isFinalOrStandalone;
      const finalDeliveryKey = isFinalSuccess
        ? buildFinalDeliveryKey(owner, groupRootId, effectiveSpecRevision)
        : undefined;
      const urgency: InboxUrgency =
        needsDecision || task.status === "failed"
          ? "high"
          : isSupersededOrCancelled || isPureReminder
            ? "low"
            : "normal";

      const runRecords = await this.transcripts.listByTask(owner, task.id).catch(() => []);
      const refs: string[] = [taskRef(task.id)];
      const latestRun = runRecords.at(-1);
      if (latestRun) refs.push(runRef(latestRun.id));
      for (const aid of task.artifactIds.slice(0, 5)) {
        refs.push(artifactRef(aid));
      }

      const summary =
        task.status === "waiting_approval"
          ? `[待确认审批] ${task.title}`
          : (card?.summary ?? task.result ?? task.title);
      const renderedFallback =
        task.status === "waiting_approval"
          ? `[待确认审批] ${task.title}\n请查看待审批操作并确认后再继续执行。`
          : (card?.text ?? summary);
      const itemDedupeKey =
        isFinalSuccess && !siblingProgress && finalDeliveryKey
          ? finalDeliveryKey
          : task.status === "waiting_approval"
            ? `approval:${task.id}:${task.actionId ?? task.attempts}:v${effectiveSpecRevision}`
            : `task:${task.id}:${task.status}:${task.attempts}:v${effectiveSpecRevision}`;

      const mainMeta = await this.db.get<{ threadId: string }>(
        owner,
        "conversation-settings",
        "main",
      );
      if (!isSchedule && ["agent", "document", "finance", "plan"].includes(task.kind)) {
        await this.ledger
          .syncChildOutcome(owner, {
            rootTaskId: groupRootId,
            threadId:
              typeof task.input.threadId === "string"
                ? task.input.threadId
                : (mainMeta?.threadId ?? null),
            taskId: task.id,
            title: task.title,
            profile: typeof task.input.profile === "string" ? task.input.profile : task.kind,
            status: task.status,
            summary,
            refs,
            blocker:
              task.status === "failed"
                ? (task.error ?? "执行失败")
                : task.status === "waiting_input"
                  ? (task.question ?? "需要补充信息")
                  : task.status === "waiting_approval"
                    ? "等待用户审批"
                    : undefined,
            specRevision: effectiveSpecRevision,
            isCoordinator: task.input.profile === "coordinator",
          })
          .catch(() => undefined);
      }
      const { event: inboxEvent, inserted } = await this.inbox.enqueue({
        owner,
        threadId: mainMeta?.threadId ?? null,
        rootTaskId: groupRootId,
        specRevision: effectiveSpecRevision,
        source: isSchedule ? "schedule" : "task",
        dedupeKey: itemDedupeKey,
        summary,
        refs,
        needsDecision,
        urgency,
        payload: {
          taskId: task.id,
          taskStatus: task.status,
          taskTitle: task.title,
          attempts: task.attempts,
          isPureReminder,
          cardDedupeKey: card?.dedupeKey ?? itemDedupeKey,
          renderedContent: renderedFallback,
          ...(finalDeliveryKey ? { finalDeliveryKey } : {}),
          ...(task.actionId ? { actionId: task.actionId } : {}),
        },
      });
      if (!inserted && inboxEvent.status !== "pending") {
        return;
      }

      const isUserActiveInChat = await this.inbox.isUserActiveInChat(owner, this.threads);
      const route = this.inbox.routeAttention(inboxEvent, {
        isUserActiveInChat,
        isFinalOrStandalone,
        hasPendingSiblings,
        isRoutineDigest: isSupersededOrCancelled,
      });

      if (route === "merge_next_turn") {
        return;
      }
      if (route === "fold_digest") {
        await this.inbox.markStatus(
          owner,
          inboxEvent.id,
          isSupersededOrCancelled ? "stale" : "folded",
        );
        return;
      }

      let finalInboxId: string | undefined;
      if (isFinalSuccess && finalDeliveryKey && siblingProgress?.allSettled) {
        const siblingRefs = [...refs];
        for (const candidate of allTasks) {
          if (candidate.id === task.id) continue;
          const inSameGroup =
            candidate.input?.parentTaskId === siblingProgress.groupId ||
            candidate.input?.fanoutGroupId === siblingProgress.groupId ||
            (hasExplicitRootGroup &&
              candidate.rootTaskId === groupRootId &&
              candidate.id !== groupRootId);
          if (inSameGroup) {
            siblingRefs.push(taskRef(candidate.id));
          }
        }
        const finalRow = await this.inbox.enqueue({
          owner,
          threadId: mainMeta?.threadId ?? null,
          rootTaskId: groupRootId,
          specRevision: effectiveSpecRevision,
          source: isSchedule ? "schedule" : "task",
          dedupeKey: finalDeliveryKey,
          summary: card?.summary ?? summary,
          refs: siblingRefs,
          needsDecision: false,
          urgency: "high",
          payload: {
            taskId: task.id,
            taskStatus: task.status,
            taskTitle: task.title,
            finalDeliveryKey,
            cardDedupeKey: card?.dedupeKey ?? finalDeliveryKey,
            renderedContent: renderedFallback,
            siblingCount: siblingProgress.total,
          },
        });
        if (!finalRow.inserted && finalRow.event.status !== "pending") {
          await this.inbox.markStatusIfPending(owner, inboxEvent.id, "merged");
          return;
        }
        finalInboxId = finalRow.event.id;
      }

      const reviewKey = `handoff-review:${task.id}:${task.status}:${task.attempts}`;
      const reviewed =
        card && !isPureReminder && !isSupersededOrCancelled
          ? await this.reviewHandoff(
              owner,
              task,
              card,
              reviewKey,
              siblingProgress,
              finalDeliveryKey,
            ).catch(() => null)
          : null;
      if (reviewed === "duplicate") {
        if (finalInboxId) {
          await this.inbox.markStatus(owner, finalInboxId, "delivered");
          await this.inbox.markRootPendingHandled(
            owner,
            groupRootId,
            effectiveSpecRevision,
            "merged",
            finalInboxId,
          );
        } else {
          await this.inbox.markStatus(owner, inboxEvent.id, "delivered");
        }
        return;
      }

      const messageId =
        finalDeliveryKey ??
        (task.status === "waiting_approval"
          ? itemDedupeKey
          : reviewed
            ? reviewKey
            : (card?.dedupeKey ?? itemDedupeKey));

      await this.threads
        .appendToMainChat(owner, {
          id: messageId,
          content: reviewed ?? renderedFallback,
          name: "handoff",
        })
        .catch(() => undefined);

      if (finalInboxId) {
        await this.inbox.markStatus(owner, finalInboxId, "delivered");
        await this.inbox.markRootPendingHandled(
          owner,
          groupRootId,
          effectiveSpecRevision,
          "merged",
          finalInboxId,
        );
      } else {
        await this.inbox.markStatus(owner, inboxEvent.id, "delivered");
        if (siblingProgress?.allSettled || isFinalSuccess) {
          await this.inbox.markRootPendingHandled(
            owner,
            groupRootId,
            effectiveSpecRevision,
            "merged",
            inboxEvent.id,
          );
        }
      }
    }
  }
  private async reviewHandoff(
    owner: string,
    task: AgentTask,
    card: HandoffCard,
    reviewKey: string,
    siblingProgress?: SiblingProgress | null,
    finalDeliveryKey?: string,
  ): Promise<string | "duplicate" | null> {
    if (this.config.agentBackend !== "model") return null;
    const main = await this.threads.ensureMainThread(owner);
    const thread = await this.threads.getOrCreate(owner, main.threadId, "Main chat");
    if (
      thread.messages.some(
        (m) =>
          m.id === reviewKey ||
          m.id === card.dedupeKey ||
          (finalDeliveryKey !== undefined && m.id === finalDeliveryKey),
      )
    ) {
      return "duplicate";
    }
    const llmTarget = await this.userLlm.resolveForOwner(owner);
    if (!llmTarget) return null;
    const latestTasks = (await this.db.list<AgentTask>(owner, "tasks")).sort((a, b) =>
      b.updatedAt.localeCompare(a.updatedAt),
    );
    const reviewPrompt = buildHandoffReviewPrompt({
      task,
      card,
      recentMessages: thread.messages.slice(-6).map((m) => ({
        role: m.role,
        content: typeof m.content === "string" ? m.content : JSON.stringify(m.content ?? ""),
        ...("name" in m && typeof m.name === "string" ? { name: m.name } : {}),
      })),
      latestTasks: latestTasks.slice(0, 6),
      siblingProgress,
    });
    const readOnlyTools = [
      defineTool({
        name: "agent_status",
        description: "Read current tasks, goals, ideas and results (read-only verification).",
        parameters: z.object({}),
        execute: async () => this.snapshot(owner),
      }),
      defineTool({
        name: "recall_memory",
        description: "Check relevant user preferences/facts to verify freshness or conflicts.",
        parameters: z.object({
          query: z.string().trim().min(1).max(600),
          maxTokens: z.number().int().min(128).max(1200).optional(),
        }),
        execute: async ({ query, maxTokens }) =>
          this.memory.buildContext(owner, { query, maxTokens: maxTokens ?? 400 }),
      }),
      defineTool({
        name: "read_interviews",
        description: "Read current interview arrangements and evidence (read-only verification).",
        parameters: z.object({}),
        execute: async () => this.interviews.summary(owner),
      }),
    ];
    const reviewSystemPrompt =
      "You are Capyo's main-brain handoff reviewer. Verify background task reports against current conversation and state before informing the user. Read-only: never claim you executed external writes or spawned tasks.";
    let text = "";
    let runError: string | undefined;
    let lastUsage: Record<string, unknown> | undefined;
    let kernelUsage: { promptTokens: number; completionTokens: number } | undefined;
    if (isAgentKernelEnabled(this.config, "review")) {
      const handle = runAgent({
        trigger: {
          kind: "handoff_review",
          eventKey: reviewKey,
          owner,
          runId: randomUUID(),
          threadId: `review:${task.id}`,
          taskId: task.id,
          roleLabel: "handoff_reviewer",
        },
        contextSource: {
          load: async () => ({
            systemPrompt: reviewSystemPrompt,
            messages: [{ id: randomUUID(), role: "user", content: reviewPrompt }],
          }),
        },
        toolPolicy: {
          tools: readOnlyTools,
          allowedTools: new Set(readOnlyTools.map((t) => t.name)),
        },
        model: {
          modelSpec: llmTarget.modelSpec,
          adapterOverride: llmTarget.override,
          source: llmTarget.source,
        },
        budget: {
          maxSteps: 5,
          timeoutMs: 25_000,
        },
        outputTarget: {
          emit: (event) => this.emitKernelEvent(event),
        },
      });
      const result = await handle.promise;
      text = result.text;
      lastUsage = result.rawUsage;
      if (result.usage) {
        kernelUsage = {
          promptTokens: result.usage.promptTokens,
          completionTokens: result.usage.completionTokens,
        };
      }
      if (result.reason !== "completed") {
        runError = result.error ?? `Handoff review stopped with reason: ${result.reason}`;
      }
    } else {
      const reviewer = tanstackAgent({
        model: llmTarget.modelSpec,
        adapterOverride: llmTarget.override,
        maxSteps: 3,
        tools: readOnlyTools,
        allowedTools: new Set(readOnlyTools.map((t) => t.name)),
        roleLabel: "handoff_reviewer",
        prompt: reviewSystemPrompt,
      });
      await new Promise<void>((resolve, reject) => {
        const timeout = setTimeout(() => {
          reviewer.abortRun();
          reject(new Error("Handoff review timed out"));
        }, 25_000);
        reviewer
          .run({
            threadId: `review:${task.id}`,
            runId: randomUUID(),
            messages: [{ id: randomUUID(), role: "user", content: reviewPrompt }],
            state: {},
            tools: [],
            context: [],
            forwardedProps: {},
          })
          .subscribe({
            next: (event) => {
              if (
                (event.type === EventType.TEXT_MESSAGE_CHUNK ||
                  event.type === EventType.TEXT_MESSAGE_CONTENT) &&
                "delta" in event &&
                typeof event.delta === "string"
              ) {
                text += event.delta;
              }
              if (
                event.type === EventType.RUN_FINISHED &&
                "usage" in event &&
                event.usage &&
                typeof event.usage === "object"
              ) {
                lastUsage = event.usage as Record<string, unknown>;
              }
              if (event.type === EventType.RUN_ERROR && "message" in event) {
                runError = String(event.message);
              }
            },
            error: (err) => {
              clearTimeout(timeout);
              reject(err);
            },
            complete: () => {
              clearTimeout(timeout);
              resolve();
            },
          });
      });
    }
    const providerPrompt = Number(
      kernelUsage?.promptTokens ??
        lastUsage?.promptTokens ??
        lastUsage?.inputTokens ??
        lastUsage?.prompt_tokens ??
        0,
    );
    const providerCompletion = Number(
      kernelUsage?.completionTokens ??
        lastUsage?.completionTokens ??
        lastUsage?.outputTokens ??
        lastUsage?.completion_tokens ??
        0,
    );
    void this.userLlm
      .recordUsage(owner, {
        promptTokens:
          Number.isFinite(providerPrompt) && providerPrompt > 0
            ? providerPrompt
            : Math.max(1, Math.round(reviewPrompt.length / 4)),
        completionTokens:
          Number.isFinite(providerCompletion) && providerCompletion > 0
            ? providerCompletion
            : Math.max(0, Math.round(text.length / 4)),
        model: llmTarget.modelSpec,
        source: llmTarget.source,
      })
      .catch(() => undefined);
    if (runError) return null;
    const trimmed = text.trim();
    return trimmed.length > 0 ? trimmed : null;
  }
  private async document(
    owner: string,
    task: AgentTask,
    ctx: TaskContext,
  ): Promise<Partial<AgentTask>> {
    let source = task.state.source as { mail: Mail; fileId: string } | undefined;
    if (!source) {
      const w = await this.workspace.snapshot(owner);
      const mail = w.mail.find((m) => m.id === task.input.messageId);
      if (!mail) throw new Error("Choose a current email with a PDF attachment to start this task");
      const ref = mail.attachments[0];
      if (!ref) throw new Error("This email has no PDF attachment");
      await ctx.guard();
      let file: Artifact;
      try {
        file = await this.files.get(owner, ref);
      } catch (error) {
        if (!(error instanceof AppError && error.status === 404)) throw error;
        file = await this.workspace.importAttachment(owner, ref);
      }
      source = { mail, fileId: file.id };
      task = await ctx.checkpoint({
        state: { ...task.state, source },
        evidence: [this.mailEvidence(mail)],
        plan: task.plan.map((s, i) => ({ ...s, status: i === 0 ? "succeeded" : "pending" })),
      });
      await ctx.event("step", "Found the document", file.name);
    }
    const fields = z
      .record(z.string(), z.union([z.string(), z.boolean()]))
      .optional()
      .parse(task.input.fields);
    if (!fields || !Object.keys(fields).length) {
      const file = await this.files.get(owner, source.fileId);
      const names = file.fields
        ?.filter((f) => f.type !== "unsupported")
        .map((f) => f.name)
        .join(", ");
      if (!names)
        throw new Error(
          "This PDF has no supported fillable fields. Open it in Files to review it.",
        );
      return {
        status: "waiting_input",
        question: `Enter the form values you want to use. Supported fields: ${names}. The original PDF will stay intact.`,
        state: {
          ...task.state,
          source,
          missingFields: file.fields?.filter((f) => f.type !== "unsupported"),
        },
      };
    }
    let filledId = typeof task.state.filledId === "string" ? task.state.filledId : undefined;
    if (!filledId) {
      await ctx.guard();
      const filled = await this.files.fill(owner, source.fileId, fields, `document:${task.id}`);
      filledId = filled.id;
      task = await ctx.checkpoint({
        state: { ...task.state, source, filledId },
        artifactIds: [filledId],
        plan: task.plan.map((s, i) => ({ ...s, status: i <= 1 ? "succeeded" : "pending" })),
      });
      await ctx.event("step", "Saved a filled copy", filled.name);
    }
    const input: ProposalInput = {
      kind: "email.send",
      data: {
        to: [source.mail.from],
        cc: [],
        bcc: [],
        subject: /^re:/i.test(source.mail.subject)
          ? source.mail.subject
          : `Re: ${source.mail.subject}`,
        body:
          typeof task.input.reply === "string"
            ? task.input.reply
            : "Hello,\n\nPlease find the completed form attached.\n\nThank you.",
        attachmentIds: [filledId],
        threadId: source.mail.threadId,
        replyToMessageId: source.mail.id,
      },
    };
    const proposal = await this.prepare(owner, task, input, "document-reply", ctx);
    return {
      status: "waiting_approval",
      actionId: proposal.id,
      plan: task.plan.map((s, i) => ({
        ...s,
        status: i < 3 ? "succeeded" : i === 3 ? "waiting" : "pending",
      })),
    };
  }
  private async observe(
    owner: string,
    task: AgentTask,
    ctx: TaskContext,
  ): Promise<Partial<AgentTask>> {
    const monitor = await this.db.get<Monitor>(owner, "monitors", String(task.input.monitorId));
    if (!monitor) throw new Error("Monitor not found");
    if (monitor.status !== "active")
      return { status: monitor.status === "paused" ? "paused" : "cancelled" };
    let observation: { url: string; title: string; text: string; sessionId?: string };
    if (monitor.url === "sample://availability") {
      if (this.config.mode !== "sample") throw new Error("Sample source unavailable");
      const page = await this.db.get<{ text: string }>(owner, "sample-pages", "availability");
      observation = {
        url: monitor.url,
        title: "Sample dinner availability",
        text: page?.text ?? "No tables available. Check again later.",
      };
    } else {
      await ctx.guard();
      observation = await this.browser.observe(
        owner,
        monitor.url,
        typeof task.state.sessionId === "string" ? task.state.sessionId : undefined,
        ctx.signal,
      );
    }
    const text = observation.text.replace(/\s+/g, " ").trim();
    const currentHash = hash(text);
    const previousHash =
      typeof task.state.lastHash === "string" ? task.state.lastHash : monitor.lastHash;
    // Collapse whitespace in the watched text the same way as in the page text, so a
    // trailing space from a phone keyboard or a line break in the value still matches.
    const wanted = monitor.value.replace(/\s+/g, " ").trim().toLowerCase();
    const matched =
      monitor.condition === "change"
        ? Boolean(previousHash && previousHash !== currentHash)
        : monitor.condition === "contains"
          ? text.toLowerCase().includes(wanted)
          : this.matchesPrice(text, Number(monitor.value));
    const previouslyMatched = Boolean(task.state.matched);
    // For change watches, keep the page lines and a relative-time-free fingerprint of the whole text.
    const change = monitor.condition === "change";
    const lines = change ? pageLines(observation.text) : [];
    const timelessHash = change ? hash(withoutRelativeTimes(text)) : undefined;
    const savedPage =
      matched && change
        ? await this.db.get<MonitorPage>(owner, "monitor-pages", monitor.id)
        : undefined;
    // Saved lines can run ahead of a lost task outcome; use them only for the committed baseline.
    const baseline = savedPage?.hash === previousHash ? savedPage : undefined;
    // Only relative times changed anywhere on the page ("3 minutes ago"): keep watching quietly.
    const quiet = Boolean(baseline?.timelessHash && baseline.timelessHash === timelessHash);
    const shouldNotify =
      matched && !quiet && (monitor.condition === "change" || !previouslyMatched);
    const diff = baseline && shouldNotify ? diffPage(baseline.lines, lines) : undefined;
    // Empty when the change is past the saved lines; the alert then quotes the page instead.
    const changes = diff ? describePageDiff(diff) : "";
    // A notification-worthy observation is a new event, even when the page text is
    // identical to an earlier one (a change back to a seen state, or a condition that
    // cleared and reappeared). Commit its sequence with the outcome so publication
    // retries still deduplicate on the same saved notice key.
    const alertSequence = Number(task.state.alertSequence ?? 0) + (shouldNotify ? 1 : 0);
    const nextCheckAt = new Date(Date.now() + monitor.intervalMinutes * 60000).toISOString();
    await ctx.guard();
    // Worker lease is checked before each publication; monitor control also invalidates that lease.
    const savedMonitor = await this.db.compareAndSwap(
      owner,
      "monitors",
      monitor.id,
      { status: "active", checks: monitor.checks },
      {
        checks: monitor.checks + 1,
        lastCheckedAt: date(),
        lastHash: currentHash,
        lastValue: text.slice(0, 1000),
        nextCheckAt,
        error: null,
      },
    );
    if (!savedMonitor) throw new LostLeaseError();
    if (change)
      await this.db.put(owner, "monitor-pages", {
        id: monitor.id,
        hash: currentHash,
        timelessHash,
        lines,
      });
    await ctx.event(
      "observation",
      previousHash ? "Checked for changes" : "Saved the first observation",
      text.slice(0, 1000),
    );
    if (shouldNotify) {
      await ctx.guard();
      await ctx.event("result", "A meaningful change was found", changes || text.slice(0, 500));
      await this.proactive
        .onMonitorChanged(owner, {
          monitorId: monitor.id,
          title: monitor.title,
          url: observation.url,
          summary: changes || text.slice(0, 240),
          key: `monitor:${monitor.id}:${alertSequence}:${currentHash}`,
        })
        .catch(() => undefined);
    }
    const count = diff ? countPageDiff(diff) : "";
    return {
      status: "scheduled",
      nextRunAt: nextCheckAt,
      result: shouldNotify
        ? count
          ? `Change found: ${count}. A notification is ready.`
          : "Change found. A notification is ready."
        : "Watching. I'll check again on schedule.",
      state: {
        ...task.state,
        sessionId: observation.sessionId,
        lastHash: currentHash,
        resumingMonitor: false,
        matched,
        alertSequence,
        failures: 0,
        notice: shouldNotify
          ? {
              title: monitor.title,
              body: changes
                ? `Changed at ${observation.url}\n${changes}`
                : `Condition met at ${observation.url}: ${text.slice(0, 240)}`,
              key: `monitor:${monitor.id}:${alertSequence}:${currentHash}`,
            }
          : null,
      },
      error: null,
      evidence: [
        {
          id: monitor.id,
          kind: "web",
          title: observation.title,
          url: observation.url,
          excerpt: text.slice(0, 600),
        },
      ],
      plan: task.plan.map((s) => ({ ...s, status: "succeeded" })),
    };
  }
  private matchesPrice(text: string, threshold: number) {
    const matches = [...text.matchAll(/(?:\$|USD)\s*(\d+(?:,\d{3})*(?:\.\d{1,2})?)/g)];
    return matches.some((m) => Number(m[1].replace(/,/g, "")) < threshold);
  }
}
