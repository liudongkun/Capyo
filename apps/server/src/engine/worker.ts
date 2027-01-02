import { randomUUID } from "node:crypto";
import type { AgentTask, RunEvent, TaskClaimKind } from "../../../../packages/domain/src/agent.ts";
import type {
  ReliabilityBoundary,
  TaskRunStatus,
} from "../../../../packages/domain/src/reliability.ts";
import type { Store } from "../db.ts";
import { backgroundFailure } from "../log.ts";
import { type BudgetLedgerService, classifyTaskError } from "./reliability/budget.ts";
import {
  BudgetDeadlineExceededError,
  BudgetInsufficientError,
  formatUserFacingError,
  StaleRunError,
  TaskCancelledError,
} from "./reliability/errors.ts";
import type { OperationLedgerService } from "./reliability/operations.ts";
import { SpecCancelService } from "./reliability/spec-cancel.ts";

export class LostLeaseError extends Error {
  constructor() {
    super("Task was paused, cancelled or taken over by another worker");
    this.name = "LostLeaseError";
  }
}

export interface TaskContext {
  signal: AbortSignal;
  readonly runId: string;
  readonly leaseFence: number;
  readonly appliedRevision: number;
  guard(): Promise<void>;
  assertFresh(boundary: ReliabilityBoundary): Promise<void>;
  checkpoint(patch: Partial<AgentTask>): Promise<AgentTask>;
  event(kind: RunEvent["kind"], title: string, detail?: string): Promise<void>;
}

export type TaskHandler = (
  owner: string,
  task: AgentTask,
  context: TaskContext,
) => Promise<Partial<AgentTask>>;

function toTaskRunFinalStatus(status: string): TaskRunStatus {
  if (status === "failed") return "failed";
  if (status === "cancelled" || status === "cancelling") return "cancelled";
  if (status === "uncertain") return "uncertain";
  return "succeeded";
}

export class TaskWorker {
  private timer?: ReturnType<typeof setTimeout>;
  private activeLoop = false;
  private ticking = false;
  private stopping = false;
  private wakeRequested = false;
  private idleBackoffMs = 0;
  private lastScheduledDelayMs = 0;
  private active = new Map<string, AbortController>();
  // Tasks this worker has started and not yet settled, including ones still being claimed.
  private inFlight = new Set<string>();
  private readonly specCancel: SpecCancelService;
  private readonly operations?: OperationLedgerService;
  private readonly budget?: BudgetLedgerService;
  lastTickAt?: string;

  constructor(
    private readonly db: Store,
    private readonly execute: TaskHandler,
    private readonly options: {
      now?: () => number;
      leaseMs?: number;
      pollMs?: number;
      idlePollMs?: number;
      specCancel?: SpecCancelService;
      operations?: OperationLedgerService;
      budget?: BudgetLedgerService;
      autoReconcileUncertain?: boolean;
      settled?: (owner: string, task: AgentTask) => Promise<void>;
    } = {},
  ) {
    this.specCancel = options.specCancel ?? new SpecCancelService(db, { now: options.now });
    this.operations = options.operations;
    this.budget = options.budget;
  }

  private get pollMs() {
    return this.options.pollMs ?? 1000;
  }

  private get idlePollMs() {
    return Math.max(this.pollMs, this.options.idlePollMs ?? this.pollMs);
  }

  private now() {
    return this.options.now?.() ?? Date.now();
  }

  get running() {
    return this.activeLoop;
  }

  get currentDelayMs() {
    return this.lastScheduledDelayMs;
  }

  private schedule(delayMs: number) {
    if (!this.activeLoop || this.stopping) return;
    if (this.timer) clearTimeout(this.timer);
    this.lastScheduledDelayMs = delayMs;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      void this.tick().catch((error) => backgroundFailure("task worker tick", error));
    }, delayMs);
  }

  /** Wake the polling loop promptly after local enqueue, resume, retry, or approval changes. */
  wake(options: { resetBackoff?: boolean } = {}) {
    if (options.resetBackoff !== false) this.idleBackoffMs = 0;
    if (!this.activeLoop || this.stopping) return;
    if (this.ticking) {
      this.wakeRequested = true;
      return;
    }
    this.schedule(0);
  }

  start() {
    if (this.activeLoop) return;
    this.stopping = false;
    this.activeLoop = true;
    this.idleBackoffMs = 0;
    this.wakeRequested = false;
    void this.tick().catch((error) => backgroundFailure("initial task worker tick", error));
  }

  async stop() {
    this.stopping = true;
    this.activeLoop = false;
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
    for (const controller of this.active.values()) controller.abort();
    while (this.inFlight.size || this.ticking) await new Promise((r) => setTimeout(r, 10));
  }

  abort(taskId: string) {
    this.active.get(taskId)?.abort();
  }

  async tick() {
    if (this.stopping) return;
    if (this.ticking) return;
    this.ticking = true;
    this.wakeRequested = false;
    const tickNow = this.now();
    this.lastTickAt = new Date(tickNow).toISOString();
    const started: Promise<void>[] = [];
    let nextDelayMs = this.pollMs;
    try {
      if (this.running)
        await this.db.put("system", "worker-status", {
          id: "tasks",
          lastTickAt: this.lastTickAt,
        });

      // Multi-process safe lease-expired operation recovery before scanning tasks.
      if (this.operations) {
        await this.operations
          .recoverExpiredExecutingOperations(this.now())
          .catch((error) => backgroundFailure("recover expired operations", error));
      }

      const records = await this.db.scan<AgentTask>("tasks");

      // Reconcile tasks in `cancelling` / `uncertain` state without launching model runs.
      for (const { owner, value: t } of records) {
        if (this.inFlight.has(t.id)) continue;
        if (t.status === "cancelling") {
          const reconciled = await this.specCancel
            .reconcileCancellation(owner, t.id)
            .catch((error) => {
              backgroundFailure("reconcile cancellation", error);
              return null;
            });
          if (reconciled?.transitioned && this.options.settled) {
            await this.options
              .settled(owner, reconciled.task)
              .catch((error) => backgroundFailure("settled cancelled task", error));
          }
        } else if (
          t.status === "uncertain" &&
          this.operations &&
          this.options.autoReconcileUncertain !== false
        ) {
          const beforeStatus = t.status;
          const result = await this.operations
            .reconcileTaskOperations(owner, t.id)
            .catch((error) => {
              backgroundFailure("reconcile uncertain task", error);
              return null;
            });
          if (result && result.task.status !== beforeStatus) {
            if (result.task.status === "cancelled" && this.options.settled) {
              await this.options
                .settled(owner, result.task)
                .catch((error) => backgroundFailure("settled reconciled cancelled task", error));
            } else if (result.task.status === "queued") {
              this.wakeRequested = true;
            }
          }
        }
      }

      const due = records.filter(
        ({ value: t }) =>
          !this.inFlight.has(t.id) &&
          (t.status === "queued" ||
            (t.status === "retry_wait" && Date.parse(t.nextRunAt ?? "") <= this.now()) ||
            (t.status === "scheduled" && Date.parse(t.nextRunAt ?? "") <= this.now()) ||
            (t.status === "running" && Date.parse(t.leaseUntil ?? "") <= this.now()) ||
            t.status === "waiting_approval"),
      );
      const eligible = [];
      let earliestFutureMs = Number.POSITIVE_INFINITY;
      for (const record of due) {
        if (this.inFlight.size + eligible.length >= 3) break;
        if (record.value.status === "waiting_approval") {
          const action = record.value.actionId
            ? await this.db.get<{ status: string; expiresAt?: string }>(
                record.owner,
                "actions",
                record.value.actionId,
              )
            : null;
          if (
            record.value.actionId &&
            action?.status === "awaiting_review" &&
            Date.parse(action.expiresAt ?? "") <= this.now()
          )
            await this.db.compareAndSwap(
              record.owner,
              "actions",
              record.value.actionId,
              { status: "awaiting_review", expiresAt: action.expiresAt },
              { status: "expired" },
            );
          else if (action && ["awaiting_review", "executing"].includes(action.status)) {
            const expiryDelta = Date.parse(action.expiresAt ?? "") - this.now();
            if (Number.isFinite(expiryDelta) && expiryDelta > 0) {
              earliestFutureMs = Math.min(earliestFutureMs, expiryDelta);
            }
            continue;
          }
        }
        eligible.push(record);
      }
      const hasOverflowDue =
        due.length > eligible.length && this.inFlight.size + eligible.length >= 3;
      if (eligible.length > 0 || hasOverflowDue || this.wakeRequested) {
        this.idleBackoffMs = 0;
        nextDelayMs = this.pollMs;
      } else {
        for (const { value: t } of records) {
          if (t.status === "scheduled" || t.status === "retry_wait") {
            const delta = Date.parse(t.nextRunAt ?? "") - this.now();
            if (Number.isFinite(delta) && delta > 0) {
              earliestFutureMs = Math.min(earliestFutureMs, delta);
            }
          } else if (t.status === "running") {
            const delta = Date.parse(t.leaseUntil ?? "") - this.now();
            if (Number.isFinite(delta) && delta > 0) {
              earliestFutureMs = Math.min(earliestFutureMs, delta);
            }
          }
        }
        if (Number.isFinite(earliestFutureMs)) {
          nextDelayMs = Math.min(this.idlePollMs, Math.max(this.pollMs, earliestFutureMs));
        } else {
          this.idleBackoffMs =
            this.idleBackoffMs === 0
              ? this.pollMs
              : Math.min(this.idlePollMs, this.idleBackoffMs * 2);
          nextDelayMs = this.idleBackoffMs;
        }
      }
      // Runs outlive the tick, so a long task does not stop later ticks from starting queued work.
      for (const { owner, value } of eligible) {
        this.inFlight.add(value.id);
        started.push(
          this.run(owner, value).finally(() => {
            this.inFlight.delete(value.id);
            if (this.activeLoop && !this.stopping) this.schedule(0);
          }),
        );
      }
    } finally {
      this.ticking = false;
      if (this.activeLoop && !this.stopping) {
        this.schedule(this.wakeRequested ? 0 : nextDelayMs);
      }
    }
    await Promise.all(started);
  }

  private async run(owner: string, previous: AgentTask) {
    if (this.stopping) return;
    const leaseMs = this.options.leaseMs ?? 60000;
    const claimed = await this.db.transactionWithRetry(async (tx) => {
      const row = await tx.rawQuery<{ data: AgentTask }>(
        "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
        [owner, previous.id],
      );
      const current = row.rows[0]?.data;
      if (!current) return null;
      if (current.status !== previous.status) return null;
      if ((current.leaseId ?? null) !== (previous.leaseId ?? null)) return null;
      const nowMs = this.now();
      if (current.status === "running") {
        if (current.leaseUntil !== previous.leaseUntil) return null;
        if (Date.parse(current.leaseUntil ?? "") > nowMs) return null;
      }
      if (current.status === "scheduled" || current.status === "retry_wait") {
        if (Date.parse(current.nextRunAt ?? "") > nowMs) return null;
      }

      // Cancel intent always wins over claiming / resume / retry / scheduled wakeup.
      const cancelIntent = await this.specCancel.getCancelIntent(owner, current.id, tx);
      if (cancelIntent) {
        if (cancelIntent.status !== "completed") {
          await this.specCancel.reconcileSingleNodeInTx(tx, owner, current.id);
        }
        return null;
      }

      const rawPending = current.state?.pendingClaimKind;
      const pendingClaimKind =
        rawPending === "resume" || rawPending === "retry" || rawPending === "lease_recovery"
          ? rawPending
          : undefined;
      const previousRunCount =
        typeof current.runCount === "number" ? current.runCount : current.attempts;
      const previousResumeCount = typeof current.resumeCount === "number" ? current.resumeCount : 0;
      const previousRetryCount = typeof current.retryCount === "number" ? current.retryCount : 0;
      const claimKind: TaskClaimKind =
        current.status === "running"
          ? "lease_recovery"
          : current.status === "retry_wait"
            ? "retry"
            : pendingClaimKind
              ? pendingClaimKind
              : current.status === "waiting_approval"
                ? "resume"
                : current.status === "scheduled"
                  ? previousRunCount === 0
                    ? "initial"
                    : "schedule"
                  : previousRunCount === 0
                    ? "initial"
                    : "resume";
      const isRetryClaim = claimKind === "retry" || claimKind === "lease_recovery";
      const isResumeClaim = claimKind === "resume" || claimKind === "schedule";
      const hasPendingKey =
        current.state != null && Object.hasOwn(current.state, "pendingClaimKind");
      const cleanState = hasPendingKey
        ? (() => {
            const { pendingClaimKind: _consumed, ...rest } = current.state;
            return rest;
          })()
        : current.state;

      const runId = randomUUID();
      const leaseFence = (current.leaseFence ?? 0) + 1;
      const appliedRevision = current.specRevision ?? 1;
      const rootTaskId = current.rootTaskId ?? current.id;
      const startedAt = new Date(nowMs).toISOString();
      const leaseUntil = new Date(nowMs + leaseMs).toISOString();

      let acquiredBudgetSlot = false;
      if (current.reliabilityMode === "strict" && this.budget) {
        try {
          if (current.status !== "running") {
            const slot = await this.budget.acquireRunSlot(owner, rootTaskId, tx);
            acquiredBudgetSlot = slot !== null;
          } else {
            const existingBudget = await this.budget.getRootBudget(owner, rootTaskId, tx);
            if (existingBudget?.deadlineAt && nowMs >= Date.parse(existingBudget.deadlineAt)) {
              throw new BudgetDeadlineExceededError(rootTaskId, existingBudget.deadlineAt);
            }
          }
        } catch (budgetErr) {
          if (
            budgetErr instanceof BudgetInsufficientError &&
            budgetErr.details.dimension === "concurrency"
          ) {
            return null;
          }
          if (budgetErr instanceof BudgetDeadlineExceededError) {
            await tx.put(owner, "tasks", {
              ...current,
              status: "failed",
              error: budgetErr.userMessage,
              leaseId: null,
              leaseUntil: null,
              updatedAt: startedAt,
            });
            await tx.rawQuery(
              `UPDATE task_tree_nodes SET status = 'failed', updated_at = $3::timestamptz WHERE owner = $1 AND task_id = $2`,
              [owner, current.id, startedAt],
            );
            await tx.put(owner, "run-events", {
              id: randomUUID(),
              taskId: current.id,
              date: startedAt,
              kind: "error",
              title: "Task deadline reached",
              detail: budgetErr.message,
            });
            return null;
          }
          throw budgetErr;
        }
      }

      const updated: AgentTask = {
        ...current,
        status: "running",
        leaseId: runId,
        leaseFence,
        leaseUntil,
        specRevision: appliedRevision,
        rootTaskId,
        updatedAt: startedAt,
        attempts: current.attempts + 1,
        runCount: previousRunCount + 1,
        resumeCount: previousResumeCount + (isResumeClaim ? 1 : 0),
        retryCount: previousRetryCount + (isRetryClaim ? 1 : 0),
        state: cleanState,
      };
      await tx.put(owner, "tasks", updated);
      await this.specCancel.registerTaskNode(owner, updated, { tx });
      await tx.rawQuery(
        `UPDATE task_tree_nodes
         SET lease_fence = $3, spec_revision = $4, status = 'running', updated_at = $5::timestamptz
         WHERE owner = $1 AND task_id = $2`,
        [owner, updated.id, leaseFence, appliedRevision, startedAt],
      );
      await tx.rawQuery(
        `INSERT INTO task_runs (
          owner, run_id, task_id, root_task_id, lease_fence,
          applied_revision, claim_kind, status, started_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, 'running', $8::timestamptz)`,
        [owner, runId, updated.id, rootTaskId, leaseFence, appliedRevision, claimKind, startedAt],
      );
      return {
        task: updated,
        runId,
        leaseFence,
        appliedRevision,
        claimKind,
        startedAt,
        acquiredBudgetSlot,
      };
    });
    if (!claimed) return;

    let task = claimed.task;
    const { runId, leaseFence, appliedRevision, claimKind, startedAt, acquiredBudgetSlot } =
      claimed;
    const leaseId = runId;
    const controller = new AbortController();
    this.active.set(task.id, controller);
    const taskId = task.id;

    const assertFresh = async (boundary: ReliabilityBoundary) => {
      try {
        await this.specCancel.assertRunFresh(owner, {
          taskId,
          runId,
          leaseFence,
          appliedRevision,
          boundary,
        });
      } catch (error) {
        if (error instanceof Error && error.message === "LOST_LEASE") {
          throw new LostLeaseError();
        }
        throw error;
      }
      if (controller.signal.aborted) throw new LostLeaseError();
    };

    const guard = async () => {
      await assertFresh("checkpoint");
    };

    const checkpoint = async (patch: Partial<AgentTask>) => {
      await assertFresh("checkpoint");
      const nowIso = new Date(this.now()).toISOString();
      const patchedEvidence =
        patch.evidence && task.reliabilityMode === "strict"
          ? patch.evidence.map((item) => ({
              ...item,
              runId: item.runId ?? runId,
              appliedRevision: item.appliedRevision ?? appliedRevision,
            }))
          : patch.evidence;
      const next = await this.db.compareAndSwap<AgentTask>(
        owner,
        "tasks",
        taskId,
        { leaseId, status: "running" },
        {
          ...patch,
          ...(patchedEvidence ? { evidence: patchedEvidence } : {}),
          updatedAt: nowIso,
        },
      );
      if (!next) {
        await assertFresh("checkpoint");
        throw new LostLeaseError();
      }
      if (patch.status) {
        await this.db.rawQuery(
          `UPDATE task_tree_nodes
           SET status = $3, updated_at = $4::timestamptz
           WHERE owner = $1 AND task_id = $2`,
          [owner, taskId, patch.status, nowIso],
        );
      }
      task = next;
      return next;
    };

    const event = async (kind: RunEvent["kind"], title: string, detail = "") => {
      await guard();
      await this.db.put(owner, "run-events", {
        id: randomUUID(),
        taskId,
        date: new Date(this.now()).toISOString(),
        kind,
        title,
        detail,
      });
    };

    const heartbeat = setInterval(
      () => {
        void this.db
          .compareAndSwap(
            owner,
            "tasks",
            taskId,
            { leaseId, status: "running" },
            { leaseUntil: new Date(this.now() + leaseMs).toISOString() },
          )
          .then((value) => {
            if (!value) controller.abort();
          })
          .catch(() => controller.abort());
      },
      Math.max(10, Math.floor(leaseMs / 3)),
    );

    let isolatedStale = false;
    try {
      await this.db.put(owner, "runs", {
        id: runId,
        taskId,
        startedAt,
        status: "running",
        claimKind,
        leaseFence,
        appliedRevision,
      });
      const result = await this.execute(owner, task, {
        signal: controller.signal,
        runId,
        leaseFence,
        appliedRevision,
        guard,
        assertFresh,
        checkpoint,
        event,
      });
      await assertFresh("handoff");
      const finalTask = await checkpoint({ ...result, leaseId: null, leaseUntil: null });
      const finishedAt = new Date(this.now()).toISOString();
      await this.db.rawQuery(
        `UPDATE task_runs
         SET status = $3, finished_at = $4::timestamptz
         WHERE owner = $1 AND run_id = $2`,
        [owner, runId, toTaskRunFinalStatus(finalTask.status), finishedAt],
      );
      await this.db.put(owner, "runs", {
        id: runId,
        taskId,
        startedAt,
        finishedAt,
        status: result.status ?? task.status,
        claimKind,
        leaseFence,
        appliedRevision,
      });
    } catch (error) {
      const finishedAt = new Date(this.now()).toISOString();
      if (error instanceof StaleRunError) {
        isolatedStale = true;
        await this.specCancel.markRunStale(owner, {
          taskId,
          runId,
          appliedRevision,
          reason: error.message,
          staleEvidence: task.evidence.filter((e) => e.runId === runId),
        });
      } else if (error instanceof TaskCancelledError) {
        await this.db.rawQuery(
          `UPDATE task_runs
           SET status = 'cancelled', finished_at = $3::timestamptz
           WHERE owner = $1 AND run_id = $2`,
          [owner, runId, finishedAt],
        );
        await this.db.compareAndSwap(
          owner,
          "runs",
          runId,
          { status: "running" },
          { status: "cancelled", finishedAt },
        );
        await this.specCancel.reconcileCancellation(owner, taskId).catch(() => undefined);
      } else if (error instanceof LostLeaseError || controller.signal.aborted) {
        const classification = await this.specCancel.classifyInterruption(owner, {
          taskId,
          runId,
          appliedRevision,
        });
        if (classification.kind === "stale") {
          isolatedStale = true;
          await this.specCancel.markRunStale(owner, {
            taskId,
            runId,
            appliedRevision,
            reason: classification.reason,
            staleEvidence: task.evidence.filter((e) => e.runId === runId),
          });
        } else if (classification.kind === "cancelled") {
          await this.db.rawQuery(
            `UPDATE task_runs
             SET status = 'cancelled', finished_at = $3::timestamptz
             WHERE owner = $1 AND run_id = $2`,
            [owner, runId, finishedAt],
          );
          await this.db.compareAndSwap(
            owner,
            "runs",
            runId,
            { status: "running" },
            { status: "cancelled", finishedAt },
          );
          await this.specCancel.reconcileCancellation(owner, taskId).catch(() => undefined);
        } else {
          const current = await this.db.get<AgentTask>(owner, "tasks", taskId);
          const baseState =
            current?.leaseId === leaseId && current.status === "running"
              ? current.state
              : task.state;
          const { pendingClaimKind: _prevClaim, ...cleanBaseState } = baseState ?? {};
          const requeued = await this.db.compareAndSwap<AgentTask>(
            owner,
            "tasks",
            taskId,
            { leaseId, status: "running" },
            {
              status: "queued",
              leaseId: null,
              leaseUntil: null,
              state: { ...cleanBaseState, pendingClaimKind: "lease_recovery" },
              updatedAt: finishedAt,
            },
          );
          if (requeued) {
            await this.db.rawQuery(
              `UPDATE task_tree_nodes SET status = 'queued', updated_at = $3::timestamptz WHERE owner = $1 AND task_id = $2`,
              [owner, taskId, finishedAt],
            );
          }
          await this.db.rawQuery(
            `UPDATE task_runs
             SET status = 'interrupted', finished_at = $3::timestamptz
             WHERE owner = $1 AND run_id = $2`,
            [owner, runId, finishedAt],
          );
          await this.db.compareAndSwap(
            owner,
            "runs",
            runId,
            { status: "running" },
            { status: "interrupted", finishedAt },
          );
        }
      } else if (error instanceof BudgetInsufficientError && task.reliabilityMode === "strict") {
        const question = error.userMessage;
        await event("status", "Task paused at budget limit", error.message).catch((eventError) =>
          backgroundFailure("record budget pause event", eventError),
        );
        await this.db.compareAndSwap(
          owner,
          "tasks",
          taskId,
          { leaseId, status: "running" },
          {
            status: "waiting_input",
            question,
            leaseId: null,
            leaseUntil: null,
            updatedAt: finishedAt,
          },
        );
        await this.db.rawQuery(
          `UPDATE task_tree_nodes SET status = 'waiting_input', updated_at = $3::timestamptz WHERE owner = $1 AND task_id = $2`,
          [owner, taskId, finishedAt],
        );
        await this.db.rawQuery(
          `UPDATE task_runs
           SET status = 'succeeded', finished_at = $3::timestamptz
           WHERE owner = $1 AND run_id = $2`,
          [owner, runId, finishedAt],
        );
        await this.db.compareAndSwap(
          owner,
          "runs",
          runId,
          { status: "running" },
          { status: "waiting_input", finishedAt },
        );
      } else {
        const detail = error instanceof Error ? error.message : "Task execution failed";
        const userDetail = formatUserFacingError(error, "Task execution failed");
        const errorCategory =
          task.reliabilityMode === "strict" && this.budget ? classifyTaskError(error) : null;
        if (errorCategory === "transient_read" && this.budget) {
          const decision = await this.budget.evaluateTransientRetry(owner, task);
          if (decision.retry && decision.nextRunAt) {
            await event(
              "error",
              `Transient failure; retry #${decision.failureCount} scheduled`,
              detail,
            ).catch((eventError) => backgroundFailure("record transient retry", eventError));
            await this.db.compareAndSwap(
              owner,
              "tasks",
              taskId,
              { leaseId, status: "running" },
              {
                status: "retry_wait",
                nextRunAt: decision.nextRunAt,
                failureCount: decision.failureCount,
                error: userDetail,
                leaseId: null,
                leaseUntil: null,
                updatedAt: finishedAt,
              },
            );
            await this.db.rawQuery(
              `UPDATE task_tree_nodes SET status = 'retry_wait', updated_at = $3::timestamptz WHERE owner = $1 AND task_id = $2`,
              [owner, taskId, finishedAt],
            );
            await this.db.rawQuery(
              `UPDATE task_runs
               SET status = 'failed', finished_at = $3::timestamptz
               WHERE owner = $1 AND run_id = $2`,
              [owner, runId, finishedAt],
            );
            await this.db.compareAndSwap(
              owner,
              "runs",
              runId,
              { status: "running" },
              { status: "failed", finishedAt },
            );
          } else {
            const finalDetail = decision.reason ? `${detail} (${decision.reason})` : detail;
            await event("error", "Task needs attention", finalDetail).catch((eventError) =>
              backgroundFailure("record task error", eventError),
            );
            await this.db.compareAndSwap(
              owner,
              "tasks",
              taskId,
              { leaseId, status: "running" },
              {
                status: "failed",
                failureCount: decision.failureCount,
                error: finalDetail,
                leaseId: null,
                leaseUntil: null,
                updatedAt: finishedAt,
              },
            );
            await this.db.rawQuery(
              `UPDATE task_tree_nodes SET status = 'failed', updated_at = $3::timestamptz WHERE owner = $1 AND task_id = $2`,
              [owner, taskId, finishedAt],
            );
            await this.db.rawQuery(
              `UPDATE task_runs
               SET status = 'failed', finished_at = $3::timestamptz
               WHERE owner = $1 AND run_id = $2`,
              [owner, runId, finishedAt],
            );
            await this.db.compareAndSwap(
              owner,
              "runs",
              runId,
              { status: "running" },
              { status: "failed", finishedAt },
            );
          }
        } else {
          await event("error", "Task needs attention", detail).catch((eventError) =>
            backgroundFailure("record task error", eventError),
          );
          await this.db.compareAndSwap(
            owner,
            "tasks",
            taskId,
            { leaseId, status: "running" },
            {
              status: "failed",
              ...(task.reliabilityMode === "strict"
                ? { failureCount: (task.failureCount ?? 0) + 1 }
                : {}),
              error: userDetail,
              leaseId: null,
              leaseUntil: null,
              updatedAt: finishedAt,
            },
          );
          await this.db.rawQuery(
            `UPDATE task_tree_nodes SET status = 'failed', updated_at = $3::timestamptz WHERE owner = $1 AND task_id = $2`,
            [owner, taskId, finishedAt],
          );
          await this.db.rawQuery(
            `UPDATE task_runs
             SET status = 'failed', finished_at = $3::timestamptz
             WHERE owner = $1 AND run_id = $2`,
            [owner, runId, finishedAt],
          );
          await this.db.compareAndSwap(
            owner,
            "runs",
            runId,
            { status: "running" },
            { status: "failed", finishedAt },
          );
        }
      }
    } finally {
      clearInterval(heartbeat);
      this.active.delete(taskId);
      if (acquiredBudgetSlot && this.budget) {
        await this.budget
          .releaseRunSlot(owner, task.rootTaskId ?? taskId)
          .catch((error) => backgroundFailure("release budget run slot", error));
      }
    }

    const settled = await this.db.get<AgentTask>(owner, "tasks", taskId);
    if (
      settled &&
      this.budget &&
      settled.reliabilityMode === "strict" &&
      ["succeeded", "failed", "cancelled"].includes(settled.status)
    ) {
      await this.budget
        .releaseTaskAllocation(owner, taskId)
        .catch((error) => backgroundFailure("release task budget allocation", error));
    }
    if (!isolatedStale && settled && this.options.settled) {
      await this.options.settled(owner, settled);
    }
  }
}
