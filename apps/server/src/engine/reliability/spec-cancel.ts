import { createHash, randomUUID } from "node:crypto";
import type { AgentTask, Evidence } from "../../../../../packages/domain/src/agent.ts";
import type { ActionProposal } from "../../../../../packages/domain/src/index.ts";
import type {
  CancelIntent,
  CancelIntentStatus,
  ObservedCancelEffect,
  OperationIntentRecord,
  ReliabilityBoundary,
  ReliabilityMode,
  ReviseTaskSpecInput,
  TaskReliabilitySnapshot,
  TaskRunRecord,
  TaskRunStatus,
  TaskSpecDiff,
  TaskSpecRevisionRecord,
  TaskTreeNodeRecord,
} from "../../../../../packages/domain/src/reliability.ts";
import type { Store, TxStore } from "../../db.ts";
import { AppError } from "../../errors.ts";
import type { ReliabilityBreakerService } from "./control.ts";
import { SpecRevisionConflictError, StaleRunError, TaskCancelledError } from "./errors.ts";

const STOPPED_CHILD_STATUSES = new Set(["cancelled", "succeeded", "failed"]);

function sha256(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

function asNumber(value: unknown, fallback = 0): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string" && value.trim().length > 0) {
    const parsed = Number(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return fallback;
}

function asIsoString(value: unknown): string {
  if (value instanceof Date) return value.toISOString();
  if (typeof value === "string") return value;
  return new Date().toISOString();
}

function asNullableIsoString(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  return asIsoString(value);
}

function asJsonArray<T>(value: unknown): T[] {
  if (Array.isArray(value)) return value as T[];
  if (typeof value === "string") {
    try {
      const parsed = JSON.parse(value);
      return Array.isArray(parsed) ? (parsed as T[]) : [];
    } catch {
      return [];
    }
  }
  return [];
}

function asJsonObject(value: unknown): Record<string, unknown> {
  if (value && typeof value === "object" && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  if (typeof value === "string") {
    try {
      const parsed = JSON.parse(value);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>;
      }
    } catch {
      return {};
    }
  }
  return {};
}

function mapTreeNodeRow(row: Record<string, unknown>): TaskTreeNodeRecord {
  return {
    owner: String(row.owner),
    taskId: String(row.task_id),
    rootTaskId: String(row.root_task_id),
    parentTaskId: row.parent_task_id ? String(row.parent_task_id) : null,
    depth: asNumber(row.depth, 0),
    specRevision: asNumber(row.spec_revision, 1),
    leaseFence: asNumber(row.lease_fence, 0),
    reliabilityMode: row.reliability_mode === "strict" ? "strict" : "legacy",
    status: String(row.status),
    createdAt: asIsoString(row.created_at),
    updatedAt: asIsoString(row.updated_at),
  };
}

function mapCancelIntentRow(row: Record<string, unknown>): CancelIntent {
  return {
    owner: String(row.owner),
    taskId: String(row.task_id),
    rootTaskId: String(row.root_task_id),
    requestedBy: String(row.requested_by),
    reason: String(row.reason),
    status: row.status as CancelIntentStatus,
    observedEffects: asJsonArray<ObservedCancelEffect>(row.observed_effects),
    requestedAt: asIsoString(row.requested_at),
    propagatedAt: asNullableIsoString(row.propagated_at),
    completedAt: asNullableIsoString(row.completed_at),
    updatedAt: asIsoString(row.updated_at),
  };
}

function mapSpecRevisionRow(row: Record<string, unknown>): TaskSpecRevisionRecord {
  const diffObj = asJsonObject(row.diff);
  return {
    owner: String(row.owner),
    taskId: String(row.task_id),
    revision: asNumber(row.revision, 1),
    specHash: String(row.spec_hash),
    prompt: String(row.prompt),
    specSnapshot: asJsonObject(row.spec_snapshot),
    diff: {
      changedFields: asJsonArray<string>(diffObj.changedFields),
      removedTargets: asJsonArray<string>(diffObj.removedTargets),
      addedTargets: asJsonArray<string>(diffObj.addedTargets),
      removedChildTaskIds: asJsonArray<string>(diffObj.removedChildTaskIds),
      invalidatedChildTaskIds: asJsonArray<string>(diffObj.invalidatedChildTaskIds),
      ...(typeof diffObj.summary === "string" ? { summary: diffObj.summary } : {}),
    },
    affectedTaskIds: asJsonArray<string>(row.affected_task_ids),
    changedBy: String(row.changed_by),
    reason: row.reason == null ? null : String(row.reason),
    createdAt: asIsoString(row.created_at),
  };
}

function mapTaskRunRow(row: Record<string, unknown>): TaskRunRecord {
  return {
    owner: String(row.owner),
    runId: String(row.run_id),
    taskId: String(row.task_id),
    rootTaskId: String(row.root_task_id),
    leaseFence: asNumber(row.lease_fence, 1),
    appliedRevision: asNumber(row.applied_revision, 1),
    claimKind: String(row.claim_kind),
    status: row.status as TaskRunStatus,
    staleReason: row.stale_reason == null ? null : String(row.stale_reason),
    startedAt: asIsoString(row.started_at),
    finishedAt: asNullableIsoString(row.finished_at),
  };
}

function mapOperationRow(row: Record<string, unknown>): OperationIntentRecord {
  return {
    owner: String(row.owner),
    operationKey: String(row.operation_key),
    taskId: String(row.task_id),
    rootTaskId: String(row.root_task_id),
    specRevision: asNumber(row.spec_revision, 1),
    resourceType: String(row.resource_type),
    resourceId: String(row.resource_id),
    operationKind: String(row.operation_kind),
    payloadHash: String(row.payload_hash),
    idempotencyToken: String(row.idempotency_token),
    status: row.status as OperationIntentRecord["status"],
    lastRunId: row.last_run_id == null ? null : String(row.last_run_id),
    lastLeaseFence: row.last_lease_fence == null ? null : asNumber(row.last_lease_fence),
    fencingToken: row.fencing_token == null ? null : asNumber(row.fencing_token),
    attemptCount: asNumber(row.attempt_count, 0),
    executorLeaseUntil: asNullableIsoString(row.executor_lease_until),
    externalReceipt: row.external_receipt == null ? null : asJsonObject(row.external_receipt),
    lastError: row.last_error == null ? null : String(row.last_error),
    reconciliationHistory: asJsonArray(row.reconciliation_history),
    createdAt: asIsoString(row.created_at),
    updatedAt: asIsoString(row.updated_at),
  };
}

function dedupeEffects(effects: readonly ObservedCancelEffect[]): ObservedCancelEffect[] {
  const byKey = new Map<string, ObservedCancelEffect>();
  for (const effect of effects) {
    const key = effect.operationKey
      ? `op:${effect.operationKey}`
      : [
          effect.resourceType ?? "",
          effect.resourceId ?? "",
          effect.externalId ?? "",
          effect.summary,
        ].join("|");
    const prev = byKey.get(key);
    if (!prev) {
      byKey.set(key, effect);
    } else {
      byKey.set(key, {
        ...prev,
        ...effect,
        externalId: effect.externalId ?? prev.externalId,
        receipt: effect.receipt ?? prev.receipt,
      });
    }
  }
  return Array.from(byKey.values());
}

function buildSpecSnapshot(task: AgentTask): Record<string, unknown> {
  return {
    title: task.title,
    prompt: task.prompt,
    kind: task.kind,
    input: task.input,
  };
}

export interface ReviseTaskSpecResult {
  task: AgentTask;
  revision: TaskSpecRevisionRecord;
  affectedTaskIds: string[];
  cancelledTaskIds: string[];
}

export interface CancelTaskResult {
  task: AgentTask;
  cancelIntent: CancelIntent;
  affectedTaskIds: string[];
}

export class SpecCancelService {
  private readonly now: () => number;

  constructor(
    private readonly db: Store,
    options: { now?: () => number } = {},
  ) {
    this.now = options.now ?? (() => Date.now());
  }

  private nowIso(): string {
    return new Date(this.now()).toISOString();
  }

  async registerTaskNode(
    owner: string,
    task: AgentTask,
    options: {
      rootTaskId?: string;
      parentTaskId?: string | null;
      depth?: number;
      reliabilityMode?: ReliabilityMode;
      tx?: Store;
    } = {},
  ): Promise<TaskTreeNodeRecord> {
    const store = options.tx ?? this.db;
    const rootTaskId = options.rootTaskId ?? task.rootTaskId ?? task.id;
    const parentTaskId =
      options.parentTaskId !== undefined
        ? options.parentTaskId
        : (task.parentTaskId ??
          (typeof task.input.parentTaskId === "string" ? task.input.parentTaskId : null));
    const depth =
      options.depth ??
      (typeof task.input.parentDepth === "number" && parentTaskId
        ? task.input.parentDepth + 1
        : parentTaskId
          ? 1
          : 0);
    const specRevision = task.specRevision ?? 1;
    const leaseFence = task.leaseFence ?? 0;
    const reliabilityMode: ReliabilityMode =
      options.reliabilityMode ?? task.reliabilityMode ?? "legacy";
    const nowIso = this.nowIso();

    const res = await store.rawQuery<Record<string, unknown>>(
      `INSERT INTO task_tree_nodes (
        owner, task_id, root_task_id, parent_task_id, depth,
        spec_revision, lease_fence, reliability_mode, status, created_at, updated_at
      )
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::timestamptz, $10::timestamptz)
      ON CONFLICT (owner, task_id) DO UPDATE SET
        status = EXCLUDED.status,
        spec_revision = GREATEST(task_tree_nodes.spec_revision, EXCLUDED.spec_revision),
        lease_fence = GREATEST(task_tree_nodes.lease_fence, EXCLUDED.lease_fence),
        updated_at = EXCLUDED.updated_at
      RETURNING *`,
      [
        owner,
        task.id,
        rootTaskId,
        parentTaskId,
        depth,
        specRevision,
        leaseFence,
        reliabilityMode,
        task.status,
        nowIso,
      ],
    );

    if (specRevision === 1) {
      const snapshot = buildSpecSnapshot(task);
      await store.rawQuery(
        `INSERT INTO task_spec_revisions (
          owner, task_id, revision, spec_hash, prompt, spec_snapshot,
          diff, affected_task_ids, changed_by, reason, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8::jsonb, $9, $10, $11::timestamptz)
        ON CONFLICT (owner, task_id, revision) DO NOTHING`,
        [
          owner,
          task.id,
          1,
          sha256(JSON.stringify(snapshot)),
          task.prompt,
          JSON.stringify(snapshot),
          JSON.stringify({
            changedFields: [],
            removedTargets: [],
            addedTargets: [],
            removedChildTaskIds: [],
            invalidatedChildTaskIds: [],
          }),
          JSON.stringify([task.id]),
          "system",
          "Initial task specification",
          nowIso,
        ],
      );
    }

    return mapTreeNodeRow(res.rows[0]);
  }

  async getTaskTreeNode(
    owner: string,
    taskId: string,
    tx?: Store,
  ): Promise<TaskTreeNodeRecord | null> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      "SELECT * FROM task_tree_nodes WHERE owner = $1 AND task_id = $2",
      [owner, taskId],
    );
    return res.rows[0] ? mapTreeNodeRow(res.rows[0]) : null;
  }

  async listDescendants(owner: string, taskId: string, tx?: Store): Promise<TaskTreeNodeRecord[]> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      `WITH RECURSIVE subtree AS (
        SELECT * FROM task_tree_nodes
        WHERE owner = $1 AND parent_task_id = $2
        UNION ALL
        SELECT child.* FROM task_tree_nodes child
        INNER JOIN subtree s ON child.owner = s.owner AND child.parent_task_id = s.task_id
      )
      SELECT * FROM subtree ORDER BY depth ASC, created_at ASC`,
      [owner, taskId],
    );
    return res.rows.map(mapTreeNodeRow);
  }

  async listSubtreeTaskIds(owner: string, taskId: string, tx?: Store): Promise<string[]> {
    const store = tx ?? this.db;
    const descendants = await this.listDescendants(owner, taskId, store);
    const ids = new Set<string>([taskId, ...descendants.map((d) => d.taskId)]);

    // Also inspect legacy records that may link via parentTaskId without a tree node row.
    const allTasks = await store.list<AgentTask>(owner, "tasks");
    let expanded = true;
    while (expanded) {
      expanded = false;
      for (const candidate of allTasks) {
        if (ids.has(candidate.id)) continue;
        const parentId =
          candidate.parentTaskId ??
          (typeof candidate.input.parentTaskId === "string" ? candidate.input.parentTaskId : null);
        if (parentId && ids.has(parentId)) {
          ids.add(candidate.id);
          expanded = true;
        }
      }
    }
    return Array.from(ids);
  }

  async getCancelIntent(owner: string, taskId: string, tx?: Store): Promise<CancelIntent | null> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      "SELECT * FROM task_cancel_intents WHERE owner = $1 AND task_id = $2",
      [owner, taskId],
    );
    return res.rows[0] ? mapCancelIntentRow(res.rows[0]) : null;
  }

  async hasActiveCancelIntent(owner: string, taskId: string, tx?: Store): Promise<boolean> {
    const intent = await this.getCancelIntent(owner, taskId, tx);
    return intent !== null && intent.status !== "completed";
  }

  async hasAnyCancelIntent(
    owner: string,
    taskId: string,
    tx?: Store,
  ): Promise<CancelIntent | null> {
    return this.getCancelIntent(owner, taskId, tx);
  }

  async assertNotCancelled(owner: string, taskId: string, tx?: Store): Promise<void> {
    const intent = await this.getCancelIntent(owner, taskId, tx);
    if (intent) {
      throw new TaskCancelledError(taskId, intent.reason);
    }
  }

  async listSpecRevisions(
    owner: string,
    taskId: string,
    tx?: Store,
  ): Promise<TaskSpecRevisionRecord[]> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      "SELECT * FROM task_spec_revisions WHERE owner = $1 AND task_id = $2 ORDER BY revision ASC",
      [owner, taskId],
    );
    return res.rows.map(mapSpecRevisionRow);
  }

  async listTaskRuns(owner: string, taskId: string, tx?: Store): Promise<TaskRunRecord[]> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      "SELECT * FROM task_runs WHERE owner = $1 AND task_id = $2 ORDER BY lease_fence ASC",
      [owner, taskId],
    );
    return res.rows.map(mapTaskRunRow);
  }

  async recordObservedEffect(
    owner: string,
    taskId: string,
    effect: ObservedCancelEffect,
    tx?: Store,
  ): Promise<CancelIntent | null> {
    const run = async (store: Store): Promise<CancelIntent | null> => {
      const existing = await this.getCancelIntent(owner, taskId, store);
      if (!existing) return null;
      const merged = dedupeEffects([...existing.observedEffects, effect]);
      const nowIso = this.nowIso();
      const res = await store.rawQuery<Record<string, unknown>>(
        `UPDATE task_cancel_intents
         SET observed_effects = $3::jsonb, updated_at = $4::timestamptz
         WHERE owner = $1 AND task_id = $2
         RETURNING *`,
        [owner, taskId, JSON.stringify(merged), nowIso],
      );
      return res.rows[0] ? mapCancelIntentRow(res.rows[0]) : null;
    };
    return tx ? run(tx) : this.db.transactionWithRetry((t) => run(t));
  }

  async reviseTaskSpec(
    owner: string,
    taskId: string,
    input: ReviseTaskSpecInput,
  ): Promise<ReviseTaskSpecResult> {
    return this.db.transactionWithRetry(async (tx) => {
      const taskRow = await tx.rawQuery<{ data: AgentTask }>(
        "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
        [owner, taskId],
      );
      const task = taskRow.rows[0]?.data;
      if (!task) throw new AppError("Task not found", 404);

      const cancelIntent = await this.getCancelIntent(owner, taskId, tx);
      if (cancelIntent) {
        throw new TaskCancelledError(taskId, cancelIntent.reason);
      }

      const currentRevision = task.specRevision ?? 1;
      if (currentRevision !== input.expectedSpecRevision) {
        throw new SpecRevisionConflictError(taskId, input.expectedSpecRevision, currentRevision);
      }

      const nextRevision = currentRevision + 1;
      const nowIso = this.nowIso();
      const nextTitle = input.title ?? task.title;
      const nextPrompt = input.prompt ?? task.prompt;
      const nextInput: Record<string, unknown> = {
        ...task.input,
        ...(input.inputPatch ?? {}),
        ...(input.brief ? { brief: input.brief } : {}),
      };

      const changedFields: string[] = [];
      if (nextTitle !== task.title) changedFields.push("title");
      if (nextPrompt !== task.prompt) changedFields.push("prompt");
      if (input.brief) changedFields.push("brief");
      if (input.inputPatch && Object.keys(input.inputPatch).length > 0) changedFields.push("input");
      if (input.removedTargets?.length || input.addedTargets?.length) changedFields.push("targets");
      if (input.removedChildTaskIds?.length || input.invalidatedChildTaskIds?.length) {
        changedFields.push("children");
      }

      const removedChildTaskIds = Array.from(new Set(input.removedChildTaskIds ?? []));
      const invalidatedChildTaskIds = Array.from(
        new Set(
          (input.invalidatedChildTaskIds ?? []).filter((id) => !removedChildTaskIds.includes(id)),
        ),
      );

      const diff: TaskSpecDiff = {
        changedFields,
        removedTargets: input.removedTargets ?? [],
        addedTargets: input.addedTargets ?? [],
        removedChildTaskIds,
        invalidatedChildTaskIds,
        ...(input.reason ? { summary: input.reason } : {}),
      };

      const affectedSet = new Set<string>([
        taskId,
        ...removedChildTaskIds,
        ...invalidatedChildTaskIds,
      ]);

      const updatedParent: AgentTask = {
        ...task,
        title: nextTitle,
        prompt: nextPrompt,
        input: nextInput,
        specRevision: nextRevision,
        rootTaskId: task.rootTaskId ?? task.id,
        updatedAt: nowIso,
        state: {
          ...task.state,
          lastSpecDiff: diff,
          removedChildTaskIds: Array.from(
            new Set([
              ...asJsonArray<string>(task.state.removedChildTaskIds),
              ...removedChildTaskIds,
            ]),
          ),
        },
      };

      await tx.put(owner, "tasks", updatedParent);
      await this.registerTaskNode(owner, updatedParent, { tx });
      await tx.rawQuery(
        `UPDATE task_tree_nodes
         SET spec_revision = $3, status = $4, updated_at = $5::timestamptz
         WHERE owner = $1 AND task_id = $2`,
        [owner, taskId, nextRevision, updatedParent.status, nowIso],
      );

      const snapshot = buildSpecSnapshot(updatedParent);
      const revRes = await tx.rawQuery<Record<string, unknown>>(
        `INSERT INTO task_spec_revisions (
          owner, task_id, revision, spec_hash, prompt, spec_snapshot,
          diff, affected_task_ids, changed_by, reason, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8::jsonb, $9, $10, $11::timestamptz)
        RETURNING *`,
        [
          owner,
          taskId,
          nextRevision,
          sha256(JSON.stringify(snapshot)),
          nextPrompt,
          JSON.stringify(snapshot),
          JSON.stringify(diff),
          JSON.stringify(Array.from(affectedSet)),
          input.changedBy ?? "user",
          input.reason ?? null,
          nowIso,
        ],
      );

      const cancelledTaskIds: string[] = [];
      const cancelReason = input.reason
        ? `Spec revised to v${nextRevision}: ${input.reason}`
        : `Spec revised to v${nextRevision}: target removed`;

      // Remove affected children: bump their specRevision so any running v1 run fails as StaleRunError,
      // and propagate an independent cancellation intent through their subtree.
      for (const childId of removedChildTaskIds) {
        const childSubtreeIds = await this.listSubtreeTaskIds(owner, childId, tx);
        childSubtreeIds.sort();
        for (const subId of childSubtreeIds) {
          affectedSet.add(subId);
          const subRow = await tx.rawQuery<{ data: AgentTask }>(
            "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
            [owner, subId],
          );
          const subTask = subRow.rows[0]?.data;
          if (!subTask) continue;
          const bumpedRev = (subTask.specRevision ?? 1) + 1;
          const bumpedTask: AgentTask = {
            ...subTask,
            specRevision: bumpedRev,
            updatedAt: nowIso,
            state: {
              ...subTask.state,
              removedByParentRevision: nextRevision,
            },
          };
          await tx.put(owner, "tasks", bumpedTask);
          await this.registerTaskNode(owner, bumpedTask, { tx });
          await tx.rawQuery(
            `UPDATE task_tree_nodes
             SET spec_revision = $3, updated_at = $4::timestamptz
             WHERE owner = $1 AND task_id = $2`,
            [owner, subId, bumpedRev, nowIso],
          );
        }

        const childExists = await tx.get<AgentTask>(owner, "tasks", childId);
        if (childExists && childExists.status !== "succeeded") {
          const cancelRes = await this.requestCancellationInTx(tx, owner, childId, {
            requestedBy: input.changedBy ?? "user",
            reason: cancelReason,
          });
          cancelledTaskIds.push(...cancelRes.affectedTaskIds);
        } else if (childExists && childExists.status === "succeeded") {
          // Even if the removed child already succeeded before the revision, mark its evidence stale
          // for the new parent revision so it cannot enter the revised deliverables.
          const markedEvidence = childExists.evidence.map((item) => ({
            ...item,
            stale: true,
            appliedRevision: item.appliedRevision ?? childExists.specRevision ?? 1,
          }));
          await tx.put(owner, "tasks", {
            ...childExists,
            evidence: markedEvidence,
            state: {
              ...childExists.state,
              supersededByRevision: nextRevision,
              removedByParentRevision: nextRevision,
            },
            updatedAt: nowIso,
          });
        }
      }

      // Invalidate retained children whose work must be re-verified under the new parent revision.
      for (const childId of invalidatedChildTaskIds) {
        const childRow = await tx.rawQuery<{ data: AgentTask }>(
          "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
          [owner, childId],
        );
        const childTask = childRow.rows[0]?.data;
        if (!childTask) continue;
        const bumpedRev = (childTask.specRevision ?? 1) + 1;
        const updatedChild: AgentTask = {
          ...childTask,
          specRevision: bumpedRev,
          state: {
            ...childTask.state,
            needsReverificationForParentRevision: nextRevision,
          },
          updatedAt: nowIso,
        };
        await tx.put(owner, "tasks", updatedChild);
        await this.registerTaskNode(owner, updatedChild, { tx });
        await tx.rawQuery(
          `UPDATE task_tree_nodes
           SET spec_revision = $3, updated_at = $4::timestamptz
           WHERE owner = $1 AND task_id = $2`,
          [owner, childId, bumpedRev, nowIso],
        );
      }

      // Also mark retained completed siblings as requiring parent re-verification under nextRevision.
      const allDescendants = await this.listDescendants(owner, taskId, tx);
      for (const desc of allDescendants) {
        if (affectedSet.has(desc.taskId)) continue;
        const descTask = await tx.get<AgentTask>(owner, "tasks", desc.taskId);
        if (!descTask) continue;
        if (descTask.status === "succeeded") {
          await tx.put(owner, "tasks", {
            ...descTask,
            state: {
              ...descTask.state,
              needsReverificationForParentRevision: nextRevision,
            },
            updatedAt: nowIso,
          });
        }
      }

      await tx.put(owner, "run-events", {
        id: randomUUID(),
        taskId,
        date: nowIso,
        kind: "status",
        title: `Spec revised to v${nextRevision}`,
        detail: input.reason ?? `Changed fields: ${changedFields.join(", ") || "spec"}`,
      });

      return {
        task: updatedParent,
        revision: mapSpecRevisionRow(revRes.rows[0]),
        affectedTaskIds: Array.from(affectedSet),
        cancelledTaskIds: Array.from(new Set(cancelledTaskIds)),
      };
    });
  }

  async requestCancellation(
    owner: string,
    taskId: string,
    options: { requestedBy?: string; reason?: string } = {},
  ): Promise<CancelTaskResult> {
    return this.db.transactionWithRetry((tx) =>
      this.requestCancellationInTx(tx, owner, taskId, options),
    );
  }

  async requestCancellationInTx(
    tx: TxStore,
    owner: string,
    taskId: string,
    options: { requestedBy?: string; reason?: string } = {},
  ): Promise<CancelTaskResult> {
    const targetRow = await tx.rawQuery<{ data: AgentTask }>(
      "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
      [owner, taskId],
    );
    const target = targetRow.rows[0]?.data;
    if (!target) throw new AppError("Task not found", 404);
    if (target.status === "succeeded") {
      throw new AppError("This task is already complete", 409);
    }

    const nowIso = this.nowIso();
    const requestedBy = options.requestedBy ?? "user";
    const reason = options.reason ?? "Stopped by you.";

    const subtreeIds = await this.listSubtreeTaskIds(owner, taskId, tx);
    // Lock all subtree tasks in deterministic ID order to prevent deadlocks.
    const sortedIds = [...subtreeIds].sort();
    const tasksById = new Map<string, AgentTask>();
    for (const id of sortedIds) {
      const row = await tx.rawQuery<{ data: AgentTask }>(
        "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
        [owner, id],
      );
      if (row.rows[0]?.data) {
        tasksById.set(id, row.rows[0].data);
      }
    }

    const depthById = new Map<string, number>();
    const computeDepth = (id: string, guard = new Set<string>()): number => {
      if (depthById.has(id)) return depthById.get(id) ?? 0;
      if (id === taskId || guard.has(id)) return 0;
      guard.add(id);
      const t = tasksById.get(id);
      const parentId =
        t?.parentTaskId ??
        (typeof t?.input.parentTaskId === "string" ? t.input.parentTaskId : null);
      const d = parentId && tasksById.has(parentId) ? computeDepth(parentId, guard) + 1 : 1;
      depthById.set(id, d);
      return d;
    };
    for (const id of sortedIds) computeDepth(id);

    const affectedTaskIds: string[] = [];
    for (const id of sortedIds) {
      const node = tasksById.get(id);
      if (!node) continue;
      if (node.status === "succeeded" && id !== taskId) {
        // Completed descendants stay succeeded; their effect is recorded when parent reconciles.
        continue;
      }
      affectedTaskIds.push(id);
      const rootTaskId = node.rootTaskId ?? target.rootTaskId ?? taskId;
      const nextFence = (node.leaseFence ?? 0) + 1;
      const updatedNode: AgentTask = {
        ...node,
        rootTaskId,
        leaseFence: nextFence,
        leaseId: null,
        leaseUntil: null,
        cancelRequestedAt: node.cancelRequestedAt ?? nowIso,
        updatedAt: nowIso,
      };
      await tx.put(owner, "tasks", updatedNode);
      tasksById.set(id, updatedNode);
      await this.registerTaskNode(owner, updatedNode, { tx });
      await tx.rawQuery(
        `UPDATE task_tree_nodes
         SET lease_fence = $3, updated_at = $4::timestamptz
         WHERE owner = $1 AND task_id = $2`,
        [owner, id, nextFence, nowIso],
      );

      await tx.rawQuery(
        `INSERT INTO task_cancel_intents (
          owner, task_id, root_task_id, requested_by, reason, status,
          observed_effects, requested_at, propagated_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, 'active', '[]'::jsonb, $6::timestamptz, $6::timestamptz, $6::timestamptz)
        ON CONFLICT (owner, task_id) DO UPDATE SET
          reason = CASE
            WHEN task_cancel_intents.status = 'completed' THEN task_cancel_intents.reason
            ELSE EXCLUDED.reason
          END,
          propagated_at = COALESCE(task_cancel_intents.propagated_at, EXCLUDED.propagated_at),
          updated_at = EXCLUDED.updated_at`,
        [owner, id, rootTaskId, requestedBy, reason, nowIso],
      );
    }

    // Reconcile bottom-up (deepest descendants first, then parents up to taskId).
    const bottomUp = [...affectedTaskIds].sort(
      (a, b) => (depthById.get(b) ?? 0) - (depthById.get(a) ?? 0),
    );
    let rootResult: { task: AgentTask; cancelIntent: CancelIntent } | null = null;
    for (const id of bottomUp) {
      const reconciled = await this.reconcileSingleNodeInTx(tx, owner, id);
      if (id === taskId && reconciled) {
        rootResult = reconciled;
      }
    }

    if (!rootResult) {
      const latestTask = await tx.get<AgentTask>(owner, "tasks", taskId);
      const latestIntent = await this.getCancelIntent(owner, taskId, tx);
      if (!latestTask || !latestIntent) {
        throw new AppError("Failed to persist cancellation intent", 500);
      }
      rootResult = { task: latestTask, cancelIntent: latestIntent };
    }

    return {
      task: rootResult.task,
      cancelIntent: rootResult.cancelIntent,
      affectedTaskIds,
    };
  }

  async reconcileCancellation(
    owner: string,
    taskId: string,
  ): Promise<{ task: AgentTask; cancelIntent: CancelIntent | null; transitioned: boolean }> {
    return this.db.transactionWithRetry(async (tx) => {
      const before = await tx.get<AgentTask>(owner, "tasks", taskId);
      if (!before) throw new AppError("Task not found", 404);
      const reconciled = await this.reconcileSingleNodeInTx(tx, owner, taskId);
      if (!reconciled) {
        return { task: before, cancelIntent: null, transitioned: false };
      }

      // Cascade upward to ancestors that also carry a cancellation intent.
      let parentId =
        reconciled.task.parentTaskId ??
        (typeof reconciled.task.input.parentTaskId === "string"
          ? reconciled.task.input.parentTaskId
          : null);
      const visited = new Set<string>([taskId]);
      while (parentId && !visited.has(parentId)) {
        visited.add(parentId);
        const parentIntent = await this.getCancelIntent(owner, parentId, tx);
        if (parentIntent && parentIntent.status !== "completed") {
          const parentRec = await this.reconcileSingleNodeInTx(tx, owner, parentId);
          parentId =
            parentRec?.task.parentTaskId ??
            (typeof parentRec?.task.input.parentTaskId === "string"
              ? parentRec.task.input.parentTaskId
              : null);
        } else {
          break;
        }
      }

      return {
        task: reconciled.task,
        cancelIntent: reconciled.cancelIntent,
        transitioned: before.status !== reconciled.task.status,
      };
    });
  }

  async reconcileSingleNodeInTx(
    tx: TxStore,
    owner: string,
    taskId: string,
  ): Promise<{ task: AgentTask; cancelIntent: CancelIntent } | null> {
    const intent = await this.getCancelIntent(owner, taskId, tx);
    if (!intent) return null;

    const row = await tx.rawQuery<{ data: AgentTask }>(
      "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
      [owner, taskId],
    );
    const task = row.rows[0]?.data;
    if (!task) return null;

    const nowIso = this.nowIso();
    const collectedEffects: ObservedCancelEffect[] = [...intent.observedEffects];

    // 1. Inspect operation_intents for this task.
    const opsRes = await tx.rawQuery<Record<string, unknown>>(
      "SELECT * FROM operation_intents WHERE owner = $1 AND task_id = $2",
      [owner, taskId],
    );
    let hasUncertainWrite = false;
    let hasInFlightWrite = false;
    for (const opRow of opsRes.rows) {
      const op = mapOperationRow(opRow);
      if (op.status === "uncertain" || op.status === "needs_manual_review") {
        hasUncertainWrite = true;
      } else if (op.status === "executing") {
        hasInFlightWrite = true;
      } else if (op.status === "confirmed_applied") {
        collectedEffects.push({
          operationKey: op.operationKey,
          operationKind: op.operationKind,
          resourceType: op.resourceType,
          resourceId: op.resourceId,
          summary: `${op.operationKind} on ${op.resourceType}:${op.resourceId} already applied`,
          ...(op.externalReceipt ? { receipt: op.externalReceipt } : {}),
          recordedAt: op.updatedAt,
        });
      }
    }

    // 2. Inspect reviewed actions linked to this task.
    const linkedActions = await tx.listByTaskId<ActionProposal>(owner, "actions", taskId);
    for (const action of linkedActions) {
      if (action.status === "outcome_unknown") {
        hasUncertainWrite = true;
      } else if (action.status === "executing") {
        hasInFlightWrite = true;
      } else if (action.status === "succeeded") {
        collectedEffects.push({
          operationKey: action.operationKey ?? action.id,
          operationKind: action.kind,
          resourceType: "action",
          resourceId: action.id,
          summary: `${action.title} already succeeded${action.result ? `: ${action.result}` : ""}`,
          recordedAt: action.createdAt,
        });
      }
    }

    // 3. Inspect descendants for any unstopped children or already-produced effects.
    const subtreeIds = await this.listSubtreeTaskIds(owner, taskId, tx);
    let hasUnstoppedChild = false;
    for (const childId of subtreeIds) {
      if (childId === taskId) continue;
      const childTask = await tx.get<AgentTask>(owner, "tasks", childId);
      if (!childTask) continue;
      if (!STOPPED_CHILD_STATUSES.has(childTask.status)) {
        hasUnstoppedChild = true;
      }
      if (childTask.status === "succeeded") {
        collectedEffects.push({
          operationKind: "subtask",
          resourceType: "task",
          resourceId: childTask.id,
          summary: `Subtask "${childTask.title}" completed prior to cancellation`,
          recordedAt: childTask.updatedAt,
        });
      }
      const childIntent = await this.getCancelIntent(owner, childId, tx);
      if (childIntent && childIntent.observedEffects.length > 0) {
        collectedEffects.push(...childIntent.observedEffects);
      }
    }

    const mergedEffects = dedupeEffects(collectedEffects);
    let nextTaskStatus: AgentTask["status"];
    let nextIntentStatus: CancelIntentStatus;
    let completedAt: string | null = intent.completedAt ?? null;

    if (hasUncertainWrite) {
      nextTaskStatus = "uncertain";
      nextIntentStatus = "reconciling";
    } else if (hasInFlightWrite || hasUnstoppedChild) {
      nextTaskStatus = "cancelling";
      nextIntentStatus = "reconciling";
    } else {
      nextTaskStatus = "cancelled";
      nextIntentStatus = "completed";
      completedAt = completedAt ?? nowIso;
    }

    const intentRes = await tx.rawQuery<Record<string, unknown>>(
      `UPDATE task_cancel_intents
       SET status = $3,
           observed_effects = $4::jsonb,
           completed_at = $5::timestamptz,
           updated_at = $6::timestamptz
       WHERE owner = $1 AND task_id = $2
       RETURNING *`,
      [owner, taskId, nextIntentStatus, JSON.stringify(mergedEffects), completedAt, nowIso],
    );
    const updatedIntent = mapCancelIntentRow(intentRes.rows[0]);

    const resultMessage =
      nextTaskStatus === "cancelled"
        ? mergedEffects.length > 0
          ? `Stopped (${mergedEffects.length} prior effect(s) observed and preserved; compensation requires separate approval).`
          : intent.reason === "Stopped by you."
            ? "Stopped by you."
            : intent.reason
        : nextTaskStatus === "uncertain"
          ? "Cancellation waiting for uncertain write reconciliation."
          : "Cancelling in-flight work and subtasks.";

    const updatedTask: AgentTask = {
      ...task,
      status: nextTaskStatus,
      leaseId: null,
      leaseUntil: null,
      error: null,
      cancelRequestedAt: task.cancelRequestedAt ?? intent.requestedAt,
      result: resultMessage,
      state: {
        ...task.state,
        ...(mergedEffects.length > 0 ? { observedEffects: mergedEffects } : {}),
      },
      updatedAt: nowIso,
    };
    await tx.put(owner, "tasks", updatedTask);
    await tx.rawQuery(
      `UPDATE task_tree_nodes
       SET status = $3, updated_at = $4::timestamptz
       WHERE owner = $1 AND task_id = $2`,
      [owner, taskId, nextTaskStatus, nowIso],
    );

    return { task: updatedTask, cancelIntent: updatedIntent };
  }

  async assertRunFresh(
    owner: string,
    params: {
      taskId: string;
      runId: string;
      leaseFence: number;
      appliedRevision: number;
      boundary: ReliabilityBoundary;
    },
    tx?: Store,
  ): Promise<AgentTask> {
    const store = tx ?? this.db;
    const task = await store.get<AgentTask>(owner, "tasks", params.taskId);
    if (!task) {
      throw new StaleRunError(
        params.taskId,
        params.runId,
        params.appliedRevision,
        params.appliedRevision,
        params.boundary,
        `Task ${params.taskId} no longer exists`,
      );
    }

    const latestRevision = task.specRevision ?? 1;
    if (latestRevision !== params.appliedRevision) {
      throw new StaleRunError(
        params.taskId,
        params.runId,
        params.appliedRevision,
        latestRevision,
        params.boundary,
      );
    }

    // Check parent spec revision drift if this is a child task bound to a parent revision.
    const parentId =
      task.parentTaskId ??
      (typeof task.input.parentTaskId === "string" ? task.input.parentTaskId : null);
    const boundParentRevision =
      typeof task.input.parentSpecRevision === "number" ? task.input.parentSpecRevision : null;
    if (parentId && boundParentRevision !== null) {
      const parent = await store.get<AgentTask>(owner, "tasks", parentId);
      const parentRevision = parent?.specRevision ?? 1;
      if (parent && parentRevision > boundParentRevision) {
        const removedChildren = asJsonArray<string>(parent.state.removedChildTaskIds);
        if (
          removedChildren.includes(params.taskId) ||
          task.state.removedByParentRevision !== undefined ||
          task.state.needsReverificationForParentRevision !== undefined
        ) {
          throw new StaleRunError(
            params.taskId,
            params.runId,
            params.appliedRevision,
            parentRevision,
            params.boundary,
            `Parent task ${parentId} revised spec from v${boundParentRevision} to v${parentRevision}; child run ${params.runId} is stale at ${params.boundary}`,
          );
        }
      }
    }

    const cancelIntent = await this.getCancelIntent(owner, params.taskId, store);
    if (cancelIntent) {
      if (cancelIntent.reason.startsWith("Spec revised")) {
        throw new StaleRunError(
          params.taskId,
          params.runId,
          params.appliedRevision,
          Math.max(latestRevision, params.appliedRevision + 1),
          params.boundary,
          cancelIntent.reason,
        );
      }
      throw new TaskCancelledError(params.taskId, cancelIntent.reason);
    }

    if (
      task.leaseId !== params.runId ||
      (task.leaseFence ?? 0) !== params.leaseFence ||
      task.status !== "running"
    ) {
      throw new Error("LOST_LEASE");
    }

    return task;
  }

  /**
   * Checks whether an interrupted/aborted run was actually invalidated by a spec revision
   * or a cancellation intent (so abort signals never misclassify stale runs as generic crashes).
   */
  async classifyInterruption(
    owner: string,
    params: { taskId: string; runId: string; appliedRevision: number },
  ): Promise<
    | { kind: "stale"; latestRevision: number; reason: string }
    | { kind: "cancelled"; reason: string }
    | { kind: "lost_lease" }
  > {
    const task = await this.db.get<AgentTask>(owner, "tasks", params.taskId);
    const latestRevision = task?.specRevision ?? params.appliedRevision;
    if (task && latestRevision !== params.appliedRevision) {
      return {
        kind: "stale",
        latestRevision,
        reason: `Run ${params.runId} applied v${params.appliedRevision}, superseded by v${latestRevision}`,
      };
    }
    const cancelIntent = await this.getCancelIntent(owner, params.taskId);
    if (cancelIntent) {
      if (cancelIntent.reason.startsWith("Spec revised")) {
        return {
          kind: "stale",
          latestRevision: Math.max(latestRevision, params.appliedRevision + 1),
          reason: cancelIntent.reason,
        };
      }
      return { kind: "cancelled", reason: cancelIntent.reason };
    }
    return { kind: "lost_lease" };
  }

  async markRunStale(
    owner: string,
    params: {
      taskId: string;
      runId: string;
      appliedRevision: number;
      reason: string;
      staleEvidence?: Evidence[];
      requeueIfActive?: boolean;
    },
  ): Promise<void> {
    await this.db.transactionWithRetry(async (tx) => {
      const nowIso = this.nowIso();

      await tx.rawQuery(
        `UPDATE task_runs
         SET status = 'stale', stale_reason = $3, finished_at = $4::timestamptz
         WHERE owner = $1 AND run_id = $2`,
        [owner, params.runId, params.reason, nowIso],
      );

      await tx.compareAndSwap(
        owner,
        "runs",
        params.runId,
        {},
        {
          status: "stale",
          staleReason: params.reason,
          appliedRevision: params.appliedRevision,
          finishedAt: nowIso,
        },
      );

      const taskRow = await tx.rawQuery<{ data: AgentTask }>(
        "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
        [owner, params.taskId],
      );
      const task = taskRow.rows[0]?.data;
      if (!task) return;

      // Preserve all evidence produced by this stale run and mark it explicitly `stale: true`.
      const existingEvidence = task.evidence.map((item) =>
        item.runId === params.runId ||
        (item.appliedRevision !== undefined && item.appliedRevision <= params.appliedRevision)
          ? {
              ...item,
              stale: true,
              appliedRevision: item.appliedRevision ?? params.appliedRevision,
              runId: item.runId ?? params.runId,
            }
          : item,
      );
      const existingIds = new Set(existingEvidence.map((e) => e.id));
      const extraStaleEvidence = (params.staleEvidence ?? [])
        .filter((e) => !existingIds.has(e.id))
        .map((e) => ({
          ...e,
          stale: true,
          appliedRevision: e.appliedRevision ?? params.appliedRevision,
          runId: e.runId ?? params.runId,
        }));
      const mergedEvidence = [...existingEvidence, ...extraStaleEvidence];

      const priorStaleRuns = asJsonArray<Record<string, unknown>>(task.state.staleRuns);
      const staleRuns = [
        ...priorStaleRuns.filter((r) => r.runId !== params.runId),
        {
          runId: params.runId,
          appliedRevision: params.appliedRevision,
          reason: params.reason,
          markedAt: nowIso,
          evidenceCount: mergedEvidence.filter((e) => e.runId === params.runId).length,
        },
      ];

      const cancelIntent = await this.getCancelIntent(owner, params.taskId, tx);
      const shouldRequeue =
        !cancelIntent &&
        params.requeueIfActive !== false &&
        task.leaseId === params.runId &&
        task.status === "running";

      const { pendingClaimKind: _prevClaim, ...cleanState } = task.state;
      const updatedTask: AgentTask = {
        ...task,
        evidence: mergedEvidence,
        ...(shouldRequeue
          ? {
              status: "queued" as const,
              leaseId: null,
              leaseUntil: null,
              state: { ...cleanState, staleRuns, pendingClaimKind: "resume" },
            }
          : {
              state: { ...task.state, staleRuns },
            }),
        updatedAt: nowIso,
      };
      await tx.put(owner, "tasks", updatedTask);
      await tx.rawQuery(
        `UPDATE task_tree_nodes
         SET status = $3, updated_at = $4::timestamptz
         WHERE owner = $1 AND task_id = $2`,
        [owner, params.taskId, updatedTask.status, nowIso],
      );

      if (cancelIntent) {
        await this.reconcileSingleNodeInTx(tx, owner, params.taskId);
      }

      await tx.put(owner, "run-events", {
        id: randomUUID(),
        taskId: params.taskId,
        date: nowIso,
        kind: "status",
        title: "Stale run isolated",
        detail: params.reason,
      });
    });
  }

  /**
   * Delivery boundary verification used by `AgentService.publishOutcome()`.
   * Returns `{ allow: true }` or `{ allow: false, reason }` if delivery must be blocked as stale/cancelled.
   */
  async verifyDeliveryBoundary(
    owner: string,
    savedSnapshot: AgentTask,
    latestTask: AgentTask,
  ): Promise<{ allow: boolean; reason?: string }> {
    const savedRev = savedSnapshot.specRevision ?? 1;
    const latestRev = latestTask.specRevision ?? 1;
    if (savedRev < latestRev) {
      return {
        allow: false,
        reason: `Delivery snapshot v${savedRev} is older than current task spec v${latestRev}`,
      };
    }

    if (latestTask.status === "cancelling") {
      return {
        allow: false,
        reason: "Task is still cancelling and has not settled",
      };
    }

    const cancelIntent = await this.getCancelIntent(owner, latestTask.id);
    if (cancelIntent && latestTask.status === "succeeded") {
      return {
        allow: false,
        reason: `Task has cancellation intent (${cancelIntent.reason}); suppressing success delivery`,
      };
    }

    const parentId =
      latestTask.parentTaskId ??
      (typeof latestTask.input.parentTaskId === "string" ? latestTask.input.parentTaskId : null);
    const boundParentRevision =
      typeof latestTask.input.parentSpecRevision === "number"
        ? latestTask.input.parentSpecRevision
        : null;
    if (parentId && boundParentRevision !== null) {
      const parent = await this.db.get<AgentTask>(owner, "tasks", parentId);
      const parentRev = parent?.specRevision ?? 1;
      if (parent && parentRev > boundParentRevision) {
        const removedChildren = asJsonArray<string>(parent.state.removedChildTaskIds);
        if (
          removedChildren.includes(latestTask.id) ||
          latestTask.state.removedByParentRevision !== undefined ||
          latestTask.state.supersededByRevision !== undefined ||
          cancelIntent?.reason.startsWith("Spec revised")
        ) {
          return {
            allow: false,
            reason: `Child task bound to parent v${boundParentRevision} was superseded by parent v${parentRev}`,
          };
        }
      }
    }

    return { allow: true };
  }

  async getTaskReliabilitySnapshot(
    owner: string,
    taskId: string,
    breaker: ReliabilityBreakerService,
  ): Promise<TaskReliabilitySnapshot> {
    const task = await this.db.get<AgentTask>(owner, "tasks", taskId);
    if (!task) throw new AppError("Task not found", 404);
    const [node, cancelIntent, specRevisions, runs, descendants, opsRes, controlState] =
      await Promise.all([
        this.getTaskTreeNode(owner, taskId),
        this.getCancelIntent(owner, taskId),
        this.listSpecRevisions(owner, taskId),
        this.listTaskRuns(owner, taskId),
        this.listDescendants(owner, taskId),
        this.db.rawQuery<Record<string, unknown>>(
          "SELECT * FROM operation_intents WHERE owner = $1 AND task_id = $2 ORDER BY created_at ASC",
          [owner, taskId],
        ),
        breaker.getState(),
      ]);

    return {
      taskId: task.id,
      rootTaskId: node?.rootTaskId ?? task.rootTaskId ?? task.id,
      parentTaskId:
        node?.parentTaskId ??
        task.parentTaskId ??
        (typeof task.input.parentTaskId === "string" ? task.input.parentTaskId : null),
      reliabilityMode: node?.reliabilityMode ?? task.reliabilityMode ?? "legacy",
      status: task.status,
      specRevision: task.specRevision ?? node?.specRevision ?? 1,
      leaseFence: task.leaseFence ?? node?.leaseFence ?? 0,
      cancelIntent,
      specRevisions,
      runs,
      descendants,
      operations: opsRes.rows.map(mapOperationRow),
      controlState,
    };
  }
}
