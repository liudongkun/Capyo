import { createHash, randomUUID } from "node:crypto";
import type { AgentTask } from "../../../../../packages/domain/src/agent.ts";
import type { ActionProposal } from "../../../../../packages/domain/src/index.ts";
import type {
  LogicalResourceBinding,
  ObservedCancelEffect,
  OperationIntentRecord,
  OperationIntentStatus,
  OperationReconcileResult,
} from "../../../../../packages/domain/src/reliability.ts";
import type { CreativeSpace } from "../../../../../packages/domain/src/spaces.ts";
import type { Store, TxStore } from "../../db.ts";
import { AppError } from "../../errors.ts";
import { LostLeaseError } from "../worker.ts";
import type { ReliabilityBreakerService } from "./control.ts";
import { OperationFrozenError, TaskCancelledError } from "./errors.ts";
import type { SpecCancelService } from "./spec-cancel.ts";

function sha256(input: string): string {
  return createHash("sha256").update(input).digest("hex");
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
    status: row.status as OperationIntentStatus,
    lastRunId: row.last_run_id == null ? null : String(row.last_run_id),
    lastLeaseFence: row.last_lease_fence == null ? null : asNumber(row.last_lease_fence),
    fencingToken: row.fencing_token == null ? null : asNumber(row.fencing_token),
    attemptCount: asNumber(row.attempt_count, 0),
    executorLeaseUntil: asNullableIsoString(row.executor_lease_until),
    externalReceipt: row.external_receipt == null ? null : asJsonObject(row.external_receipt),
    lastError: row.last_error == null ? null : String(row.last_error),
    reconciliationHistory: asJsonArray<OperationReconcileResult>(row.reconciliation_history),
    createdAt: asIsoString(row.created_at),
    updatedAt: asIsoString(row.updated_at),
  };
}

function mapBindingRow(row: Record<string, unknown>): LogicalResourceBinding {
  return {
    owner: String(row.owner),
    resourceType: String(row.resource_type),
    logicalKey: String(row.logical_key),
    concreteResourceId: String(row.concrete_resource_id),
    operationKey: String(row.operation_key),
    createdAt: asIsoString(row.created_at),
  };
}

/** Deterministic cross-run logical operation key builders (never embed runId/leaseId/attempts/timestamp). */
export function buildSpaceCreateOperationKey(
  rootTaskId: string,
  taskId: string,
  logicalBoardKey: string,
): string {
  return `op:v1:${rootTaskId}:${taskId}:space.create:${logicalBoardKey}`;
}

export function buildSpaceUpdateOperationKey(
  rootTaskId: string,
  taskId: string,
  spaceId: string,
  stepLogicalKey: string,
): string {
  return `op:v1:${rootTaskId}:${taskId}:space.update:${spaceId}:step:${stepLogicalKey}`;
}

export function buildActionOperationKey(
  rootTaskId: string,
  taskId: string,
  kind: string,
  logicalActionKey: string,
): string {
  return `op:v1:${rootTaskId}:${taskId}:${kind}:${logicalActionKey}`;
}

export interface OperationReconciler {
  readonly supportedKinds: readonly string[];
  reconcile(owner: string, intent: OperationIntentRecord): Promise<OperationReconcileResult>;
}

export class OperationReconcilerRegistry {
  private readonly handlers = new Map<string, OperationReconciler>();

  register(reconciler: OperationReconciler): void {
    for (const kind of reconciler.supportedKinds) {
      this.handlers.set(kind, reconciler);
    }
  }

  get(operationKind: string): OperationReconciler | undefined {
    return this.handlers.get(operationKind);
  }
}

export interface BeginOperationInput {
  owner: string;
  operationKey: string;
  taskId: string;
  rootTaskId: string;
  runId: string;
  leaseFence: number;
  appliedRevision: number;
  resourceType: string;
  resourceId: string;
  operationKind: string;
  payloadHash: string;
  idempotencyToken?: string;
  fencingToken?: number | null;
  execLeaseMs?: number;
  /** True for reviewed action gates where the task is `waiting_approval` rather than `running`. */
  allowWaitingApprovalTask?: boolean;
}

export type BeginOperationResult =
  | { status: "executing"; intent: OperationIntentRecord }
  | { status: "already_applied"; intent: OperationIntentRecord };

export interface ReconcileOperationOutcome {
  intent: OperationIntentRecord;
  result: OperationReconcileResult | null;
  changed: boolean;
}

const FROZEN_STATUSES = new Set<OperationIntentStatus>([
  "executing",
  "uncertain",
  "needs_manual_review",
]);

export class OperationLedgerService {
  readonly reconcilers = new OperationReconcilerRegistry();
  private readonly now: () => number;
  private readonly execLeaseMs: number;
  private readonly maxReconcileAttempts: number;

  constructor(
    private readonly db: Store,
    private readonly breaker: ReliabilityBreakerService,
    private readonly specCancel: SpecCancelService,
    options: { now?: () => number; execLeaseMs?: number; maxReconcileAttempts?: number } = {},
  ) {
    this.now = options.now ?? (() => Date.now());
    this.execLeaseMs = options.execLeaseMs ?? 60_000;
    this.maxReconcileAttempts = options.maxReconcileAttempts ?? 3;
  }

  private nowIso(): string {
    return new Date(this.now()).toISOString();
  }

  async getOperation(
    owner: string,
    operationKey: string,
    tx?: Store,
  ): Promise<OperationIntentRecord | null> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      "SELECT * FROM operation_intents WHERE owner = $1 AND operation_key = $2",
      [owner, operationKey],
    );
    return res.rows[0] ? mapOperationRow(res.rows[0]) : null;
  }

  async listOperationsByTask(
    owner: string,
    taskId: string,
    tx?: Store,
  ): Promise<OperationIntentRecord[]> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      "SELECT * FROM operation_intents WHERE owner = $1 AND task_id = $2 ORDER BY created_at ASC",
      [owner, taskId],
    );
    return res.rows.map(mapOperationRow);
  }

  async getLogicalBinding(
    owner: string,
    resourceType: string,
    logicalKey: string,
    tx?: Store,
  ): Promise<LogicalResourceBinding | null> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      `SELECT * FROM logical_resource_bindings
       WHERE owner = $1 AND resource_type = $2 AND logical_key = $3`,
      [owner, resourceType, logicalKey],
    );
    return res.rows[0] ? mapBindingRow(res.rows[0]) : null;
  }

  /**
   * Checks whether any operation for `taskId` is frozen in `executing`/`uncertain`/`needs_manual_review`.
   */
  async assertNoFrozenOperations(owner: string, taskId: string, tx?: Store): Promise<void> {
    const ops = await this.listOperationsByTask(owner, taskId, tx);
    for (const op of ops) {
      if (FROZEN_STATUSES.has(op.status)) {
        throw new OperationFrozenError(op.operationKey, op.status);
      }
    }
  }

  /**
   * Registers or re-enters a cross-run logical write operation.
   * - Respects `ReliabilityBreakerService` (`WritePausedError` 503 for new writes).
   * - Freezes duplicate writes when status is `executing`, `uncertain`, or `needs_manual_review`.
   * - Returns existing receipt immediately when `confirmed_applied` (zero duplicate side effects).
   */
  async beginOperation(input: BeginOperationInput): Promise<BeginOperationResult> {
    return this.db.transactionWithRetry(async (tx) => {
      const nowMs = this.now();
      const nowIso = new Date(nowMs).toISOString();
      const leaseUntilIso = new Date(
        nowMs + Math.max(1, input.execLeaseMs ?? this.execLeaseMs),
      ).toISOString();

      const existingRes = await tx.rawQuery<Record<string, unknown>>(
        `SELECT * FROM operation_intents
         WHERE owner = $1 AND operation_key = $2
         FOR UPDATE`,
        [input.owner, input.operationKey],
      );
      const existing = existingRes.rows[0] ? mapOperationRow(existingRes.rows[0]) : null;

      if (existing) {
        if (existing.status === "confirmed_applied") {
          return { status: "already_applied", intent: existing };
        }
        if (FROZEN_STATUSES.has(existing.status)) {
          throw new OperationFrozenError(existing.operationKey, existing.status);
        }
      }

      // Write breaker blocks new or retried writes before any side effect is dispatched.
      await this.breaker.assertWritesAllowed(input.operationKind, tx);

      // Verify task freshness / authorization and absence of cancellation intent.
      if (input.allowWaitingApprovalTask) {
        const cancelIntent = await this.specCancel.getCancelIntent(input.owner, input.taskId, tx);
        if (cancelIntent) {
          throw new TaskCancelledError(input.taskId, cancelIntent.reason);
        }
        const task = await tx.get<AgentTask>(input.owner, "tasks", input.taskId);
        if (!task || !["running", "waiting_approval"].includes(task.status)) {
          throw new LostLeaseError();
        }
      } else {
        try {
          await this.specCancel.assertRunFresh(
            input.owner,
            {
              taskId: input.taskId,
              runId: input.runId,
              leaseFence: input.leaseFence,
              appliedRevision: input.appliedRevision,
              boundary: "tool_write",
            },
            tx,
          );
        } catch (error) {
          if (error instanceof Error && error.message === "LOST_LEASE") {
            throw new LostLeaseError();
          }
          throw error;
        }
      }

      if (existing) {
        const updatedRes = await tx.rawQuery<Record<string, unknown>>(
          `UPDATE operation_intents
           SET status = 'executing',
               spec_revision = $3,
               payload_hash = $4,
               last_run_id = $5,
               last_lease_fence = $6,
               fencing_token = COALESCE($7, fencing_token),
               attempt_count = attempt_count + 1,
               executor_lease_until = $8::timestamptz,
               last_error = NULL,
               updated_at = $9::timestamptz
           WHERE owner = $1 AND operation_key = $2
           RETURNING *`,
          [
            input.owner,
            input.operationKey,
            input.appliedRevision,
            input.payloadHash,
            input.runId,
            input.leaseFence,
            input.fencingToken ?? null,
            leaseUntilIso,
            nowIso,
          ],
        );
        return { status: "executing", intent: mapOperationRow(updatedRes.rows[0]) };
      }

      const idempotencyToken =
        input.idempotencyToken ?? sha256(`${input.owner}:${input.operationKey}`);
      const insertedRes = await tx.rawQuery<Record<string, unknown>>(
        `INSERT INTO operation_intents (
          owner, operation_key, task_id, root_task_id, spec_revision,
          resource_type, resource_id, operation_kind, payload_hash,
          idempotency_token, status, last_run_id, last_lease_fence,
          fencing_token, attempt_count, executor_lease_until,
          created_at, updated_at
        )
        VALUES (
          $1, $2, $3, $4, $5,
          $6, $7, $8, $9,
          $10, 'executing', $11, $12,
          $13, 1, $14::timestamptz,
          $15::timestamptz, $15::timestamptz
        )
        RETURNING *`,
        [
          input.owner,
          input.operationKey,
          input.taskId,
          input.rootTaskId,
          input.appliedRevision,
          input.resourceType,
          input.resourceId,
          input.operationKind,
          input.payloadHash,
          idempotencyToken,
          input.runId,
          input.leaseFence,
          input.fencingToken ?? null,
          leaseUntilIso,
          nowIso,
        ],
      );
      return { status: "executing", intent: mapOperationRow(insertedRes.rows[0]) };
    });
  }

  /**
   * Records a confirmed receipt (including late receipts arriving while a task is `cancelling`
   * or `uncertain`, and allowed even when write breaker `pauseNewWrites = true`).
   */
  async completeOperation(
    owner: string,
    operationKey: string,
    receipt: Record<string, unknown>,
    options: {
      resourceId?: string;
      fencingToken?: number | null;
      bindLogicalResource?: {
        resourceType: string;
        logicalKey: string;
        concreteResourceId: string;
      };
    } = {},
  ): Promise<OperationIntentRecord> {
    return this.db.transactionWithRetry(async (tx) => {
      const nowIso = this.nowIso();
      const rowRes = await tx.rawQuery<Record<string, unknown>>(
        `SELECT * FROM operation_intents
         WHERE owner = $1 AND operation_key = $2
         FOR UPDATE`,
        [owner, operationKey],
      );
      if (!rowRes.rows[0]) {
        throw new AppError(`Operation intent not found: ${operationKey}`, 404);
      }
      const existing = mapOperationRow(rowRes.rows[0]);
      const finalResourceId = options.resourceId ?? existing.resourceId;

      const updatedRes = await tx.rawQuery<Record<string, unknown>>(
        `UPDATE operation_intents
         SET status = 'confirmed_applied',
             resource_id = $3,
             fencing_token = COALESCE($4, fencing_token),
             external_receipt = $5::jsonb,
             executor_lease_until = NULL,
             last_error = NULL,
             updated_at = $6::timestamptz
         WHERE owner = $1 AND operation_key = $2
         RETURNING *`,
        [
          owner,
          operationKey,
          finalResourceId,
          options.fencingToken ?? null,
          JSON.stringify(receipt),
          nowIso,
        ],
      );
      const updated = mapOperationRow(updatedRes.rows[0]);

      if (options.bindLogicalResource) {
        await tx.rawQuery(
          `INSERT INTO logical_resource_bindings (
            owner, resource_type, logical_key, concrete_resource_id, operation_key, created_at
          )
          VALUES ($1, $2, $3, $4, $5, $6::timestamptz)
          ON CONFLICT (owner, resource_type, logical_key) DO NOTHING`,
          [
            owner,
            options.bindLogicalResource.resourceType,
            options.bindLogicalResource.logicalKey,
            options.bindLogicalResource.concreteResourceId,
            operationKey,
            nowIso,
          ],
        );
      }

      await this.settleTaskAfterOperationResolutionInTx(tx, owner, updated, receipt);
      return updated;
    });
  }

  async markOperationNotApplied(
    owner: string,
    operationKey: string,
    errorDetail: string,
  ): Promise<OperationIntentRecord> {
    return this.db.transactionWithRetry(async (tx) => {
      const nowIso = this.nowIso();
      const updatedRes = await tx.rawQuery<Record<string, unknown>>(
        `UPDATE operation_intents
         SET status = 'confirmed_not_applied',
             executor_lease_until = NULL,
             last_error = $3,
             updated_at = $4::timestamptz
         WHERE owner = $1 AND operation_key = $2
         RETURNING *`,
        [owner, operationKey, errorDetail, nowIso],
      );
      if (!updatedRes.rows[0]) {
        throw new AppError(`Operation intent not found: ${operationKey}`, 404);
      }
      const updated = mapOperationRow(updatedRes.rows[0]);
      await this.settleTaskAfterOperationResolutionInTx(tx, owner, updated);
      return updated;
    });
  }

  async markUncertain(
    owner: string,
    operationKey: string,
    errorDetail: string,
  ): Promise<OperationIntentRecord> {
    return this.db.transactionWithRetry(async (tx) => {
      const nowIso = this.nowIso();
      const updatedRes = await tx.rawQuery<Record<string, unknown>>(
        `UPDATE operation_intents
         SET status = 'uncertain',
             executor_lease_until = NULL,
             last_error = $3,
             updated_at = $4::timestamptz
         WHERE owner = $1 AND operation_key = $2
         RETURNING *`,
        [owner, operationKey, errorDetail, nowIso],
      );
      if (!updatedRes.rows[0]) {
        throw new AppError(`Operation intent not found: ${operationKey}`, 404);
      }
      const updated = mapOperationRow(updatedRes.rows[0]);

      const taskRow = await tx.rawQuery<{ data: AgentTask }>(
        "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
        [owner, updated.taskId],
      );
      const task = taskRow.rows[0]?.data;
      if (task && task.status !== "cancelled" && task.status !== "succeeded") {
        await tx.put(owner, "tasks", {
          ...task,
          status: "uncertain",
          leaseId: null,
          leaseUntil: null,
          error: errorDetail,
          updatedAt: nowIso,
        });
        await tx.rawQuery(
          `UPDATE task_tree_nodes
           SET status = 'uncertain', updated_at = $3::timestamptz
           WHERE owner = $1 AND task_id = $2`,
          [owner, updated.taskId, nowIso],
        );
      }

      const cancelIntent = await this.specCancel.getCancelIntent(owner, updated.taskId, tx);
      if (cancelIntent) {
        await this.specCancel.reconcileSingleNodeInTx(tx, owner, updated.taskId);
      }

      return updated;
    });
  }

  /**
   * Multi-process safe recovery: ONLY transitions `executing` operations whose
   * `executor_lease_until <= now` to `uncertain`, leaving live workers untouched.
   */
  async recoverExpiredExecutingOperations(
    nowMs: number = this.now(),
  ): Promise<OperationIntentRecord[]> {
    const nowIso = new Date(nowMs).toISOString();
    const expiredOps = await this.db.transactionWithRetry(async (tx) => {
      const res = await tx.rawQuery<Record<string, unknown>>(
        `UPDATE operation_intents
         SET status = 'uncertain',
             executor_lease_until = NULL,
             last_error = COALESCE(last_error, 'Execution lease expired before receipt was recorded'),
             updated_at = $1::timestamptz
         WHERE status = 'executing'
           AND executor_lease_until IS NOT NULL
           AND executor_lease_until <= $1::timestamptz
         RETURNING *`,
        [nowIso],
      );
      const recovered = res.rows.map(mapOperationRow);

      for (const op of recovered) {
        const taskRow = await tx.rawQuery<{ data: AgentTask }>(
          "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
          [op.owner, op.taskId],
        );
        const task = taskRow.rows[0]?.data;
        if (task && !["cancelled", "succeeded"].includes(task.status)) {
          await tx.put(op.owner, "tasks", {
            ...task,
            status: "uncertain",
            leaseId: null,
            leaseUntil: null,
            error: op.lastError ?? "Execution lease expired before receipt was recorded",
            updatedAt: nowIso,
          });
          await tx.rawQuery(
            `UPDATE task_tree_nodes
             SET status = 'uncertain', updated_at = $3::timestamptz
             WHERE owner = $1 AND task_id = $2`,
            [op.owner, op.taskId, nowIso],
          );
        }
        const cancelIntent = await this.specCancel.getCancelIntent(op.owner, op.taskId, tx);
        if (cancelIntent) {
          await this.specCancel.reconcileSingleNodeInTx(tx, op.owner, op.taskId);
        }
      }
      return recovered;
    });

    // Also safely recover lease-expired `actions` records (never touching live executing actions
    // whose executorLeaseUntil is still in the future).
    await this.db.rawQuery(
      `UPDATE records
       SET data = data || '{"status":"outcome_unknown","error":"Execution lease expired before provider receipt was recorded. Reconcile before retrying."}'::jsonb,
           updated_at = now()
       WHERE kind = 'actions'
         AND data->>'status' = 'executing'
         AND (
           data->>'executorLeaseUntil' IS NULL
           OR (data->>'executorLeaseUntil')::timestamptz <= $1::timestamptz
         )`,
      [nowIso],
    );

    return expiredOps;
  }

  /**
   * Read-only reconciliation for an `uncertain` (or expired `executing`) operation.
   * Deliberately NOT blocked by `ReliabilityBreakerService` so in-flight/unknown writes
   * continue converging while new writes are paused.
   */
  async reconcileOperation(
    owner: string,
    operationKey: string,
  ): Promise<ReconcileOperationOutcome> {
    let intent = await this.getOperation(owner, operationKey);
    if (!intent) {
      throw new AppError(`Operation intent not found: ${operationKey}`, 404);
    }
    if (intent.status === "confirmed_applied") {
      return { intent, result: null, changed: false };
    }
    if (
      intent.status === "executing" &&
      intent.executorLeaseUntil &&
      Date.parse(intent.executorLeaseUntil) <= this.now()
    ) {
      intent = await this.markUncertain(
        owner,
        operationKey,
        "Execution lease expired before receipt was recorded",
      );
    }
    if (intent.status !== "uncertain" && intent.status !== "needs_manual_review") {
      return { intent, result: null, changed: false };
    }

    const reconciler = this.reconcilers.get(intent.operationKind);
    if (!reconciler) {
      throw new AppError(
        `No read-only reconciler registered for operation kind "${intent.operationKind}"`,
        503,
      );
    }

    const rawResult = await reconciler.reconcile(owner, intent);
    // Incomplete evidence can NEVER be treated as confirmed_not_applied.
    const effectiveOutcome: OperationReconcileResult["outcome"] =
      rawResult.outcome === "confirmed_not_applied" && !rawResult.evidenceComplete
        ? "still_unknown"
        : rawResult.outcome;
    const normalizedResult: OperationReconcileResult = {
      ...rawResult,
      outcome: effectiveOutcome,
    };

    const updated = await this.db.transactionWithRetry(async (tx) => {
      const nowIso = this.nowIso();
      const rowRes = await tx.rawQuery<Record<string, unknown>>(
        `SELECT * FROM operation_intents
         WHERE owner = $1 AND operation_key = $2
         FOR UPDATE`,
        [owner, operationKey],
      );
      const current = rowRes.rows[0] ? mapOperationRow(rowRes.rows[0]) : null;
      if (!current) throw new AppError(`Operation intent not found: ${operationKey}`, 404);
      if (current.status === "confirmed_applied") return current;

      const history = [...current.reconciliationHistory, normalizedResult];

      if (effectiveOutcome === "confirmed_applied") {
        const finalResourceId = normalizedResult.resourceId ?? current.resourceId;
        const receipt: Record<string, unknown> = {
          ...(current.externalReceipt ?? {}),
          ...(normalizedResult.externalId ? { externalId: normalizedResult.externalId } : {}),
          ...(normalizedResult.resourceId ? { resourceId: normalizedResult.resourceId } : {}),
          ...(normalizedResult.resourceVersion !== undefined
            ? { resourceVersion: normalizedResult.resourceVersion }
            : {}),
          detail: normalizedResult.detail,
          reconciledAt: normalizedResult.checkedAt,
        };
        const res = await tx.rawQuery<Record<string, unknown>>(
          `UPDATE operation_intents
           SET status = 'confirmed_applied',
               resource_id = $3,
               external_receipt = $4::jsonb,
               executor_lease_until = NULL,
               last_error = NULL,
               reconciliation_history = $5::jsonb,
               updated_at = $6::timestamptz
           WHERE owner = $1 AND operation_key = $2
           RETURNING *`,
          [
            owner,
            operationKey,
            finalResourceId,
            JSON.stringify(receipt),
            JSON.stringify(history),
            nowIso,
          ],
        );
        const applied = mapOperationRow(res.rows[0]);

        // If this was a space creation, backfill logical_resource_bindings so duplicate creates are blocked.
        if (applied.operationKind === "space.create" && normalizedResult.resourceId) {
          const logicalKey = extractLogicalKeyFromSpaceCreate(applied);
          if (logicalKey) {
            await tx.rawQuery(
              `INSERT INTO logical_resource_bindings (
                owner, resource_type, logical_key, concrete_resource_id, operation_key, created_at
              )
              VALUES ($1, 'space', $2, $3, $4, $5::timestamptz)
              ON CONFLICT (owner, resource_type, logical_key) DO NOTHING`,
              [owner, logicalKey, normalizedResult.resourceId, operationKey, nowIso],
            );
          }
        }

        await this.settleTaskAfterOperationResolutionInTx(tx, owner, applied, receipt);
        return applied;
      }

      if (effectiveOutcome === "confirmed_not_applied") {
        const res = await tx.rawQuery<Record<string, unknown>>(
          `UPDATE operation_intents
           SET status = 'confirmed_not_applied',
               executor_lease_until = NULL,
               last_error = $3,
               reconciliation_history = $4::jsonb,
               updated_at = $5::timestamptz
           WHERE owner = $1 AND operation_key = $2
           RETURNING *`,
          [owner, operationKey, normalizedResult.detail, JSON.stringify(history), nowIso],
        );
        const notApplied = mapOperationRow(res.rows[0]);
        await this.settleTaskAfterOperationResolutionInTx(tx, owner, notApplied);
        return notApplied;
      }

      // still_unknown -> keep `uncertain` until threshold, then escalate to `needs_manual_review`.
      const nextStatus: OperationIntentStatus =
        history.length >= this.maxReconcileAttempts ? "needs_manual_review" : "uncertain";
      const res = await tx.rawQuery<Record<string, unknown>>(
        `UPDATE operation_intents
         SET status = $3,
             last_error = $4,
             reconciliation_history = $5::jsonb,
             updated_at = $6::timestamptz
         WHERE owner = $1 AND operation_key = $2
         RETURNING *`,
        [owner, operationKey, nextStatus, normalizedResult.detail, JSON.stringify(history), nowIso],
      );
      const unknownOp = mapOperationRow(res.rows[0]);

      if (nextStatus === "needs_manual_review") {
        await tx.insertIfAbsent(owner, "notifications", {
          id: sha256(`manual-review:${owner}:${operationKey}`),
          taskId: unknownOp.taskId,
          title: "Manual reconciliation required",
          body: `Operation ${operationKey} remained unknown after ${history.length} checks: ${normalizedResult.detail}`,
          createdAt: nowIso,
          read: false,
        });
      }
      return unknownOp;
    });

    return { intent: updated, result: normalizedResult, changed: true };
  }

  async reconcileTaskOperations(
    owner: string,
    taskId: string,
  ): Promise<{
    task: AgentTask;
    reconciled: ReconcileOperationOutcome[];
  }> {
    await this.recoverExpiredExecutingOperations(this.now());
    const ops = await this.listOperationsByTask(owner, taskId);
    const reconciled: ReconcileOperationOutcome[] = [];
    for (const op of ops) {
      if (op.status === "uncertain" || op.status === "needs_manual_review") {
        reconciled.push(await this.reconcileOperation(owner, op.operationKey));
      }
    }
    // Also converge cancellation if an intent exists on this task.
    const cancelIntent = await this.specCancel.getCancelIntent(owner, taskId);
    if (cancelIntent && cancelIntent.status !== "completed") {
      await this.specCancel.reconcileCancellation(owner, taskId);
    }
    const task = await this.db.get<AgentTask>(owner, "tasks", taskId);
    if (!task) throw new AppError("Task not found", 404);
    return { task, reconciled };
  }

  private async settleTaskAfterOperationResolutionInTx(
    tx: TxStore,
    owner: string,
    op: OperationIntentRecord,
    receipt?: Record<string, unknown>,
  ): Promise<void> {
    const cancelIntent = await this.specCancel.getCancelIntent(owner, op.taskId, tx);
    if (cancelIntent) {
      if (op.status === "confirmed_applied") {
        const effect: ObservedCancelEffect = {
          operationKey: op.operationKey,
          operationKind: op.operationKind,
          resourceType: op.resourceType,
          resourceId: op.resourceId,
          ...(typeof receipt?.externalId === "string" ? { externalId: receipt.externalId } : {}),
          summary: `${op.operationKind} on ${op.resourceType}:${op.resourceId} already applied`,
          ...(receipt ? { receipt } : {}),
          recordedAt: this.nowIso(),
        };
        await this.specCancel.recordObservedEffect(owner, op.taskId, effect, tx);
      }
      const reconciled = await this.specCancel.reconcileSingleNodeInTx(tx, owner, op.taskId);
      // Cascade cancellation convergence up the parent chain.
      let parentId =
        reconciled?.task.parentTaskId ??
        (typeof reconciled?.task.input.parentTaskId === "string"
          ? reconciled.task.input.parentTaskId
          : null);
      const visited = new Set<string>([op.taskId]);
      while (parentId && !visited.has(parentId)) {
        visited.add(parentId);
        const parentIntent = await this.specCancel.getCancelIntent(owner, parentId, tx);
        if (parentIntent && parentIntent.status !== "completed") {
          const parentRec = await this.specCancel.reconcileSingleNodeInTx(tx, owner, parentId);
          parentId =
            parentRec?.task.parentTaskId ??
            (typeof parentRec?.task.input.parentTaskId === "string"
              ? parentRec.task.input.parentTaskId
              : null);
        } else {
          break;
        }
      }
      return;
    }

    // No cancel intent: if task is `uncertain` and all operations are resolved, resume via `queued`.
    const taskRow = await tx.rawQuery<{ data: AgentTask }>(
      "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
      [owner, op.taskId],
    );
    const task = taskRow.rows[0]?.data;
    if (task?.status !== "uncertain") return;

    const remainingRes = await tx.rawQuery<{ count: string }>(
      `SELECT count(*)::text AS count FROM operation_intents
       WHERE owner = $1 AND task_id = $2
         AND status IN ('executing', 'uncertain', 'needs_manual_review')`,
      [owner, op.taskId],
    );
    if (Number(remainingRes.rows[0]?.count ?? 0) > 0) return;

    const nowIso = this.nowIso();
    const { pendingClaimKind: _prevClaim, ...cleanState } = task.state;
    await tx.put(owner, "tasks", {
      ...task,
      status: "queued",
      leaseId: null,
      leaseUntil: null,
      error: null,
      state: { ...cleanState, pendingClaimKind: "resume" },
      updatedAt: nowIso,
    });
    await tx.rawQuery(
      `UPDATE task_tree_nodes
       SET status = 'queued', updated_at = $3::timestamptz
       WHERE owner = $1 AND task_id = $2`,
      [owner, op.taskId, nowIso],
    );
    await tx.put(owner, "run-events", {
      id: randomUUID(),
      taskId: op.taskId,
      date: nowIso,
      kind: "status",
      title: `Operation reconciled (${op.status})`,
      detail: `Task returned to queue after reconciling ${op.operationKey}`,
    });
  }
}

function extractLogicalKeyFromSpaceCreate(intent: OperationIntentRecord): string | null {
  const marker = ":space.create:";
  const idx = intent.operationKey.indexOf(marker);
  if (idx >= 0) {
    const extracted = intent.operationKey.slice(idx + marker.length);
    if (extracted.length > 0) return extracted;
  }
  return intent.resourceType === "space_logical" ? intent.resourceId : null;
}

/**
 * Default read-only reconciler for local `space.create` and `space.update` operations.
 * Strictly read-only: queries `logical_resource_bindings`, `creative-spaces`, and `resource_versions`.
 */
export class SpaceOperationReconciler implements OperationReconciler {
  readonly supportedKinds = ["space.create", "space.update"] as const;

  constructor(
    private readonly db: Store,
    private readonly now: () => number = () => Date.now(),
  ) {}

  async reconcile(owner: string, intent: OperationIntentRecord): Promise<OperationReconcileResult> {
    const checkedAt = new Date(this.now()).toISOString();
    if (intent.operationKind === "space.create") {
      const logicalKey = extractLogicalKeyFromSpaceCreate(intent);
      if (logicalKey) {
        const binding = await this.db.rawQuery<Record<string, unknown>>(
          `SELECT concrete_resource_id FROM logical_resource_bindings
           WHERE owner = $1 AND resource_type = 'space' AND logical_key = $2`,
          [owner, logicalKey],
        );
        if (binding.rows[0]?.concrete_resource_id) {
          const concreteId = String(binding.rows[0].concrete_resource_id);
          const space = await this.db.get<CreativeSpace>(owner, "creative-spaces", concreteId);
          return {
            checkedAt,
            outcome: "confirmed_applied",
            resourceId: concreteId,
            externalId: concreteId,
            ...(space ? { resourceVersion: space.revision } : {}),
            detail: `Reconciled: space ${concreteId} already bound to logical key ${logicalKey}`,
            evidenceComplete: true,
          };
        }
      }
      // Also check direct concrete resource if resourceType === 'space'.
      if (intent.resourceType === "space" && intent.resourceId) {
        const space = await this.db.get<CreativeSpace>(owner, "creative-spaces", intent.resourceId);
        if (space) {
          return {
            checkedAt,
            outcome: "confirmed_applied",
            resourceId: space.id,
            externalId: space.id,
            resourceVersion: space.revision,
            detail: `Reconciled: space ${space.id} already exists`,
            evidenceComplete: true,
          };
        }
      }
      return {
        checkedAt,
        outcome: "confirmed_not_applied",
        detail: "Reconciled: no matching space or logical binding found",
        evidenceComplete: true,
      };
    }

    // space.update
    const space = await this.db.get<CreativeSpace>(owner, "creative-spaces", intent.resourceId);
    if (!space) {
      return {
        checkedAt,
        outcome: "confirmed_not_applied",
        detail: `Reconciled: target space ${intent.resourceId} does not exist`,
        evidenceComplete: true,
      };
    }
    const rvRes = await this.db.rawQuery<{
      content_hash: string | null;
      last_fencing_token: string;
    }>(
      `SELECT content_hash, last_fencing_token::text FROM resource_versions
       WHERE owner = $1 AND resource_type = 'space' AND resource_id = $2`,
      [owner, intent.resourceId],
    );
    const contentHash = rvRes.rows[0]?.content_hash ?? null;
    if (contentHash && contentHash === intent.payloadHash) {
      return {
        checkedAt,
        outcome: "confirmed_applied",
        resourceId: space.id,
        resourceVersion: space.revision,
        detail: `Reconciled: space ${space.id} already reflects payload hash at revision ${space.revision}`,
        evidenceComplete: true,
      };
    }
    return {
      checkedAt,
      outcome: "confirmed_not_applied",
      resourceId: space.id,
      resourceVersion: space.revision,
      detail: `Reconciled: space ${space.id} does not reflect payload hash`,
      evidenceComplete: true,
    };
  }
}

/**
 * Bridges `ActionService` external actions (`email.send`, `calendar.*`) into `OperationLedgerService`
 * using the workspace's read-only reconciler.
 */
export class ActionOperationReconciler implements OperationReconciler {
  readonly supportedKinds = [
    "email.send",
    "calendar.create",
    "calendar.update",
    "calendar.delete",
  ] as const;

  constructor(
    private readonly db: Store,
    private readonly reconcileAction: (
      owner: string,
      proposal: ActionProposal,
    ) => Promise<{
      checkedAt: string;
      outcome: "confirmed_applied" | "confirmed_not_applied" | "still_unknown";
      detail: string;
      externalId?: string;
    }>,
    private readonly now: () => number = () => Date.now(),
  ) {}

  async reconcile(owner: string, intent: OperationIntentRecord): Promise<OperationReconcileResult> {
    const checkedAt = new Date(this.now()).toISOString();
    const proposal = await this.db.get<ActionProposal>(owner, "actions", intent.resourceId);
    if (!proposal) {
      return {
        checkedAt,
        outcome: "still_unknown",
        detail: `Linked action proposal ${intent.resourceId} not found`,
        evidenceComplete: false,
      };
    }
    const res = await this.reconcileAction(owner, proposal);
    return {
      checkedAt: res.checkedAt,
      outcome: res.outcome,
      detail: res.detail,
      ...(res.externalId ? { externalId: res.externalId } : {}),
      resourceId: proposal.id,
      evidenceComplete: res.outcome !== "still_unknown",
    };
  }
}
