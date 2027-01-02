import { createHash, randomUUID } from "node:crypto";
import type { AgentTask } from "../../../packages/domain/src/agent.ts";
import {
  type ActionProposal,
  type ActionReconciliation,
  type ActionResourceGuard,
  type CalendarEvent,
  type ProposalInput,
  proposalSchema,
} from "../../../packages/domain/src/index.ts";
import type { Config } from "./config.ts";
import type { Store } from "./db.ts";
import {
  type ReliabilityBreakerService,
  shouldAutoGuardWrite,
} from "./engine/reliability/control.ts";
import {
  buildActionOperationKey,
  type OperationLedgerService,
} from "./engine/reliability/operations.ts";
import type { SpecCancelService } from "./engine/reliability/spec-cancel.ts";
import { AppError } from "./errors.ts";
import type { GuardCheckResult } from "./governance/guards.ts";
import { assertToolPermission, classifyActionTier } from "./governance/policy.ts";

interface Options {
  execute: (
    owner: string,
    input: ProposalInput,
    connectionId?: string,
    targetVersion?: string,
  ) => Promise<string>;
  prepare?: (
    owner: string,
    input: ProposalInput,
    connectionId?: string,
  ) => Promise<{
    input: ProposalInput;
    target?: CalendarEvent;
    targetVersion?: string;
    resourceGuard?: ActionResourceGuard;
  }>;
  verifyGuard?: (owner: string, proposal: ActionProposal) => Promise<GuardCheckResult>;
  reconcile?: (owner: string, proposal: ActionProposal) => Promise<ActionReconciliation>;
  onExecuted?: (owner: string, proposal: ActionProposal) => Promise<void>;
  connected: (owner: string) => Promise<boolean>;
  connection?: (owner: string) => Promise<{ id: string; account: string } | null>;
  breaker?: () => ReliabilityBreakerService | undefined;
  operations?: () => OperationLedgerService | undefined;
  specCancel?: () => SpecCancelService | undefined;
  reliabilityMode?: Config["reliabilityMode"];
  execLeaseMs?: number;
  now?: () => number;
}
export class ActionService {
  private readonly now: () => number;
  constructor(
    private readonly db: Store,
    private readonly options: Options,
  ) {
    this.now = options.now ?? Date.now;
  }
  private shouldGuardWrite(kind: ProposalInput["kind"]): boolean {
    return shouldAutoGuardWrite(
      { reliabilityMode: this.options.reliabilityMode },
      classifyActionTier(kind),
    );
  }
  async propose(
    owner: string,
    raw: unknown,
    idempotencyKey?: string,
    taskId?: string,
    explicitGuard?: ActionResourceGuard,
  ): Promise<ActionProposal> {
    const id =
      idempotencyKey === undefined
        ? randomUUID()
        : createHash("sha256").update(idempotencyKey).digest("hex");
    if (idempotencyKey !== undefined) {
      const existing = await this.db.get<ActionProposal>(owner, "actions", id);
      if (existing) return existing;
    }
    const parsed = proposalSchema.parse(raw);
    const guardWrite = this.shouldGuardWrite(parsed.kind);
    if (guardWrite) {
      const breaker = this.options.breaker?.();
      if (breaker) await breaker.assertWritesAllowed(parsed.kind);
    }
    const connection = await this.options.connection?.(owner);
    if (this.options.connection && !connection)
      throw new AppError("Connect Google before preparing an action", 409);
    const prepared = await this.options.prepare?.(owner, parsed, connection?.id);
    const input = proposalSchema.parse(prepared?.input ?? parsed);
    const resourceGuard = explicitGuard ?? prepared?.resourceGuard;
    const policyTier = classifyActionTier(input.kind);
    const title =
      input.kind === "email.send"
        ? `Send “${input.data.subject}”`
        : input.kind === "calendar.delete"
          ? `Delete ${input.data.title}`
          : `${input.kind === "calendar.create" ? "Create" : "Update"} ${input.data.title}`;
    const createdAt = new Date(this.now()).toISOString();
    const operationKey =
      taskId && idempotencyKey
        ? `op:v1:${taskId}:${input.kind}:${idempotencyKey}`
        : idempotencyKey
          ? `op:v1:action:${input.kind}:${idempotencyKey}`
          : undefined;
    const idempotencyToken = operationKey
      ? createHash("sha256").update(`${owner}:${operationKey}`).digest("hex")
      : undefined;
    const proposal: ActionProposal = {
      id,
      taskId,
      ...(operationKey ? { operationKey } : {}),
      ...(idempotencyToken ? { idempotencyToken } : {}),
      title,
      kind: input.kind,
      data: input.data,
      policyTier,
      account: connection?.account,
      connectionId: connection?.id,
      target: prepared?.target,
      targetVersion: prepared?.targetVersion,
      ...(resourceGuard ? { resourceGuard } : {}),
      status: "awaiting_review",
      hash: createHash("sha256")
        .update(
          JSON.stringify({
            input,
            connection,
            target: prepared?.target,
            targetVersion: prepared?.targetVersion,
            ...(resourceGuard ? { resourceGuard } : {}),
          }),
        )
        .digest("hex"),
      createdAt,
      expiresAt: new Date(this.now() + 30 * 60 * 1000).toISOString(),
    };
    const saved =
      idempotencyKey === undefined
        ? await this.db.put(owner, "actions", proposal)
        : await this.db.insertIfAbsent(owner, "actions", proposal);
    if (!saved) {
      const existing = await this.db.get<ActionProposal>(owner, "actions", id);
      if (!existing) throw new AppError("Prepared action could not be loaded", 409);
      return existing;
    }
    await this.record(owner, saved, "Ready for your review");
    return saved;
  }
  async decide(
    owner: string,
    id: string,
    hash: string,
    decision: "approve" | "deny",
  ): Promise<ActionProposal> {
    const proposal = await this.db.get<ActionProposal>(owner, "actions", id);
    if (!proposal) throw new AppError("Action not found", 404);
    if (proposal.hash !== hash)
      throw new AppError("This proposal changed. Open its latest review before deciding.", 409);
    if (proposal.status !== "awaiting_review") return proposal;
    if (decision === "approve" && proposal.taskId) {
      const task = await this.db.get<{ status: string }>(owner, "tasks", proposal.taskId);
      if (!task || !["running", "waiting_approval"].includes(task.status))
        throw new AppError(
          "Resume the task before approving this action. Cancelled tasks cannot execute.",
          409,
        );
    }
    if (Date.parse(proposal.expiresAt) <= this.now()) {
      const expired = await this.db.compareAndSwap<ActionProposal>(
        owner,
        "actions",
        id,
        { status: "awaiting_review", hash, expiresAt: proposal.expiresAt },
        { status: "expired" },
      );
      if (!expired) {
        const current = await this.db.get<ActionProposal>(owner, "actions", id);
        if (!current) throw new AppError("Action not found", 404);
        return current;
      }
      throw new AppError("This review expired. Create a fresh proposal.", 409);
    }
    if (decision === "approve" && !(await this.options.connected(owner)))
      throw new AppError("Google is disconnected. Reconnect before approving this action.", 409);
    if (decision === "approve" && this.options.connection) {
      const connection = await this.options.connection(owner);
      if (
        !connection ||
        connection.id !== proposal.connectionId ||
        connection.account !== proposal.account
      )
        throw new AppError(
          "Google account or connection changed. Prepare a new action for the connected account.",
          409,
        );
    }
    const guardWrite = this.shouldGuardWrite(proposal.kind);
    if (decision === "approve") {
      if (guardWrite) {
        const breaker = this.options.breaker?.();
        if (breaker) await breaker.assertWritesAllowed(proposal.kind);
        if (proposal.taskId) {
          const specCancel = this.options.specCancel?.();
          const cancelIntent = specCancel
            ? await specCancel.getCancelIntent(owner, proposal.taskId)
            : null;
          if (cancelIntent) {
            throw new AppError(
              "Resume the task before approving this action. Cancelled tasks cannot execute.",
              409,
            );
          }
        }
      }
      assertToolPermission(proposal.kind, { surface: "action_gate", approved: true });
      if (this.options.verifyGuard && proposal.resourceGuard) {
        const check = await this.options.verifyGuard(owner, proposal);
        if (!check.ok) {
          const reason =
            check.reason ?? "Linked resource changed since review. Prepare a fresh proposal.";
          const stale = await this.db.compareAndSwap<ActionProposal>(
            owner,
            "actions",
            id,
            { status: "awaiting_review", hash },
            { status: "expired", error: reason },
          );
          if (stale) await this.record(owner, stale, reason);
          throw new AppError(reason, 409);
        }
      }
    }
    const claimed = await this.db.claim<ActionProposal>(
      owner,
      id,
      decision === "deny" ? "denied" : "executing",
      new Date(this.now()).toISOString(),
    );
    if (!claimed) {
      const current = await this.db.get<ActionProposal>(owner, "actions", id);
      if (!current) throw new AppError("Action not found", 404);
      return current;
    }
    await this.record(
      owner,
      claimed,
      decision === "deny" ? "Declined; no changes made" : "Approved; execution started",
    );
    if (decision === "deny") return claimed;
    const leaseMs = this.options.execLeaseMs ?? 60_000;
    const executorLeaseUntil = new Date(this.now() + leaseMs).toISOString();
    await this.db.compareAndSwap(
      owner,
      "actions",
      id,
      { status: "executing" },
      { executorLeaseUntil },
    );
    let claimedTask: AgentTask | null = null;
    if (claimed.taskId) {
      const task = await this.db.get<AgentTask>(owner, "tasks", claimed.taskId);
      if (!task || !["running", "waiting_approval"].includes(task.status)) {
        await this.db.compareAndSwap<ActionProposal>(
          owner,
          "actions",
          id,
          { status: "executing" },
          { status: "awaiting_review" },
        );
        throw new AppError(
          "Resume the task before approving this action. Cancelled tasks cannot execute.",
          409,
        );
      }
      claimedTask = task;
    }
    const operations = guardWrite ? this.options.operations?.() : undefined;
    let actionOpKey: string | undefined;
    if (claimed.taskId && claimedTask && operations) {
      actionOpKey =
        claimed.operationKey ??
        buildActionOperationKey(
          claimedTask.rootTaskId ?? claimed.taskId,
          claimed.taskId,
          claimed.kind,
          claimed.id,
        );
      try {
        const began = await operations.beginOperation({
          owner,
          operationKey: actionOpKey,
          taskId: claimed.taskId,
          rootTaskId: claimedTask.rootTaskId ?? claimed.taskId,
          runId: claimedTask.leaseId ?? claimed.id,
          leaseFence: claimedTask.leaseFence ?? 1,
          appliedRevision: claimedTask.specRevision ?? 1,
          resourceType: "action",
          resourceId: claimed.id,
          operationKind: claimed.kind,
          payloadHash: claimed.hash,
          idempotencyToken: claimed.idempotencyToken,
          allowWaitingApprovalTask: true,
        });
        if (began.status === "already_applied") {
          const deduped: ActionProposal = {
            ...claimed,
            status: "succeeded",
            result:
              typeof began.intent.externalReceipt?.result === "string"
                ? began.intent.externalReceipt.result
                : (claimed.result ?? "Completed"),
          };
          await this.db.put(owner, "actions", { ...deduped, executorLeaseUntil: undefined });
          return deduped;
        }
      } catch (error) {
        await this.db.compareAndSwap<ActionProposal>(
          owner,
          "actions",
          id,
          { status: "executing" },
          { status: "awaiting_review", executorLeaseUntil: undefined },
        );
        throw error;
      }
    }
    let finished: ActionProposal;
    try {
      const input = proposalSchema.parse({ kind: claimed.kind, data: claimed.data });
      const result = await this.options.execute(
        owner,
        input,
        claimed.connectionId,
        claimed.targetVersion,
      );
      finished = { ...claimed, status: "succeeded", result };
    } catch (error) {
      const unknown =
        error instanceof Error &&
        (("outcomeUnknown" in error && error.outcomeUnknown === true) ||
          ("code" in error && error.code === "outcome_unknown"));
      finished = {
        ...claimed,
        status: unknown ? "outcome_unknown" : "failed",
        error: error instanceof Error ? error.message : "Execution failed",
      };
    }
    await this.db.put(owner, "actions", { ...finished, executorLeaseUntil: undefined });
    await this.record(owner, finished, finished.result ?? finished.error ?? finished.status);
    if (actionOpKey && operations) {
      if (finished.status === "succeeded") {
        await operations
          .completeOperation(
            owner,
            actionOpKey,
            { actionId: finished.id, result: finished.result ?? null },
            { resourceId: finished.id },
          )
          .catch(() => undefined);
      } else if (finished.status === "outcome_unknown") {
        await operations
          .markUncertain(owner, actionOpKey, finished.error ?? "Action outcome unknown")
          .catch(() => undefined);
      } else {
        await operations
          .markOperationNotApplied(owner, actionOpKey, finished.error ?? "Execution failed")
          .catch(() => undefined);
      }
    }
    if (finished.taskId) {
      const specCancel = this.options.specCancel?.();
      const cancelIntent = specCancel
        ? await specCancel.getCancelIntent(owner, finished.taskId)
        : null;
      if (cancelIntent) {
        if (finished.status === "succeeded") {
          await specCancel
            ?.recordObservedEffect(owner, finished.taskId, {
              operationKey: finished.operationKey ?? finished.id,
              operationKind: finished.kind,
              resourceType: "action",
              resourceId: finished.id,
              summary: `${finished.title} already succeeded${finished.result ? `: ${finished.result}` : ""}`,
              receipt: { result: finished.result ?? null, actionId: finished.id },
              recordedAt: new Date(this.now()).toISOString(),
            })
            .catch(() => undefined);
        }
        await specCancel?.reconcileCancellation(owner, finished.taskId).catch(() => undefined);
      }
    }
    if (finished.status === "succeeded" && this.options.onExecuted) {
      await this.options.onExecuted(owner, finished).catch(() => undefined);
    }
    return finished;
  }

  /**
   * Read-only reconciliation for actions stuck in `outcome_unknown` (e.g. lost provider
   * receipt or server crash mid-execution). Confirms whether the external write landed
   * without blindly retrying side effects.
   */
  async reconcile(owner: string, id: string): Promise<ActionProposal> {
    const proposal = await this.db.get<ActionProposal>(owner, "actions", id);
    if (!proposal) throw new AppError("Action not found", 404);
    if (proposal.status !== "outcome_unknown") return proposal;
    if (!this.options.reconcile)
      throw new AppError("Reconciliation is not configured for this action service", 503);

    const check = await this.options.reconcile(owner, proposal);
    const patch: Partial<ActionProposal> =
      check.outcome === "confirmed_applied"
        ? { status: "succeeded", result: check.detail, error: undefined, reconciliation: check }
        : check.outcome === "confirmed_not_applied"
          ? { status: "failed", error: check.detail, reconciliation: check }
          : { reconciliation: check };

    const updated = await this.db.compareAndSwap<ActionProposal>(
      owner,
      "actions",
      id,
      { status: "outcome_unknown" },
      patch,
    );
    const current = updated ?? (await this.db.get<ActionProposal>(owner, "actions", id));
    if (!current) throw new AppError("Action not found", 404);
    if (updated) {
      await this.record(owner, updated, check.detail);
      if (updated.taskId && updated.operationKey && this.shouldGuardWrite(updated.kind)) {
        const operations = this.options.operations?.();
        if (operations) {
          const existingOp = await operations
            .getOperation(owner, updated.operationKey)
            .catch(() => null);
          if (existingOp) {
            if (check.outcome === "confirmed_applied") {
              await operations
                .completeOperation(
                  owner,
                  updated.operationKey,
                  {
                    actionId: updated.id,
                    detail: check.detail,
                    externalId: check.externalId ?? null,
                  },
                  { resourceId: updated.id },
                )
                .catch(() => undefined);
            } else if (check.outcome === "confirmed_not_applied") {
              await operations
                .markOperationNotApplied(owner, updated.operationKey, check.detail)
                .catch(() => undefined);
            }
          }
        }
      }
      if (updated.taskId) {
        const specCancel = this.options.specCancel?.();
        const cancelIntent = specCancel
          ? await specCancel.getCancelIntent(owner, updated.taskId)
          : null;
        if (cancelIntent) {
          if (updated.status === "succeeded") {
            await specCancel
              ?.recordObservedEffect(owner, updated.taskId, {
                operationKey: updated.operationKey ?? updated.id,
                operationKind: updated.kind,
                resourceType: "action",
                resourceId: updated.id,
                ...(check.externalId ? { externalId: check.externalId } : {}),
                summary: `${updated.title} confirmed applied via reconciliation: ${check.detail}`,
                receipt: { detail: check.detail, externalId: check.externalId ?? null },
                recordedAt: check.checkedAt,
              })
              .catch(() => undefined);
          }
          await specCancel?.reconcileCancellation(owner, updated.taskId).catch(() => undefined);
        }
      }
    }
    return current;
  }

  private async record(owner: string, action: ActionProposal, detail: string) {
    await this.db.put(owner, "activity", {
      id: randomUUID(),
      actionId: action.id,
      title: action.title,
      detail,
      date: new Date(this.now()).toISOString(),
      status: action.status,
    });
  }
}
