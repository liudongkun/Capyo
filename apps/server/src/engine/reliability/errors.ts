import type {
  ReliabilityBoundary,
  ResourceActorType,
  ResourceLockKey,
} from "../../../../../packages/domain/src/reliability.ts";
import { AppError } from "../../errors.ts";

export abstract class ReliabilityError extends AppError {
  abstract readonly code: string;
  abstract readonly userMessage: string;
  abstract getDiagnosticDetails(): Record<string, unknown>;
}

export function isReliabilityError(error: unknown): error is ReliabilityError {
  return error instanceof ReliabilityError;
}

export function formatUserFacingError(
  error: unknown,
  fallback = "操作未能完成，请稍后再试。",
): string {
  if (error instanceof ReliabilityError) return error.userMessage;
  if (error instanceof Error) return error.message;
  return fallback;
}

export class SpecRevisionConflictError extends ReliabilityError {
  readonly code = "SPEC_REVISION_CONFLICT";
  readonly userMessage = "这项任务的需求刚刚已更新，请刷新到最新版本后再修改。";
  constructor(
    public readonly taskId: string,
    public readonly expectedRevision: number,
    public readonly actualRevision: number,
  ) {
    super(
      `Spec revision conflict for task ${taskId}: expected v${expectedRevision}, current is v${actualRevision}`,
      409,
    );
    this.name = "SpecRevisionConflictError";
  }
  getDiagnosticDetails(): Record<string, unknown> {
    return {
      taskId: this.taskId,
      expectedRevision: this.expectedRevision,
      actualRevision: this.actualRevision,
    };
  }
}

export class StaleRunError extends ReliabilityError {
  readonly code = "STALE_RUN";
  readonly userMessage = "需求已经更新，刚才旧版本的进度已自动作废，我会按最新要求继续。";
  constructor(
    public readonly taskId: string,
    public readonly runId: string,
    public readonly appliedRevision: number,
    public readonly latestRevision: number,
    public readonly boundary: ReliabilityBoundary,
    public readonly reason?: string,
  ) {
    super(
      reason ??
        `Run ${runId} for task ${taskId} is stale at ${boundary}: applied v${appliedRevision}, latest v${latestRevision}`,
      409,
    );
    this.name = "StaleRunError";
  }
  getDiagnosticDetails(): Record<string, unknown> {
    return {
      taskId: this.taskId,
      runId: this.runId,
      appliedRevision: this.appliedRevision,
      latestRevision: this.latestRevision,
      boundary: this.boundary,
      ...(this.reason ? { reason: this.reason } : {}),
    };
  }
}

export class TaskCancelledError extends ReliabilityError {
  readonly code = "TASK_CANCELLED";
  readonly userMessage = "这项任务已经取消，不会继续执行后续操作。";
  constructor(
    public readonly taskId: string,
    public readonly reason = "Task has an active cancellation intent",
  ) {
    super(`Task ${taskId} cannot proceed: ${reason}`, 409);
    this.name = "TaskCancelledError";
  }
  getDiagnosticDetails(): Record<string, unknown> {
    return {
      taskId: this.taskId,
      reason: this.reason,
    };
  }
}

export class ResourceLockContendedError extends ReliabilityError {
  readonly code = "RESOURCE_LOCK_CONTENDED";
  readonly userMessage = "这项内容当前正被另一项操作更新，我稍后重新核对最新版本再处理。";
  constructor(
    public readonly key: ResourceLockKey,
    public readonly holderRunId?: string | null,
    public readonly expiresAt?: string | null,
  ) {
    super(
      `Resource lock contended for ${key.resourceType}:${key.resourceId}${holderRunId ? ` (held by ${holderRunId})` : ""}`,
      409,
    );
    this.name = "ResourceLockContendedError";
  }
  getDiagnosticDetails(): Record<string, unknown> {
    return {
      key: this.key,
      ...(this.holderRunId ? { holderRunId: this.holderRunId } : {}),
      ...(this.expiresAt ? { expiresAt: this.expiresAt } : {}),
    };
  }
}

export class FencingTokenRejectedError extends ReliabilityError {
  readonly code = "FENCING_TOKEN_REJECTED";
  readonly userMessage = "这项内容当前正被另一项操作更新，我稍后重新核对最新版本再处理。";
  constructor(
    public readonly key: ResourceLockKey,
    public readonly presentedToken: number,
    public readonly currentToken: number,
  ) {
    super(
      `Fencing token rejected for ${key.resourceType}:${key.resourceId}: presented ${presentedToken}, current ${currentToken}`,
      409,
    );
    this.name = "FencingTokenRejectedError";
  }
  getDiagnosticDetails(): Record<string, unknown> {
    return {
      key: this.key,
      presentedToken: this.presentedToken,
      currentToken: this.currentToken,
    };
  }
}

export class ResourceVersionConflictError extends ReliabilityError {
  readonly code = "RESOURCE_VERSION_CONFLICT";
  readonly userMessage: string;
  constructor(
    public readonly resourceType: string,
    public readonly resourceId: string,
    public readonly expectedVersion: number,
    public readonly currentVersion: number,
    public readonly lastActorType: ResourceActorType,
    public readonly snapshot?: Record<string, unknown>,
  ) {
    super(
      `Resource version conflict for ${resourceType}:${resourceId}: expected v${expectedVersion}, current v${currentVersion} (last modified by ${lastActorType})`,
      409,
    );
    this.name = "ResourceVersionConflictError";
    this.userMessage =
      lastActorType === "user"
        ? "你刚刚修改过这项内容，我先重新读取最新版本再继续，不会覆盖你的改动。"
        : "这项内容刚刚有新改动，我先重新读取最新版本再继续，避免覆盖已有更新。";
  }
  getDiagnosticDetails(): Record<string, unknown> {
    return {
      resourceType: this.resourceType,
      resourceId: this.resourceId,
      expectedVersion: this.expectedVersion,
      currentVersion: this.currentVersion,
      lastActorType: this.lastActorType,
    };
  }
}

export class OperationFrozenError extends ReliabilityError {
  readonly code = "OPERATION_FROZEN";
  readonly userMessage = "我先确认刚才那步有没有真的生效，避免重复操作。";
  constructor(
    public readonly operationKey: string,
    public readonly operationStatus: string,
    message?: string,
  ) {
    super(
      message ??
        `Operation ${operationKey} is frozen in status "${operationStatus}" and must be reconciled before retrying`,
      409,
    );
    this.name = "OperationFrozenError";
  }
  getDiagnosticDetails(): Record<string, unknown> {
    return {
      operationKey: this.operationKey,
      operationStatus: this.operationStatus,
    };
  }
}

export class BudgetInsufficientError extends ReliabilityError {
  readonly code = "BUDGET_INSUFFICIENT";
  readonly userMessage = "这项任务已达到本次额度或时间上限，我先暂停并把已有进展汇报给你。";
  constructor(
    public readonly details: {
      rootTaskId: string;
      dimension: "tokens" | "cost_micros" | "tool_calls" | "nodes" | "concurrency" | "depth";
      requested: number;
      available: number;
    },
  ) {
    super(
      `Budget insufficient for ${details.rootTaskId} (${details.dimension}): requested ${details.requested}, available ${details.available}`,
      409,
    );
    this.name = "BudgetInsufficientError";
  }
  getDiagnosticDetails(): Record<string, unknown> {
    return { ...this.details };
  }
}

export class BudgetDeadlineExceededError extends ReliabilityError {
  readonly code = "BUDGET_DEADLINE_EXCEEDED";
  readonly userMessage = "这项任务已达到本次额度或时间上限，我先暂停并把已有进展汇报给你。";
  constructor(
    public readonly rootTaskId: string,
    public readonly deadlineAt: string,
  ) {
    super(`Task tree ${rootTaskId} exceeded deadline ${deadlineAt}`, 409);
    this.name = "BudgetDeadlineExceededError";
  }
  getDiagnosticDetails(): Record<string, unknown> {
    return {
      rootTaskId: this.rootTaskId,
      deadlineAt: this.deadlineAt,
    };
  }
}

export class WritePausedError extends ReliabilityError {
  readonly code = "WRITE_PAUSED";
  readonly userMessage = "当前已临时暂停自动写入操作，只读查询和已有操作核对仍正常进行。";
  constructor(
    public readonly reason?: string | null,
    public readonly operationKind?: string,
  ) {
    super(
      `New write operations${operationKind ? ` (${operationKind})` : ""} are currently paused by reliability write breaker${reason ? `: ${reason}` : ""}`,
      503,
    );
    this.name = "WritePausedError";
  }
  getDiagnosticDetails(): Record<string, unknown> {
    return {
      ...(this.reason ? { reason: this.reason } : {}),
      ...(this.operationKind ? { operationKind: this.operationKind } : {}),
    };
  }
}
