import type {
  ReliabilityBoundary,
  ResourceActorType,
  ResourceLockKey,
} from "../../../../../packages/domain/src/reliability.ts";
import { AppError } from "../../errors.ts";

export class SpecRevisionConflictError extends AppError {
  readonly code = "SPEC_REVISION_CONFLICT";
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
}

export class StaleRunError extends AppError {
  readonly code = "STALE_RUN";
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
}

export class TaskCancelledError extends AppError {
  readonly code = "TASK_CANCELLED";
  constructor(
    public readonly taskId: string,
    public readonly reason = "Task has an active cancellation intent",
  ) {
    super(`Task ${taskId} cannot proceed: ${reason}`, 409);
    this.name = "TaskCancelledError";
  }
}

export class ResourceLockContendedError extends AppError {
  readonly code = "RESOURCE_LOCK_CONTENDED";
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
}

export class FencingTokenRejectedError extends AppError {
  readonly code = "FENCING_TOKEN_REJECTED";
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
}

export class ResourceVersionConflictError extends AppError {
  readonly code = "RESOURCE_VERSION_CONFLICT";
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
  }
}

export class OperationFrozenError extends AppError {
  readonly code = "OPERATION_FROZEN";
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
}

export class BudgetInsufficientError extends AppError {
  readonly code = "BUDGET_INSUFFICIENT";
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
}

export class BudgetDeadlineExceededError extends AppError {
  readonly code = "BUDGET_DEADLINE_EXCEEDED";
  constructor(
    public readonly rootTaskId: string,
    public readonly deadlineAt: string,
  ) {
    super(`Task tree ${rootTaskId} exceeded deadline ${deadlineAt}`, 409);
    this.name = "BudgetDeadlineExceededError";
  }
}

export class WritePausedError extends AppError {
  readonly code = "WRITE_PAUSED";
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
}
