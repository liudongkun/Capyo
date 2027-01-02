import { z } from "zod";

export const reliabilityModeSchema = z.enum(["legacy", "strict"]);
export type ReliabilityMode = z.infer<typeof reliabilityModeSchema>;

export const globalReliabilityPolicySchema = z.enum(["off", "opt_in", "all"]);
export type GlobalReliabilityPolicy = z.infer<typeof globalReliabilityPolicySchema>;

export const reliabilityBoundarySchema = z.enum([
  "tool_write",
  "checkpoint",
  "handoff",
  "delivery",
]);
export type ReliabilityBoundary = z.infer<typeof reliabilityBoundarySchema>;

export const taskSpecDiffSchema = z.object({
  changedFields: z.array(z.string()).default([]),
  removedTargets: z.array(z.string()).default([]),
  addedTargets: z.array(z.string()).default([]),
  removedChildTaskIds: z.array(z.string()).default([]),
  invalidatedChildTaskIds: z.array(z.string()).default([]),
  summary: z.string().optional(),
});
export type TaskSpecDiff = z.infer<typeof taskSpecDiffSchema>;

export const taskSpecRevisionRecordSchema = z.object({
  owner: z.string(),
  taskId: z.string(),
  revision: z.number().int().min(1),
  specHash: z.string(),
  prompt: z.string(),
  specSnapshot: z.record(z.string(), z.unknown()),
  diff: taskSpecDiffSchema,
  affectedTaskIds: z.array(z.string()),
  changedBy: z.string(),
  reason: z.string().nullable().optional(),
  createdAt: z.string(),
});
export type TaskSpecRevisionRecord = z.infer<typeof taskSpecRevisionRecordSchema>;

export const reviseTaskSpecInputSchema = z.object({
  expectedSpecRevision: z.number().int().min(1),
  title: z.string().trim().min(1).max(160).optional(),
  prompt: z.string().trim().min(1).max(12000).optional(),
  inputPatch: z.record(z.string(), z.unknown()).optional(),
  brief: z
    .object({
      constraints: z.array(z.string().trim().min(1).max(500)).max(12).optional(),
      knownFacts: z.array(z.string().trim().min(1).max(500)).max(16).optional(),
      doneCriteria: z.array(z.string().trim().min(1).max(500)).max(12).optional(),
    })
    .optional(),
  removedTargets: z.array(z.string().trim().min(1).max(200)).max(50).optional(),
  addedTargets: z.array(z.string().trim().min(1).max(200)).max(50).optional(),
  removedChildTaskIds: z.array(z.string().trim().min(1).max(200)).max(100).optional(),
  invalidatedChildTaskIds: z.array(z.string().trim().min(1).max(200)).max(100).optional(),
  changedBy: z.string().trim().min(1).max(120).optional(),
  reason: z.string().trim().max(1000).optional(),
});
export type ReviseTaskSpecInput = z.infer<typeof reviseTaskSpecInputSchema>;

export const cancelIntentStatusSchema = z.enum(["active", "reconciling", "completed"]);
export type CancelIntentStatus = z.infer<typeof cancelIntentStatusSchema>;

export const observedCancelEffectSchema = z.object({
  operationKey: z.string().optional(),
  operationKind: z.string().optional(),
  resourceType: z.string().optional(),
  resourceId: z.string().optional(),
  externalId: z.string().optional(),
  summary: z.string(),
  receipt: z.record(z.string(), z.unknown()).optional(),
  recordedAt: z.string(),
});
export type ObservedCancelEffect = z.infer<typeof observedCancelEffectSchema>;

export const cancelIntentSchema = z.object({
  owner: z.string(),
  taskId: z.string(),
  rootTaskId: z.string(),
  requestedBy: z.string(),
  reason: z.string(),
  status: cancelIntentStatusSchema,
  observedEffects: z.array(observedCancelEffectSchema),
  requestedAt: z.string(),
  propagatedAt: z.string().nullable().optional(),
  completedAt: z.string().nullable().optional(),
  updatedAt: z.string(),
});
export type CancelIntent = z.infer<typeof cancelIntentSchema>;

export const taskRunStatusSchema = z.enum([
  "running",
  "succeeded",
  "failed",
  "interrupted",
  "stale",
  "cancelled",
  "uncertain",
]);
export type TaskRunStatus = z.infer<typeof taskRunStatusSchema>;

export const taskRunRecordSchema = z.object({
  owner: z.string(),
  runId: z.string(),
  taskId: z.string(),
  rootTaskId: z.string(),
  leaseFence: z.number().int().min(1),
  appliedRevision: z.number().int().min(1),
  claimKind: z.string(),
  status: taskRunStatusSchema,
  staleReason: z.string().nullable().optional(),
  startedAt: z.string(),
  finishedAt: z.string().nullable().optional(),
});
export type TaskRunRecord = z.infer<typeof taskRunRecordSchema>;

export interface TaskTreeNodeRecord {
  owner: string;
  taskId: string;
  rootTaskId: string;
  parentTaskId: string | null;
  depth: number;
  specRevision: number;
  leaseFence: number;
  reliabilityMode: ReliabilityMode;
  status: string;
  createdAt: string;
  updatedAt: string;
}

export const resourceLockKeySchema = z.object({
  resourceType: z.string().min(1).max(120),
  resourceId: z.string().min(1).max(500),
});
export interface ResourceLockKey {
  resourceType:
    | "space"
    | "space_logical"
    | "space_data"
    | "calendar_event"
    | "interview"
    | "task_delivery"
    | (string & {});
  resourceId: string;
}

export const resourceLockGrantSchema = z.object({
  key: resourceLockKeySchema,
  fencingToken: z.number().int().min(1),
  holderTaskId: z.string(),
  holderRunId: z.string(),
  holderLeaseFence: z.number().int().min(1),
  expiresAt: z.string(),
});
export interface ResourceLockGrant {
  key: ResourceLockKey;
  fencingToken: number;
  holderTaskId: string;
  holderRunId: string;
  holderLeaseFence: number;
  expiresAt: string;
}
export type ResourceLockLease = ResourceLockGrant;

export interface CommitGuardContext {
  owner: string;
  taskId: string;
  runId: string;
  leaseFence: number;
  appliedRevision: number;
  locks: readonly ResourceLockGrant[];
  expectedResourceVersion?: {
    resourceType: string;
    resourceId: string;
    version: number;
  };
}

export const resourceActorTypeSchema = z.enum(["user", "agent", "system"]);
export type ResourceActorType = z.infer<typeof resourceActorTypeSchema>;

export interface ResourceVersionRecord {
  owner: string;
  resourceType: string;
  resourceId: string;
  version: number;
  contentHash: string | null;
  lastFencingToken: number;
  lastActorType: ResourceActorType;
  lastActorId: string | null;
  updatedAt: string;
}

export interface LogicalResourceBinding {
  owner: string;
  resourceType: string;
  logicalKey: string;
  concreteResourceId: string;
  operationKey: string;
  createdAt: string;
}

export const operationIntentStatusSchema = z.enum([
  "planned",
  "executing",
  "confirmed_applied",
  "confirmed_not_applied",
  "uncertain",
  "cancelled_before_send",
  "aborted_stale",
  "needs_manual_review",
]);
export type OperationIntentStatus = z.infer<typeof operationIntentStatusSchema>;

export const operationReconcileOutcomeSchema = z.enum([
  "confirmed_applied",
  "confirmed_not_applied",
  "still_unknown",
]);
export type OperationReconcileOutcome = z.infer<typeof operationReconcileOutcomeSchema>;

export const operationReconcileResultSchema = z.object({
  checkedAt: z.string(),
  outcome: operationReconcileOutcomeSchema,
  detail: z.string(),
  externalId: z.string().optional(),
  resourceId: z.string().optional(),
  resourceVersion: z.union([z.number(), z.string()]).optional(),
  evidenceComplete: z.boolean(),
});
export type OperationReconcileResult = z.infer<typeof operationReconcileResultSchema>;

export const operationIntentRecordSchema = z.object({
  owner: z.string(),
  operationKey: z.string(),
  taskId: z.string(),
  rootTaskId: z.string(),
  specRevision: z.number().int().min(1),
  resourceType: z.string(),
  resourceId: z.string(),
  operationKind: z.string(),
  payloadHash: z.string(),
  idempotencyToken: z.string(),
  status: operationIntentStatusSchema,
  lastRunId: z.string().nullable().optional(),
  lastLeaseFence: z.number().int().nullable().optional(),
  fencingToken: z.number().int().nullable().optional(),
  attemptCount: z.number().int().min(0),
  executorLeaseUntil: z.string().nullable().optional(),
  externalReceipt: z.record(z.string(), z.unknown()).nullable().optional(),
  lastError: z.string().nullable().optional(),
  reconciliationHistory: z.array(operationReconcileResultSchema),
  createdAt: z.string(),
  updatedAt: z.string(),
});
export type OperationIntentRecord = z.infer<typeof operationIntentRecordSchema>;

export interface OperationExecutePlan<TResult = unknown> {
  owner: string;
  taskId: string;
  rootTaskId: string;
  runId: string;
  leaseFence: number;
  appliedRevision: number;
  operationKey: string;
  operationKind: string;
  resourceType: string;
  resourceId: string;
  payloadHash: string;
  lockKeys?: readonly ResourceLockKey[];
  expectedResourceVersion?: number;
  execute: (ctx: {
    idempotencyToken: string;
    fencingTokens: ReadonlyMap<string, number>;
  }) => Promise<{ receipt: Record<string, unknown>; result: TResult }>;
}

export const budgetLimitSpecSchema = z.object({
  tokenLimit: z.number().int().min(0).nullable().optional(),
  costMicrosLimit: z.number().int().min(0).nullable().optional(),
  toolCallsLimit: z.number().int().min(0).nullable().optional(),
  maxDepth: z.number().int().min(0).max(16).optional(),
  maxNodes: z.number().int().min(1).max(500).optional(),
  maxConcurrency: z.number().int().min(1).max(64).optional(),
  deadlineAt: z.string().nullable().optional(),
});
export type BudgetLimitSpec = z.infer<typeof budgetLimitSpecSchema>;

export const budgetSnapshotSchema = z.object({
  owner: z.string(),
  rootTaskId: z.string(),
  tokenLimit: z.number().int().nullable(),
  costMicrosLimit: z.number().int().nullable(),
  toolCallsLimit: z.number().int().nullable(),
  maxDepth: z.number().int().min(0),
  maxNodes: z.number().int().min(1),
  maxConcurrency: z.number().int().min(1),
  deadlineAt: z.string().nullable(),
  tokensSpent: z.number().int().min(0),
  tokensReserved: z.number().int().min(0),
  tokensOverrun: z.number().int().min(0),
  costMicrosSpent: z.number().int().min(0),
  costMicrosReserved: z.number().int().min(0),
  costMicrosOverrun: z.number().int().min(0),
  toolCallsSpent: z.number().int().min(0),
  toolCallsReserved: z.number().int().min(0),
  nodesCreated: z.number().int().min(0),
  activeRuns: z.number().int().min(0),
  updatedAt: z.string(),
});
export type BudgetSnapshot = z.infer<typeof budgetSnapshotSchema>;

export interface BudgetAllocationRecord {
  owner: string;
  taskId: string;
  rootTaskId: string;
  parentTaskId: string | null;
  depth: number;
  allocatedTokens: number;
  allocatedCostMicros: number;
  allocatedToolCalls: number;
  spentTokens: number;
  reservedTokens: number;
  spentCostMicros: number;
  reservedCostMicros: number;
  spentToolCalls: number;
  reservedToolCalls: number;
  status: "active" | "settled";
  updatedAt: string;
}

export interface BudgetLedgerEntryRecord {
  owner: string;
  runId: string;
  callId: string;
  rootTaskId: string;
  taskId: string;
  entryKind: "llm_call" | "tool_call";
  status: "reserved" | "pending_receipt" | "settled" | "released";
  reservedTokens: number;
  fromSliceTokens: number;
  actualTokens: number | null;
  reservedCostMicros: number;
  fromSliceCostMicros: number;
  actualCostMicros: number | null;
  reservedToolCalls: number;
  fromSliceToolCalls: number;
  actualToolCalls: number | null;
  createdAt: string;
  settledAt: string | null;
}

export const budgetReserveRequestSchema = z.object({
  rootTaskId: z.string().min(1),
  taskId: z.string().min(1),
  runId: z.string().min(1),
  callId: z.string().min(1),
  entryKind: z.enum(["llm_call", "tool_call"]),
  tokens: z.number().int().min(0).optional(),
  costMicros: z.number().int().min(0).optional(),
  toolCalls: z.number().int().min(0).optional(),
  allowShrink: z.boolean().optional(),
  minUsableTokens: z.number().int().min(0).optional(),
});
export type BudgetReserveRequest = z.infer<typeof budgetReserveRequestSchema>;

export const budgetSettleInputSchema = z.object({
  runId: z.string().min(1),
  callId: z.string().min(1),
  actualTokens: z.number().int().min(0),
  actualCostMicros: z.number().int().min(0),
  actualToolCalls: z.number().int().min(0).optional(),
});
export type BudgetSettleInput = z.infer<typeof budgetSettleInputSchema>;

export const reliabilityControlStateSchema = z.object({
  id: z.literal("global"),
  pauseNewWrites: z.boolean(),
  reason: z.string().nullable().optional(),
  updatedBy: z.string().nullable().optional(),
  updatedAt: z.string(),
  effectiveSource: z.enum(["default", "persisted", "env"]).optional(),
});
export type ReliabilityControlState = z.infer<typeof reliabilityControlStateSchema>;

export interface TaskReliabilitySnapshot {
  taskId: string;
  rootTaskId: string;
  parentTaskId: string | null;
  reliabilityMode: ReliabilityMode;
  status: string;
  specRevision: number;
  leaseFence: number;
  cancelIntent: CancelIntent | null;
  specRevisions: TaskSpecRevisionRecord[];
  runs: TaskRunRecord[];
  descendants: TaskTreeNodeRecord[];
  operations: OperationIntentRecord[];
  controlState: ReliabilityControlState;
}
