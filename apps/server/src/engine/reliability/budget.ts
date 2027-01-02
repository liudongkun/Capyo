import { createHash } from "node:crypto";
import type { AgentTask } from "../../../../../packages/domain/src/agent.ts";
import type {
  BudgetAllocationRecord,
  BudgetLedgerEntryRecord,
  BudgetLimitSpec,
  BudgetReserveRequest,
  BudgetSettleInput,
  BudgetSnapshot,
} from "../../../../../packages/domain/src/reliability.ts";
import type { Store } from "../../db.ts";
import { AppError } from "../../errors.ts";
import { LostLeaseError } from "../worker.ts";
import {
  BudgetDeadlineExceededError,
  BudgetInsufficientError,
  OperationFrozenError,
  StaleRunError,
  TaskCancelledError,
} from "./errors.ts";
import type { SpecCancelService } from "./spec-cancel.ts";

export interface ModelUnitPrice {
  /** Micro-USD ($1 = 1_000_000) per 1,000,000 input tokens. */
  inputMicrosPerMillion: number;
  /** Micro-USD ($1 = 1_000_000) per 1,000,000 output tokens. */
  outputMicrosPerMillion: number;
}

export const DEFAULT_MODEL_PRICING_TABLE: Readonly<Record<string, ModelUnitPrice>> = {
  "openai/gpt-5": { inputMicrosPerMillion: 1_250_000, outputMicrosPerMillion: 10_000_000 },
  "openai/gpt-4o": { inputMicrosPerMillion: 2_500_000, outputMicrosPerMillion: 10_000_000 },
  "openai/gpt-4o-mini": { inputMicrosPerMillion: 150_000, outputMicrosPerMillion: 600_000 },
  "deepseek/deepseek-chat": { inputMicrosPerMillion: 270_000, outputMicrosPerMillion: 1_100_000 },
  "openai/deepseek-chat": { inputMicrosPerMillion: 270_000, outputMicrosPerMillion: 1_100_000 },
  "anthropic/claude-sonnet-4.5": {
    inputMicrosPerMillion: 3_000_000,
    outputMicrosPerMillion: 15_000_000,
  },
  "google/gemini-2.5-pro": { inputMicrosPerMillion: 1_250_000, outputMicrosPerMillion: 10_000_000 },
  "qwen/qwen-plus": { inputMicrosPerMillion: 400_000, outputMicrosPerMillion: 1_200_000 },
  "zhipu/glm-4-plus": { inputMicrosPerMillion: 700_000, outputMicrosPerMillion: 700_000 },
};

export type TaskErrorCategory =
  | "transient_read"
  | "permanent_spec_or_auth"
  | "write_uncertain"
  | "stale_or_cancelled";

/**
 * Classifies runtime errors per doc/07:
 * - `stale_or_cancelled`: stale revision, lost lease, or active cancel intent (do not count as failure).
 * - `write_uncertain`: unknown write outcome or frozen operation (must reconcile, never retry blindly).
 * - `transient_read`: 429/502/503/504 or transient read/network timeouts (eligible for bounded backoff).
 * - `permanent_spec_or_auth`: missing input, 400/401/403/404/422, budget/auth errors (never retry verbatim).
 */
export function classifyTaskError(error: unknown): TaskErrorCategory {
  if (
    error instanceof StaleRunError ||
    error instanceof TaskCancelledError ||
    error instanceof LostLeaseError
  ) {
    return "stale_or_cancelled";
  }
  if (error instanceof OperationFrozenError) {
    return "write_uncertain";
  }
  if (error && typeof error === "object") {
    const rec = error as Record<string, unknown>;
    if (rec.outcomeUnknown === true || rec.code === "outcome_unknown") {
      return "write_uncertain";
    }
    if (rec.transient === true) {
      return "transient_read";
    }
    const status = typeof rec.status === "number" ? rec.status : undefined;
    if (status === 429 || status === 502 || status === 503 || status === 504) {
      return "transient_read";
    }
    if (
      status === 400 ||
      status === 401 ||
      status === 403 ||
      status === 404 ||
      status === 409 ||
      status === 422
    ) {
      return "permanent_spec_or_auth";
    }
    const code = typeof rec.code === "string" ? rec.code : "";
    if (
      ["ETIMEDOUT", "ECONNRESET", "ECONNREFUSED", "EAI_AGAIN", "UND_ERR_CONNECT_TIMEOUT"].includes(
        code,
      )
    ) {
      return "transient_read";
    }
  }
  if (error instanceof BudgetInsufficientError || error instanceof BudgetDeadlineExceededError) {
    return "permanent_spec_or_auth";
  }
  const message = error instanceof Error ? error.message : String(error ?? "");
  if (
    /\b(400|401|403|404|422)\b|permission denied|unauthorized|forbidden|invalid input|missing required|not found/i.test(
      message,
    )
  ) {
    return "permanent_spec_or_auth";
  }
  if (
    /\b(429|502|503|504)\b|rate limit|temporarily unavailable|service unavailable|timed out|timeout|network error|econnreset/i.test(
      message,
    )
  ) {
    return "transient_read";
  }
  return "permanent_spec_or_auth";
}

/**
 * Deterministic bounded exponential backoff with jitter:
 * `delay = min(maxBackoffMs, baseMs * 2^(failureCount - 1)) + jitter(0..25%)`.
 */
export function computeRetryBackoffMs(
  failureCount: number,
  options: { baseMs?: number; maxBackoffMs?: number; jitterSeed?: string } = {},
): number {
  const baseMs = Math.max(10, options.baseMs ?? 1_000);
  const maxBackoffMs = Math.max(baseMs, options.maxBackoffMs ?? 60_000);
  const exp = Math.min(maxBackoffMs, baseMs * 2 ** Math.max(0, failureCount - 1));
  const maxJitter = Math.floor(exp * 0.25);
  if (maxJitter <= 0) return exp;
  const digest = createHash("sha256")
    .update(`${options.jitterSeed ?? "retry"}:${failureCount}`)
    .digest();
  const fraction = digest.readUInt32BE(0) / 0xffffffff;
  return exp + Math.floor(fraction * maxJitter);
}

function asNumber(value: unknown, fallback = 0): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string" && value.trim().length > 0) {
    const parsed = Number(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return fallback;
}

function asNullableNumber(value: unknown): number | null {
  if (value === null || value === undefined) return null;
  return asNumber(value, 0);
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

function mapBudgetRow(row: Record<string, unknown>): BudgetSnapshot {
  return {
    owner: String(row.owner),
    rootTaskId: String(row.root_task_id),
    tokenLimit: asNullableNumber(row.token_limit),
    costMicrosLimit: asNullableNumber(row.cost_micros_limit),
    toolCallsLimit: asNullableNumber(row.tool_calls_limit),
    maxDepth: asNumber(row.max_depth, 2),
    maxNodes: asNumber(row.max_nodes, 20),
    maxConcurrency: asNumber(row.max_concurrency, 3),
    deadlineAt: asNullableIsoString(row.deadline_at),
    tokensSpent: asNumber(row.tokens_spent, 0),
    tokensReserved: asNumber(row.tokens_reserved, 0),
    tokensOverrun: asNumber(row.tokens_overrun, 0),
    costMicrosSpent: asNumber(row.cost_micros_spent, 0),
    costMicrosReserved: asNumber(row.cost_micros_reserved, 0),
    costMicrosOverrun: asNumber(row.cost_micros_overrun, 0),
    toolCallsSpent: asNumber(row.tool_calls_spent, 0),
    toolCallsReserved: asNumber(row.tool_calls_reserved, 0),
    nodesCreated: asNumber(row.nodes_created, 1),
    activeRuns: asNumber(row.active_runs, 0),
    updatedAt: asIsoString(row.updated_at),
  };
}

function mapAllocationRow(row: Record<string, unknown>): BudgetAllocationRecord {
  return {
    owner: String(row.owner),
    taskId: String(row.task_id),
    rootTaskId: String(row.root_task_id),
    parentTaskId: row.parent_task_id == null ? null : String(row.parent_task_id),
    depth: asNumber(row.depth, 0),
    allocatedTokens: asNumber(row.allocated_tokens, 0),
    allocatedCostMicros: asNumber(row.allocated_cost_micros, 0),
    allocatedToolCalls: asNumber(row.allocated_tool_calls, 0),
    spentTokens: asNumber(row.spent_tokens, 0),
    reservedTokens: asNumber(row.reserved_tokens, 0),
    spentCostMicros: asNumber(row.spent_cost_micros, 0),
    reservedCostMicros: asNumber(row.reserved_cost_micros, 0),
    spentToolCalls: asNumber(row.spent_tool_calls, 0),
    reservedToolCalls: asNumber(row.reserved_tool_calls, 0),
    status: row.status === "settled" ? "settled" : "active",
    updatedAt: asIsoString(row.updated_at),
  };
}

function mapLedgerEntryRow(row: Record<string, unknown>): BudgetLedgerEntryRecord {
  return {
    owner: String(row.owner),
    runId: String(row.run_id),
    callId: String(row.call_id),
    rootTaskId: String(row.root_task_id),
    taskId: String(row.task_id),
    entryKind: row.entry_kind === "tool_call" ? "tool_call" : "llm_call",
    status: row.status as BudgetLedgerEntryRecord["status"],
    reservedTokens: asNumber(row.reserved_tokens, 0),
    fromSliceTokens: asNumber(row.from_slice_tokens, 0),
    actualTokens: asNullableNumber(row.actual_tokens),
    reservedCostMicros: asNumber(row.reserved_cost_micros, 0),
    fromSliceCostMicros: asNumber(row.from_slice_cost_micros, 0),
    actualCostMicros: asNullableNumber(row.actual_cost_micros),
    reservedToolCalls: asNumber(row.reserved_tool_calls, 0),
    fromSliceToolCalls: asNumber(row.from_slice_tool_calls, 0),
    actualToolCalls: asNullableNumber(row.actual_tool_calls),
    createdAt: asIsoString(row.created_at),
    settledAt: asNullableIsoString(row.settled_at),
  };
}

export interface ReserveBudgetResult {
  entry: BudgetLedgerEntryRecord;
  reservedTokens: number;
  reservedCostMicros: number;
  reservedToolCalls: number;
  shrunk: boolean;
  budget: BudgetSnapshot;
}

export interface SettleBudgetResult {
  entry: BudgetLedgerEntryRecord;
  alreadySettled: boolean;
  budget: BudgetSnapshot;
}

export interface TransientRetryDecision {
  retry: boolean;
  failureCount: number;
  nextRunAt?: string;
  delayMs?: number;
  reason?: string;
}

export class BudgetLedgerService {
  private readonly now: () => number;
  private readonly defaultMaxRetries: number;
  private readonly pricing: Map<string, ModelUnitPrice>;

  constructor(
    private readonly db: Store,
    private readonly specCancel: SpecCancelService,
    options: {
      now?: () => number;
      defaultMaxRetries?: number;
      pricingOverrides?: Record<string, ModelUnitPrice>;
    } = {},
  ) {
    this.now = options.now ?? (() => Date.now());
    this.defaultMaxRetries = options.defaultMaxRetries ?? 3;
    this.pricing = new Map<string, ModelUnitPrice>(Object.entries(DEFAULT_MODEL_PRICING_TABLE));
    if (options.pricingOverrides) {
      for (const [model, price] of Object.entries(options.pricingOverrides)) {
        this.pricing.set(model.toLowerCase(), price);
      }
    }
  }

  setModelPrice(modelSpec: string, price: ModelUnitPrice): void {
    this.pricing.set(modelSpec.trim().toLowerCase(), price);
  }

  getModelPrice(modelSpec: string): ModelUnitPrice {
    const normalized = modelSpec.trim().toLowerCase();
    return (
      this.pricing.get(normalized) ?? {
        inputMicrosPerMillion: 0,
        outputMicrosPerMillion: 0,
      }
    );
  }

  estimateCostMicros(modelSpec: string, inputTokens: number, outputTokens: number): number {
    const price = this.getModelPrice(modelSpec);
    const raw =
      Math.max(0, inputTokens) * price.inputMicrosPerMillion +
      Math.max(0, outputTokens) * price.outputMicrosPerMillion;
    return Math.ceil(raw / 1_000_000);
  }

  private nowIso(): string {
    return new Date(this.now()).toISOString();
  }

  async getRootBudget(
    owner: string,
    rootTaskId: string,
    tx?: Store,
  ): Promise<BudgetSnapshot | null> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      "SELECT * FROM task_budgets WHERE owner = $1 AND root_task_id = $2",
      [owner, rootTaskId],
    );
    return res.rows[0] ? mapBudgetRow(res.rows[0]) : null;
  }

  async getAllocation(
    owner: string,
    taskId: string,
    tx?: Store,
  ): Promise<BudgetAllocationRecord | null> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      "SELECT * FROM budget_allocations WHERE owner = $1 AND task_id = $2",
      [owner, taskId],
    );
    return res.rows[0] ? mapAllocationRow(res.rows[0]) : null;
  }

  async getLedgerEntry(
    owner: string,
    runId: string,
    callId: string,
    tx?: Store,
  ): Promise<BudgetLedgerEntryRecord | null> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      "SELECT * FROM budget_ledger_entries WHERE owner = $1 AND run_id = $2 AND call_id = $3",
      [owner, runId, callId],
    );
    return res.rows[0] ? mapLedgerEntryRow(res.rows[0]) : null;
  }

  async initRootBudget(
    owner: string,
    rootTaskId: string,
    spec: BudgetLimitSpec,
    tx?: Store,
  ): Promise<BudgetSnapshot> {
    const run = async (store: Store) => {
      const nowIso = this.nowIso();
      const res = await store.rawQuery<Record<string, unknown>>(
        `INSERT INTO task_budgets (
          owner, root_task_id, token_limit, cost_micros_limit, tool_calls_limit,
          max_depth, max_nodes, max_concurrency, deadline_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::timestamptz, $10::timestamptz)
        ON CONFLICT (owner, root_task_id) DO UPDATE SET
          token_limit = COALESCE(EXCLUDED.token_limit, task_budgets.token_limit),
          cost_micros_limit = COALESCE(EXCLUDED.cost_micros_limit, task_budgets.cost_micros_limit),
          tool_calls_limit = COALESCE(EXCLUDED.tool_calls_limit, task_budgets.tool_calls_limit),
          max_depth = EXCLUDED.max_depth,
          max_nodes = EXCLUDED.max_nodes,
          max_concurrency = EXCLUDED.max_concurrency,
          deadline_at = COALESCE(EXCLUDED.deadline_at, task_budgets.deadline_at),
          updated_at = EXCLUDED.updated_at
        RETURNING *`,
        [
          owner,
          rootTaskId,
          spec.tokenLimit ?? null,
          spec.costMicrosLimit ?? null,
          spec.toolCallsLimit ?? null,
          spec.maxDepth ?? 2,
          spec.maxNodes ?? 20,
          spec.maxConcurrency ?? 3,
          spec.deadlineAt ?? null,
          nowIso,
        ],
      );
      return mapBudgetRow(res.rows[0]);
    };
    return tx ? run(tx) : this.db.transactionWithRetry((t) => run(t));
  }

  async registerChildNode(
    owner: string,
    rootTaskId: string,
    depth: number,
    tx?: Store,
  ): Promise<BudgetSnapshot | null> {
    const run = async (store: Store) => {
      const rowRes = await store.rawQuery<Record<string, unknown>>(
        "SELECT * FROM task_budgets WHERE owner = $1 AND root_task_id = $2 FOR UPDATE",
        [owner, rootTaskId],
      );
      if (!rowRes.rows[0]) return null;
      const budget = mapBudgetRow(rowRes.rows[0]);
      if (budget.deadlineAt && this.now() >= Date.parse(budget.deadlineAt)) {
        throw new BudgetDeadlineExceededError(rootTaskId, budget.deadlineAt);
      }
      if (depth > budget.maxDepth) {
        throw new BudgetInsufficientError({
          rootTaskId,
          dimension: "depth",
          requested: depth,
          available: budget.maxDepth,
        });
      }
      if (budget.nodesCreated + 1 > budget.maxNodes) {
        throw new BudgetInsufficientError({
          rootTaskId,
          dimension: "nodes",
          requested: 1,
          available: Math.max(0, budget.maxNodes - budget.nodesCreated),
        });
      }
      const updated = await store.rawQuery<Record<string, unknown>>(
        `UPDATE task_budgets
         SET nodes_created = nodes_created + 1, updated_at = $3::timestamptz
         WHERE owner = $1 AND root_task_id = $2
         RETURNING *`,
        [owner, rootTaskId, this.nowIso()],
      );
      return mapBudgetRow(updated.rows[0]);
    };
    return tx ? run(tx) : this.db.transactionWithRetry((t) => run(t));
  }

  async acquireRunSlot(
    owner: string,
    rootTaskId: string,
    tx?: Store,
  ): Promise<BudgetSnapshot | null> {
    const run = async (store: Store) => {
      const rowRes = await store.rawQuery<Record<string, unknown>>(
        "SELECT * FROM task_budgets WHERE owner = $1 AND root_task_id = $2 FOR UPDATE",
        [owner, rootTaskId],
      );
      if (!rowRes.rows[0]) return null;
      const budget = mapBudgetRow(rowRes.rows[0]);
      if (budget.deadlineAt && this.now() >= Date.parse(budget.deadlineAt)) {
        throw new BudgetDeadlineExceededError(rootTaskId, budget.deadlineAt);
      }
      if (budget.activeRuns + 1 > budget.maxConcurrency) {
        throw new BudgetInsufficientError({
          rootTaskId,
          dimension: "concurrency",
          requested: 1,
          available: Math.max(0, budget.maxConcurrency - budget.activeRuns),
        });
      }
      const updated = await store.rawQuery<Record<string, unknown>>(
        `UPDATE task_budgets
         SET active_runs = active_runs + 1, updated_at = $3::timestamptz
         WHERE owner = $1 AND root_task_id = $2
         RETURNING *`,
        [owner, rootTaskId, this.nowIso()],
      );
      return mapBudgetRow(updated.rows[0]);
    };
    return tx ? run(tx) : this.db.transactionWithRetry((t) => run(t));
  }

  async releaseRunSlot(owner: string, rootTaskId: string, tx?: Store): Promise<void> {
    const store = tx ?? this.db;
    await store.rawQuery(
      `UPDATE task_budgets
       SET active_runs = GREATEST(0, active_runs - 1), updated_at = $3::timestamptz
       WHERE owner = $1 AND root_task_id = $2`,
      [owner, rootTaskId, this.nowIso()],
    );
  }

  /**
   * Allocates a dedicated sub-slice from the root pool for a task/child.
   * Subsequent `reserve()` calls by that task consume its slice first without double-counting
   * into `task_budgets.*_reserved`.
   */
  async allocateChildSlice(
    owner: string,
    input: {
      rootTaskId: string;
      taskId: string;
      parentTaskId?: string | null;
      depth?: number;
      tokens?: number;
      costMicros?: number;
      toolCalls?: number;
    },
    tx?: Store,
  ): Promise<{ allocation: BudgetAllocationRecord; budget: BudgetSnapshot }> {
    const run = async (store: Store) => {
      const tokens = Math.max(0, input.tokens ?? 0);
      const costMicros = Math.max(0, input.costMicros ?? 0);
      const toolCalls = Math.max(0, input.toolCalls ?? 0);
      const depth = Math.max(0, input.depth ?? 0);

      const rowRes = await store.rawQuery<Record<string, unknown>>(
        "SELECT * FROM task_budgets WHERE owner = $1 AND root_task_id = $2 FOR UPDATE",
        [owner, input.rootTaskId],
      );
      if (!rowRes.rows[0]) {
        throw new AppError(`Root budget not found for ${input.rootTaskId}`, 404);
      }
      const budget = mapBudgetRow(rowRes.rows[0]);
      if (budget.deadlineAt && this.now() >= Date.parse(budget.deadlineAt)) {
        throw new BudgetDeadlineExceededError(input.rootTaskId, budget.deadlineAt);
      }
      if (depth > budget.maxDepth) {
        throw new BudgetInsufficientError({
          rootTaskId: input.rootTaskId,
          dimension: "depth",
          requested: depth,
          available: budget.maxDepth,
        });
      }

      if (budget.tokenLimit !== null) {
        const avail = Math.max(0, budget.tokenLimit - budget.tokensSpent - budget.tokensReserved);
        if (tokens > avail) {
          throw new BudgetInsufficientError({
            rootTaskId: input.rootTaskId,
            dimension: "tokens",
            requested: tokens,
            available: avail,
          });
        }
      }
      if (budget.costMicrosLimit !== null) {
        const avail = Math.max(
          0,
          budget.costMicrosLimit - budget.costMicrosSpent - budget.costMicrosReserved,
        );
        if (costMicros > avail) {
          throw new BudgetInsufficientError({
            rootTaskId: input.rootTaskId,
            dimension: "cost_micros",
            requested: costMicros,
            available: avail,
          });
        }
      }
      if (budget.toolCallsLimit !== null) {
        const avail = Math.max(
          0,
          budget.toolCallsLimit - budget.toolCallsSpent - budget.toolCallsReserved,
        );
        if (toolCalls > avail) {
          throw new BudgetInsufficientError({
            rootTaskId: input.rootTaskId,
            dimension: "tool_calls",
            requested: toolCalls,
            available: avail,
          });
        }
      }

      const nowIso = this.nowIso();
      const budgetRes = await store.rawQuery<Record<string, unknown>>(
        `UPDATE task_budgets
         SET tokens_reserved = tokens_reserved + $3,
             cost_micros_reserved = cost_micros_reserved + $4,
             tool_calls_reserved = tool_calls_reserved + $5,
             updated_at = $6::timestamptz
         WHERE owner = $1 AND root_task_id = $2
         RETURNING *`,
        [owner, input.rootTaskId, tokens, costMicros, toolCalls, nowIso],
      );

      const allocRes = await store.rawQuery<Record<string, unknown>>(
        `INSERT INTO budget_allocations (
          owner, task_id, root_task_id, parent_task_id, depth,
          allocated_tokens, allocated_cost_micros, allocated_tool_calls,
          status, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'active', $9::timestamptz)
        ON CONFLICT (owner, task_id) DO UPDATE SET
          allocated_tokens = budget_allocations.allocated_tokens + EXCLUDED.allocated_tokens,
          allocated_cost_micros = budget_allocations.allocated_cost_micros + EXCLUDED.allocated_cost_micros,
          allocated_tool_calls = budget_allocations.allocated_tool_calls + EXCLUDED.allocated_tool_calls,
          status = 'active',
          updated_at = EXCLUDED.updated_at
        RETURNING *`,
        [
          owner,
          input.taskId,
          input.rootTaskId,
          input.parentTaskId ?? null,
          depth,
          tokens,
          costMicros,
          toolCalls,
          nowIso,
        ],
      );

      return {
        allocation: mapAllocationRow(allocRes.rows[0]),
        budget: mapBudgetRow(budgetRes.rows[0]),
      };
    };
    return tx ? run(tx) : this.db.transactionWithRetry((t) => run(t));
  }

  /**
   * Atomically pre-reserves tokens, cost_micros, and/or tool_calls before invoking an LLM or tool.
   * Uses `SELECT ... FOR UPDATE` on the root `task_budgets` row, consumes child slice first without
   * double-counting, supports `allowShrink` when `available >= minUsableTokens`, and is idempotent
   * by `(owner, runId, callId)`.
   */
  async reserve(owner: string, req: BudgetReserveRequest): Promise<ReserveBudgetResult> {
    return this.db.transactionWithRetry(async (tx) => {
      const budgetRowRes = await tx.rawQuery<Record<string, unknown>>(
        "SELECT * FROM task_budgets WHERE owner = $1 AND root_task_id = $2 FOR UPDATE",
        [owner, req.rootTaskId],
      );
      if (!budgetRowRes.rows[0]) {
        throw new AppError(`Root budget not found for ${req.rootTaskId}`, 404);
      }
      const budget = mapBudgetRow(budgetRowRes.rows[0]);

      // Idempotent lookup by (owner, run_id, call_id).
      const existingEntryRes = await tx.rawQuery<Record<string, unknown>>(
        "SELECT * FROM budget_ledger_entries WHERE owner = $1 AND run_id = $2 AND call_id = $3 FOR UPDATE",
        [owner, req.runId, req.callId],
      );
      if (existingEntryRes.rows[0]) {
        const entry = mapLedgerEntryRow(existingEntryRes.rows[0]);
        return {
          entry,
          reservedTokens: entry.reservedTokens,
          reservedCostMicros: entry.reservedCostMicros,
          reservedToolCalls: entry.reservedToolCalls,
          shrunk: false,
          budget,
        };
      }

      if (budget.deadlineAt && this.now() >= Date.parse(budget.deadlineAt)) {
        throw new BudgetDeadlineExceededError(req.rootTaskId, budget.deadlineAt);
      }

      const allocRes = await tx.rawQuery<Record<string, unknown>>(
        "SELECT * FROM budget_allocations WHERE owner = $1 AND task_id = $2 FOR UPDATE",
        [owner, req.taskId],
      );
      const alloc =
        allocRes.rows[0] && allocRes.rows[0].status === "active"
          ? mapAllocationRow(allocRes.rows[0])
          : null;

      const sliceFreeTokens = alloc
        ? Math.max(0, alloc.allocatedTokens - alloc.spentTokens - alloc.reservedTokens)
        : 0;
      const sliceFreeCost = alloc
        ? Math.max(0, alloc.allocatedCostMicros - alloc.spentCostMicros - alloc.reservedCostMicros)
        : 0;
      const sliceFreeTools = alloc
        ? Math.max(0, alloc.allocatedToolCalls - alloc.spentToolCalls - alloc.reservedToolCalls)
        : 0;

      const rootFreeTokens =
        budget.tokenLimit === null
          ? Number.POSITIVE_INFINITY
          : Math.max(0, budget.tokenLimit - budget.tokensSpent - budget.tokensReserved);
      const rootFreeCost =
        budget.costMicrosLimit === null
          ? Number.POSITIVE_INFINITY
          : Math.max(
              0,
              budget.costMicrosLimit - budget.costMicrosSpent - budget.costMicrosReserved,
            );
      const rootFreeTools =
        budget.toolCallsLimit === null
          ? Number.POSITIVE_INFINITY
          : Math.max(0, budget.toolCallsLimit - budget.toolCallsSpent - budget.toolCallsReserved);

      const totalAvailTokens = sliceFreeTokens + rootFreeTokens;
      const totalAvailCost = sliceFreeCost + rootFreeCost;
      const totalAvailTools = sliceFreeTools + rootFreeTools;

      let effectiveTokens = Math.max(0, req.tokens ?? 0);
      let effectiveCost = Math.max(0, req.costMicros ?? 0);
      const effectiveTools = Math.max(0, req.toolCalls ?? 0);
      let shrunk = false;

      if (effectiveTokens > totalAvailTokens) {
        const minUsable = Math.max(1, req.minUsableTokens ?? 256);
        if (req.allowShrink && Number.isFinite(totalAvailTokens) && totalAvailTokens >= minUsable) {
          if (effectiveTokens > 0 && effectiveCost > 0) {
            effectiveCost = Math.floor((effectiveCost * totalAvailTokens) / effectiveTokens);
          }
          effectiveTokens = Math.floor(totalAvailTokens);
          shrunk = true;
        } else {
          throw new BudgetInsufficientError({
            rootTaskId: req.rootTaskId,
            dimension: "tokens",
            requested: effectiveTokens,
            available: Number.isFinite(totalAvailTokens) ? Math.floor(totalAvailTokens) : 0,
          });
        }
      }

      if (effectiveCost > totalAvailCost) {
        throw new BudgetInsufficientError({
          rootTaskId: req.rootTaskId,
          dimension: "cost_micros",
          requested: effectiveCost,
          available: Number.isFinite(totalAvailCost) ? Math.floor(totalAvailCost) : 0,
        });
      }

      if (effectiveTools > totalAvailTools) {
        throw new BudgetInsufficientError({
          rootTaskId: req.rootTaskId,
          dimension: "tool_calls",
          requested: effectiveTools,
          available: Number.isFinite(totalAvailTools) ? Math.floor(totalAvailTools) : 0,
        });
      }

      const fromSliceTokens = Math.min(effectiveTokens, sliceFreeTokens);
      const fromRootTokens = effectiveTokens - fromSliceTokens;
      const fromSliceCost = Math.min(effectiveCost, sliceFreeCost);
      const fromRootCost = effectiveCost - fromSliceCost;
      const fromSliceTools = Math.min(effectiveTools, sliceFreeTools);
      const fromRootTools = effectiveTools - fromSliceTools;

      // Hard pre-allocation gate: never allow a reservation to exceed token_limit / cost_micros_limit.
      if (
        budget.tokenLimit !== null &&
        budget.tokensSpent + budget.tokensReserved + fromRootTokens > budget.tokenLimit
      ) {
        throw new BudgetInsufficientError({
          rootTaskId: req.rootTaskId,
          dimension: "tokens",
          requested: effectiveTokens,
          available: Math.floor(totalAvailTokens),
        });
      }
      if (
        budget.costMicrosLimit !== null &&
        budget.costMicrosSpent + budget.costMicrosReserved + fromRootCost > budget.costMicrosLimit
      ) {
        throw new BudgetInsufficientError({
          rootTaskId: req.rootTaskId,
          dimension: "cost_micros",
          requested: effectiveCost,
          available: Math.floor(totalAvailCost),
        });
      }

      const nowIso = this.nowIso();
      const updatedBudgetRes = await tx.rawQuery<Record<string, unknown>>(
        `UPDATE task_budgets
         SET tokens_reserved = tokens_reserved + $3,
             cost_micros_reserved = cost_micros_reserved + $4,
             tool_calls_reserved = tool_calls_reserved + $5,
             updated_at = $6::timestamptz
         WHERE owner = $1 AND root_task_id = $2
         RETURNING *`,
        [owner, req.rootTaskId, fromRootTokens, fromRootCost, fromRootTools, nowIso],
      );

      if (alloc && (fromSliceTokens > 0 || fromSliceCost > 0 || fromSliceTools > 0)) {
        await tx.rawQuery(
          `UPDATE budget_allocations
           SET reserved_tokens = reserved_tokens + $3,
               reserved_cost_micros = reserved_cost_micros + $4,
               reserved_tool_calls = reserved_tool_calls + $5,
               updated_at = $6::timestamptz
           WHERE owner = $1 AND task_id = $2`,
          [owner, req.taskId, fromSliceTokens, fromSliceCost, fromSliceTools, nowIso],
        );
      }

      const insertedEntryRes = await tx.rawQuery<Record<string, unknown>>(
        `INSERT INTO budget_ledger_entries (
          owner, run_id, call_id, root_task_id, task_id, entry_kind, status,
          reserved_tokens, from_slice_tokens,
          reserved_cost_micros, from_slice_cost_micros,
          reserved_tool_calls, from_slice_tool_calls,
          created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, 'reserved', $7, $8, $9, $10, $11, $12, $13::timestamptz)
        RETURNING *`,
        [
          owner,
          req.runId,
          req.callId,
          req.rootTaskId,
          req.taskId,
          req.entryKind,
          effectiveTokens,
          fromSliceTokens,
          effectiveCost,
          fromSliceCost,
          effectiveTools,
          fromSliceTools,
          nowIso,
        ],
      );

      return {
        entry: mapLedgerEntryRow(insertedEntryRes.rows[0]),
        reservedTokens: effectiveTokens,
        reservedCostMicros: effectiveCost,
        reservedToolCalls: effectiveTools,
        shrunk,
        budget: mapBudgetRow(updatedBudgetRes.rows[0]),
      };
    });
  }

  /**
   * Idempotently settles a previously reserved ledger entry by `(owner, runId, callId)`.
   * Handles both `actual <= reserved` (returning unused root portion immediately and unused slice
   * portion to the child's allocation) and `actual > reserved` (recording excess in `*_overrun`
   * so exact conservation `spent + reserved <= limit + overrun` holds without failing settlement).
   */
  async settle(owner: string, input: BudgetSettleInput): Promise<SettleBudgetResult> {
    return this.db.transactionWithRetry(async (tx) => {
      const entryRes = await tx.rawQuery<Record<string, unknown>>(
        "SELECT * FROM budget_ledger_entries WHERE owner = $1 AND run_id = $2 AND call_id = $3 FOR UPDATE",
        [owner, input.runId, input.callId],
      );
      if (!entryRes.rows[0]) {
        throw new AppError(
          `Budget ledger entry not found for (${input.runId}, ${input.callId})`,
          404,
        );
      }
      const entry = mapLedgerEntryRow(entryRes.rows[0]);

      const budgetRes = await tx.rawQuery<Record<string, unknown>>(
        "SELECT * FROM task_budgets WHERE owner = $1 AND root_task_id = $2 FOR UPDATE",
        [owner, entry.rootTaskId],
      );
      if (!budgetRes.rows[0]) {
        throw new AppError(`Root budget not found for ${entry.rootTaskId}`, 404);
      }
      const budget = mapBudgetRow(budgetRes.rows[0]);

      if (entry.status === "settled" || entry.status === "released") {
        return { entry, alreadySettled: true, budget };
      }

      const actualTokens = Math.max(0, input.actualTokens);
      const actualCost = Math.max(0, input.actualCostMicros);
      const actualTools = Math.max(0, input.actualToolCalls ?? entry.reservedToolCalls);

      const computeDim = (
        reserved: number,
        fromSlice: number,
        actual: number,
        currentSpent: number,
        currentReserved: number,
        currentOverrun: number,
        limit: number | null,
      ) => {
        const fromRoot = reserved - fromSlice;
        const actualFromSlice = Math.min(actual, fromSlice);
        // Root reserved drops by fromRoot (fully settled/released) + actualFromSlice (converted to spent).
        // Unused portion of fromSlice remains reserved inside the task's slice until releaseTaskAllocation().
        const rootReservedDrop = actual <= reserved ? fromRoot + actualFromSlice : reserved;
        const nextSpent = currentSpent + actual;
        const nextReserved = Math.max(0, currentReserved - rootReservedDrop);
        const addedOverrun =
          limit === null ? 0 : Math.max(0, nextSpent + nextReserved - (limit + currentOverrun));
        return {
          actualFromSlice,
          rootReservedDrop,
          addedOverrun,
        };
      };

      const tok = computeDim(
        entry.reservedTokens,
        entry.fromSliceTokens,
        actualTokens,
        budget.tokensSpent,
        budget.tokensReserved,
        budget.tokensOverrun,
        budget.tokenLimit,
      );
      const cost = computeDim(
        entry.reservedCostMicros,
        entry.fromSliceCostMicros,
        actualCost,
        budget.costMicrosSpent,
        budget.costMicrosReserved,
        budget.costMicrosOverrun,
        budget.costMicrosLimit,
      );
      const tools = computeDim(
        entry.reservedToolCalls,
        entry.fromSliceToolCalls,
        actualTools,
        budget.toolCallsSpent,
        budget.toolCallsReserved,
        0,
        budget.toolCallsLimit,
      );

      const nowIso = this.nowIso();
      const updatedBudgetRes = await tx.rawQuery<Record<string, unknown>>(
        `UPDATE task_budgets
         SET tokens_spent = tokens_spent + $3,
             tokens_reserved = GREATEST(0, tokens_reserved - $4),
             tokens_overrun = tokens_overrun + $5,
             cost_micros_spent = cost_micros_spent + $6,
             cost_micros_reserved = GREATEST(0, cost_micros_reserved - $7),
             cost_micros_overrun = cost_micros_overrun + $8,
             tool_calls_spent = tool_calls_spent + $9,
             tool_calls_reserved = GREATEST(0, tool_calls_reserved - $10),
             updated_at = $11::timestamptz
         WHERE owner = $1 AND root_task_id = $2
         RETURNING *`,
        [
          owner,
          entry.rootTaskId,
          actualTokens,
          tok.rootReservedDrop,
          tok.addedOverrun,
          actualCost,
          cost.rootReservedDrop,
          cost.addedOverrun,
          actualTools,
          tools.rootReservedDrop,
          nowIso,
        ],
      );

      if (
        entry.fromSliceTokens > 0 ||
        entry.fromSliceCostMicros > 0 ||
        entry.fromSliceToolCalls > 0
      ) {
        await tx.rawQuery(
          `UPDATE budget_allocations
           SET spent_tokens = spent_tokens + $3,
               reserved_tokens = GREATEST(0, reserved_tokens - $4),
               spent_cost_micros = spent_cost_micros + $5,
               reserved_cost_micros = GREATEST(0, reserved_cost_micros - $6),
               spent_tool_calls = spent_tool_calls + $7,
               reserved_tool_calls = GREATEST(0, reserved_tool_calls - $8),
               updated_at = $9::timestamptz
           WHERE owner = $1 AND task_id = $2`,
          [
            owner,
            entry.taskId,
            tok.actualFromSlice,
            entry.fromSliceTokens,
            cost.actualFromSlice,
            entry.fromSliceCostMicros,
            tools.actualFromSlice,
            entry.fromSliceToolCalls,
            nowIso,
          ],
        );
      }

      const settledEntryRes = await tx.rawQuery<Record<string, unknown>>(
        `UPDATE budget_ledger_entries
         SET status = 'settled',
             actual_tokens = $4,
             actual_cost_micros = $5,
             actual_tool_calls = $6,
             settled_at = $7::timestamptz
         WHERE owner = $1 AND run_id = $2 AND call_id = $3
         RETURNING *`,
        [owner, input.runId, input.callId, actualTokens, actualCost, actualTools, nowIso],
      );

      return {
        entry: mapLedgerEntryRow(settledEntryRes.rows[0]),
        alreadySettled: false,
        budget: mapBudgetRow(updatedBudgetRes.rows[0]),
      };
    });
  }

  /**
   * Marks an entry `pending_receipt` when a provider call lost its usage receipt.
   * Keeps the reserved budget locked until explicitly reconciled/settled.
   */
  async markReceiptPending(
    owner: string,
    runId: string,
    callId: string,
  ): Promise<BudgetLedgerEntryRecord> {
    return this.db.transactionWithRetry(async (tx) => {
      const res = await tx.rawQuery<Record<string, unknown>>(
        `UPDATE budget_ledger_entries
         SET status = 'pending_receipt'
         WHERE owner = $1 AND run_id = $2 AND call_id = $3 AND status = 'reserved'
         RETURNING *`,
        [owner, runId, callId],
      );
      if (res.rows[0]) return mapLedgerEntryRow(res.rows[0]);
      const existing = await this.getLedgerEntry(owner, runId, callId, tx);
      if (!existing) {
        throw new AppError(`Budget ledger entry not found for (${runId}, ${callId})`, 404);
      }
      return existing;
    });
  }

  /**
   * Releases unused child slice allocation back to the root pool while strictly preserving
   * any reservation held by `reserved` or `pending_receipt` ledger entries.
   */
  async releaseTaskAllocation(
    owner: string,
    taskId: string,
  ): Promise<{
    releasedTokens: number;
    releasedCostMicros: number;
    releasedToolCalls: number;
    budget: BudgetSnapshot | null;
  }> {
    return this.db.transactionWithRetry(async (tx) => {
      const allocRes = await tx.rawQuery<Record<string, unknown>>(
        "SELECT * FROM budget_allocations WHERE owner = $1 AND task_id = $2 FOR UPDATE",
        [owner, taskId],
      );
      if (!allocRes.rows[0]) {
        return { releasedTokens: 0, releasedCostMicros: 0, releasedToolCalls: 0, budget: null };
      }
      const alloc = mapAllocationRow(allocRes.rows[0]);

      const budgetRes = await tx.rawQuery<Record<string, unknown>>(
        "SELECT * FROM task_budgets WHERE owner = $1 AND root_task_id = $2 FOR UPDATE",
        [owner, alloc.rootTaskId],
      );
      if (!budgetRes.rows[0]) {
        return { releasedTokens: 0, releasedCostMicros: 0, releasedToolCalls: 0, budget: null };
      }

      // Sum locked slice reservations from any still-open (`reserved` or `pending_receipt`) entries.
      const pendingRes = await tx.rawQuery<{
        locked_tokens: string;
        locked_cost: string;
        locked_tools: string;
      }>(
        `SELECT
           COALESCE(SUM(from_slice_tokens), 0)::text AS locked_tokens,
           COALESCE(SUM(from_slice_cost_micros), 0)::text AS locked_cost,
           COALESCE(SUM(from_slice_tool_calls), 0)::text AS locked_tools
         FROM budget_ledger_entries
         WHERE owner = $1 AND task_id = $2 AND status IN ('reserved', 'pending_receipt')`,
        [owner, taskId],
      );
      const lockedTokens = Math.max(
        alloc.reservedTokens,
        asNumber(pendingRes.rows[0]?.locked_tokens, 0),
      );
      const lockedCost = Math.max(
        alloc.reservedCostMicros,
        asNumber(pendingRes.rows[0]?.locked_cost, 0),
      );
      const lockedTools = Math.max(
        alloc.reservedToolCalls,
        asNumber(pendingRes.rows[0]?.locked_tools, 0),
      );

      const unusedTokens = Math.max(0, alloc.allocatedTokens - alloc.spentTokens - lockedTokens);
      const unusedCost = Math.max(
        0,
        alloc.allocatedCostMicros - alloc.spentCostMicros - lockedCost,
      );
      const unusedTools = Math.max(
        0,
        alloc.allocatedToolCalls - alloc.spentToolCalls - lockedTools,
      );
      const hasLocked = lockedTokens > 0 || lockedCost > 0 || lockedTools > 0;
      const nowIso = this.nowIso();

      const updatedBudgetRes = await tx.rawQuery<Record<string, unknown>>(
        `UPDATE task_budgets
         SET tokens_reserved = GREATEST(0, tokens_reserved - $3),
             cost_micros_reserved = GREATEST(0, cost_micros_reserved - $4),
             tool_calls_reserved = GREATEST(0, tool_calls_reserved - $5),
             updated_at = $6::timestamptz
         WHERE owner = $1 AND root_task_id = $2
         RETURNING *`,
        [owner, alloc.rootTaskId, unusedTokens, unusedCost, unusedTools, nowIso],
      );

      await tx.rawQuery(
        `UPDATE budget_allocations
         SET allocated_tokens = allocated_tokens - $3,
             allocated_cost_micros = allocated_cost_micros - $4,
             allocated_tool_calls = allocated_tool_calls - $5,
             status = $6,
             updated_at = $7::timestamptz
         WHERE owner = $1 AND task_id = $2`,
        [
          owner,
          taskId,
          unusedTokens,
          unusedCost,
          unusedTools,
          hasLocked ? "active" : "settled",
          nowIso,
        ],
      );

      return {
        releasedTokens: unusedTokens,
        releasedCostMicros: unusedCost,
        releasedToolCalls: unusedTools,
        budget: mapBudgetRow(updatedBudgetRes.rows[0]),
      };
    });
  }

  /**
   * Evaluates whether a `transient_read` failure may enter `retry_wait` under the 4 constraints:
   * 1. No cancel intent exists on the task.
   * 2. `failureCount <= maxRetries`.
   * 3. `now + backoffDelay < deadlineAt` (if deadline configured).
   * 4. Remaining root budget has available capacity (if budget configured).
   */
  async evaluateTransientRetry(
    owner: string,
    task: AgentTask,
    options: {
      baseBackoffMs?: number;
      maxBackoffMs?: number;
      maxRetries?: number;
      tx?: Store;
    } = {},
  ): Promise<TransientRetryDecision> {
    const store = options.tx ?? this.db;
    const nextFailureCount = (task.failureCount ?? 0) + 1;
    const maxRetries =
      options.maxRetries ??
      (typeof task.input.maxRetries === "number" ? task.input.maxRetries : this.defaultMaxRetries);

    const cancelIntent = await this.specCancel.getCancelIntent(owner, task.id, store);
    if (cancelIntent) {
      return {
        retry: false,
        failureCount: nextFailureCount,
        reason: `Task cancelled (${cancelIntent.reason})`,
      };
    }

    if (nextFailureCount > maxRetries) {
      return {
        retry: false,
        failureCount: nextFailureCount,
        reason: `Transient retry limit exceeded (${nextFailureCount}/${maxRetries})`,
      };
    }

    const delayMs = computeRetryBackoffMs(nextFailureCount, {
      baseMs:
        options.baseBackoffMs ??
        (typeof task.input.retryBaseMs === "number" ? task.input.retryBaseMs : 1_000),
      maxBackoffMs:
        options.maxBackoffMs ??
        (typeof task.input.retryMaxBackoffMs === "number" ? task.input.retryMaxBackoffMs : 60_000),
      jitterSeed: task.id,
    });
    const nextRunMs = this.now() + delayMs;
    const rootTaskId = task.rootTaskId ?? task.id;
    const budget = await this.getRootBudget(owner, rootTaskId, store);

    if (budget) {
      if (budget.deadlineAt && nextRunMs >= Date.parse(budget.deadlineAt)) {
        return {
          retry: false,
          failureCount: nextFailureCount,
          reason: `Next retry at ${new Date(nextRunMs).toISOString()} would exceed deadline ${budget.deadlineAt}`,
        };
      }
      if (
        budget.tokenLimit !== null &&
        budget.tokensSpent + budget.tokensReserved >= budget.tokenLimit
      ) {
        const alloc = await this.getAllocation(owner, task.id, store);
        const sliceFree =
          alloc && alloc.status === "active"
            ? Math.max(0, alloc.allocatedTokens - alloc.spentTokens - alloc.reservedTokens)
            : 0;
        if (sliceFree <= 0) {
          return {
            retry: false,
            failureCount: nextFailureCount,
            reason: "Token budget exhausted; cannot schedule transient retry",
          };
        }
      }
      if (
        budget.costMicrosLimit !== null &&
        budget.costMicrosSpent + budget.costMicrosReserved >= budget.costMicrosLimit
      ) {
        const alloc = await this.getAllocation(owner, task.id, store);
        const sliceFree =
          alloc && alloc.status === "active"
            ? Math.max(
                0,
                alloc.allocatedCostMicros - alloc.spentCostMicros - alloc.reservedCostMicros,
              )
            : 0;
        if (sliceFree <= 0) {
          return {
            retry: false,
            failureCount: nextFailureCount,
            reason: "Cost budget exhausted; cannot schedule transient retry",
          };
        }
      }
    }

    return {
      retry: true,
      failureCount: nextFailureCount,
      delayMs,
      nextRunAt: new Date(nextRunMs).toISOString(),
    };
  }
}
