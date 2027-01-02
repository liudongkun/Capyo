import type {
  BaseEvent,
  Message,
  RunAgentInput,
  ToolDefinition,
} from "../../../../../packages/domain/src/chat.ts";
import type { LoopGuardOptions } from "../loop/types.ts";
import type {
  LlmAdapterOverride,
  ModelStepFinishInfo,
  ModelStepStartInfo,
  ModelStepUsage,
} from "../tanstack-agent.ts";

export type AgentStopReason =
  | "completed"
  | "needs_input"
  | "needs_approval"
  | "needs_children"
  | "limit"
  | "blocked"
  | "cancelled"
  | "lost_lease"
  | "error"
  | "uncertain";

export interface AgentKernelTrigger {
  kind: "chat" | "task" | "schedule" | "proactive" | "handoff_review";
  eventKey: string;
  owner: string;
  runId: string;
  threadId: string;
  taskId?: string;
  roleLabel?: string;
}

export interface AgentContextSnapshot {
  systemPrompt: string;
  messages: readonly Message[];
  context?: Array<{ description: string; value: string }>;
  state?: unknown;
  clientTools?: RunAgentInput["tools"];
}

export interface AgentContextSource {
  /** Lazily loads static systemPrompt and turn messages/context (M2 Context Pack hooks here). */
  load(): Promise<AgentContextSnapshot>;
}

export interface AgentToolPolicy {
  tools: ToolDefinition[];
  allowedTools?: ReadonlySet<string> | null;
  parallelSafeTools?: ReadonlySet<string>;
  loopGuard?: LoopGuardOptions;
  /** Unified pre-execution check: cancel/lease assertFresh, approval state, auto write guardrails. */
  beforeToolCall?: (call: { toolName: string; args: unknown }) => Promise<void>;
  /** Post-execution callback (tool-level budget settlement, telemetry, diagnostics). */
  afterToolCall?: (info: {
    toolName: string;
    ok: boolean;
    intercepted?: boolean;
    permissionDenied?: boolean;
    error?: unknown;
  }) => Promise<void>;
}

export interface AgentBudgetHook {
  maxSteps: number;
  timeoutMs?: number;
  stepLimitNote?: string;
  onStepStart?: (info: ModelStepStartInfo) => void | Promise<void>;
  onStepFinish?: (info: ModelStepFinishInfo) => void | Promise<void>;
}

export interface AgentOutputTarget {
  /** Server-bound kernel event sink (never overridable by untrusted model/tool output). */
  emit(event: AgentKernelEvent): void;
  /** Optional zero-loss passthrough for raw AG-UI BaseEvents (used by L1 chat SSE). */
  emitRawAgUi?: (event: BaseEvent) => void;
}

export interface AgentStopCondition {
  /** Checked after each tool step settles; cannot relax cancel, lease, permission, or budget limits. */
  shouldContinue?: () => boolean;
  /** Resolves conservative business terminal reason when model finishes naturally. */
  resolveStopReason?: (ctx: {
    text: string;
    stepLimitReached: boolean;
    guardBlocked: boolean;
    lastError?: unknown;
  }) => { reason: AgentStopReason; checkpointRef?: string; detail?: string };
}

export interface AgentKernelGuardStats {
  totalCalls: number;
  blockedCalls: number;
  permissionDenied: number;
}

export type AgentKernelEvent =
  | { runId: string; seq: number; type: "started"; trigger: AgentKernelTrigger }
  | { runId: string; seq: number; type: "textDelta"; delta: string; messageId?: string }
  | {
      runId: string;
      seq: number;
      type: "toolRequested";
      toolCallId: string;
      toolName: string;
      argsDelta?: string;
    }
  | {
      runId: string;
      seq: number;
      type: "toolResult";
      toolCallId?: string;
      toolName?: string;
      summary: string;
      intercepted?: boolean;
      permissionDenied?: boolean;
    }
  | {
      runId: string;
      seq: number;
      type: "stepFinished";
      stepIndex: number;
      usage?: ModelStepUsage;
    }
  | {
      runId: string;
      seq: number;
      type: "stopped";
      reason: AgentStopReason;
      usage?: ModelStepUsage;
      guardStats: AgentKernelGuardStats;
      checkpointRef?: string;
      error?: string;
    };

export interface AgentModelSpec {
  modelSpec: string;
  adapterOverride?: LlmAdapterOverride;
  /** Attribution label such as byok/trial; credentials must never be emitted in events. */
  source?: string;
}

export interface AgentKernelRunParams {
  trigger: AgentKernelTrigger;
  contextSource: AgentContextSource;
  toolPolicy: AgentToolPolicy;
  model: AgentModelSpec;
  budget: AgentBudgetHook;
  outputTarget: AgentOutputTarget;
  stopCondition?: AgentStopCondition;
  signal?: AbortSignal;
}

export interface AgentKernelRunResult {
  runId: string;
  reason: AgentStopReason;
  text: string;
  usage?: ModelStepUsage;
  rawUsage?: Record<string, unknown>;
  guardStats: AgentKernelGuardStats;
  completedSteps: number;
  stepLimitReached: boolean;
  checkpointRef?: string;
  error?: string;
  lastError?: unknown;
}
