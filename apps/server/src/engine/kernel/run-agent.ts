import {
  type BaseEvent,
  EventType,
  type RunAgentInput,
} from "../../../../../packages/domain/src/chat.ts";
import { createLoopGuard } from "../loop/core.ts";
import {
  BudgetDeadlineExceededError,
  BudgetInsufficientError,
  OperationFrozenError,
  StaleRunError,
  TaskCancelledError,
  WritePausedError,
} from "../reliability/errors.ts";
import { type LocalModelAgent, type ModelStepUsage, tanstackAgent } from "../tanstack-agent.ts";
import { LostLeaseError } from "../worker.ts";
import type {
  AgentKernelEvent,
  AgentKernelGuardStats,
  AgentKernelRunParams,
  AgentKernelRunResult,
  AgentStopReason,
} from "./types.ts";

export class KernelTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Agent kernel run timed out after ${timeoutMs}ms`);
    this.name = "KernelTimeoutError";
  }
}

function isAbortError(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  return "name" in error && (error as { name?: unknown }).name === "AbortError";
}

export function isKernelStopError(error: unknown): boolean {
  return (
    error instanceof BudgetInsufficientError ||
    error instanceof BudgetDeadlineExceededError ||
    error instanceof LostLeaseError ||
    error instanceof StaleRunError ||
    error instanceof TaskCancelledError ||
    error instanceof OperationFrozenError ||
    error instanceof WritePausedError ||
    error instanceof KernelTimeoutError ||
    isAbortError(error)
  );
}

export function classifyStopError(error: unknown): AgentStopReason {
  if (
    error instanceof BudgetInsufficientError ||
    error instanceof BudgetDeadlineExceededError ||
    error instanceof KernelTimeoutError
  ) {
    return "limit";
  }
  if (error instanceof LostLeaseError || error instanceof StaleRunError) {
    return "lost_lease";
  }
  if (error instanceof TaskCancelledError || isAbortError(error)) {
    return "cancelled";
  }
  if (error instanceof OperationFrozenError) {
    return "uncertain";
  }
  if (error instanceof WritePausedError) {
    return "blocked";
  }
  return "error";
}

function sanitizeEventText(text: string, apiKey?: string): string {
  let out = text;
  if (apiKey && apiKey.length >= 6) {
    out = out.split(apiKey).join("[REDACTED]");
  }
  return out.replace(/Bearer\s+[A-Za-z0-9._-]+/gi, "Bearer [REDACTED]");
}

function parseToolResultFlags(content: unknown): {
  summary: string;
  intercepted?: boolean;
  permissionDenied?: boolean;
} {
  const raw = typeof content === "string" ? content : JSON.stringify(content ?? "");
  let intercepted: boolean | undefined;
  let permissionDenied: boolean | undefined;
  if (typeof content === "string" && content.trim().startsWith("{")) {
    try {
      const parsed = JSON.parse(content) as Record<string, unknown>;
      if (parsed.intercepted === true) intercepted = true;
      if (parsed.permissionDenied === true) permissionDenied = true;
    } catch {
      // Non-JSON tool output; keep plain clipped summary.
    }
  }
  return {
    summary: raw.length > 500 ? `${raw.slice(0, 497)}...` : raw,
    ...(intercepted ? { intercepted: true } : {}),
    ...(permissionDenied ? { permissionDenied: true } : {}),
  };
}

/**
 * Thin unified Agent Kernel shared across L1 chat, L2 tasks/subagents, L3 schedules,
 * and handoff review. Wraps existing `tanstackAgent` + `LoopGuard` + per-step hooks,
 * emitting a strictly ordered `(runId, seq)` event stream with a unique terminal `stopped` event.
 */
export function runAgent(params: AgentKernelRunParams): {
  promise: Promise<AgentKernelRunResult>;
  abort: () => void;
} {
  const { trigger, contextSource, toolPolicy, model, budget, outputTarget, stopCondition, signal } =
    params;
  const runId = trigger.runId;
  const secretKey = model.adapterOverride?.apiKey;
  const loopGuard = createLoopGuard(toolPolicy.loopGuard);

  let seq = 0;
  let stoppedEmitted = false;
  let permissionDeniedCount = 0;
  let completedSteps = 0;
  let cumulativePromptTokens = 0;
  let cumulativeCompletionTokens = 0;
  let cumulativeTotalTokens = 0;
  let hasStepUsage = false;
  let rawUsage: Record<string, unknown> | undefined;
  let text = "";
  let runErrorMessage: string | undefined;
  let capturedError: unknown;
  let abortedInternally = false;
  let abortedExternally = false;
  let stepLimitReached = false;
  let activeAgent: LocalModelAgent | undefined;
  let activeUnsubscribe: (() => void) | undefined;
  let rejectRunWait: ((err: unknown) => void) | undefined;

  const emit = (event: AgentKernelEvent) => {
    if (stoppedEmitted) return;
    outputTarget.emit(event);
  };

  const guardStats = (): AgentKernelGuardStats => {
    const base = loopGuard.stats();
    return {
      totalCalls: base.totalCalls,
      blockedCalls: base.blockedCalls,
      permissionDenied: permissionDeniedCount,
    };
  };

  const abortInternal = (reason?: unknown) => {
    if (abortedInternally) return;
    abortedInternally = true;
    if (reason !== undefined && capturedError === undefined) capturedError = reason;
    activeAgent?.abortRun();
    activeUnsubscribe?.();
    rejectRunWait?.(reason ?? new DOMException("Aborted", "AbortError"));
  };

  const abort = () => {
    abortedExternally = true;
    abortInternal(signal?.reason ?? new DOMException("Aborted", "AbortError"));
  };

  const onExternalAbort = () => {
    abortedExternally = true;
    abortInternal(signal?.reason ?? new DOMException("Aborted", "AbortError"));
  };
  if (signal) {
    if (signal.aborted) {
      abortedExternally = true;
      abortedInternally = true;
      capturedError = signal.reason ?? new DOMException("Aborted", "AbortError");
    } else {
      signal.addEventListener("abort", onExternalAbort, { once: true });
    }
  }

  const promise = (async (): Promise<AgentKernelRunResult> => {
    emit({ runId, seq: ++seq, type: "started", trigger });

    let timeoutHandle: ReturnType<typeof setTimeout> | undefined;
    try {
      if (abortedInternally || signal?.aborted) {
        throw capturedError ?? signal?.reason ?? new DOMException("Aborted", "AbortError");
      }

      const snapshot = await contextSource.load();

      if (abortedInternally || signal?.aborted) {
        throw capturedError ?? signal?.reason ?? new DOMException("Aborted", "AbortError");
      }

      const agent = tanstackAgent({
        model: model.modelSpec,
        adapterOverride: model.adapterOverride,
        maxSteps: budget.maxSteps,
        tools: toolPolicy.tools,
        allowedTools: toolPolicy.allowedTools,
        parallelSafeTools: toolPolicy.parallelSafeTools,
        roleLabel: trigger.roleLabel ?? trigger.kind,
        prompt: snapshot.systemPrompt,
        stepLimitNote: budget.stepLimitNote,
        loopGuard,
        onToolIntercept: async (info) => {
          if (info.permissionDenied) permissionDeniedCount++;
        },
        beforeToolExecute: toolPolicy.beforeToolCall
          ? async (call) => {
              try {
                await toolPolicy.beforeToolCall?.(call);
              } catch (err) {
                if (isKernelStopError(err)) {
                  capturedError ??= err;
                  abortInternal(err);
                }
                throw err;
              }
            }
          : undefined,
        afterToolExecute: async (info) => {
          if (!info.ok && info.error && isKernelStopError(info.error)) {
            capturedError ??= info.error;
            abortInternal(info.error);
          }
          await toolPolicy.afterToolCall?.(info);
        },
        shouldContinue: () =>
          !abortedInternally &&
          capturedError === undefined &&
          (stopCondition?.shouldContinue?.() ?? true),
        onStepStart: budget.onStepStart
          ? async (info) => {
              try {
                await budget.onStepStart?.(info);
              } catch (err) {
                capturedError ??= err;
                throw err;
              }
            }
          : undefined,
        onStepFinish: async (info) => {
          completedSteps++;
          if (info.usage) {
            cumulativePromptTokens += info.usage.promptTokens;
            cumulativeCompletionTokens += info.usage.completionTokens;
            cumulativeTotalTokens += info.usage.totalTokens;
            hasStepUsage = true;
          }
          await budget.onStepFinish?.(info);
          emit({
            runId,
            seq: ++seq,
            type: "stepFinished",
            stepIndex: info.stepIndex,
            ...(info.usage ? { usage: info.usage } : {}),
          });
        },
      });
      activeAgent = agent;

      const input: RunAgentInput = {
        threadId: trigger.threadId,
        runId,
        messages: [...snapshot.messages],
        context: snapshot.context ?? [],
        state: snapshot.state ?? {},
        tools: snapshot.clientTools ?? [],
        forwardedProps: {},
      };

      const toolCallNames = new Map<string, string>();
      let toolSteps = 0;
      let phase: "text" | "calling" | "results" = "text";

      await new Promise<void>((resolve, reject) => {
        rejectRunWait = reject;
        if (budget.timeoutMs && budget.timeoutMs > 0) {
          timeoutHandle = setTimeout(() => {
            const err = new KernelTimeoutError(budget.timeoutMs as number);
            capturedError ??= err;
            abortInternal(err);
          }, budget.timeoutMs);
        }

        const sub = agent.run(input).subscribe({
          next: (ev: BaseEvent) => {
            outputTarget.emitRawAgUi?.(ev);

            if (
              (ev.type === EventType.TEXT_MESSAGE_CHUNK ||
                ev.type === EventType.TEXT_MESSAGE_CONTENT) &&
              "delta" in ev &&
              typeof ev.delta === "string" &&
              ev.delta.length > 0
            ) {
              if (
                budget.stepLimitNote &&
                phase === "results" &&
                toolSteps >= budget.maxSteps &&
                ev.delta === budget.stepLimitNote
              ) {
                stepLimitReached = true;
              }
              phase = "text";
              text += ev.delta;
              emit({
                runId,
                seq: ++seq,
                type: "textDelta",
                delta: ev.delta,
                ...("messageId" in ev && typeof ev.messageId === "string"
                  ? { messageId: ev.messageId }
                  : {}),
              });
            } else if (ev.type === EventType.TOOL_CALL_START) {
              if (phase !== "calling") toolSteps++;
              phase = "calling";
              if (
                "toolCallId" in ev &&
                typeof ev.toolCallId === "string" &&
                "toolCallName" in ev &&
                typeof ev.toolCallName === "string"
              ) {
                toolCallNames.set(ev.toolCallId, ev.toolCallName);
                emit({
                  runId,
                  seq: ++seq,
                  type: "toolRequested",
                  toolCallId: ev.toolCallId,
                  toolName: ev.toolCallName,
                });
              }
            } else if (
              ev.type === EventType.TOOL_CALL_ARGS &&
              "toolCallId" in ev &&
              typeof ev.toolCallId === "string" &&
              "delta" in ev &&
              typeof ev.delta === "string"
            ) {
              emit({
                runId,
                seq: ++seq,
                type: "toolRequested",
                toolCallId: ev.toolCallId,
                toolName: toolCallNames.get(ev.toolCallId) ?? "unknown",
                argsDelta: sanitizeEventText(ev.delta, secretKey),
              });
            } else if (ev.type === EventType.TOOL_CALL_RESULT) {
              phase = "results";
              const toolCallId =
                "toolCallId" in ev && typeof ev.toolCallId === "string" ? ev.toolCallId : undefined;
              const toolName = toolCallId ? toolCallNames.get(toolCallId) : undefined;
              const flags = parseToolResultFlags("content" in ev ? ev.content : "");
              emit({
                runId,
                seq: ++seq,
                type: "toolResult",
                ...(toolCallId ? { toolCallId } : {}),
                ...(toolName ? { toolName } : {}),
                summary: sanitizeEventText(flags.summary, secretKey),
                ...(flags.intercepted ? { intercepted: true } : {}),
                ...(flags.permissionDenied ? { permissionDenied: true } : {}),
              });
            } else if (ev.type === EventType.RUN_FINISHED) {
              if (phase === "results" && toolSteps >= budget.maxSteps) {
                stepLimitReached = true;
              }
              if ("usage" in ev && ev.usage && typeof ev.usage === "object") {
                rawUsage = ev.usage as Record<string, unknown>;
              }
            } else if (ev.type === EventType.RUN_ERROR && "message" in ev) {
              runErrorMessage = sanitizeEventText(String(ev.message), secretKey);
            }
          },
          error: (err) => reject(err),
          complete: () => resolve(),
        });
        activeUnsubscribe = () => sub.unsubscribe();
      });
    } catch (err) {
      capturedError ??= err;
    } finally {
      if (timeoutHandle) clearTimeout(timeoutHandle);
      if (signal) signal.removeEventListener("abort", onExternalAbort);
      rejectRunWait = undefined;
      activeUnsubscribe = undefined;
      activeAgent = undefined;
    }

    const guardBlocked = !loopGuard.canContinue();
    const finalUsage: ModelStepUsage | undefined = hasStepUsage
      ? {
          promptTokens: cumulativePromptTokens,
          completionTokens: cumulativeCompletionTokens,
          totalTokens:
            cumulativeTotalTokens > 0
              ? cumulativeTotalTokens
              : cumulativePromptTokens + cumulativeCompletionTokens,
          ...(rawUsage ? { raw: rawUsage } : {}),
        }
      : undefined;

    let reason: AgentStopReason;
    let checkpointRef: string | undefined;
    let errorText: string | undefined;

    if (capturedError !== undefined) {
      const classified = classifyStopError(capturedError);
      reason = abortedExternally && classified === "error" ? "cancelled" : classified;
      errorText = sanitizeEventText(
        capturedError instanceof Error ? capturedError.message : String(capturedError),
        secretKey,
      );
    } else if (abortedExternally) {
      reason = "cancelled";
    } else if (runErrorMessage) {
      reason = "error";
      errorText = runErrorMessage;
    } else if (guardBlocked) {
      reason = "blocked";
      const business = stopCondition?.resolveStopReason?.({
        text,
        stepLimitReached,
        guardBlocked: true,
        lastError: capturedError,
      });
      checkpointRef = business?.checkpointRef;
      if (business?.detail) errorText = sanitizeEventText(business.detail, secretKey);
    } else {
      const business = stopCondition?.resolveStopReason?.({
        text,
        stepLimitReached,
        guardBlocked: false,
        lastError: capturedError,
      });
      if (business) {
        reason = stepLimitReached && business.reason === "completed" ? "limit" : business.reason;
        checkpointRef = business.checkpointRef;
        if (business.detail) errorText = sanitizeEventText(business.detail, secretKey);
      } else {
        reason = stepLimitReached ? "limit" : "completed";
      }
    }

    const stats = guardStats();
    const stoppedEvent: AgentKernelEvent = {
      runId,
      seq: ++seq,
      type: "stopped",
      reason,
      ...(finalUsage ? { usage: finalUsage } : {}),
      guardStats: stats,
      ...(checkpointRef ? { checkpointRef } : {}),
      ...(errorText ? { error: errorText } : {}),
    };
    emit(stoppedEvent);
    stoppedEmitted = true;

    return {
      runId,
      reason,
      text,
      ...(finalUsage ? { usage: finalUsage } : {}),
      ...(rawUsage ? { rawUsage } : {}),
      guardStats: stats,
      completedSteps,
      stepLimitReached,
      ...(checkpointRef ? { checkpointRef } : {}),
      ...(errorText ? { error: errorText } : {}),
      ...(capturedError !== undefined ? { lastError: capturedError } : {}),
    };
  })();

  return { promise, abort };
}
