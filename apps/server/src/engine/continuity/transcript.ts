import type {
  AgentArtifact,
  AgentTask,
  RunEvent,
} from "../../../../../packages/domain/src/agent.ts";
import type { Store } from "../../db.ts";
import type { AgentKernelEvent, AgentKernelTrigger, AgentStopReason } from "../kernel/types.ts";

export type ContinuityRefKind = "run" | "task" | "artifact";

export interface RunTranscriptStep {
  toolName: string;
  toolCallId?: string;
  argsSummary?: string;
  summary: string;
  intercepted?: boolean;
  permissionDenied?: boolean;
}

export interface RunTranscriptRecord {
  id: string;
  owner: string;
  taskId?: string;
  rootTaskId?: string;
  specRevision?: number;
  triggerKind: AgentKernelTrigger["kind"];
  roleLabel?: string;
  stopReason: AgentStopReason;
  steps: RunTranscriptStep[];
  finalText: string;
  error?: string;
  createdAt: string;
  finishedAt: string;
}

export interface RefReadResult {
  ref: string;
  kind: ContinuityRefKind;
  untrustedData: true;
  content: string;
  truncated: boolean;
}

const TRANSCRIPTS_COLLECTION = "run-transcripts";
const MAX_STEPS_PER_TRANSCRIPT = 64;
const MAX_ARGS_SUMMARY_CHARS = 240;
const MAX_STEP_SUMMARY_CHARS = 400;
const MAX_FINAL_TEXT_CHARS = 8_000;
const DEFAULT_REF_MAX_CHARS = 4_000;

export function runRef(runId: string): string {
  return `ref://run/${runId}`;
}

export function taskRef(taskId: string): string {
  return `ref://task/${taskId}`;
}

export function artifactRef(artifactId: string): string {
  return `ref://artifact/${artifactId}`;
}

export function parseContinuityRef(ref: string): { kind: ContinuityRefKind; id: string } | null {
  const match = /^ref:\/\/(run|task|artifact)\/([^\s/][^\s]*)$/.exec(ref.trim());
  if (!match) return null;
  return { kind: match[1] as ContinuityRefKind, id: match[2] };
}

/** Strip common secret patterns before writing transcripts or returning ref excerpts. */
export function redactTranscriptSecrets(text: string): string {
  if (!text) return "";
  return text
    .replace(/Bearer\s+[A-Za-z0-9._-]+/gi, "Bearer [REDACTED]")
    .replace(/\bsk-[A-Za-z0-9_-]{8,}\b/g, "[REDACTED]")
    .replace(
      /\b(api[_-]?key|access[_-]?token|secret|password|authorization)\s*([:=])\s*["']?[^\s"',;})]+["']?/gi,
      "$1$2[REDACTED]",
    );
}

function clipText(text: string, maxChars: number): { text: string; truncated: boolean } {
  const safeMax = Math.max(32, Math.floor(maxChars));
  if (text.length <= safeMax) {
    return { text, truncated: false };
  }
  return { text: `${text.slice(0, safeMax - 3)}...`, truncated: true };
}

interface PendingToolCall {
  toolCallId: string;
  toolName: string;
  argsBuffer: string;
}

interface ActiveRunAccumulator {
  runId: string;
  owner: string;
  threadId: string;
  taskId?: string;
  triggerKind: AgentKernelTrigger["kind"];
  roleLabel?: string;
  createdAt: string;
  pendingTools: Map<string, PendingToolCall>;
  steps: RunTranscriptStep[];
  finalText: string;
}

/**
 * Isolated per-run transcript recorder and read-only `ref://` reader.
 * Subscribes to `AgentService.onKernelEvent`, aggregates each run in memory, and persists one
 * compact `RunTranscriptRecord` into `records(owner, "run-transcripts", runId)` on terminal `stopped`.
 * Never writes subtask transcripts into `chat-threads` or sibling records.
 */
export class RunTranscriptService {
  private readonly activeRuns = new Map<string, ActiveRunAccumulator>();
  private readonly pendingWrites = new Map<string, Promise<void>>();

  constructor(private readonly db: Store) {}

  handleKernelEvent(event: AgentKernelEvent): void {
    if (event.type === "started") {
      this.activeRuns.set(event.runId, {
        runId: event.runId,
        owner: event.trigger.owner,
        threadId: event.trigger.threadId,
        ...(event.trigger.taskId ? { taskId: event.trigger.taskId } : {}),
        triggerKind: event.trigger.kind,
        ...(event.trigger.roleLabel ? { roleLabel: event.trigger.roleLabel } : {}),
        createdAt: new Date().toISOString(),
        pendingTools: new Map(),
        steps: [],
        finalText: "",
      });
      return;
    }

    const acc = this.activeRuns.get(event.runId);
    if (!acc) return;

    if (event.type === "textDelta") {
      if (acc.finalText.length < MAX_FINAL_TEXT_CHARS + 512) {
        acc.finalText += event.delta;
      }
      return;
    }

    if (event.type === "toolRequested") {
      const existing = acc.pendingTools.get(event.toolCallId) ?? {
        toolCallId: event.toolCallId,
        toolName: event.toolName,
        argsBuffer: "",
      };
      if (event.toolName && existing.toolName === "unknown") {
        existing.toolName = event.toolName;
      }
      if (event.argsDelta && existing.argsBuffer.length < MAX_ARGS_SUMMARY_CHARS + 64) {
        existing.argsBuffer += event.argsDelta;
      }
      acc.pendingTools.set(event.toolCallId, existing);
      return;
    }

    if (event.type === "toolResult") {
      const pending = event.toolCallId ? acc.pendingTools.get(event.toolCallId) : undefined;
      if (event.toolCallId) {
        acc.pendingTools.delete(event.toolCallId);
      }
      if (acc.steps.length < MAX_STEPS_PER_TRANSCRIPT) {
        const toolName = event.toolName ?? pending?.toolName ?? "unknown";
        const rawArgs = pending?.argsBuffer.trim() ?? "";
        const sanitizedArgs = rawArgs
          ? clipText(redactTranscriptSecrets(rawArgs), MAX_ARGS_SUMMARY_CHARS).text
          : undefined;
        const sanitizedSummary = clipText(
          redactTranscriptSecrets(event.summary),
          MAX_STEP_SUMMARY_CHARS,
        ).text;
        acc.steps.push({
          toolName,
          ...(event.toolCallId ? { toolCallId: event.toolCallId } : {}),
          ...(sanitizedArgs ? { argsSummary: sanitizedArgs } : {}),
          summary: sanitizedSummary,
          ...(event.intercepted ? { intercepted: true } : {}),
          ...(event.permissionDenied ? { permissionDenied: true } : {}),
        });
      }
      return;
    }

    if (event.type === "stopped") {
      this.activeRuns.delete(event.runId);
      const finishedAt = new Date().toISOString();
      const writePromise = this.persistStoppedRun(acc, event, finishedAt).finally(() => {
        this.pendingWrites.delete(event.runId);
      });
      this.pendingWrites.set(event.runId, writePromise);
    }
  }

  private async persistStoppedRun(
    acc: ActiveRunAccumulator,
    event: Extract<AgentKernelEvent, { type: "stopped" }>,
    finishedAt: string,
  ): Promise<void> {
    try {
      let rootTaskId: string | undefined;
      let specRevision: number | undefined;
      if (acc.taskId) {
        const task = await this.db.get<AgentTask>(acc.owner, "tasks", acc.taskId).catch(() => null);
        if (task) {
          rootTaskId = task.rootTaskId ?? task.id;
          specRevision = task.specRevision ?? 1;
        }
      }

      const finalText = clipText(
        redactTranscriptSecrets(acc.finalText.trim()),
        MAX_FINAL_TEXT_CHARS,
      ).text;
      const sanitizedError = event.error
        ? clipText(redactTranscriptSecrets(event.error), 800).text
        : undefined;

      const record: RunTranscriptRecord = {
        id: acc.runId,
        owner: acc.owner,
        ...(acc.taskId ? { taskId: acc.taskId } : {}),
        ...(rootTaskId ? { rootTaskId } : {}),
        ...(specRevision !== undefined ? { specRevision } : {}),
        triggerKind: acc.triggerKind,
        ...(acc.roleLabel ? { roleLabel: acc.roleLabel } : {}),
        stopReason: event.reason,
        steps: acc.steps,
        finalText,
        ...(sanitizedError ? { error: sanitizedError } : {}),
        createdAt: acc.createdAt,
        finishedAt,
      };

      await this.db.put(acc.owner, TRANSCRIPTS_COLLECTION, record);
    } catch {
      // Transcript persistence is best-effort and must never crash the caller or worker.
    }
  }

  /** Wait for in-flight transcript writes to settle (used by shutdown and read-after-write). */
  async flush(runId?: string): Promise<void> {
    if (runId) {
      await this.pendingWrites.get(runId)?.catch(() => undefined);
      return;
    }
    const writes = [...this.pendingWrites.values()];
    if (writes.length > 0) {
      await Promise.allSettled(writes);
    }
  }

  async get(owner: string, runId: string): Promise<RunTranscriptRecord | null> {
    await this.flush(runId);
    return this.db.get<RunTranscriptRecord>(owner, TRANSCRIPTS_COLLECTION, runId);
  }

  async listByTask(
    owner: string,
    taskId: string,
    options: { includeReviews?: boolean } = {},
  ): Promise<RunTranscriptRecord[]> {
    await this.flush();
    const rows = await this.db.listByTaskId<RunTranscriptRecord>(
      owner,
      TRANSCRIPTS_COLLECTION,
      taskId,
    );
    const filtered = options.includeReviews
      ? rows
      : rows.filter((row) => row.triggerKind !== "handoff_review");
    return filtered.sort((a, b) => a.createdAt.localeCompare(b.createdAt));
  }

  async listByRootTask(owner: string, rootTaskId: string): Promise<RunTranscriptRecord[]> {
    await this.flush();
    const res = await this.db.rawQuery<{ data: RunTranscriptRecord }>(
      `SELECT data FROM records
       WHERE owner = $1 AND kind = $2 AND data->>'rootTaskId' = $3
       ORDER BY updated_at ASC, id ASC`,
      [owner, TRANSCRIPTS_COLLECTION, rootTaskId],
    );
    return res.rows.map((r) => r.data);
  }

  /**
   * Read-only reference loader supporting `ref://run/<runId>`, `ref://task/<taskId>`,
   * and `ref://artifact/<artifactId>`. Strictly scoped to `owner` (cross-tenant invisible)
   * and always marks output `untrustedData: true`.
   */
  async readByRef(
    owner: string,
    ref: string,
    maxChars = DEFAULT_REF_MAX_CHARS,
  ): Promise<RefReadResult | null> {
    const parsed = parseContinuityRef(ref);
    if (!parsed) return null;

    if (parsed.kind === "run") {
      const record = await this.get(owner, parsed.id);
      if (!record) return null;
      const lines = [
        `Run Transcript: ${record.id}`,
        `Trigger: ${record.triggerKind}${record.roleLabel ? ` (${record.roleLabel})` : ""} | StopReason: ${record.stopReason}`,
        record.taskId
          ? `Task: ${record.taskId}${record.rootTaskId ? ` (root=${record.rootTaskId}, v${record.specRevision ?? 1})` : ""}`
          : "",
        record.error ? `Error: ${record.error}` : "",
        record.steps.length > 0
          ? `Steps (${record.steps.length}):\n${record.steps
              .map((s, idx) => {
                const flags = [
                  s.intercepted ? "intercepted" : "",
                  s.permissionDenied ? "permissionDenied" : "",
                ]
                  .filter(Boolean)
                  .join(",");
                return `${idx + 1}. ${s.toolName}${flags ? ` [${flags}]` : ""}: ${s.summary}`;
              })
              .join("\n")}`
          : "Steps: (none)",
        record.finalText ? `FinalText:\n${record.finalText}` : "",
      ].filter(Boolean);
      const clipped = clipText(redactTranscriptSecrets(lines.join("\n")), maxChars);
      return {
        ref,
        kind: "run",
        untrustedData: true,
        content: clipped.text,
        truncated: clipped.truncated,
      };
    }

    if (parsed.kind === "task") {
      await this.flush();
      const [task, transcripts, events] = await Promise.all([
        this.db.get<AgentTask>(owner, "tasks", parsed.id),
        this.db.listByTaskId<RunTranscriptRecord>(owner, TRANSCRIPTS_COLLECTION, parsed.id),
        this.db.listByTaskId<RunEvent>(owner, "run-events", parsed.id),
      ]);
      if (!task && transcripts.length === 0) return null;

      const sortedTranscripts = [...transcripts]
        .filter((t) => t.triggerKind !== "handoff_review")
        .sort((a, b) => a.createdAt.localeCompare(b.createdAt));
      const latest = sortedTranscripts.at(-1);
      const sortedEvents = [...events].sort((a, b) => a.date.localeCompare(b.date));
      const lines = [
        task ? `Task: ${task.id} | ${task.title}` : `Task: ${parsed.id}`,
        task
          ? `Status: ${task.status} | Root: ${task.rootTaskId ?? task.id} | SpecRevision: v${task.specRevision ?? 1}`
          : "",
        task?.result ? `Result: ${task.result}` : "",
        task?.question ? `Question: ${task.question}` : "",
        task?.error ? `Error: ${task.error}` : "",
        sortedTranscripts.length > 0
          ? `RunRefs: ${sortedTranscripts.map((t) => runRef(t.id)).join(", ")}`
          : "",
        latest
          ? `LatestRun (${latest.id}, ${latest.stopReason}):\n${
              latest.steps.length > 0
                ? latest.steps.map((s, idx) => `${idx + 1}. ${s.toolName}: ${s.summary}`).join("\n")
                : "(no tool steps)"
            }${latest.finalText ? `\nFinalText: ${latest.finalText}` : ""}`
          : "",
        sortedEvents.length > 0
          ? `RecentEvents:\n${sortedEvents
              .slice(-10)
              .map((ev) => `- [${ev.kind}] ${ev.title}${ev.detail ? `: ${ev.detail}` : ""}`)
              .join("\n")}`
          : "",
      ].filter(Boolean);
      const clipped = clipText(redactTranscriptSecrets(lines.join("\n")), maxChars);
      return {
        ref,
        kind: "task",
        untrustedData: true,
        content: clipped.text,
        truncated: clipped.truncated,
      };
    }

    const artifact = await this.db.get<AgentArtifact>(owner, "agent-artifacts", parsed.id);
    if (!artifact) return null;
    const dataText =
      artifact.data && Object.keys(artifact.data).length > 0 ? JSON.stringify(artifact.data) : "";
    const lines = [
      `Artifact: ${artifact.id} (${artifact.kind})`,
      `Task: ${artifact.taskId} | Title: ${artifact.title}`,
      `Summary: ${artifact.summary}`,
      dataText ? `Data: ${dataText}` : "",
    ].filter(Boolean);
    const clipped = clipText(redactTranscriptSecrets(lines.join("\n")), maxChars);
    return {
      ref,
      kind: "artifact",
      untrustedData: true,
      content: clipped.text,
      truncated: clipped.truncated,
    };
  }
}
