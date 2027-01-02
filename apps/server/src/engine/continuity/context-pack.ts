import type { Message, RunAgentInput } from "../../../../../packages/domain/src/chat.ts";
import { estimateTokens } from "../../memory/tokens.ts";
import type { AgentContextSnapshot, AgentContextSource } from "../kernel/types.ts";
import { attachTurnContext } from "../loop/core.ts";
import type { DurableInboxService, InboxEventRecord } from "./inbox.ts";
import type { SoftTaskLedgerService, TaskLedgerRecord } from "./ledger.ts";

export const DEFAULT_LEDGER_CONTEXT_BUDGET_TOKENS = 500;
export const DEFAULT_INBOX_CONTEXT_BUDGET_TOKENS = 500;

function compactText(text: string, maxLen: number): string {
  const cleaned = text.replace(/\s+/g, " ").trim();
  if (cleaned.length <= maxLen) return cleaned;
  return `${cleaned.slice(0, maxLen - 1)}…`;
}

/**
 * Render active Soft Task Ledgers into a compact working-set card bounded by `maxTokens` (~500).
 */
export function formatLedgerContextCard(
  ledgers: readonly TaskLedgerRecord[],
  maxTokens = DEFAULT_LEDGER_CONTEXT_BUDGET_TOKENS,
): string {
  if (ledgers.length === 0 || maxTokens <= 0) return "";
  const lines: string[] = ["[Active Task Ledger]"];
  let usedTokens = estimateTokens(lines[0]);
  let omittedLedgers = 0;

  for (const ledger of ledgers) {
    const header = `- Goal: ${compactText(ledger.goal, 140)} (rootTaskId=${ledger.id}, v${ledger.specRevision}, status=${ledger.status})`;
    const blockLines = [header];

    const validDone = ledger.done.filter((d) => !d.stale);
    const staleDoneCount = ledger.done.length - validDone.length;
    if (validDone.length > 0) {
      const doneSummaries = validDone.slice(0, 6).map((item) => {
        const refPart = item.refs.length > 0 ? ` refs=[${item.refs.slice(0, 3).join(", ")}]` : "";
        return `${compactText(item.title, 48)} (#${item.taskId.slice(0, 8)}): ${compactText(item.summary, 90)}${refPart}`;
      });
      blockLines.push(`  Done (${validDone.length}): ${doneSummaries.join(" | ")}`);
    }
    if (staleDoneCount > 0) {
      blockLines.push(`  Stale (superseded): ${staleDoneCount} item(s)`);
    }
    if (ledger.waiting.length > 0) {
      const waitingSummaries = ledger.waiting
        .slice(0, 6)
        .map(
          (w) =>
            `${compactText(w.title, 48)} (#${w.taskId.slice(0, 8)}, ${w.profile}, ${w.status})`,
        );
      blockLines.push(`  Waiting (${ledger.waiting.length}): ${waitingSummaries.join(" | ")}`);
    }
    if (ledger.next) {
      blockLines.push(`  Next: ${compactText(ledger.next, 140)}`);
    }
    if (ledger.blockers.length > 0) {
      blockLines.push(
        `  Blockers: ${ledger.blockers
          .slice(0, 4)
          .map((b) => compactText(b, 100))
          .join(" ; ")}`,
      );
    }

    const blockText = blockLines.join("\n");
    const blockTokens = estimateTokens(blockText);
    if (lines.length > 1 && usedTokens + blockTokens > maxTokens) {
      omittedLedgers++;
      continue;
    }
    if (lines.length === 1 && usedTokens + blockTokens > maxTokens) {
      const remainingChars = Math.max(80, (maxTokens - usedTokens) * 3);
      lines.push(compactText(blockText, remainingChars));
      usedTokens = maxTokens;
      continue;
    }
    lines.push(blockText);
    usedTokens += blockTokens;
  }

  if (omittedLedgers > 0) {
    lines.push(`(+${omittedLedgers} more active ledger(s) omitted due to token budget)`);
  }
  return lines.join("\n");
}

/**
 * Render Pending Inbox events into a prioritized summary bounded by `maxTokens` (~500).
 * Never dumps long raw bodies; overflows fold cleanly into a count + ref pointers.
 */
export function formatPendingInboxSummary(
  events: readonly InboxEventRecord[],
  maxTokens = DEFAULT_INBOX_CONTEXT_BUDGET_TOKENS,
): { text: string; includedIds: string[] } {
  if (events.length === 0 || maxTokens <= 0) return { text: "", includedIds: [] };

  const lines: string[] = ["[Pending Inbox Events]"];
  let usedTokens = estimateTokens(lines[0]);
  const includedIds: string[] = [];
  const overflowRefs: string[] = [];
  let overflowCount = 0;

  for (const event of events) {
    const decisionTag = event.needsDecision ? ", needs_decision" : "";
    const refsPart = event.refs.length > 0 ? ` refs=[${event.refs.slice(0, 3).join(", ")}]` : "";
    const line = `- [${event.source}/${event.urgency}${decisionTag}] ${compactText(event.summary, 140)}${refsPart}`;
    const lineTokens = estimateTokens(line);

    if (usedTokens + lineTokens + 24 > maxTokens && includedIds.length > 0) {
      overflowCount++;
      for (const ref of event.refs) {
        if (overflowRefs.length < 4 && !overflowRefs.includes(ref)) {
          overflowRefs.push(ref);
        }
      }
      continue;
    }

    lines.push(line);
    usedTokens += lineTokens;
    includedIds.push(event.id);
  }

  if (overflowCount > 0) {
    const refHint = overflowRefs.length > 0 ? ` refs=[${overflowRefs.join(", ")}]` : "";
    lines.push(
      `(+${overflowCount} more pending event(s) folded; use read_task_transcript to inspect${refHint})`,
    );
  }

  return { text: lines.join("\n"), includedIds };
}

/**
 * Append a continuity block strictly inside the trailing `<turn_context data_only="true">`
 * of the latest user message, keeping `systemPrompt` and all prior turns byte-identical for KV-Cache.
 */
export function appendToTrailingTurnContext(
  messages: readonly Message[],
  continuityBlock: string,
): Message[] {
  const trimmed = continuityBlock.trim();
  if (!trimmed) return [...messages];

  const copy = [...messages];
  for (let i = copy.length - 1; i >= 0; i--) {
    const msg = copy[i];
    if (msg.role !== "user" || typeof msg.content !== "string") continue;
    const closeTag = "</turn_context>";
    const idx = msg.content.lastIndexOf(closeTag);
    if (idx !== -1) {
      const before = msg.content.slice(0, idx).trimEnd();
      const after = msg.content.slice(idx);
      copy[i] = {
        ...msg,
        content: `${before}\n\n${trimmed}\n${after}`,
      };
      return copy;
    }
    return attachTurnContext(copy, trimmed);
  }
  return attachTurnContext(copy, trimmed);
}

export interface ConversationContextSourceParams {
  owner: string;
  threadId: string;
  systemPrompt: string;
  baseMessages: readonly Message[];
  context?: Array<{ description: string; value: string }>;
  state?: unknown;
  clientTools?: RunAgentInput["tools"];
  ledger: SoftTaskLedgerService;
  inbox: DurableInboxService;
  continuityMode?: "smart" | "legacy";
  ledgerBudgetTokens?: number;
  inboxBudgetTokens?: number;
}

export interface ConversationContextPackSource extends AgentContextSource {
  /** Mark all non-blocking pending inbox items injected into this turn as `merged`. */
  commitConsumed(): Promise<number>;
  /** Snapshot of IDs eligible to be marked `merged` once this turn completes. */
  consumedCandidateIds(): string[];
}

/**
 * M2 Continuity Context Pack implementing `AgentContextSource`:
 * - Keeps static `systemPrompt` (+ SOUL.md) and historical compacted turns untouched (KV-Cache safe).
 * - Injects Active Task Ledger (<=500t) and Pending Inbox summary (<=500t) into trailing `<turn_context>`.
 * - Tracks injected non-blocking `pending` inbox items so `commitConsumed()` marks them `merged`
 *   after the turn settles without losing items on aborted/failed turns.
 */
export function createConversationContextSource(
  params: ConversationContextSourceParams,
): ConversationContextPackSource {
  let mergeCandidateIds: string[] = [];

  return {
    async load(): Promise<AgentContextSnapshot> {
      mergeCandidateIds = [];

      if (params.continuityMode === "legacy") {
        return {
          systemPrompt: params.systemPrompt,
          messages: params.baseMessages,
          context: params.context,
          state: params.state,
          clientTools: params.clientTools,
        };
      }

      const [activeLedgers, pendingInbox] = await Promise.all([
        params.ledger.listActiveForThread(params.owner, params.threadId, 5).catch(() => []),
        params.inbox.listPending(params.owner, { limit: 20 }).catch(() => []),
      ]);

      const ledgerCard = formatLedgerContextCard(
        activeLedgers,
        params.ledgerBudgetTokens ?? DEFAULT_LEDGER_CONTEXT_BUDGET_TOKENS,
      );
      const inboxSummary = formatPendingInboxSummary(
        pendingInbox,
        params.inboxBudgetTokens ?? DEFAULT_INBOX_CONTEXT_BUDGET_TOKENS,
      );

      // Only non-blocking (`!needsDecision && urgency !== "high"`) events actually included
      // in this turn's context pack will be marked `merged` upon turn completion.
      const includedSet = new Set(inboxSummary.includedIds);
      mergeCandidateIds = pendingInbox
        .filter((ev) => includedSet.has(ev.id) && !ev.needsDecision && ev.urgency !== "high")
        .map((ev) => ev.id);

      const continuityParts = [ledgerCard, inboxSummary.text].filter(Boolean);
      const continuityBlock =
        continuityParts.length > 0
          ? `${continuityParts.join("\n\n")}\n(Continuity data only: use update_task_ledger to update goal/next/blockers, read_task_transcript to verify ref://run|task|artifact, or delegate_task with rootTaskId for selective rework while preserving valid done refs.)`
          : "";

      const messages = continuityBlock
        ? appendToTrailingTurnContext(params.baseMessages, continuityBlock)
        : params.baseMessages;

      return {
        systemPrompt: params.systemPrompt,
        messages,
        context: params.context,
        state: params.state,
        clientTools: params.clientTools,
      };
    },

    async commitConsumed(): Promise<number> {
      if (mergeCandidateIds.length === 0) return 0;
      const ids = [...mergeCandidateIds];
      mergeCandidateIds = [];
      let merged = 0;
      for (const id of ids) {
        const updated = await params.inbox
          .markStatusIfPending(params.owner, id, "merged")
          .catch(() => null);
        if (updated) merged++;
      }
      return merged;
    },

    consumedCandidateIds(): string[] {
      return [...mergeCandidateIds];
    },
  };
}
