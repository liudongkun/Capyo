import { randomUUID } from "node:crypto";
import type { Config } from "../../config.ts";
import type { Store } from "../../db.ts";
import type { ThreadService } from "../../threads.ts";

export type InboxEventSource = "task" | "schedule" | "proactive" | "user";
export type InboxUrgency = "low" | "normal" | "high";
export type InboxEventStatus = "pending" | "delivered" | "merged" | "folded" | "stale";
export type AttentionRoute = "interrupt" | "merge_next_turn" | "fold_digest";

export interface InboxEventRecord {
  id: string;
  owner: string;
  threadId: string | null;
  rootTaskId: string | null;
  specRevision: number;
  source: InboxEventSource;
  dedupeKey: string;
  summary: string;
  refs: string[];
  needsDecision: boolean;
  urgency: InboxUrgency;
  status: InboxEventStatus;
  payload: Record<string, unknown>;
  createdAt: string;
  handledAt: string | null;
}

export interface EnqueueInboxEventInput {
  id?: string;
  owner: string;
  threadId?: string | null;
  rootTaskId?: string | null;
  specRevision?: number;
  source: InboxEventSource;
  dedupeKey: string;
  summary: string;
  refs?: readonly string[];
  needsDecision?: boolean;
  urgency?: InboxUrgency;
  status?: InboxEventStatus;
  payload?: Record<string, unknown>;
  createdAt?: string;
}

export interface AttentionRoutingContext {
  /** Whether the user sent a message in main chat within `INBOX_ACTIVE_CHAT_WINDOW_MS`. */
  isUserActiveInChat: boolean;
  /** True for standalone tasks or the final consolidated completion of a sibling group. */
  isFinalOrStandalone?: boolean;
  /** True when a sibling task finished while other siblings are still running/pending. */
  hasPendingSiblings?: boolean;
  /** True for routine/digest patrol items that should fold without interrupting chat. */
  isRoutineDigest?: boolean;
}

export interface ListPendingInboxOptions {
  threadId?: string;
  rootTaskId?: string;
  urgency?: InboxUrgency;
  limit?: number;
}

export const DEFAULT_ACTIVE_CHAT_WINDOW_MS = 60_000;

/** Canonical idempotency key for the single final delivery of a root task spec revision. */
export function buildFinalDeliveryKey(
  owner: string,
  rootTaskId: string,
  specRevision: number,
): string {
  const rev = Math.max(1, Math.floor(Number.isFinite(specRevision) ? specRevision : 1));
  return `final:${owner}:${rootTaskId}:v${rev}`;
}

/**
 * Deterministic zero-token Attention Router fast path:
 * - Decisions (`waiting_input` / `waiting_approval` / proposals) and `high` urgency always `interrupt`.
 * - Routine digest / stale items `fold_digest`.
 * - Intermediate sibling task completions (`hasPendingSiblings`) quietly `merge_next_turn`.
 * - Standalone or all-settled final task completions `interrupt` with a single idempotent delivery.
 * - Non-high `schedule` / `proactive` events arriving during an active user chat window `merge_next_turn`.
 */
export function routeAttention(
  event: Pick<InboxEventRecord, "source" | "urgency" | "needsDecision">,
  ctx: AttentionRoutingContext,
): AttentionRoute {
  if (event.needsDecision || event.urgency === "high") {
    return "interrupt";
  }

  if (ctx.isRoutineDigest) {
    return "fold_digest";
  }

  if (event.source === "task") {
    if (ctx.hasPendingSiblings) {
      return "merge_next_turn";
    }
    if (ctx.isFinalOrStandalone) {
      return "interrupt";
    }
    if (event.urgency === "low") {
      return ctx.isUserActiveInChat ? "merge_next_turn" : "fold_digest";
    }
    return "merge_next_turn";
  }

  if (event.source === "schedule") {
    if (ctx.isUserActiveInChat) {
      return "merge_next_turn";
    }
    if (event.urgency === "low" && ctx.isFinalOrStandalone === false) {
      return "fold_digest";
    }
    return "interrupt";
  }

  if (event.source === "proactive") {
    if (ctx.isUserActiveInChat) {
      return "merge_next_turn";
    }
    if (event.urgency === "low") {
      return "fold_digest";
    }
    return "interrupt";
  }

  return event.urgency === "low" ? "merge_next_turn" : "interrupt";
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

function asStringArray(value: unknown): string[] {
  if (Array.isArray(value)) {
    return value.filter((item): item is string => typeof item === "string");
  }
  if (typeof value === "string") {
    try {
      const parsed = JSON.parse(value);
      return Array.isArray(parsed)
        ? parsed.filter((item): item is string => typeof item === "string")
        : [];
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

function mapInboxRow(row: Record<string, unknown>): InboxEventRecord {
  return {
    id: String(row.id),
    owner: String(row.owner),
    threadId: row.thread_id == null ? null : String(row.thread_id),
    rootTaskId: row.root_task_id == null ? null : String(row.root_task_id),
    specRevision: Math.max(1, Number(row.spec_revision ?? 1) || 1),
    source: row.source as InboxEventSource,
    dedupeKey: String(row.dedupe_key),
    summary: String(row.summary),
    refs: asStringArray(row.refs),
    needsDecision: Boolean(row.needs_decision),
    urgency: row.urgency as InboxUrgency,
    status: row.status as InboxEventStatus,
    payload: asJsonObject(row.payload),
    createdAt: asIsoString(row.created_at),
    handledAt: asNullableIsoString(row.handled_at),
  };
}

function extractUserMessageTimestampMs(
  message: { id: string; createdAt?: string },
  fallbackIso?: string,
): number | null {
  if (message.createdAt) {
    const parsed = Date.parse(message.createdAt);
    if (Number.isFinite(parsed)) return parsed;
  }
  const idMatch = /^user-(\d{12,14})\b/.exec(message.id);
  if (idMatch) {
    const parsed = Number(idMatch[1]);
    if (Number.isFinite(parsed)) return parsed;
  }
  if (fallbackIso) {
    const parsed = Date.parse(fallbackIso);
    if (Number.isFinite(parsed)) return parsed;
  }
  return null;
}

/**
 * SQL-backed Durable Inbox + Attention Router for M2 Continuity.
 * Guarantees atomic `ON CONFLICT (owner, dedupe_key) DO NOTHING` idempotency across
 * both embedded PGlite and external PostgreSQL.
 */
export class DurableInboxService {
  private readonly now: () => number;

  constructor(
    private readonly db: Store,
    private readonly config: Pick<Config, "continuityMode" | "inboxActiveChatWindowMs"> = {},
    options: { now?: () => number } = {},
  ) {
    this.now = options.now ?? (() => Date.now());
  }

  get activeChatWindowMs(): number {
    return this.config.inboxActiveChatWindowMs ?? DEFAULT_ACTIVE_CHAT_WINDOW_MS;
  }

  routeAttention(
    event: Pick<InboxEventRecord, "source" | "urgency" | "needsDecision">,
    ctx: AttentionRoutingContext,
  ): AttentionRoute {
    return routeAttention(event, ctx);
  }

  async enqueue(
    input: EnqueueInboxEventInput,
  ): Promise<{ event: InboxEventRecord; inserted: boolean }> {
    const id = input.id?.trim() || randomUUID();
    const specRevision = Math.max(1, Math.floor(input.specRevision ?? 1));
    const refs = [...new Set((input.refs ?? []).map((r) => r.trim()).filter(Boolean))];
    const needsDecision = Boolean(input.needsDecision);
    const urgency: InboxUrgency = input.urgency ?? "normal";
    const status: InboxEventStatus = input.status ?? "pending";
    const createdAt = input.createdAt ?? new Date(this.now()).toISOString();
    const handledAt = status === "pending" ? null : createdAt;
    const payload = input.payload ?? {};

    const insertedRes = await this.db.rawQuery<Record<string, unknown>>(
      `INSERT INTO inbox_events (
        owner, id, thread_id, root_task_id, spec_revision, source, dedupe_key,
        summary, refs, needs_decision, urgency, status, payload, created_at, handled_at
      )
      VALUES (
        $1, $2, $3, $4, $5, $6, $7,
        $8, $9::jsonb, $10, $11, $12, $13::jsonb, $14::timestamptz, $15::timestamptz
      )
      ON CONFLICT (owner, dedupe_key) DO NOTHING
      RETURNING *`,
      [
        input.owner,
        id,
        input.threadId ?? null,
        input.rootTaskId ?? null,
        specRevision,
        input.source,
        input.dedupeKey,
        input.summary.slice(0, 1000),
        JSON.stringify(refs),
        needsDecision,
        urgency,
        status,
        JSON.stringify(payload),
        createdAt,
        handledAt,
      ],
    );

    if (insertedRes.rows.length > 0) {
      return { event: mapInboxRow(insertedRes.rows[0]), inserted: true };
    }

    const existingRes = await this.db.rawQuery<Record<string, unknown>>(
      "SELECT * FROM inbox_events WHERE owner = $1 AND dedupe_key = $2",
      [input.owner, input.dedupeKey],
    );
    if (existingRes.rows.length === 0) {
      throw new Error(`Inbox event disappeared during dedupe conflict for ${input.dedupeKey}`);
    }
    return { event: mapInboxRow(existingRes.rows[0]), inserted: false };
  }

  async get(owner: string, id: string): Promise<InboxEventRecord | null> {
    const res = await this.db.rawQuery<Record<string, unknown>>(
      "SELECT * FROM inbox_events WHERE owner = $1 AND id = $2",
      [owner, id],
    );
    return res.rows[0] ? mapInboxRow(res.rows[0]) : null;
  }

  async getByDedupeKey(owner: string, dedupeKey: string): Promise<InboxEventRecord | null> {
    const res = await this.db.rawQuery<Record<string, unknown>>(
      "SELECT * FROM inbox_events WHERE owner = $1 AND dedupe_key = $2",
      [owner, dedupeKey],
    );
    return res.rows[0] ? mapInboxRow(res.rows[0]) : null;
  }

  async markStatus(
    owner: string,
    id: string,
    status: InboxEventStatus,
  ): Promise<InboxEventRecord | null> {
    const nowIso = new Date(this.now()).toISOString();
    const res = await this.db.rawQuery<Record<string, unknown>>(
      `UPDATE inbox_events
       SET status = $3,
           handled_at = CASE WHEN $3 = 'pending' THEN NULL ELSE COALESCE(handled_at, $4::timestamptz) END
       WHERE owner = $1 AND id = $2
       RETURNING *`,
      [owner, id, status, nowIso],
    );
    return res.rows[0] ? mapInboxRow(res.rows[0]) : null;
  }

  async markStatusIfPending(
    owner: string,
    id: string,
    status: Exclude<InboxEventStatus, "pending">,
  ): Promise<InboxEventRecord | null> {
    const nowIso = new Date(this.now()).toISOString();
    const res = await this.db.rawQuery<Record<string, unknown>>(
      `UPDATE inbox_events
       SET status = $3,
           handled_at = COALESCE(handled_at, $4::timestamptz)
       WHERE owner = $1 AND id = $2 AND status = 'pending'
       RETURNING *`,
      [owner, id, status, nowIso],
    );
    return res.rows[0] ? mapInboxRow(res.rows[0]) : null;
  }

  async listPending(
    owner: string,
    opts: ListPendingInboxOptions = {},
  ): Promise<InboxEventRecord[]> {
    const conditions = ["owner = $1", "status = 'pending'"];
    const params: unknown[] = [owner];

    if (opts.threadId) {
      params.push(opts.threadId);
      conditions.push(`thread_id = $${params.length}`);
    }
    if (opts.rootTaskId) {
      params.push(opts.rootTaskId);
      conditions.push(`root_task_id = $${params.length}`);
    }
    if (opts.urgency) {
      params.push(opts.urgency);
      conditions.push(`urgency = $${params.length}`);
    }

    const limit = Math.min(200, Math.max(1, Math.floor(opts.limit ?? 50)));
    params.push(limit);

    const res = await this.db.rawQuery<Record<string, unknown>>(
      `SELECT * FROM inbox_events
       WHERE ${conditions.join(" AND ")}
       ORDER BY
         CASE urgency WHEN 'high' THEN 0 WHEN 'normal' THEN 1 ELSE 2 END ASC,
         needs_decision DESC,
         created_at ASC
       LIMIT $${params.length}`,
      params,
    );
    return res.rows.map(mapInboxRow);
  }

  async listByRootTask(
    owner: string,
    rootTaskId: string,
    opts: { status?: InboxEventStatus; limit?: number } = {},
  ): Promise<InboxEventRecord[]> {
    const conditions = ["owner = $1", "root_task_id = $2"];
    const params: unknown[] = [owner, rootTaskId];
    if (opts.status) {
      params.push(opts.status);
      conditions.push(`status = $${params.length}`);
    }
    const limit = Math.min(200, Math.max(1, Math.floor(opts.limit ?? 50)));
    params.push(limit);
    const res = await this.db.rawQuery<Record<string, unknown>>(
      `SELECT * FROM inbox_events
       WHERE ${conditions.join(" AND ")}
       ORDER BY created_at ASC
       LIMIT $${params.length}`,
      params,
    );
    return res.rows.map(mapInboxRow);
  }

  async listOverdueHighUrgency(
    owner: string,
    cutoffIso: string,
    limit = 50,
  ): Promise<InboxEventRecord[]> {
    const safeLimit = Math.min(200, Math.max(1, Math.floor(limit)));
    const res = await this.db.rawQuery<Record<string, unknown>>(
      `SELECT * FROM inbox_events
       WHERE owner = $1
         AND status = 'pending'
         AND (urgency = 'high' OR needs_decision = true)
         AND created_at <= $2::timestamptz
       ORDER BY created_at ASC
       LIMIT $3`,
      [owner, cutoffIso, safeLimit],
    );
    return res.rows.map(mapInboxRow);
  }

  async scanOverdueHighUrgency(cutoffIso: string, limit = 100): Promise<InboxEventRecord[]> {
    const safeLimit = Math.min(500, Math.max(1, Math.floor(limit)));
    const res = await this.db.rawQuery<Record<string, unknown>>(
      `SELECT * FROM inbox_events
       WHERE status = 'pending'
         AND (urgency = 'high' OR needs_decision = true)
         AND created_at <= $1::timestamptz
       ORDER BY created_at ASC
       LIMIT $2`,
      [cutoffIso, safeLimit],
    );
    return res.rows.map(mapInboxRow);
  }

  async markStaleBySpecRevision(
    owner: string,
    rootTaskId: string,
    currentSpecRevision: number,
  ): Promise<number> {
    const nowIso = new Date(this.now()).toISOString();
    const res = await this.db.rawQuery(
      `UPDATE inbox_events
       SET status = 'stale',
           handled_at = COALESCE(handled_at, $4::timestamptz)
       WHERE owner = $1
         AND root_task_id = $2
         AND spec_revision < $3
         AND status = 'pending'`,
      [owner, rootTaskId, Math.max(1, Math.floor(currentSpecRevision)), nowIso],
    );
    return res.rowCount ?? 0;
  }

  async markRootPendingHandled(
    owner: string,
    rootTaskId: string,
    specRevision: number,
    status: "delivered" | "merged" = "merged",
    excludeId?: string,
  ): Promise<number> {
    const nowIso = new Date(this.now()).toISOString();
    const params: unknown[] = [
      owner,
      rootTaskId,
      Math.max(1, Math.floor(specRevision)),
      status,
      nowIso,
    ];
    const excludeClause = excludeId ? "AND id <> $6" : "";
    if (excludeId) params.push(excludeId);
    const res = await this.db.rawQuery(
      `UPDATE inbox_events
       SET status = $4,
           handled_at = COALESCE(handled_at, $5::timestamptz)
       WHERE owner = $1
         AND root_task_id = $2
         AND spec_revision <= $3
         AND status = 'pending'
         ${excludeClause}`,
      params,
    );
    return res.rowCount ?? 0;
  }

  /**
   * Returns true if the owner sent a user message in main chat within `windowMs`.
   * Read-only: does not create a main thread if none exists yet.
   */
  async isUserActiveInChat(
    owner: string,
    threads: ThreadService,
    windowMs = this.activeChatWindowMs,
    nowMs = this.now(),
  ): Promise<boolean> {
    if (windowMs <= 0) return false;
    const mainMeta = await this.db.get<{ threadId: string }>(
      owner,
      "conversation-settings",
      "main",
    );
    if (!mainMeta?.threadId) return false;
    const thread = await threads.get(owner, mainMeta.threadId);
    if (!thread || thread.messages.length === 0) return false;

    for (let i = thread.messages.length - 1; i >= 0; i--) {
      const msg = thread.messages[i];
      if (msg.role !== "user") continue;
      // Only use thread.updatedAt as fallback when no background proactive/handoff message was appended after this user turn.
      const trailingMessages = thread.messages.slice(i + 1);
      const hasBackgroundAfter = trailingMessages.some(
        (m) =>
          m.role === "assistant" && "name" in m && (m.name === "proactive" || m.name === "handoff"),
      );
      const ts = extractUserMessageTimestampMs(
        msg,
        hasBackgroundAfter ? undefined : thread.updatedAt,
      );
      if (ts === null) return false;
      const delta = nowMs - ts;
      return delta >= -1_000 && delta <= windowMs;
    }
    return false;
  }
}
