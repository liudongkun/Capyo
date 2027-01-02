import { randomUUID } from "node:crypto";
import type { AgentTask } from "../../../../../packages/domain/src/agent.ts";
import type { Store } from "../../db.ts";
import type { DurableInboxService, InboxEventRecord } from "./inbox.ts";

export type TaskLedgerStatus = "active" | "done" | "cancelled";

export interface LedgerDoneItem {
  taskId: string;
  title: string;
  summary: string;
  refs: string[];
  specRevision?: number;
  stale?: boolean;
  completedAt?: string;
}

export interface LedgerWaitingItem {
  taskId: string;
  title: string;
  profile: string;
  status: string;
  specRevision?: number;
}

export interface TaskLedgerRecord {
  id: string;
  owner: string;
  threadId: string | null;
  goal: string;
  done: LedgerDoneItem[];
  waiting: LedgerWaitingItem[];
  next: string;
  blockers: string[];
  specRevision: number;
  status: TaskLedgerStatus;
  updatedAt: string;
}

export interface ThreadContinuityRecoverySummary {
  threadId: string;
  activeLedgers: TaskLedgerRecord[];
  pendingInbox: InboxEventRecord[];
  summaryText: string;
}

const LEDGERS_COLLECTION = "task-ledgers";
const MAX_DONE_ITEMS = 32;
const MAX_WAITING_ITEMS = 32;
const MAX_BLOCKERS = 12;

function compactLine(text: string, maxLen = 200): string {
  const cleaned = text.replace(/\s+/g, " ").trim();
  if (cleaned.length <= maxLen) return cleaned;
  return `${cleaned.slice(0, maxLen - 1)}…`;
}

function dedupeStrings(values: readonly string[], maxItems = 12): string[] {
  const out: string[] = [];
  const seen = new Set<string>();
  for (const item of values) {
    const trimmed = item.trim();
    if (!trimmed || seen.has(trimmed)) continue;
    seen.add(trimmed);
    out.push(trimmed);
    if (out.length >= maxItems) break;
  }
  return out;
}

/**
 * Soft Task Ledger ("Open Loops") backed by `records(owner, "task-ledgers", rootTaskId)`.
 * Keeps a lightweight, model-readable working ledger per multi-step / delegated matter so
 * main chat can recover after closing the app, track sibling progress, and selectively rework
 * missing items while preserving valid sibling `refs[]`.
 */
export class SoftTaskLedgerService {
  private readonly now: () => number;

  constructor(
    private readonly db: Store,
    options: { now?: () => number } = {},
  ) {
    this.now = options.now ?? (() => Date.now());
  }

  private nowIso(): string {
    return new Date(this.now()).toISOString();
  }

  async get(owner: string, rootTaskId: string): Promise<TaskLedgerRecord | null> {
    return this.db.get<TaskLedgerRecord>(owner, LEDGERS_COLLECTION, rootTaskId);
  }

  async list(
    owner: string,
    opts: { threadId?: string | null; status?: TaskLedgerStatus; limit?: number } = {},
  ): Promise<TaskLedgerRecord[]> {
    const rows = await this.db.list<TaskLedgerRecord>(owner, LEDGERS_COLLECTION);
    const filtered = rows.filter((ledger) => {
      if (opts.status && ledger.status !== opts.status) return false;
      if (opts.threadId) {
        return ledger.threadId === opts.threadId || ledger.threadId === null;
      }
      return true;
    });
    filtered.sort((a, b) => {
      if (opts.threadId) {
        const aExact = a.threadId === opts.threadId ? 0 : 1;
        const bExact = b.threadId === opts.threadId ? 0 : 1;
        if (aExact !== bExact) return aExact - bExact;
      }
      return b.updatedAt.localeCompare(a.updatedAt);
    });
    const limit = Math.min(100, Math.max(1, Math.floor(opts.limit ?? 20)));
    return filtered.slice(0, limit);
  }

  async findActiveForThread(
    owner: string,
    threadId?: string | null,
  ): Promise<TaskLedgerRecord | null> {
    const active = await this.list(owner, { threadId, status: "active", limit: 1 });
    return active[0] ?? null;
  }

  async listActiveForThread(
    owner: string,
    threadId?: string | null,
    limit = 5,
  ): Promise<TaskLedgerRecord[]> {
    return this.list(owner, { threadId, status: "active", limit });
  }

  async getOrCreateForTask(
    owner: string,
    params: {
      rootTaskId: string;
      threadId?: string | null;
      goal: string;
      specRevision?: number;
      next?: string;
    },
  ): Promise<TaskLedgerRecord> {
    const existing = await this.get(owner, params.rootTaskId);
    if (existing) {
      if (existing.threadId === null && params.threadId) {
        const updated: TaskLedgerRecord = {
          ...existing,
          threadId: params.threadId,
          updatedAt: this.nowIso(),
        };
        await this.db.put(owner, LEDGERS_COLLECTION, updated);
        return updated;
      }
      return existing;
    }

    const created: TaskLedgerRecord = {
      id: params.rootTaskId,
      owner,
      threadId: params.threadId ?? null,
      goal: compactLine(params.goal, 240),
      done: [],
      waiting: [],
      next: params.next ? compactLine(params.next, 240) : "",
      blockers: [],
      specRevision: Math.max(1, Math.floor(params.specRevision ?? 1)),
      status: "active",
      updatedAt: this.nowIso(),
    };
    const inserted = await this.db.insertIfAbsent(owner, LEDGERS_COLLECTION, created);
    return inserted ?? (await this.get(owner, params.rootTaskId)) ?? created;
  }

  async recordChildSpawned(
    owner: string,
    params: {
      rootTaskId: string;
      threadId?: string | null;
      goal?: string;
      taskId: string;
      title: string;
      profile?: string;
      status?: string;
      specRevision?: number;
    },
  ): Promise<TaskLedgerRecord> {
    const current = await this.getOrCreateForTask(owner, {
      rootTaskId: params.rootTaskId,
      threadId: params.threadId ?? null,
      goal: params.goal ?? params.title,
      specRevision: params.specRevision,
    });
    const profile = params.profile ?? "general";
    const status = params.status ?? "queued";
    const specRevision = Math.max(1, Math.floor(params.specRevision ?? current.specRevision));

    // Preserve all existing valid `done[]` entries (and their `refs[]`) during selective rework.
    const isCoordinatorRoot = params.taskId === params.rootTaskId && profile === "coordinator";
    let waiting = current.waiting.filter((w) => w.taskId !== params.taskId);
    if (!isCoordinatorRoot && !["succeeded", "failed", "cancelled"].includes(status)) {
      waiting = [
        ...waiting,
        {
          taskId: params.taskId,
          title: compactLine(params.title, 120),
          profile,
          status,
          specRevision,
        },
      ].slice(-MAX_WAITING_ITEMS);
    }

    const shortId = params.taskId.slice(0, 8);
    const blockers = current.blockers.filter((b) => !b.includes(`#${shortId}`));
    const next: TaskLedgerRecord = {
      ...current,
      threadId: current.threadId ?? params.threadId ?? null,
      waiting,
      blockers,
      specRevision: Math.max(current.specRevision, specRevision),
      status: "active",
      next:
        current.next ||
        (waiting.length > 0 ? `等待 ${waiting.length} 项子任务完成后汇总` : current.next),
      updatedAt: this.nowIso(),
    };
    await this.db.put(owner, LEDGERS_COLLECTION, next);
    return next;
  }

  async syncChildOutcome(
    owner: string,
    params: {
      rootTaskId: string;
      threadId?: string | null;
      taskId: string;
      title: string;
      profile?: string;
      status: AgentTask["status"];
      summary?: string;
      refs?: readonly string[];
      blocker?: string;
      specRevision?: number;
      goal?: string;
      isCoordinator?: boolean;
    },
  ): Promise<TaskLedgerRecord | null> {
    const current = await this.getOrCreateForTask(owner, {
      rootTaskId: params.rootTaskId,
      threadId: params.threadId ?? null,
      goal: params.goal ?? params.title,
      specRevision: params.specRevision,
    });
    const specRevision = Math.max(1, Math.floor(params.specRevision ?? current.specRevision));
    if (specRevision < current.specRevision) {
      // Never allow an outdated revision outcome to overwrite newer ledger state.
      return current;
    }

    const profile = params.profile ?? "general";
    const shortId = params.taskId.slice(0, 8);
    const nowIso = this.nowIso();
    let done = [...current.done];
    let waiting = current.waiting.filter((w) => w.taskId !== params.taskId);
    let blockers = current.blockers.filter((b) => !b.includes(`#${shortId}`));
    let status: TaskLedgerStatus = current.status === "cancelled" ? "cancelled" : "active";
    let nextStep = current.next;

    if (params.status === "succeeded") {
      if (params.isCoordinator && params.taskId === params.rootTaskId) {
        if (waiting.length > 0) {
          status = "active";
          nextStep = `已拆解 ${waiting.length} 项子任务，等待全部完成后汇总`;
        }
      } else {
        const entry: LedgerDoneItem = {
          taskId: params.taskId,
          title: compactLine(params.title, 120),
          summary: compactLine(params.summary ?? "已完成", 200),
          refs: dedupeStrings(params.refs ?? [], 8),
          specRevision,
          completedAt: nowIso,
        };
        done = [...done.filter((d) => d.taskId !== params.taskId), entry].slice(-MAX_DONE_ITEMS);
        if (waiting.length === 0 && blockers.length === 0) {
          status = "done";
          nextStep = "全部子项已完成，可汇总回复或按需局部补缺";
        } else {
          status = "active";
          if (waiting.length > 0) {
            nextStep = `已完成 ${done.filter((d) => !d.stale).length} 项，仍有 ${waiting.length} 项进行中`;
          }
        }
      }
    } else if (params.status === "waiting_input" || params.status === "waiting_approval") {
      waiting = [
        ...waiting,
        {
          taskId: params.taskId,
          title: compactLine(params.title, 120),
          profile,
          status: params.status,
          specRevision,
        },
      ].slice(-MAX_WAITING_ITEMS);
      const detail = compactLine(params.blocker ?? params.summary ?? params.status, 180);
      blockers = dedupeStrings(
        [
          ...blockers,
          `[${params.status}] ${compactLine(params.title, 60)} (#${shortId}): ${detail}`,
        ],
        MAX_BLOCKERS,
      );
      status = "active";
      nextStep =
        params.status === "waiting_approval" ? "等待用户审批确认后继续" : "等待用户补充决策信息";
    } else if (params.status === "failed") {
      const detail = compactLine(params.blocker ?? params.summary ?? "执行失败", 180);
      blockers = dedupeStrings(
        [...blockers, `[failed] ${compactLine(params.title, 60)} (#${shortId}): ${detail}`],
        MAX_BLOCKERS,
      );
      status = "active";
      nextStep = `核查失败子项 #${shortId} 并决定是否局部补缺`;
    } else if (params.status === "cancelled") {
      if (params.taskId === params.rootTaskId && waiting.length === 0) {
        status = "cancelled";
        nextStep = "任务已取消";
      }
    } else {
      waiting = [
        ...waiting,
        {
          taskId: params.taskId,
          title: compactLine(params.title, 120),
          profile,
          status: params.status,
          specRevision,
        },
      ].slice(-MAX_WAITING_ITEMS);
      status = "active";
    }

    const updated: TaskLedgerRecord = {
      ...current,
      threadId: current.threadId ?? params.threadId ?? null,
      done,
      waiting,
      blockers,
      next: nextStep,
      specRevision: Math.max(current.specRevision, specRevision),
      status,
      updatedAt: nowIso,
    };
    await this.db.put(owner, LEDGERS_COLLECTION, updated);
    return updated;
  }

  async updateByModel(
    owner: string,
    params: {
      rootTaskId?: string;
      threadId?: string | null;
      goal?: string;
      next?: string;
      blockers?: readonly string[];
      status?: TaskLedgerStatus;
    },
  ): Promise<TaskLedgerRecord | null> {
    let target = params.rootTaskId
      ? await this.get(owner, params.rootTaskId)
      : await this.findActiveForThread(owner, params.threadId);

    if (!target) {
      if (!params.goal) return null;
      target = await this.getOrCreateForTask(owner, {
        rootTaskId: params.rootTaskId?.trim() || `ledger-${randomUUID().slice(0, 12)}`,
        threadId: params.threadId ?? null,
        goal: params.goal,
        next: params.next,
      });
    }

    const updated: TaskLedgerRecord = {
      ...target,
      threadId: target.threadId ?? params.threadId ?? null,
      ...(params.goal !== undefined ? { goal: compactLine(params.goal, 240) } : {}),
      ...(params.next !== undefined ? { next: compactLine(params.next, 240) } : {}),
      ...(params.blockers !== undefined
        ? {
            blockers: dedupeStrings(
              params.blockers.map((b) => compactLine(b, 180)),
              MAX_BLOCKERS,
            ),
          }
        : {}),
      ...(params.status !== undefined ? { status: params.status } : {}),
      updatedAt: this.nowIso(),
    };
    await this.db.put(owner, LEDGERS_COLLECTION, updated);
    return updated;
  }

  async advanceSpecRevision(
    owner: string,
    params: {
      rootTaskId: string;
      newSpecRevision: number;
      invalidatedTaskIds?: readonly string[];
      cancelledTaskIds?: readonly string[];
      goal?: string;
      reason?: string;
    },
  ): Promise<TaskLedgerRecord | null> {
    const current = await this.get(owner, params.rootTaskId);
    if (!current) return null;

    const newRev = Math.max(current.specRevision, Math.floor(params.newSpecRevision));
    const invalidatedSet = new Set(params.invalidatedTaskIds ?? []);
    const cancelledSet = new Set(params.cancelledTaskIds ?? []);
    const hasScopedInvalidation = invalidatedSet.size > 0 || cancelledSet.size > 0;

    const done = current.done.map((item) => {
      const shouldStale =
        cancelledSet.has(item.taskId) ||
        invalidatedSet.has(item.taskId) ||
        (!hasScopedInvalidation && (item.specRevision ?? 1) < newRev);
      return shouldStale ? { ...item, stale: true } : item;
    });
    const waiting = current.waiting.filter((w) => !cancelledSet.has(w.taskId));
    const updated: TaskLedgerRecord = {
      ...current,
      ...(params.goal ? { goal: compactLine(params.goal, 240) } : {}),
      done,
      waiting,
      specRevision: newRev,
      status: current.status === "cancelled" ? "cancelled" : "active",
      next: params.reason
        ? compactLine(`需求已修订至 v${newRev}：${params.reason}`, 240)
        : `需求已修订至 v${newRev}，旧版结果已标过期`,
      updatedAt: this.nowIso(),
    };
    await this.db.put(owner, LEDGERS_COLLECTION, updated);
    return updated;
  }

  /**
   * Read-only recovery projection built strictly from persisted ledgers + pending inbox rows
   * (zero frontend memory dependency) so reopening a closed app/tab immediately restores state.
   */
  async buildRecoverySummary(
    owner: string,
    threadId: string,
    inbox: DurableInboxService,
  ): Promise<ThreadContinuityRecoverySummary> {
    const [activeLedgers, pendingInbox] = await Promise.all([
      this.listActiveForThread(owner, threadId, 5),
      inbox.listPending(owner, { limit: 15 }),
    ]);

    const lines: string[] = [];
    if (activeLedgers.length > 0) {
      lines.push(`进行中事项（${activeLedgers.length}）：`);
      for (const ledger of activeLedgers) {
        const validDone = ledger.done.filter((d) => !d.stale);
        lines.push(
          `- ${ledger.goal} [root=${ledger.id.slice(0, 8)}, v${ledger.specRevision}, done=${validDone.length}, waiting=${ledger.waiting.length}]`,
        );
        if (ledger.next) lines.push(`  下一步：${ledger.next}`);
        if (ledger.blockers.length > 0) {
          lines.push(`  阻塞：${ledger.blockers.join("；")}`);
        }
      }
    }
    if (pendingInbox.length > 0) {
      lines.push(`待处理收件箱事件（${pendingInbox.length}）：`);
      for (const ev of pendingInbox.slice(0, 8)) {
        const refHint = ev.refs.length > 0 ? ` [${ev.refs.slice(0, 2).join(", ")}]` : "";
        lines.push(`- [${ev.source}/${ev.urgency}] ${compactLine(ev.summary, 140)}${refHint}`);
      }
    }

    return {
      threadId,
      activeLedgers,
      pendingInbox,
      summaryText: lines.length > 0 ? lines.join("\n") : "当前没有进行中的后台事项或未消费事件。",
    };
  }
}
