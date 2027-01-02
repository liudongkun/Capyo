import type {
  CommitGuardContext,
  ResourceActorType,
  ResourceLockGrant,
  ResourceLockKey,
  ResourceVersionRecord,
} from "../../../../../packages/domain/src/reliability.ts";
import type { Store, TxStore } from "../../db.ts";
import { LostLeaseError } from "../worker.ts";
import {
  FencingTokenRejectedError,
  ResourceLockContendedError,
  ResourceVersionConflictError,
} from "./errors.ts";
import type { SpecCancelService } from "./spec-cancel.ts";

function asNumber(value: unknown, fallback = 0): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string" && value.trim().length > 0) {
    const parsed = Number(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return fallback;
}

function asIsoString(value: unknown): string {
  if (value instanceof Date) return value.toISOString();
  if (typeof value === "string") return value;
  return new Date().toISOString();
}

export function lockKeyId(key: ResourceLockKey): string {
  return `${key.resourceType}\0${key.resourceId}`;
}

export function normalizeLogicalSegment(raw: string): string {
  const normalized = raw
    .trim()
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 80);
  return normalized.length > 0 ? normalized : "default";
}

export function deriveLogicalSpaceKey(
  rootTaskId: string,
  title: string,
  explicitLogicalKey?: string,
): string {
  const trimmed = explicitLogicalKey?.trim();
  if (trimmed) return trimmed;
  return `${rootTaskId}:space:${normalizeLogicalSegment(title)}`;
}

export interface LockHolder {
  taskId: string;
  runId: string;
  leaseFence: number;
}

export interface ResourceLockRow {
  owner: string;
  resourceType: string;
  resourceId: string;
  fencingToken: number;
  holderTaskId: string | null;
  holderRunId: string | null;
  holderLeaseFence: number | null;
  acquiredAt: string | null;
  expiresAt: string | null;
  updatedAt: string;
}

function mapLockRow(row: Record<string, unknown>): ResourceLockRow {
  return {
    owner: String(row.owner),
    resourceType: String(row.resource_type),
    resourceId: String(row.resource_id),
    fencingToken: asNumber(row.fencing_token, 1),
    holderTaskId: row.holder_task_id == null ? null : String(row.holder_task_id),
    holderRunId: row.holder_run_id == null ? null : String(row.holder_run_id),
    holderLeaseFence: row.holder_lease_fence == null ? null : asNumber(row.holder_lease_fence),
    acquiredAt: row.acquired_at == null ? null : asIsoString(row.acquired_at),
    expiresAt: row.expires_at == null ? null : asIsoString(row.expires_at),
    updatedAt: asIsoString(row.updated_at),
  };
}

function mapVersionRow(row: Record<string, unknown>): ResourceVersionRecord {
  return {
    owner: String(row.owner),
    resourceType: String(row.resource_type),
    resourceId: String(row.resource_id),
    version: asNumber(row.version, 1),
    contentHash: row.content_hash == null ? null : String(row.content_hash),
    lastFencingToken: asNumber(row.last_fencing_token, 0),
    lastActorType: (row.last_actor_type as ResourceActorType) ?? "system",
    lastActorId: row.last_actor_id == null ? null : String(row.last_actor_id),
    updatedAt: asIsoString(row.updated_at),
  };
}

export class ResourceLockService {
  private readonly now: () => number;
  private readonly defaultTtlMs: number;

  constructor(
    private readonly db: Store,
    private readonly specCancel: SpecCancelService,
    options: { now?: () => number; defaultTtlMs?: number } = {},
  ) {
    this.now = options.now ?? (() => Date.now());
    this.defaultTtlMs = options.defaultTtlMs ?? 30_000;
  }

  /**
   * Acquires one or more cross-process resource locks atomically in strict lexicographical
   * `${resourceType}\0${resourceId}` order to prevent AB-BA deadlocks.
   * Each acquisition produces a strictly monotonic `fencingToken` via `resource_lock_fence_seq`.
   */
  async acquireMany(
    owner: string,
    keys: readonly ResourceLockKey[],
    holder: LockHolder,
    ttlMs: number = this.defaultTtlMs,
  ): Promise<ResourceLockGrant[]> {
    const deduped = new Map<string, ResourceLockKey>();
    for (const key of keys) {
      deduped.set(lockKeyId(key), key);
    }
    const sortedKeys = Array.from(deduped.entries())
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([, key]) => key);

    if (sortedKeys.length === 0) return [];

    return this.db.transactionWithRetry(async (tx) => {
      const nowMs = this.now();
      const nowIso = new Date(nowMs).toISOString();
      const expiresAtIso = new Date(nowMs + Math.max(1, ttlMs)).toISOString();
      const grants: ResourceLockGrant[] = [];

      for (const key of sortedKeys) {
        const res = await tx.rawQuery<{ fencing_token: string | number; expires_at: unknown }>(
          `INSERT INTO resource_locks (
            owner, resource_type, resource_id, fencing_token,
            holder_task_id, holder_run_id, holder_lease_fence,
            acquired_at, expires_at, updated_at
          )
          VALUES (
            $1, $2, $3, nextval('resource_lock_fence_seq'),
            $4, $5, $6,
            $7::timestamptz, $8::timestamptz, $7::timestamptz
          )
          ON CONFLICT (owner, resource_type, resource_id) DO UPDATE
          SET
            fencing_token = GREATEST(resource_locks.fencing_token + 1, nextval('resource_lock_fence_seq')),
            holder_task_id = EXCLUDED.holder_task_id,
            holder_run_id = EXCLUDED.holder_run_id,
            holder_lease_fence = EXCLUDED.holder_lease_fence,
            acquired_at = EXCLUDED.acquired_at,
            expires_at = EXCLUDED.expires_at,
            updated_at = EXCLUDED.updated_at
          WHERE
            resource_locks.holder_run_id IS NULL
            OR resource_locks.expires_at <= $7::timestamptz
            OR (
              resource_locks.holder_run_id = EXCLUDED.holder_run_id
              AND resource_locks.holder_lease_fence = EXCLUDED.holder_lease_fence
            )
          RETURNING fencing_token, expires_at`,
          [
            owner,
            key.resourceType,
            key.resourceId,
            holder.taskId,
            holder.runId,
            holder.leaseFence,
            nowIso,
            expiresAtIso,
          ],
        );

        if (res.rows.length === 0) {
          const existing = await tx.rawQuery<Record<string, unknown>>(
            `SELECT holder_run_id, expires_at FROM resource_locks
             WHERE owner = $1 AND resource_type = $2 AND resource_id = $3`,
            [owner, key.resourceType, key.resourceId],
          );
          const holderRunId = existing.rows[0]?.holder_run_id
            ? String(existing.rows[0].holder_run_id)
            : null;
          const expiresAt = existing.rows[0]?.expires_at
            ? asIsoString(existing.rows[0].expires_at)
            : null;
          throw new ResourceLockContendedError(key, holderRunId, expiresAt);
        }

        grants.push({
          key,
          fencingToken: asNumber(res.rows[0].fencing_token, 1),
          holderTaskId: holder.taskId,
          holderRunId: holder.runId,
          holderLeaseFence: holder.leaseFence,
          expiresAt: asIsoString(res.rows[0].expires_at),
        });
      }

      return grants;
    });
  }

  /**
   * Releases locks only if `(holder_run_id, fencing_token)` still match.
   * An expired holder with an older fencing token affects 0 rows and can never delete a newer lock.
   */
  async releaseMany(owner: string, grants: readonly ResourceLockGrant[]): Promise<number> {
    if (grants.length === 0) return 0;
    const nowIso = new Date(this.now()).toISOString();
    let released = 0;
    for (const grant of grants) {
      const res = await this.db.rawQuery<{ fencing_token: string | number }>(
        `UPDATE resource_locks
         SET holder_task_id = NULL,
             holder_run_id = NULL,
             holder_lease_fence = NULL,
             expires_at = NULL,
             updated_at = $6::timestamptz
         WHERE owner = $1
           AND resource_type = $2
           AND resource_id = $3
           AND holder_run_id = $4
           AND fencing_token = $5
         RETURNING fencing_token`,
        [
          owner,
          grant.key.resourceType,
          grant.key.resourceId,
          grant.holderRunId,
          grant.fencingToken,
          nowIso,
        ],
      );
      released += res.rows.length;
    }
    return released;
  }

  async getLock(owner: string, key: ResourceLockKey): Promise<ResourceLockRow | null> {
    const res = await this.db.rawQuery<Record<string, unknown>>(
      `SELECT * FROM resource_locks
       WHERE owner = $1 AND resource_type = $2 AND resource_id = $3`,
      [owner, key.resourceType, key.resourceId],
    );
    return res.rows[0] ? mapLockRow(res.rows[0]) : null;
  }

  async listHeldLocksForRun(owner: string, runId: string): Promise<ResourceLockRow[]> {
    const nowIso = new Date(this.now()).toISOString();
    const res = await this.db.rawQuery<Record<string, unknown>>(
      `SELECT * FROM resource_locks
       WHERE owner = $1 AND holder_run_id = $2 AND expires_at > $3::timestamptz`,
      [owner, runId, nowIso],
    );
    return res.rows.map(mapLockRow);
  }

  async getResourceVersion(
    owner: string,
    resourceType: string,
    resourceId: string,
    tx?: Store,
  ): Promise<ResourceVersionRecord | null> {
    const store = tx ?? this.db;
    const res = await store.rawQuery<Record<string, unknown>>(
      `SELECT * FROM resource_versions
       WHERE owner = $1 AND resource_type = $2 AND resource_id = $3`,
      [owner, resourceType, resourceId],
    );
    return res.rows[0] ? mapVersionRow(res.rows[0]) : null;
  }

  /**
   * Executes a resource mutation inside a single atomic DB transaction with 4-way verification:
   * 1. Lock ownership, fencingToken equality, and non-expiry (`SELECT ... FOR UPDATE`).
   * 2. Task lease (`running`, `leaseId`, `leaseFence`) and absence of active cancel intent.
   * 3. Task spec revision (`task.specRevision === appliedRevision`).
   * 4. Resource version CAS & resource-side fencing watermark (`last_fencing_token < fencingToken`).
   */
  async withResourceLockCommit<T>(
    guardCtx: CommitGuardContext,
    commitFn: (
      tx: TxStore,
      meta: { fencingTokens: ReadonlyMap<string, number>; newVersion?: number },
    ) => Promise<T>,
    options: {
      releaseOnFinish?: boolean;
      contentHash?: string | null;
      snapshotLoader?: (tx: TxStore) => Promise<Record<string, unknown> | undefined>;
    } = {},
  ): Promise<T> {
    const sortedLocks = [...guardCtx.locks].sort((a, b) => {
      const ka = lockKeyId(a.key);
      const kb = lockKeyId(b.key);
      return ka < kb ? -1 : ka > kb ? 1 : 0;
    });
    const fencingTokens = new Map<string, number>();
    for (const grant of sortedLocks) {
      fencingTokens.set(lockKeyId(grant.key), grant.fencingToken);
    }

    try {
      return await this.db.transactionWithRetry(async (tx) => {
        const nowMs = this.now();
        const nowIso = new Date(nowMs).toISOString();

        // 1. Verify every lock row FOR UPDATE: holder, fencingToken, and non-expired TTL.
        for (const grant of sortedLocks) {
          const lockRes = await tx.rawQuery<Record<string, unknown>>(
            `SELECT fencing_token, holder_run_id, holder_lease_fence, expires_at
             FROM resource_locks
             WHERE owner = $1 AND resource_type = $2 AND resource_id = $3
             FOR UPDATE`,
            [guardCtx.owner, grant.key.resourceType, grant.key.resourceId],
          );
          const row = lockRes.rows[0];
          const currentToken = row ? asNumber(row.fencing_token, 0) : 0;
          const holderRunId = row?.holder_run_id ? String(row.holder_run_id) : null;
          const expiresMs = row?.expires_at ? Date.parse(asIsoString(row.expires_at)) : 0;

          if (
            !row ||
            holderRunId !== guardCtx.runId ||
            currentToken !== grant.fencingToken ||
            expiresMs <= nowMs
          ) {
            throw new FencingTokenRejectedError(grant.key, grant.fencingToken, currentToken);
          }
        }

        // 2 & 3. Lock task row FOR UPDATE and verify leaseFence, specRevision, and cancel intent.
        await tx.rawQuery(
          "SELECT data FROM records WHERE owner = $1 AND kind = 'tasks' AND id = $2 FOR UPDATE",
          [guardCtx.owner, guardCtx.taskId],
        );
        try {
          await this.specCancel.assertRunFresh(
            guardCtx.owner,
            {
              taskId: guardCtx.taskId,
              runId: guardCtx.runId,
              leaseFence: guardCtx.leaseFence,
              appliedRevision: guardCtx.appliedRevision,
              boundary: "tool_write",
            },
            tx,
          );
        } catch (error) {
          if (error instanceof Error && error.message === "LOST_LEASE") {
            throw new LostLeaseError();
          }
          throw error;
        }

        // 4. Resource version & resource-side fencing watermark CAS check.
        let newVersion: number | undefined;
        if (guardCtx.expectedResourceVersion) {
          const {
            resourceType,
            resourceId,
            version: expectedVersion,
          } = guardCtx.expectedResourceVersion;
          const directToken = fencingTokens.get(lockKeyId({ resourceType, resourceId }));
          const tokenToApply =
            directToken ??
            (sortedLocks.length > 0 ? Math.max(...sortedLocks.map((g) => g.fencingToken)) : 0);
          if (tokenToApply <= 0) {
            throw new FencingTokenRejectedError({ resourceType, resourceId }, tokenToApply, 0);
          }

          await tx.rawQuery(
            `INSERT INTO resource_versions (
              owner, resource_type, resource_id, version, last_fencing_token,
              last_actor_type, last_actor_id, updated_at
            )
            VALUES ($1, $2, $3, 1, 0, 'system', NULL, $4::timestamptz)
            ON CONFLICT (owner, resource_type, resource_id) DO NOTHING`,
            [guardCtx.owner, resourceType, resourceId, nowIso],
          );

          const rvRes = await tx.rawQuery<Record<string, unknown>>(
            `SELECT * FROM resource_versions
             WHERE owner = $1 AND resource_type = $2 AND resource_id = $3
             FOR UPDATE`,
            [guardCtx.owner, resourceType, resourceId],
          );
          const rv = mapVersionRow(rvRes.rows[0]);
          if (rv.lastFencingToken >= tokenToApply) {
            throw new FencingTokenRejectedError(
              { resourceType, resourceId },
              tokenToApply,
              rv.lastFencingToken,
            );
          }
          if (rv.version !== expectedVersion) {
            const snapshot = options.snapshotLoader ? await options.snapshotLoader(tx) : undefined;
            throw new ResourceVersionConflictError(
              resourceType,
              resourceId,
              expectedVersion,
              rv.version,
              rv.lastActorType,
              snapshot,
            );
          }

          const updatedRv = await tx.rawQuery<{ version: string | number }>(
            `UPDATE resource_versions
             SET version = version + 1,
                 content_hash = COALESCE($5, content_hash),
                 last_fencing_token = $6,
                 last_actor_type = 'agent',
                 last_actor_id = $7,
                 updated_at = $8::timestamptz
             WHERE owner = $1
               AND resource_type = $2
               AND resource_id = $3
               AND version = $4
               AND last_fencing_token < $6
             RETURNING version`,
            [
              guardCtx.owner,
              resourceType,
              resourceId,
              expectedVersion,
              options.contentHash ?? null,
              tokenToApply,
              guardCtx.taskId,
              nowIso,
            ],
          );
          if (updatedRv.rows.length === 0) {
            const snapshot = options.snapshotLoader ? await options.snapshotLoader(tx) : undefined;
            throw new ResourceVersionConflictError(
              resourceType,
              resourceId,
              expectedVersion,
              rv.version,
              rv.lastActorType,
              snapshot,
            );
          }
          newVersion = asNumber(updatedRv.rows[0].version, expectedVersion + 1);
        }

        return await commitFn(tx, { fencingTokens, newVersion });
      });
    } finally {
      if (options.releaseOnFinish !== false && sortedLocks.length > 0) {
        await this.releaseMany(guardCtx.owner, sortedLocks).catch(() => undefined);
      }
    }
  }
}
