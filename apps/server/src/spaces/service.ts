import { createHash, randomUUID } from "node:crypto";
import type {
  CommitGuardContext,
  ResourceActorType,
} from "../../../../packages/domain/src/reliability.ts";
import {
  type CreativeSpace,
  type SpaceState,
  spaceInputSchema,
  spaceStateSchema,
} from "../../../../packages/domain/src/spaces.ts";
import type { Store, TxStore } from "../db.ts";
import type { ResourceLockService } from "../engine/reliability/locks.ts";
import { AppError } from "../errors.ts";

function sha256(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

export class SpacesService {
  constructor(private readonly db: Store) {}

  async list(owner: string) {
    return (await this.db.list<CreativeSpace>(owner, "creative-spaces"))
      .sort((a, b) => b.updatedAt.localeCompare(a.updatedAt))
      .map(({ html: _, ...summary }) => summary);
  }

  async get(owner: string, id: string) {
    const space = await this.db.get<CreativeSpace>(owner, "creative-spaces", id);
    if (!space) throw new AppError("Space not found", 404);
    return space;
  }

  async create(
    owner: string,
    raw: unknown,
    id: string = randomUUID(),
    options: { actorType?: ResourceActorType; actorId?: string } = {},
  ) {
    const input = spaceInputSchema.parse(raw);
    const now = new Date().toISOString();
    const contentHash = sha256(JSON.stringify(input));
    await this.db.transactionWithRetry(async (tx) => {
      const inserted = await tx.insertIfAbsent(owner, "creative-spaces", {
        ...input,
        id,
        revision: 1,
        createdAt: now,
        updatedAt: now,
      });
      if (inserted) {
        await tx.rawQuery(
          `INSERT INTO resource_versions (
            owner, resource_type, resource_id, version, content_hash,
            last_fencing_token, last_actor_type, last_actor_id, updated_at
          )
          VALUES ($1, 'space', $2, 1, $3, 0, $4, $5, $6::timestamptz)
          ON CONFLICT (owner, resource_type, resource_id) DO NOTHING`,
          [owner, id, contentHash, options.actorType ?? "user", options.actorId ?? owner, now],
        );
      }
    });
    return this.get(owner, id);
  }

  /**
   * User-side or standard revision-CAS update. Increments `resource_versions.version` in the same
   * transaction and records `last_actor_type` (default `'user'`) without rolling back `last_fencing_token`.
   */
  async update(
    owner: string,
    id: string,
    revision: number,
    raw: unknown,
    options: { actorType?: ResourceActorType; actorId?: string } = {},
  ) {
    const input = spaceInputSchema.parse(raw);
    const now = new Date().toISOString();
    const contentHash = sha256(JSON.stringify(input));
    return this.db.transactionWithRetry(async (tx) => {
      const existing = await tx.get<CreativeSpace>(owner, "creative-spaces", id);
      if (!existing) throw new AppError("Space not found", 404);
      const saved = await tx.compareAndSwap<CreativeSpace>(
        owner,
        "creative-spaces",
        id,
        { revision },
        { ...input, revision: revision + 1, updatedAt: now },
      );
      if (!saved) throw new AppError("This space changed. Reload before saving again.", 409);

      await tx.rawQuery(
        `INSERT INTO resource_versions (
          owner, resource_type, resource_id, version, content_hash,
          last_fencing_token, last_actor_type, last_actor_id, updated_at
        )
        VALUES ($1, 'space', $2, $3, $4, 0, $5, $6, $7::timestamptz)
        ON CONFLICT (owner, resource_type, resource_id) DO UPDATE SET
          version = EXCLUDED.version,
          content_hash = EXCLUDED.content_hash,
          last_actor_type = EXCLUDED.last_actor_type,
          last_actor_id = EXCLUDED.last_actor_id,
          updated_at = EXCLUDED.updated_at`,
        [
          owner,
          id,
          saved.revision,
          contentHash,
          options.actorType ?? "user",
          options.actorId ?? owner,
          now,
        ],
      );
      return saved;
    });
  }

  /**
   * Atomically creates a space bound to `logicalKey` inside an active lock-verified transaction.
   * If `logicalKey` is already bound in `logical_resource_bindings`, returns the existing space
   * instead of creating a duplicate.
   */
  async createWithLogicalBinding(
    tx: TxStore,
    owner: string,
    logicalKey: string,
    operationKey: string,
    raw: unknown,
    options: { concreteId?: string; fencingToken?: number; actorId?: string } = {},
  ): Promise<{ space: CreativeSpace; created: boolean; logicalKey: string }> {
    const input = spaceInputSchema.parse(raw);
    const bindingRes = await tx.rawQuery<{ concrete_resource_id: string }>(
      `SELECT concrete_resource_id FROM logical_resource_bindings
       WHERE owner = $1 AND resource_type = 'space' AND logical_key = $2
       FOR UPDATE`,
      [owner, logicalKey],
    );
    if (bindingRes.rows[0]?.concrete_resource_id) {
      const existing = await tx.get<CreativeSpace>(
        owner,
        "creative-spaces",
        bindingRes.rows[0].concrete_resource_id,
      );
      if (existing) {
        return { space: existing, created: false, logicalKey };
      }
    }

    const now = new Date().toISOString();
    const id = options.concreteId ?? randomUUID();
    const contentHash = sha256(JSON.stringify(input));
    const space: CreativeSpace = {
      ...input,
      id,
      revision: 1,
      createdAt: now,
      updatedAt: now,
    };
    await tx.put(owner, "creative-spaces", space);
    await tx.rawQuery(
      `INSERT INTO resource_versions (
        owner, resource_type, resource_id, version, content_hash,
        last_fencing_token, last_actor_type, last_actor_id, updated_at
      )
      VALUES ($1, 'space', $2, 1, $3, $4, 'agent', $5, $6::timestamptz)
      ON CONFLICT (owner, resource_type, resource_id) DO UPDATE SET
        version = EXCLUDED.version,
        content_hash = EXCLUDED.content_hash,
        last_fencing_token = GREATEST(resource_versions.last_fencing_token, EXCLUDED.last_fencing_token),
        last_actor_type = 'agent',
        last_actor_id = EXCLUDED.last_actor_id,
        updated_at = EXCLUDED.updated_at`,
      [owner, id, contentHash, options.fencingToken ?? 0, options.actorId ?? "agent", now],
    );
    await tx.rawQuery(
      `INSERT INTO logical_resource_bindings (
        owner, resource_type, logical_key, concrete_resource_id, operation_key, created_at
      )
      VALUES ($1, 'space', $2, $3, $4, $5::timestamptz)`,
      [owner, logicalKey, id, operationKey, now],
    );
    return { space, created: true, logicalKey };
  }

  /**
   * Executes an agent space update protected by 4-way lock/fencing/lease/version verification.
   * Throws `ResourceVersionConflictError` (with `lastActorType` and current space snapshot) if
   * the user or another worker modified the space since `expectedRevision`.
   */
  async updateWithGuard(
    locks: ResourceLockService,
    guardCtx: Omit<CommitGuardContext, "expectedResourceVersion">,
    id: string,
    expectedRevision: number,
    raw: unknown,
    options: { releaseOnFinish?: boolean } = {},
  ): Promise<CreativeSpace> {
    const input = spaceInputSchema.parse(raw);
    const contentHash = sha256(JSON.stringify(input));

    return locks.withResourceLockCommit(
      {
        ...guardCtx,
        expectedResourceVersion: {
          resourceType: "space",
          resourceId: id,
          version: expectedRevision,
        },
      },
      async (tx, { newVersion }) => {
        const existing = await tx.get<CreativeSpace>(guardCtx.owner, "creative-spaces", id);
        if (!existing) throw new AppError("Space not found", 404);
        const now = new Date().toISOString();
        const saved = await tx.compareAndSwap<CreativeSpace>(
          guardCtx.owner,
          "creative-spaces",
          id,
          { revision: expectedRevision },
          { ...input, revision: newVersion ?? expectedRevision + 1, updatedAt: now },
        );
        if (!saved) {
          throw new AppError("This space changed. Reload before saving again.", 409);
        }
        return saved;
      },
      {
        releaseOnFinish: options.releaseOnFinish,
        contentHash,
        snapshotLoader: async (tx) => {
          const current = await tx.get<CreativeSpace>(guardCtx.owner, "creative-spaces", id);
          return current ? (current as unknown as Record<string, unknown>) : undefined;
        },
      },
    );
  }

  async state(owner: string, id: string): Promise<SpaceState> {
    await this.get(owner, id);
    return (
      (await this.db.get<SpaceState>(owner, "creative-space-data", id)) ?? {
        id,
        revision: 0,
        value: {},
      }
    );
  }

  async saveState(owner: string, id: string, revision: number, raw: unknown) {
    const value = spaceStateSchema.parse(raw);
    await this.get(owner, id);
    await this.db.insertIfAbsent(owner, "creative-space-data", { id, revision: 0, value: {} });
    const saved = await this.db.compareAndSwap<SpaceState>(
      owner,
      "creative-space-data",
      id,
      { revision },
      { value, revision: revision + 1 },
    );
    if (!saved)
      throw new AppError(
        "Space data changed in another window. Reopen the space before continuing.",
        409,
      );
    return saved;
  }
}
