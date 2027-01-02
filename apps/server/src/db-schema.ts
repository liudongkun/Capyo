import type { QueryExecutor } from "./db.ts";

export interface SchemaMigration {
  version: number;
  name: string;
  statements: readonly string[];
}

const RECORDS_TABLE_DDL = `
CREATE TABLE IF NOT EXISTS records (
  owner text NOT NULL,
  kind text NOT NULL,
  id text NOT NULL,
  data jsonb NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (owner, kind, id)
)`;

const SCHEMA_MIGRATIONS_TABLE_DDL = `
CREATE TABLE IF NOT EXISTS schema_migrations (
  version integer PRIMARY KEY,
  name text NOT NULL,
  applied_at timestamptz NOT NULL DEFAULT now()
)`;

export const PHASE1_RELIABILITY_TABLES = [
  "schema_migrations",
  "task_tree_nodes",
  "task_spec_revisions",
  "task_cancel_intents",
  "task_runs",
  "resource_locks",
  "resource_versions",
  "logical_resource_bindings",
  "operation_intents",
  "task_budgets",
  "budget_allocations",
  "budget_ledger_entries",
] as const;

export const PHASE1_RELIABILITY_SEQUENCES = ["resource_lock_fence_seq"] as const;

export const M2_CONTINUITY_TABLES = ["inbox_events"] as const;

export const SCHEMA_MIGRATIONS: readonly SchemaMigration[] = [
  {
    version: 1,
    name: "001_phase1_reliability",
    statements: [
      `CREATE SEQUENCE IF NOT EXISTS resource_lock_fence_seq AS bigint START WITH 1 INCREMENT BY 1 NO CYCLE`,

      `CREATE TABLE IF NOT EXISTS task_tree_nodes (
        owner text NOT NULL,
        task_id text NOT NULL,
        root_task_id text NOT NULL,
        parent_task_id text,
        depth integer NOT NULL DEFAULT 0 CHECK (depth >= 0),
        spec_revision integer NOT NULL DEFAULT 1 CHECK (spec_revision >= 1),
        lease_fence bigint NOT NULL DEFAULT 0 CHECK (lease_fence >= 0),
        reliability_mode text NOT NULL DEFAULT 'legacy' CHECK (reliability_mode IN ('legacy', 'strict')),
        status text NOT NULL DEFAULT 'queued',
        created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner, task_id)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_task_tree_root ON task_tree_nodes (owner, root_task_id)`,
      `CREATE INDEX IF NOT EXISTS idx_task_tree_parent ON task_tree_nodes (owner, parent_task_id) WHERE parent_task_id IS NOT NULL`,

      `CREATE TABLE IF NOT EXISTS task_spec_revisions (
        owner text NOT NULL,
        task_id text NOT NULL,
        revision integer NOT NULL CHECK (revision >= 1),
        spec_hash text NOT NULL,
        prompt text NOT NULL,
        spec_snapshot jsonb NOT NULL,
        diff jsonb NOT NULL DEFAULT '{}'::jsonb,
        affected_task_ids jsonb NOT NULL DEFAULT '[]'::jsonb,
        changed_by text NOT NULL DEFAULT 'user',
        reason text,
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner, task_id, revision)
      )`,

      `CREATE TABLE IF NOT EXISTS task_cancel_intents (
        owner text NOT NULL,
        task_id text NOT NULL,
        root_task_id text NOT NULL,
        requested_by text NOT NULL DEFAULT 'user',
        reason text NOT NULL DEFAULT 'Cancelled by request',
        status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'reconciling', 'completed')),
        observed_effects jsonb NOT NULL DEFAULT '[]'::jsonb,
        requested_at timestamptz NOT NULL DEFAULT now(),
        propagated_at timestamptz,
        completed_at timestamptz,
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner, task_id)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_cancel_intents_root ON task_cancel_intents (owner, root_task_id, status)`,

      `CREATE TABLE IF NOT EXISTS task_runs (
        owner text NOT NULL,
        run_id text NOT NULL,
        task_id text NOT NULL,
        root_task_id text NOT NULL,
        lease_fence bigint NOT NULL CHECK (lease_fence >= 1),
        applied_revision integer NOT NULL CHECK (applied_revision >= 1),
        claim_kind text NOT NULL,
        status text NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'interrupted', 'stale', 'cancelled', 'uncertain')),
        stale_reason text,
        started_at timestamptz NOT NULL DEFAULT now(),
        finished_at timestamptz,
        PRIMARY KEY (owner, run_id),
        UNIQUE (owner, task_id, lease_fence)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_task_runs_task ON task_runs (owner, task_id, started_at DESC)`,

      `CREATE TABLE IF NOT EXISTS resource_locks (
        owner text NOT NULL,
        resource_type text NOT NULL,
        resource_id text NOT NULL,
        fencing_token bigint NOT NULL CHECK (fencing_token >= 1),
        holder_task_id text,
        holder_run_id text,
        holder_lease_fence bigint,
        acquired_at timestamptz,
        expires_at timestamptz,
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner, resource_type, resource_id)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_resource_locks_holder ON resource_locks (owner, holder_run_id) WHERE holder_run_id IS NOT NULL`,

      `CREATE TABLE IF NOT EXISTS resource_versions (
        owner text NOT NULL,
        resource_type text NOT NULL,
        resource_id text NOT NULL,
        version bigint NOT NULL DEFAULT 1 CHECK (version >= 1),
        content_hash text,
        last_fencing_token bigint NOT NULL DEFAULT 0 CHECK (last_fencing_token >= 0),
        last_actor_type text NOT NULL DEFAULT 'system' CHECK (last_actor_type IN ('user', 'agent', 'system')),
        last_actor_id text,
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner, resource_type, resource_id)
      )`,

      `CREATE TABLE IF NOT EXISTS logical_resource_bindings (
        owner text NOT NULL,
        resource_type text NOT NULL,
        logical_key text NOT NULL,
        concrete_resource_id text NOT NULL,
        operation_key text NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner, resource_type, logical_key),
        UNIQUE (owner, resource_type, concrete_resource_id)
      )`,

      `CREATE TABLE IF NOT EXISTS operation_intents (
        owner text NOT NULL,
        operation_key text NOT NULL,
        task_id text NOT NULL,
        root_task_id text NOT NULL,
        spec_revision integer NOT NULL CHECK (spec_revision >= 1),
        resource_type text NOT NULL,
        resource_id text NOT NULL,
        operation_kind text NOT NULL,
        payload_hash text NOT NULL,
        idempotency_token text NOT NULL,
        status text NOT NULL CHECK (status IN (
          'planned',
          'executing',
          'confirmed_applied',
          'confirmed_not_applied',
          'uncertain',
          'cancelled_before_send',
          'aborted_stale',
          'needs_manual_review'
        )),
        last_run_id text,
        last_lease_fence bigint,
        fencing_token bigint,
        attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
        executor_lease_until timestamptz,
        external_receipt jsonb,
        last_error text,
        reconciliation_history jsonb NOT NULL DEFAULT '[]'::jsonb,
        created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner, operation_key)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_operation_intents_task_status ON operation_intents (owner, task_id, status)`,
      `CREATE INDEX IF NOT EXISTS idx_operation_intents_root_status ON operation_intents (owner, root_task_id, status)`,
      `CREATE INDEX IF NOT EXISTS idx_operation_intents_executing_lease ON operation_intents (executor_lease_until) WHERE status = 'executing'`,

      `CREATE TABLE IF NOT EXISTS task_budgets (
        owner text NOT NULL,
        root_task_id text NOT NULL,
        token_limit bigint CHECK (token_limit IS NULL OR token_limit >= 0),
        cost_micros_limit bigint CHECK (cost_micros_limit IS NULL OR cost_micros_limit >= 0),
        tool_calls_limit integer CHECK (tool_calls_limit IS NULL OR tool_calls_limit >= 0),
        max_depth integer NOT NULL DEFAULT 2 CHECK (max_depth >= 0),
        max_nodes integer NOT NULL DEFAULT 20 CHECK (max_nodes >= 1),
        max_concurrency integer NOT NULL DEFAULT 3 CHECK (max_concurrency >= 1),
        deadline_at timestamptz,
        tokens_spent bigint NOT NULL DEFAULT 0 CHECK (tokens_spent >= 0),
        tokens_reserved bigint NOT NULL DEFAULT 0 CHECK (tokens_reserved >= 0),
        tokens_overrun bigint NOT NULL DEFAULT 0 CHECK (tokens_overrun >= 0),
        cost_micros_spent bigint NOT NULL DEFAULT 0 CHECK (cost_micros_spent >= 0),
        cost_micros_reserved bigint NOT NULL DEFAULT 0 CHECK (cost_micros_reserved >= 0),
        cost_micros_overrun bigint NOT NULL DEFAULT 0 CHECK (cost_micros_overrun >= 0),
        tool_calls_spent integer NOT NULL DEFAULT 0 CHECK (tool_calls_spent >= 0),
        tool_calls_reserved integer NOT NULL DEFAULT 0 CHECK (tool_calls_reserved >= 0),
        nodes_created integer NOT NULL DEFAULT 1 CHECK (nodes_created >= 0),
        active_runs integer NOT NULL DEFAULT 0 CHECK (active_runs >= 0),
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner, root_task_id),
        CHECK (token_limit IS NULL OR tokens_spent + tokens_reserved <= token_limit + tokens_overrun),
        CHECK (cost_micros_limit IS NULL OR cost_micros_spent + cost_micros_reserved <= cost_micros_limit + cost_micros_overrun),
        CHECK (tool_calls_limit IS NULL OR tool_calls_spent + tool_calls_reserved <= tool_calls_limit),
        CHECK (nodes_created <= max_nodes),
        CHECK (active_runs <= max_concurrency)
      )`,

      `CREATE TABLE IF NOT EXISTS budget_allocations (
        owner text NOT NULL,
        task_id text NOT NULL,
        root_task_id text NOT NULL,
        parent_task_id text,
        depth integer NOT NULL DEFAULT 0 CHECK (depth >= 0),
        allocated_tokens bigint NOT NULL DEFAULT 0 CHECK (allocated_tokens >= 0),
        allocated_cost_micros bigint NOT NULL DEFAULT 0 CHECK (allocated_cost_micros >= 0),
        allocated_tool_calls integer NOT NULL DEFAULT 0 CHECK (allocated_tool_calls >= 0),
        spent_tokens bigint NOT NULL DEFAULT 0 CHECK (spent_tokens >= 0),
        reserved_tokens bigint NOT NULL DEFAULT 0 CHECK (reserved_tokens >= 0),
        spent_cost_micros bigint NOT NULL DEFAULT 0 CHECK (spent_cost_micros >= 0),
        reserved_cost_micros bigint NOT NULL DEFAULT 0 CHECK (reserved_cost_micros >= 0),
        spent_tool_calls integer NOT NULL DEFAULT 0 CHECK (spent_tool_calls >= 0),
        reserved_tool_calls integer NOT NULL DEFAULT 0 CHECK (reserved_tool_calls >= 0),
        status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'settled')),
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner, task_id)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_budget_allocations_root ON budget_allocations (owner, root_task_id)`,

      `CREATE TABLE IF NOT EXISTS budget_ledger_entries (
        owner text NOT NULL,
        run_id text NOT NULL,
        call_id text NOT NULL,
        root_task_id text NOT NULL,
        task_id text NOT NULL,
        entry_kind text NOT NULL CHECK (entry_kind IN ('llm_call', 'tool_call')),
        status text NOT NULL CHECK (status IN ('reserved', 'pending_receipt', 'settled', 'released')),
        reserved_tokens bigint NOT NULL DEFAULT 0 CHECK (reserved_tokens >= 0),
        from_slice_tokens bigint NOT NULL DEFAULT 0 CHECK (from_slice_tokens >= 0),
        actual_tokens bigint CHECK (actual_tokens IS NULL OR actual_tokens >= 0),
        reserved_cost_micros bigint NOT NULL DEFAULT 0 CHECK (reserved_cost_micros >= 0),
        from_slice_cost_micros bigint NOT NULL DEFAULT 0 CHECK (from_slice_cost_micros >= 0),
        actual_cost_micros bigint CHECK (actual_cost_micros IS NULL OR actual_cost_micros >= 0),
        reserved_tool_calls integer NOT NULL DEFAULT 0 CHECK (reserved_tool_calls >= 0),
        from_slice_tool_calls integer NOT NULL DEFAULT 0 CHECK (from_slice_tool_calls >= 0),
        actual_tool_calls integer CHECK (actual_tool_calls IS NULL OR actual_tool_calls >= 0),
        created_at timestamptz NOT NULL DEFAULT now(),
        settled_at timestamptz,
        PRIMARY KEY (owner, run_id, call_id)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_budget_entries_root_status ON budget_ledger_entries (owner, root_task_id, status)`,
    ],
  },
  {
    version: 2,
    name: "002_m2_durable_inbox",
    statements: [
      `CREATE TABLE IF NOT EXISTS inbox_events (
        owner text NOT NULL,
        id text NOT NULL,
        thread_id text,
        root_task_id text,
        spec_revision integer NOT NULL DEFAULT 1 CHECK (spec_revision >= 1),
        source text NOT NULL CHECK (source IN ('task', 'schedule', 'proactive', 'user')),
        dedupe_key text NOT NULL,
        summary text NOT NULL,
        refs jsonb NOT NULL DEFAULT '[]'::jsonb,
        needs_decision boolean NOT NULL DEFAULT false,
        urgency text NOT NULL DEFAULT 'normal' CHECK (urgency IN ('low', 'normal', 'high')),
        status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'merged', 'folded', 'stale')),
        payload jsonb NOT NULL DEFAULT '{}'::jsonb,
        created_at timestamptz NOT NULL DEFAULT now(),
        handled_at timestamptz,
        PRIMARY KEY (owner, id),
        UNIQUE (owner, dedupe_key)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_inbox_events_thread_status ON inbox_events (owner, thread_id, status, urgency)`,
      `CREATE INDEX IF NOT EXISTS idx_inbox_events_status_urgency_created ON inbox_events (owner, status, urgency, created_at)`,
      `CREATE INDEX IF NOT EXISTS idx_inbox_events_root_task ON inbox_events (owner, root_task_id) WHERE root_task_id IS NOT NULL`,
    ],
  },
];

export interface MigrationRunResult {
  applied: number[];
  currentVersion: number;
}

export async function applySchemaMigrations(
  db: QueryExecutor,
  options: { force?: boolean } = {},
): Promise<MigrationRunResult> {
  await db.query(RECORDS_TABLE_DDL);
  await db.query(SCHEMA_MIGRATIONS_TABLE_DDL);

  const existing = await db.query<{ version: number }>(
    "SELECT version FROM schema_migrations ORDER BY version ASC",
  );
  const appliedVersions = new Set(existing.rows.map((row) => Number(row.version)));
  const newlyApplied: number[] = [];

  for (const migration of SCHEMA_MIGRATIONS) {
    if (!options.force && appliedVersions.has(migration.version)) {
      continue;
    }
    for (const statement of migration.statements) {
      await db.query(statement);
    }
    await db.query(
      "INSERT INTO schema_migrations (version, name) VALUES ($1, $2) ON CONFLICT (version) DO NOTHING",
      [migration.version, migration.name],
    );
    if (!appliedVersions.has(migration.version)) {
      appliedVersions.add(migration.version);
      newlyApplied.push(migration.version);
    }
  }

  const currentVersion =
    appliedVersions.size > 0 ? Math.max(...Array.from(appliedVersions.values())) : 0;
  return { applied: newlyApplied, currentVersion };
}
