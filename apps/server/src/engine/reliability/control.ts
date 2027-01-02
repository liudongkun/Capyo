import type {
  GlobalReliabilityPolicy,
  ReliabilityControlState,
  ReliabilityMode,
} from "../../../../../packages/domain/src/reliability.ts";
import type { Config } from "../../config.ts";
import type { Store } from "../../db.ts";
import { WritePausedError } from "./errors.ts";

const CONTROL_OWNER = "system";
const CONTROL_KIND = "reliability-control";
const CONTROL_ID = "global";

function extractExplicitMode(
  task?: { reliabilityMode?: ReliabilityMode; input?: Record<string, unknown> } | null,
): ReliabilityMode | undefined {
  if (!task) return undefined;
  if (task.reliabilityMode === "strict" || task.reliabilityMode === "legacy") {
    return task.reliabilityMode;
  }
  const inputMode = task.input?.reliabilityMode;
  if (inputMode === "strict" || inputMode === "legacy") {
    return inputMode;
  }
  return undefined;
}

/**
 * Resolves the effective reliability mode for an existing task or policy query.
 * - `off`: always `"legacy"` (global kill switch).
 * - `opt_in`: `"strict"` only when explicitly set on the task or its input.
 * - `all`: `"strict"` by default, while historical persisted task records lacking
 *   `reliabilityMode` remain `"legacy"` for zero-breakage backward compatibility.
 */
export function resolveReliabilityMode(
  config: Pick<Config, "reliabilityMode">,
  task?: {
    id?: string;
    reliabilityMode?: ReliabilityMode;
    input?: Record<string, unknown>;
  } | null,
): ReliabilityMode {
  const policy: GlobalReliabilityPolicy = config.reliabilityMode ?? "opt_in";
  if (policy === "off") return "legacy";
  const explicit = extractExplicitMode(task);
  if (explicit) return explicit;
  if (task && typeof task.id === "string" && task.id.length > 0) {
    return "legacy";
  }
  return policy === "all" ? "strict" : "legacy";
}

/**
 * Resolves the reliability mode to assign when creating a brand-new task.
 * Children inherit `"strict"` from a strict parent unless globally disabled (`off`).
 */
export function resolveNewTaskReliabilityMode(
  config: Pick<Config, "reliabilityMode">,
  requested?: ReliabilityMode,
  parentMode?: ReliabilityMode,
): ReliabilityMode {
  const policy: GlobalReliabilityPolicy = config.reliabilityMode ?? "opt_in";
  if (policy === "off") return "legacy";
  if (requested === "strict" || requested === "legacy") return requested;
  if (parentMode === "strict") return "strict";
  return policy === "all" ? "strict" : "legacy";
}

export class ReliabilityBreakerService {
  constructor(
    private readonly db: Store,
    private readonly config: Pick<Config, "reliabilityWritePause">,
    private readonly now: () => number = () => Date.now(),
  ) {}

  async getState(tx?: Store): Promise<ReliabilityControlState> {
    const store = tx ?? this.db;
    const persisted = await store.get<ReliabilityControlState>(
      CONTROL_OWNER,
      CONTROL_KIND,
      CONTROL_ID,
    );
    const envPaused = this.config.reliabilityWritePause === true;
    const persistedPaused = persisted?.pauseNewWrites === true;
    const pauseNewWrites = envPaused || persistedPaused;
    return {
      id: "global",
      pauseNewWrites,
      reason: envPaused
        ? (persisted?.reason ?? "Paused by RELIABILITY_WRITE_PAUSE environment variable")
        : (persisted?.reason ?? null),
      updatedBy: envPaused ? "env" : (persisted?.updatedBy ?? null),
      updatedAt: persisted?.updatedAt ?? new Date(this.now()).toISOString(),
      effectiveSource: envPaused ? "env" : persisted ? "persisted" : "default",
    };
  }

  async setWritePause(
    pauseNewWrites: boolean,
    options: { reason?: string | null; updatedBy?: string | null } = {},
  ): Promise<ReliabilityControlState> {
    const record: ReliabilityControlState = {
      id: "global",
      pauseNewWrites,
      reason: options.reason ?? null,
      updatedBy: options.updatedBy ?? "operator",
      updatedAt: new Date(this.now()).toISOString(),
      effectiveSource: "persisted",
    };
    await this.db.put(CONTROL_OWNER, CONTROL_KIND, record);
    return this.getState();
  }

  async isWritePaused(tx?: Store): Promise<boolean> {
    const state = await this.getState(tx);
    return state.pauseNewWrites;
  }

  async assertWritesAllowed(operationKind?: string, tx?: Store): Promise<void> {
    const state = await this.getState(tx);
    if (state.pauseNewWrites) {
      throw new WritePausedError(state.reason, operationKind);
    }
  }
}
