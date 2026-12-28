import { randomBytes } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { assertSafeWebhookUrl } from "../../../../packages/integrations/src/china-webhook.ts";
import { decryptSecret, encryptSecret } from "../../../../packages/integrations/src/vault.ts";
import { readOrCreate } from "../auth.ts";
import type { Config } from "../config.ts";
import type { Store } from "../db.ts";
import { AppError } from "../errors.ts";
import { domesticLlmPresets, findDomesticLlmPreset } from "../localization/llm-providers.ts";

export type LlmProtocol = "openai" | "anthropic" | "gemini";
export type LlmProviderCategory = "international" | "domestic" | "custom";
export type LlmBillingMode = "trial" | "byok";

export interface LlmProviderPreset {
  id: string;
  displayName: string;
  category: LlmProviderCategory;
  protocol: LlmProtocol;
  defaultBaseUrl: string;
  defaultModel: string;
  hint?: string;
}

export interface UserLlmRecord {
  id: "default";
  provider: string;
  model: string;
  baseUrl?: string;
  encryptedApiKey: string;
  keyPreview: string;
  updatedAt: string;
}

export interface UserLlmPreferences {
  id: "preferences";
  preferredMode?: LlmBillingMode;
  onboardedAt?: string;
  trialTokenLimitOverride?: number | null;
  trialRequestLimitOverride?: number | null;
  updatedAt: string;
}

export interface UserLlmUsage {
  id: "summary";
  requests: number;
  promptTokens: number;
  completionTokens: number;
  trialRequests?: number;
  trialPromptTokens?: number;
  trialCompletionTokens?: number;
  lastModel?: string;
  lastUsedAt?: string;
}

export interface LlmAdapterOverride {
  protocol?: LlmProtocol;
  modelId: string;
  baseURL: string;
  apiKey: string;
}

export interface ResolvedLlmTarget {
  source: "byok" | "trial" | "server";
  provider: string;
  modelSpec: string;
  override?: LlmAdapterOverride;
}

export interface FreeTrialStatus {
  enabled: boolean;
  active: boolean;
  exhausted: boolean;
  tokenLimit: number;
  tokensUsed: number;
  tokensRemaining: number;
  requestLimit: number;
  requestsUsed: number;
}

export interface UserLlmPublicStatus {
  configured: boolean;
  source: "byok" | "trial" | "server" | "none";
  hasOwnKey: boolean;
  preferredMode: LlmBillingMode | null;
  needsOnboarding: boolean;
  canUseServerKey: boolean;
  provider: string;
  model: string;
  baseUrl: string;
  keyPreview: string | null;
  updatedAt: string | null;
  trial: FreeTrialStatus;
  presets: LlmProviderPreset[];
}

const INTERNATIONAL_PRESETS: readonly LlmProviderPreset[] = [
  {
    id: "openai",
    displayName: "OpenAI",
    category: "international",
    protocol: "openai",
    defaultBaseUrl: "https://api.openai.com/v1",
    defaultModel: "gpt-4o-mini",
  },
  {
    id: "anthropic",
    displayName: "Anthropic Claude",
    category: "international",
    protocol: "anthropic",
    defaultBaseUrl: "https://api.anthropic.com/v1",
    defaultModel: "claude-sonnet-4-5-20250929",
  },
  {
    id: "gemini",
    displayName: "Google Gemini",
    category: "international",
    protocol: "gemini",
    defaultBaseUrl: "https://generativelanguage.googleapis.com/v1beta",
    defaultModel: "gemini-2.5-flash",
    hint: "Google AI Studio offers free tier",
  },
  {
    id: "openrouter",
    displayName: "OpenRouter",
    category: "international",
    protocol: "openai",
    defaultBaseUrl: "https://openrouter.ai/api/v1",
    defaultModel: "anthropic/claude-sonnet-4",
    hint: "One key for Claude, GPT, Gemini & more",
  },
  {
    id: "groq",
    displayName: "Groq",
    category: "international",
    protocol: "openai",
    defaultBaseUrl: "https://api.groq.com/openai/v1",
    defaultModel: "llama-3.3-70b-versatile",
  },
  {
    id: "xai",
    displayName: "xAI Grok",
    category: "international",
    protocol: "openai",
    defaultBaseUrl: "https://api.x.ai/v1",
    defaultModel: "grok-3-mini",
  },
];

const DOMESTIC_PRESETS: readonly LlmProviderPreset[] = domesticLlmPresets.map((p) => ({
  id: p.id,
  displayName: p.displayName,
  category: "domestic",
  protocol: "openai",
  defaultBaseUrl: p.defaultBaseUrl,
  defaultModel: p.defaultModel,
}));

const CUSTOM_PRESET: LlmProviderPreset = {
  id: "custom",
  displayName: "Custom (OpenAI-compatible HTTPS)",
  category: "custom",
  protocol: "openai",
  defaultBaseUrl: "",
  defaultModel: "gpt-4o-mini",
  hint: "Works with One-API, New-API, or any OpenAI-compatible HTTPS relay",
};

const ALL_PRESETS: readonly LlmProviderPreset[] = [
  ...INTERNATIONAL_PRESETS,
  ...DOMESTIC_PRESETS,
  CUSTOM_PRESET,
];

const PRESET_BY_ID = new Map<string, LlmProviderPreset>(ALL_PRESETS.map((p) => [p.id, p]));

const PROVIDER_ALIASES: Record<string, string> = {
  claude: "anthropic",
  google: "gemini",
  "google-gemini": "gemini",
  grok: "xai",
};

export function maskApiKey(key: string): string {
  const trimmed = key.trim();
  if (trimmed.length <= 8) return "****";
  return `${trimmed.slice(0, 3)}****${trimmed.slice(-4)}`;
}

/** Strict HTTPS + SSRF validation for user-supplied LLM API base URLs. */
export function assertSafeLlmBaseUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim().replace(/\/+$/, "");
  let parsed: URL;
  try {
    parsed = assertSafeWebhookUrl(trimmed, { allowLocalhost: false });
  } catch (err) {
    throw new AppError(err instanceof Error ? err.message : "Invalid API base URL.", 422);
  }
  if (parsed.protocol !== "https:") {
    throw new AppError("Custom LLM base URL must use https://.", 422);
  }
  return trimmed;
}

export function resolveProviderBaseUrl(
  provider: string,
  customBaseUrl?: string,
): {
  providerId: string;
  protocol: LlmProtocol;
  baseUrl: string;
  defaultModel: string;
} {
  const raw = provider.trim().toLowerCase();
  const normalized = PROVIDER_ALIASES[raw] ?? raw;
  const domestic = findDomesticLlmPreset(normalized);
  if (domestic) {
    return {
      providerId: domestic.id,
      protocol: "openai",
      baseUrl: customBaseUrl?.trim()
        ? assertSafeLlmBaseUrl(customBaseUrl)
        : domestic.defaultBaseUrl,
      defaultModel: domestic.defaultModel,
    };
  }
  const preset = PRESET_BY_ID.get(normalized);
  if (preset && preset.id !== "custom") {
    return {
      providerId: preset.id,
      protocol: preset.protocol,
      baseUrl: customBaseUrl?.trim() ? assertSafeLlmBaseUrl(customBaseUrl) : preset.defaultBaseUrl,
      defaultModel: preset.defaultModel,
    };
  }
  if (normalized === "custom") {
    if (!customBaseUrl?.trim()) {
      throw new AppError("Custom provider requires an HTTPS base URL.", 422);
    }
    return {
      providerId: "custom",
      protocol: "openai",
      baseUrl: assertSafeLlmBaseUrl(customBaseUrl),
      defaultModel: "gpt-4o-mini",
    };
  }
  throw new AppError(`Unsupported LLM provider "${provider}".`, 422);
}

/**
 * Per-owner encrypted BYOK (Bring Your Own Key) store, optional free trial token pool,
 * and per-user usage accounting.
 * - Admin accounts (and legacy "local-user") may use the server key without limits.
 * - Regular users get an isolated per-user free trial token pool (`FREE_TRIAL_TOKENS`,
 *   default 1,000,000 tokens in readConfig; `0` disables trial), and can switch to their
 *   own encrypted API key (international, domestic, or custom HTTPS) at any time.
 */
export class UserLlmService {
  private fallbackKeyPromise?: Promise<string>;
  constructor(
    private readonly db: Store,
    private readonly config: Config,
  ) {}

  private async encryptionKey(): Promise<string> {
    if (this.config.encryptionKey) return this.config.encryptionKey;
    this.fallbackKeyPromise ??= (async () => {
      await mkdir(this.config.dataDir, { recursive: true, mode: 0o700 });
      return readOrCreate(join(this.config.dataDir, "llm-vault-key"), () =>
        randomBytes(32).toString("base64"),
      );
    })();
    return this.fallbackKeyPromise;
  }

  async isAdminOwner(owner: string): Promise<boolean> {
    if (owner === "local-user") return true;
    const users = await this.db.list<{ userId: string; role: string; status: string }>(
      "system",
      "users",
    );
    return users.some((u) => u.userId === owner && u.role === "admin" && u.status === "active");
  }

  private presetsPayload(): LlmProviderPreset[] {
    return ALL_PRESETS.map((p) => ({ ...p }));
  }

  private async getPreferences(owner: string): Promise<UserLlmPreferences | null> {
    return this.db.get<UserLlmPreferences>(owner, "llm-settings", "preferences");
  }

  private computeTrial(
    prefs: UserLlmPreferences | null,
    usage: UserLlmUsage,
    canUseServerKey: boolean,
  ): FreeTrialStatus {
    const defaultTokenLimit = Math.max(0, this.config.freeTrialTokens ?? 0);
    const defaultRequestLimit = Math.max(0, this.config.freeTrialRequests ?? 0);
    const tokenLimit =
      typeof prefs?.trialTokenLimitOverride === "number"
        ? Math.max(0, prefs.trialTokenLimitOverride)
        : defaultTokenLimit;
    const requestLimit =
      typeof prefs?.trialRequestLimitOverride === "number"
        ? Math.max(0, prefs.trialRequestLimitOverride)
        : defaultRequestLimit;
    const tokensUsed = (usage.trialPromptTokens ?? 0) + (usage.trialCompletionTokens ?? 0);
    const requestsUsed = usage.trialRequests ?? 0;
    const tokensRemaining = Math.max(0, tokenLimit - tokensUsed);
    const enabled = !canUseServerKey && tokenLimit > 0 && Boolean(this.config.model);
    const tokenExhausted = tokenLimit > 0 && tokensUsed >= tokenLimit;
    const requestExhausted = requestLimit > 0 && requestsUsed >= requestLimit;
    const exhausted = enabled && (tokenExhausted || requestExhausted);
    return {
      enabled,
      active: enabled && !exhausted,
      exhausted,
      tokenLimit,
      tokensUsed,
      tokensRemaining,
      requestLimit,
      requestsUsed,
    };
  }

  async status(owner: string): Promise<UserLlmPublicStatus> {
    const [saved, prefs, usage, canUseServerKey] = await Promise.all([
      this.db.get<UserLlmRecord>(owner, "llm-settings", "default"),
      this.getPreferences(owner),
      this.getUsage(owner),
      this.isAdminOwner(owner),
    ]);
    const hasServerModel = Boolean(this.config.model);
    const trial = this.computeTrial(prefs, usage, canUseServerKey);
    const preferredMode = prefs?.preferredMode ?? null;
    const hasOwnKey = Boolean(saved);
    const needsOnboarding = !canUseServerKey && !hasOwnKey && !prefs?.onboardedAt;

    let source: UserLlmPublicStatus["source"] = "none";
    if (canUseServerKey) {
      if (saved && preferredMode !== "trial") source = "byok";
      else if (hasServerModel) source = "server";
    } else if (preferredMode === "trial") {
      if (trial.active) source = "trial";
      else if (saved) source = "byok";
    } else if (preferredMode === "byok") {
      if (saved) source = "byok";
    } else {
      if (saved) source = "byok";
      else if (trial.active) source = "trial";
    }

    const activePreset = saved ? PRESET_BY_ID.get(saved.provider) : undefined;
    return {
      configured: source !== "none",
      source,
      hasOwnKey,
      preferredMode,
      needsOnboarding,
      canUseServerKey,
      provider: saved?.provider ?? "deepseek",
      model: saved?.model ?? this.config.model?.split(/[/:]/)[1] ?? "deepseek-chat",
      baseUrl: saved ? (saved.baseUrl ?? activePreset?.defaultBaseUrl ?? "") : "",
      keyPreview: saved?.keyPreview ?? null,
      updatedAt: saved?.updatedAt ?? null,
      trial,
      presets: this.presetsPayload(),
    };
  }

  async setMode(owner: string, mode: LlmBillingMode): Promise<UserLlmPublicStatus> {
    const existing = await this.getPreferences(owner);
    const now = new Date().toISOString();
    const next: UserLlmPreferences = {
      id: "preferences",
      ...(existing ?? {}),
      preferredMode: mode,
      onboardedAt: existing?.onboardedAt ?? now,
      updatedAt: now,
    };
    await this.db.put(owner, "llm-settings", next);
    return this.status(owner);
  }

  async setAdminQuota(
    owner: string,
    input: { addTokens?: number; tokenLimit?: number | null; requestLimit?: number | null },
  ): Promise<UserLlmPublicStatus> {
    const existing = await this.getPreferences(owner);
    const usage = await this.getUsage(owner);
    const currentLimit =
      typeof existing?.trialTokenLimitOverride === "number"
        ? existing.trialTokenLimitOverride
        : Math.max(0, this.config.freeTrialTokens ?? 0);
    let nextTokenLimit: number | null | undefined = existing?.trialTokenLimitOverride;
    if (typeof input.addTokens === "number") {
      const used = (usage.trialPromptTokens ?? 0) + (usage.trialCompletionTokens ?? 0);
      // Topping up guarantees at least `used + addTokens` if current limit was already exhausted.
      nextTokenLimit = Math.max(currentLimit, used) + Math.max(0, Math.round(input.addTokens));
    } else if (input.tokenLimit !== undefined) {
      nextTokenLimit = input.tokenLimit === null ? null : Math.max(0, Math.round(input.tokenLimit));
    }
    const nextRequestLimit =
      input.requestLimit !== undefined
        ? input.requestLimit === null
          ? null
          : Math.max(0, Math.round(input.requestLimit))
        : existing?.trialRequestLimitOverride;

    const next: UserLlmPreferences = {
      id: "preferences",
      ...(existing ?? {}),
      trialTokenLimitOverride: nextTokenLimit,
      trialRequestLimitOverride: nextRequestLimit,
      updatedAt: new Date().toISOString(),
    };
    await this.db.put(owner, "llm-settings", next);
    return this.status(owner);
  }

  async save(
    owner: string,
    input: { provider: string; model?: string; baseUrl?: string; apiKey?: string },
  ): Promise<UserLlmPublicStatus> {
    const { providerId, baseUrl, defaultModel } = resolveProviderBaseUrl(
      input.provider,
      input.baseUrl,
    );
    const model = input.model?.trim() || defaultModel;
    if (model.length > 160) throw new AppError("Model ID is too long.", 422);

    const existing = await this.db.get<UserLlmRecord>(owner, "llm-settings", "default");
    const rawKey = input.apiKey?.trim();
    const encryptedApiKey = rawKey
      ? encryptSecret(rawKey, await this.encryptionKey())
      : existing?.encryptedApiKey;
    const keyPreview = rawKey ? maskApiKey(rawKey) : existing?.keyPreview;
    if (!encryptedApiKey || !keyPreview) {
      throw new AppError("API key is required.", 422);
    }

    const now = new Date().toISOString();
    const record: UserLlmRecord = {
      id: "default",
      provider: providerId,
      model,
      baseUrl: input.baseUrl?.trim() ? baseUrl : undefined,
      encryptedApiKey,
      keyPreview,
      updatedAt: now,
    };
    await this.db.put(owner, "llm-settings", record);

    // Saving a personal key activates BYOK mode and marks onboarding complete.
    const existingPrefs = await this.getPreferences(owner);
    await this.db.put(owner, "llm-settings", {
      id: "preferences",
      ...(existingPrefs ?? {}),
      preferredMode: "byok",
      onboardedAt: existingPrefs?.onboardedAt ?? now,
      updatedAt: now,
    } satisfies UserLlmPreferences);

    return this.status(owner);
  }

  async remove(owner: string): Promise<UserLlmPublicStatus> {
    await this.db.remove(owner, "llm-settings", "default");
    const existingPrefs = await this.getPreferences(owner);
    if (existingPrefs?.preferredMode === "byok") {
      await this.db.put(owner, "llm-settings", {
        ...existingPrefs,
        preferredMode: undefined,
        updatedAt: new Date().toISOString(),
      } satisfies UserLlmPreferences);
    }
    return this.status(owner);
  }

  async resolveForOwner(owner: string): Promise<ResolvedLlmTarget | null> {
    const [saved, prefs, usage, isAdmin] = await Promise.all([
      this.db.get<UserLlmRecord>(owner, "llm-settings", "default"),
      this.getPreferences(owner),
      this.getUsage(owner),
      this.isAdminOwner(owner),
    ]);

    const buildByok = async (rec: UserLlmRecord): Promise<ResolvedLlmTarget> => {
      const encKey = await this.encryptionKey();
      const apiKey = decryptSecret(rec.encryptedApiKey, encKey);
      const { protocol, baseUrl } = resolveProviderBaseUrl(rec.provider, rec.baseUrl);
      return {
        source: "byok",
        provider: rec.provider,
        modelSpec: `${rec.provider}/${rec.model}`,
        override: { protocol, modelId: rec.model, baseURL: baseUrl, apiKey },
      };
    };

    const buildServer = (source: "server" | "trial"): ResolvedLlmTarget | null => {
      if (!this.config.model) return null;
      const [provider = "openai"] = this.config.model.split(/[/:]/);
      return {
        source,
        provider,
        modelSpec: this.config.model,
      };
    };

    if (isAdmin) {
      if (saved && prefs?.preferredMode !== "trial") return buildByok(saved);
      return buildServer("server");
    }

    const trial = this.computeTrial(prefs, usage, false);
    if (prefs?.preferredMode === "trial") {
      if (trial.active) return buildServer("trial");
      if (saved) return buildByok(saved);
      return null;
    }
    if (prefs?.preferredMode === "byok") {
      return saved ? buildByok(saved) : null;
    }
    if (saved) return buildByok(saved);
    if (trial.active) return buildServer("trial");
    return null;
  }

  async testConnection(
    owner: string,
    input: { provider: string; model?: string; baseUrl?: string; apiKey?: string },
  ): Promise<{
    ok: boolean;
    status: number | string;
    modelsCount: number | null;
    latencyMs: number;
    note?: string;
  }> {
    const { protocol, baseUrl } = resolveProviderBaseUrl(input.provider, input.baseUrl);
    let apiKey = input.apiKey?.trim();
    if (!apiKey) {
      const saved = await this.db.get<UserLlmRecord>(owner, "llm-settings", "default");
      if (!saved) throw new AppError("Enter an API key first.", 422);
      apiKey = decryptSecret(saved.encryptedApiKey, await this.encryptionKey());
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 12_000);
    const t0 = Date.now();
    try {
      let url = `${baseUrl}/models`;
      const headers: Record<string, string> = {};
      if (protocol === "anthropic") {
        headers["x-api-key"] = apiKey;
        headers["anthropic-version"] = "2023-06-01";
      } else if (protocol === "gemini") {
        url = `${baseUrl}/models?key=${encodeURIComponent(apiKey)}`;
      } else {
        headers.Authorization = `Bearer ${apiKey}`;
      }
      const res = await fetch(url, {
        headers,
        redirect: "manual",
        signal: controller.signal,
      });
      const latencyMs = Date.now() - t0;
      if (res.ok) {
        const body = (await res.json().catch(() => null)) as {
          data?: unknown[];
          models?: unknown[];
        } | null;
        const count = Array.isArray(body?.data)
          ? body.data.length
          : Array.isArray(body?.models)
            ? body.models.length
            : null;
        return {
          ok: true,
          status: res.status,
          modelsCount: count,
          latencyMs,
        };
      }
      if (res.status === 404 || res.status === 405) {
        return {
          ok: true,
          status: res.status,
          modelsCount: null,
          latencyMs,
          note: "Endpoint reached; provider does not expose /models.",
        };
      }
      return { ok: false, status: res.status, modelsCount: null, latencyMs };
    } catch (err) {
      return {
        ok: false,
        status: err instanceof Error ? err.name : "FetchError",
        modelsCount: null,
        latencyMs: Date.now() - t0,
      };
    } finally {
      clearTimeout(timer);
    }
  }

  async recordUsage(
    owner: string,
    delta: {
      promptTokens?: number;
      completionTokens?: number;
      model?: string;
      source?: "byok" | "trial" | "server";
    },
  ): Promise<void> {
    const existing = await this.db.get<UserLlmUsage>(owner, "llm-usage", "summary");
    const addPrompt = Math.max(0, Math.round(delta.promptTokens ?? 0));
    const addCompletion = Math.max(0, Math.round(delta.completionTokens ?? 0));
    const isTrial = delta.source === "trial";
    const next: UserLlmUsage = {
      id: "summary",
      requests: (existing?.requests ?? 0) + 1,
      promptTokens: (existing?.promptTokens ?? 0) + addPrompt,
      completionTokens: (existing?.completionTokens ?? 0) + addCompletion,
      trialRequests: (existing?.trialRequests ?? 0) + (isTrial ? 1 : 0),
      trialPromptTokens: (existing?.trialPromptTokens ?? 0) + (isTrial ? addPrompt : 0),
      trialCompletionTokens: (existing?.trialCompletionTokens ?? 0) + (isTrial ? addCompletion : 0),
      lastModel: delta.model ?? existing?.lastModel,
      lastUsedAt: new Date().toISOString(),
    };
    await this.db.put(owner, "llm-usage", next);
  }

  async getUsage(owner: string): Promise<UserLlmUsage> {
    return (
      (await this.db.get<UserLlmUsage>(owner, "llm-usage", "summary")) ?? {
        id: "summary",
        requests: 0,
        promptTokens: 0,
        completionTokens: 0,
        trialRequests: 0,
        trialPromptTokens: 0,
        trialCompletionTokens: 0,
      }
    );
  }
}
