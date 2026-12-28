import { KeyRound, Sparkles, X } from "lucide-react-native";
import { useEffect, useState } from "react";
import { Modal, Pressable, ScrollView, Text, View } from "react-native";
import { t, useLanguage } from "./i18n";
import { useTheme } from "./theme";
import { Button, colors, Field, s } from "./ui";
import { useWorkspace } from "./workspace";

export interface LlmProviderPreset {
  id: string;
  displayName: string;
  category: "international" | "domestic" | "custom";
  protocol: "openai" | "anthropic" | "gemini";
  defaultBaseUrl: string;
  defaultModel: string;
  hint?: string;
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

export interface UserLlmStatus {
  configured: boolean;
  source: "byok" | "trial" | "server" | "none";
  hasOwnKey: boolean;
  preferredMode: "trial" | "byok" | null;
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

export function formatTokenCount(n: number): string {
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(n % 1_000_000 === 0 ? 0 : 2)}M`;
  if (n >= 10_000) return `${(n / 1_000).toFixed(1)}K`;
  return String(Math.max(0, Math.round(n)));
}

const SHORT_LABELS: Record<string, string> = {
  openai: "OpenAI",
  anthropic: "Claude",
  gemini: "Gemini",
  openrouter: "OpenRouter",
  groq: "Groq",
  xai: "xAI Grok",
  deepseek: "DeepSeek",
  qwen: "通义千问",
  doubao: "火山豆包",
  zhipu: "智谱 GLM",
  moonshot: "Kimi",
  siliconflow: "硅基流动",
  custom: "自定义 HTTPS",
};

export function ProviderPresetPicker({
  presets,
  selectedId,
  onSelect,
}: {
  presets: LlmProviderPreset[];
  selectedId: string;
  onSelect: (preset: LlmProviderPreset) => void;
}) {
  useLanguage();
  const theme = useTheme();
  const groups: Array<{
    key: LlmProviderPreset["category"];
    label: string;
    items: LlmProviderPreset[];
  }> = [
    {
      key: "international" as const,
      label: t("International providers"),
      items: presets.filter((p) => p.category === "international"),
    },
    {
      key: "domestic" as const,
      label: t("Domestic providers"),
      items: presets.filter((p) => p.category === "domestic"),
    },
    {
      key: "custom" as const,
      label: t("Universal / Relay"),
      items: presets.filter((p) => p.category === "custom"),
    },
  ].filter((g) => g.items.length > 0);

  return (
    <View style={{ gap: 8 }}>
      {groups.map((group) => (
        <View key={group.key} style={{ gap: 5 }}>
          <Text style={{ fontSize: 11, fontWeight: "600", color: theme.muted }}>{group.label}</Text>
          <View style={[s.row, { flexWrap: "wrap", gap: 6 }]}>
            {group.items.map((p) => {
              const selected = selectedId === p.id;
              return (
                <Pressable
                  key={p.id}
                  accessibilityRole="button"
                  onPress={() => onSelect(p)}
                  style={{
                    paddingHorizontal: 10,
                    paddingVertical: 5,
                    borderRadius: 12,
                    backgroundColor: selected ? theme.active : theme.surface,
                    borderWidth: 1,
                    borderColor: selected ? colors.blueDark : theme.line,
                  }}
                >
                  <Text
                    style={{
                      fontSize: 12,
                      fontWeight: selected ? "600" : "500",
                      color: selected ? theme.text : theme.muted,
                    }}
                  >
                    {SHORT_LABELS[p.id] ?? p.displayName}
                  </Text>
                </Pressable>
              );
            })}
          </View>
        </View>
      ))}
    </View>
  );
}

/**
 * First-login welcome modal for newly registered regular users.
 * Lets them pick either the built-in free token trial (default 1M tokens) or
 * configure their own encrypted API key across international, domestic, or custom HTTPS gateways.
 */
export function LlmWelcomeModal({
  visible,
  status,
  onClose,
  onCompleted,
}: {
  visible: boolean;
  status: UserLlmStatus | null;
  onClose: () => void;
  onCompleted: (next: UserLlmStatus) => void;
}) {
  useLanguage();
  const theme = useTheme();
  const { api, notify } = useWorkspace();
  const [step, setStep] = useState<"choose" | "byok">("choose");
  const [provider, setProvider] = useState("deepseek");
  const [model, setModel] = useState("deepseek-chat");
  const [baseUrl, setBaseUrl] = useState("");
  const [apiKey, setApiKey] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [testResult, setTestResult] = useState("");

  useEffect(() => {
    if (visible) {
      setStep(status?.trial.active ? "choose" : "byok");
      setError("");
      setTestResult("");
    }
  }, [visible, status?.trial.active]);

  if (!status) return null;

  const selectedPreset = status.presets.find((p) => p.id === provider);

  async function chooseFreeTrial() {
    setBusy(true);
    setError("");
    try {
      const next = await api.request<UserLlmStatus>("/api/auth/llm-mode", { mode: "trial" });
      onCompleted(next);
      notify(t("Free trial activated. You can switch to your own API key anytime in Settings."));
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  async function testKey() {
    setBusy(true);
    setError("");
    setTestResult("");
    try {
      const res = await api.request<{
        ok: boolean;
        status: number | string;
        modelsCount: number | null;
        latencyMs: number;
      }>("/api/auth/llm-key/test", {
        provider,
        model: model.trim() || undefined,
        baseUrl: baseUrl.trim() || undefined,
        apiKey: apiKey.trim() || undefined,
      });
      setTestResult(
        res.ok
          ? `${t("Connected")} · HTTP ${res.status} · ${res.latencyMs}ms${res.modelsCount !== null ? ` · ${res.modelsCount} models` : ""}`
          : `${t("Connection failed")} · ${String(res.status)} (${res.latencyMs}ms)`,
      );
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  async function saveKey() {
    setBusy(true);
    setError("");
    try {
      const next = await api.request<UserLlmStatus>(
        "/api/auth/llm-key",
        {
          provider,
          model: model.trim() || undefined,
          baseUrl: baseUrl.trim() || undefined,
          apiKey: apiKey.trim() || undefined,
        },
        "PUT",
      );
      setApiKey("");
      onCompleted(next);
      notify(t("API key saved securely."));
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Modal visible={visible} transparent animationType="fade" onRequestClose={onClose}>
      <Pressable
        onPress={onClose}
        style={{
          flex: 1,
          backgroundColor: "rgba(17,25,28,0.34)",
          justifyContent: "center",
          alignItems: "center",
          padding: 20,
        }}
      >
        <Pressable
          onPress={() => {}}
          style={{
            width: "100%",
            maxWidth: 560,
            maxHeight: "90%",
            borderRadius: 24,
            backgroundColor: theme.surface,
            borderWidth: 1,
            borderColor: theme.line,
            overflow: "hidden",
            shadowColor: "#11191C",
            shadowOffset: { width: 0, height: 18 },
            shadowOpacity: theme.isDark ? 0.45 : 0.16,
            shadowRadius: 42,
            elevation: 8,
          }}
        >
          <View
            style={[
              s.between,
              {
                paddingHorizontal: 22,
                paddingTop: 20,
                paddingBottom: 14,
                borderBottomWidth: 1,
                borderBottomColor: theme.line,
              },
            ]}
          >
            <View style={{ gap: 2, flex: 1 }}>
              <Text style={{ fontSize: 18, fontWeight: "700", color: theme.text }}>
                {t("Choose your AI model access")}
              </Text>
              <Text style={[s.small, { color: theme.muted }]}>
                {t("Your data, memory and API key are strictly isolated to your own account.")}
              </Text>
            </View>
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={t("Close")}
              onPress={onClose}
              style={{ padding: 6 }}
            >
              <X size={18} color={theme.muted} />
            </Pressable>
          </View>

          <ScrollView
            contentContainerStyle={{ padding: 22, gap: 14 }}
            keyboardShouldPersistTaps="handled"
          >
            {!!error && (
              <Text style={[s.small, { color: colors.danger, fontWeight: "500" }]}>{error}</Text>
            )}

            {status.trial.active && (
              <View
                style={{
                  backgroundColor: theme.subtle,
                  borderRadius: 16,
                  padding: 16,
                  gap: 8,
                  borderWidth: 1,
                  borderColor: step === "choose" ? colors.blueDark : theme.line,
                }}
              >
                <View style={[s.row, { gap: 8 }]}>
                  <Sparkles size={17} color={colors.blueDark} />
                  <Text style={{ fontSize: 15, fontWeight: "700", color: theme.text }}>
                    {t("Start with {0} free tokens", {
                      0: formatTokenCount(status.trial.tokenLimit),
                    })}
                  </Text>
                </View>
                <Text style={[s.small, { color: theme.muted, lineHeight: 19 }]}>
                  {t(
                    "No API key needed yet. Unlimited turns within your free token pool (supports chat & background subagents). Switch to your own API key anytime in Settings → Account.",
                  )}
                </Text>
                <Button
                  small
                  primary
                  disabled={busy}
                  onPress={() => void chooseFreeTrial()}
                  style={{ alignSelf: "flex-start", marginTop: 2 }}
                >
                  {t("Use free trial now")}
                </Button>
              </View>
            )}

            <View
              style={{
                backgroundColor: theme.subtle,
                borderRadius: 16,
                padding: 16,
                gap: 10,
                borderWidth: 1,
                borderColor: step === "byok" ? colors.blueDark : theme.line,
              }}
            >
              <View style={s.between}>
                <View style={[s.row, { gap: 8, flex: 1 }]}>
                  <KeyRound size={16} color={theme.text} />
                  <Text style={{ fontSize: 15, fontWeight: "700", color: theme.text }}>
                    {t("Bring your own API key (unlimited)")}
                  </Text>
                </View>
                {step === "choose" && (
                  <Button small onPress={() => setStep("byok")}>
                    {t("Configure key")}
                  </Button>
                )}
              </View>
              <Text style={[s.small, { color: theme.muted, lineHeight: 19 }]}>
                {t(
                  "Supports OpenAI, native Claude & Gemini, OpenRouter, Groq, xAI, DeepSeek, Qwen, Doubao, Zhipu, Kimi, SiliconFlow, and any OpenAI-compatible HTTPS relay.",
                )}
              </Text>

              {step === "byok" && (
                <View style={{ gap: 10, marginTop: 2 }}>
                  <ProviderPresetPicker
                    presets={status.presets}
                    selectedId={provider}
                    onSelect={(p) => {
                      setProvider(p.id);
                      if (p.defaultModel) setModel(p.defaultModel);
                      if (p.id !== "custom") setBaseUrl("");
                      setTestResult("");
                    }}
                  />
                  {!!selectedPreset?.hint && (
                    <Text style={[s.small, { color: colors.blueDark }]}>
                      {t(selectedPreset.hint)}
                    </Text>
                  )}
                  <Field
                    label={t("Model ID")}
                    value={model}
                    onChangeText={setModel}
                    autoCapitalize="none"
                    autoCorrect={false}
                    placeholder={selectedPreset?.defaultModel || "deepseek-chat"}
                  />
                  <Field
                    label={
                      provider === "custom"
                        ? t("HTTPS base URL")
                        : t("Custom HTTPS base URL (optional)")
                    }
                    value={baseUrl}
                    onChangeText={setBaseUrl}
                    autoCapitalize="none"
                    autoCorrect={false}
                    placeholder={selectedPreset?.defaultBaseUrl || "https://api.example.com/v1"}
                  />
                  <Field
                    label={t("API key")}
                    value={apiKey}
                    onChangeText={setApiKey}
                    secureTextEntry
                    autoCapitalize="none"
                    autoCorrect={false}
                    placeholder="sk-..."
                  />
                  {!!testResult && (
                    <Text style={[s.small, { color: theme.text }]}>{testResult}</Text>
                  )}
                  <View style={[s.row, { gap: 8, flexWrap: "wrap" }]}>
                    <Button
                      small
                      primary
                      disabled={busy || !apiKey.trim()}
                      onPress={() => void saveKey()}
                    >
                      {t("Save & start")}
                    </Button>
                    <Button small disabled={busy || !apiKey.trim()} onPress={() => void testKey()}>
                      {t("Test connection")}
                    </Button>
                  </View>
                </View>
              )}
            </View>
          </ScrollView>
        </Pressable>
      </Pressable>
    </Modal>
  );
}
