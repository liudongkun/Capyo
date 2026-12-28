import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { createApp } from "../apps/server/src/app.ts";
import type { Config } from "../apps/server/src/config.ts";
import { createStore } from "../apps/server/src/db.ts";
import { assertSafeLlmBaseUrl } from "../apps/server/src/llm/user-config.ts";

function makeConfig(dataDir: string): Config {
  return {
    mode: "sample",
    port: 8787,
    host: "127.0.0.1",
    publicUrl: "http://localhost:8787",
    dataDir,
    encryptionKey: randomBytes(32).toString("base64"),
    model: "deepseek/deepseek-chat",
    agentBackend: "model",
    allowSignup: true,
    googleRedirectUri: "http://localhost:8787/api/google/callback",
    allowedOrigins: ["http://localhost:8081"],
  };
}

test("BYOK Option A: admin falls back to server key, regular users must bring their own encrypted key", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "capymate-byok-"));
  const db = await createStore();
  t.after(async () => {
    await db.close();
    await rm(dir, { recursive: true, force: true });
  });

  const { app, agent, threads } = await createApp(db, makeConfig(dir));

  // Register first user (admin) and second user (regular member).
  const adminRes = await (
    await app.request("/api/auth/register", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ username: "boss", password: "password123", displayName: "Boss" }),
    })
  ).json();
  const memberRes = await (
    await app.request("/api/auth/register", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ username: "guest", password: "password456", displayName: "Guest" }),
    })
  ).json();

  // Admin can fall back to server key without configuring BYOK.
  const adminStatus = await (
    await app.request("/api/auth/llm-key", {
      headers: { Authorization: `Bearer ${adminRes.token}` },
    })
  ).json();
  assert.equal(adminStatus.source, "server");
  assert.equal(adminStatus.canUseServerKey, true);
  assert.equal(adminStatus.configured, true);

  // Regular member CANNOT fall back to server key and chat stream returns 400 byok_key_required.
  const memberStatus0 = await (
    await app.request("/api/auth/llm-key", {
      headers: { Authorization: `Bearer ${memberRes.token}` },
    })
  ).json();
  assert.equal(memberStatus0.source, "none");
  assert.equal(memberStatus0.canUseServerKey, false);
  assert.equal(memberStatus0.configured, false);
  assert.equal(await agent.userLlm.resolveForOwner(memberRes.user.userId), null);

  const blockedChat = await app.request("/api/chat/stream", {
    method: "POST",
    headers: {
      Authorization: `Bearer ${memberRes.token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      threadId: "t1",
      runId: "r1",
      messages: [{ id: "m1", role: "user", content: "hello" }],
      tools: [],
      context: [],
      state: {},
    }),
  });
  assert.equal(blockedChat.status, 400);
  assert.equal((await blockedChat.json()).code, "byok_key_required");

  // Save member's own BYOK key (plaintext must NEVER be stored or returned).
  const secretKey = "sk-member-secret-9876543210abcdef";
  const saveRes = await app.request("/api/auth/llm-key", {
    method: "PUT",
    headers: {
      Authorization: `Bearer ${memberRes.token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ provider: "deepseek", model: "deepseek-chat", apiKey: secretKey }),
  });
  assert.equal(saveRes.status, 200);
  const saveBody = await saveRes.json();
  assert.equal(saveBody.source, "byok");
  assert.equal(saveBody.keyPreview, "sk-****cdef");
  assert.equal(JSON.stringify(saveBody).includes(secretKey), false);

  const rawRow = await db.get<{ encryptedApiKey: string }>(
    memberRes.user.userId,
    "llm-settings",
    "default",
  );
  assert.ok(rawRow?.encryptedApiKey.startsWith("v1."));
  assert.equal(rawRow?.encryptedApiKey.includes(secretKey), false);

  // Updating model without resending apiKey preserves existing encrypted key.
  const patchRes = await (
    await app.request("/api/auth/llm-key", {
      method: "PUT",
      headers: {
        Authorization: `Bearer ${memberRes.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ provider: "qwen", model: "qwen-plus" }),
    })
  ).json();
  assert.equal(patchRes.provider, "qwen");
  assert.equal(patchRes.model, "qwen-plus");
  assert.equal(patchRes.keyPreview, "sk-****cdef");

  // Resolver returns member's decrypted BYOK override (not server key).
  const resolved = await agent.userLlm.resolveForOwner(memberRes.user.userId);
  assert.equal(resolved?.source, "byok");
  assert.equal(resolved?.override?.apiKey, secretKey);
  assert.equal(resolved?.override?.modelId, "qwen-plus");

  // Populate non-sensitive activity stats and verify admin dashboard sees counts (no secrets).
  await threads.ensureMainThread(memberRes.user.userId);
  await agent.userLlm.recordUsage(memberRes.user.userId, {
    promptTokens: 120,
    completionTokens: 80,
    model: "qwen/qwen-plus",
  });

  const adminUsersRes = await app.request("/api/admin/users", {
    headers: { Authorization: `Bearer ${adminRes.token}` },
  });
  assert.equal(adminUsersRes.status, 200);
  const adminUsersText = await adminUsersRes.text();
  assert.equal(adminUsersText.includes(secretKey), false);
  const { users } = JSON.parse(adminUsersText) as {
    users: Array<{
      username: string;
      stats: {
        threads: number;
        hasOwnKey: boolean;
        llmProvider: string | null;
        requests: number;
        promptTokens: number;
        completionTokens: number;
      };
    }>;
  };
  const guest = users.find((u) => u.username === "guest");
  assert.ok(guest);
  assert.equal(guest.stats.hasOwnKey, true);
  assert.equal(guest.stats.llmProvider, "qwen");
  assert.ok(guest.stats.threads >= 1);
  assert.equal(guest.stats.requests, 1);
  assert.equal(guest.stats.promptTokens, 120);
  assert.equal(guest.stats.completionTokens, 80);

  // Removing member's key reverts to none (never falls back to server key).
  const delRes = await (
    await app.request("/api/auth/llm-key", {
      method: "DELETE",
      headers: { Authorization: `Bearer ${memberRes.token}` },
    })
  ).json();
  assert.equal(delRes.source, "none");
  assert.equal(await agent.userLlm.resolveForOwner(memberRes.user.userId), null);
});

test("assertSafeLlmBaseUrl enforces HTTPS and blocks SSRF targets", () => {
  assert.equal(assertSafeLlmBaseUrl("https://api.deepseek.com/v1/"), "https://api.deepseek.com/v1");
  assert.throws(() => assertSafeLlmBaseUrl("http://api.deepseek.com/v1"), /https/);
  assert.throws(() => assertSafeLlmBaseUrl("https://localhost:8080/v1"), /SSRF/);
  assert.throws(() => assertSafeLlmBaseUrl("https://127.0.0.1/v1"), /SSRF/);
  assert.throws(() => assertSafeLlmBaseUrl("https://192.168.1.1/v1"), /SSRF/);
  assert.throws(() => assertSafeLlmBaseUrl("https://169.254.169.254/latest/meta-data"), /SSRF/);
});

test("Free trial 1M token pool (unlimited turns), per-user isolation, global native protocols, and admin top-up", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "capymate-trial-"));
  const db = await createStore();
  t.after(async () => {
    await db.close();
    await rm(dir, { recursive: true, force: true });
  });

  const { app, agent } = await createApp(db, {
    ...makeConfig(dir),
    freeTrialTokens: 1_000_000,
    freeTrialRequests: 0,
  });

  const adminRes = await (
    await app.request("/api/auth/register", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ username: "admin1", password: "password123", displayName: "Admin" }),
    })
  ).json();
  const momRes = await (
    await app.request("/api/auth/register", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ username: "mom", password: "password456", displayName: "Mom" }),
    })
  ).json();
  const dadRes = await (
    await app.request("/api/auth/register", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ username: "dad", password: "password789", displayName: "Dad" }),
    })
  ).json();

  // Brand-new regular user starts with 1M free tokens, unlimited turns, and onboarding prompt enabled.
  const momInit = await (
    await app.request("/api/auth/llm-key", {
      headers: { Authorization: `Bearer ${momRes.token}` },
    })
  ).json();
  assert.equal(momInit.source, "trial");
  assert.equal(momInit.needsOnboarding, true);
  assert.equal(momInit.trial.tokenLimit, 1_000_000);
  assert.equal(momInit.trial.requestLimit, 0);
  assert.equal(momInit.trial.active, true);
  assert.equal(momInit.trial.exhausted, false);

  const presetIds = momInit.presets.map((p: { id: string }) => p.id);
  for (const id of [
    "openai",
    "anthropic",
    "gemini",
    "openrouter",
    "groq",
    "xai",
    "deepseek",
    "custom",
  ]) {
    assert.ok(presetIds.includes(id), `missing preset ${id}`);
  }

  // Choosing free trial clears onboarding flag.
  const afterMode = await (
    await app.request("/api/auth/llm-mode", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${momRes.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ mode: "trial" }),
    })
  ).json();
  assert.equal(afterMode.needsOnboarding, false);
  assert.equal(afterMode.source, "trial");
  assert.equal((await agent.userLlm.resolveForOwner(momRes.user.userId))?.source, "trial");

  // Debit mom's trial tokens across chat + subagent; dad stays completely isolated.
  await agent.userLlm.recordUsage(momRes.user.userId, {
    promptTokens: 600_000,
    completionTokens: 400_000,
    model: "deepseek/deepseek-chat",
    source: "trial",
  });
  const dadStatus = await agent.userLlm.status(dadRes.user.userId);
  assert.equal(dadStatus.trial.tokensUsed, 0);
  assert.equal(dadStatus.trial.tokensRemaining, 1_000_000);

  // Mom's 1M free quota is now exhausted -> resolver returns null and /api/chat/stream returns 402.
  assert.equal(await agent.userLlm.resolveForOwner(momRes.user.userId), null);
  const exhaustedChat = await app.request("/api/chat/stream", {
    method: "POST",
    headers: {
      Authorization: `Bearer ${momRes.token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      threadId: "t-mom",
      runId: "r-mom",
      messages: [{ id: "m1", role: "user", content: "hi" }],
      tools: [],
      context: [],
      state: {},
    }),
  });
  assert.equal(exhaustedChat.status, 402);
  const exhaustedJson = await exhaustedChat.json();
  assert.equal(exhaustedJson.code, "free_quota_exhausted");
  assert.equal(exhaustedJson.trial.tokensUsed, 1_000_000);

  // Regular user cannot modify quota (403); admin can top up +1M for family in one click!
  const forbiddenQuota = await app.request("/api/admin/users/mom/quota", {
    method: "PATCH",
    headers: {
      Authorization: `Bearer ${momRes.token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ addTokens: 1_000_000 }),
  });
  assert.equal(forbiddenQuota.status, 403);

  const topUp = await (
    await app.request("/api/admin/users/mom/quota", {
      method: "PATCH",
      headers: {
        Authorization: `Bearer ${adminRes.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ addTokens: 1_000_000 }),
    })
  ).json();
  assert.equal(topUp.status.trial.tokenLimit, 2_000_000);
  assert.equal(topUp.status.trial.tokensRemaining, 1_000_000);
  assert.equal((await agent.userLlm.resolveForOwner(momRes.user.userId))?.source, "trial");

  // International native protocols: Claude (anthropic) and Google Gemini (gemini) resolve natively,
  // and BYOK usage never burns free trial tokens!
  await app.request("/api/auth/llm-key", {
    method: "PUT",
    headers: {
      Authorization: `Bearer ${dadRes.token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      provider: "anthropic",
      model: "claude-sonnet-4-5-20250929",
      apiKey: "sk-ant-secret-1234567890",
    }),
  });
  const claudeTarget = await agent.userLlm.resolveForOwner(dadRes.user.userId);
  assert.equal(claudeTarget?.source, "byok");
  assert.equal(claudeTarget?.override?.protocol, "anthropic");

  await agent.userLlm.recordUsage(dadRes.user.userId, {
    promptTokens: 50_000,
    completionTokens: 10_000,
    model: "anthropic/claude-sonnet-4-5-20250929",
    source: "byok",
  });
  assert.equal((await agent.userLlm.status(dadRes.user.userId)).trial.tokensUsed, 0);

  await app.request("/api/auth/llm-key", {
    method: "PUT",
    headers: {
      Authorization: `Bearer ${dadRes.token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      provider: "gemini",
      model: "gemini-2.5-flash",
      apiKey: "AIzaSyMockGeminiSecretKey9999",
    }),
  });
  const geminiTarget = await agent.userLlm.resolveForOwner(dadRes.user.userId);
  assert.equal(geminiTarget?.override?.protocol, "gemini");

  // Admin can zero out dad's free quota; removing dad's key then leaves dad with source="none".
  await app.request("/api/admin/users/dad/quota", {
    method: "PATCH",
    headers: {
      Authorization: `Bearer ${adminRes.token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ tokenLimit: 0 }),
  });
  const afterDel = await (
    await app.request("/api/auth/llm-key", {
      method: "DELETE",
      headers: { Authorization: `Bearer ${dadRes.token}` },
    })
  ).json();
  assert.equal(afterDel.source, "none");
  assert.equal(await agent.userLlm.resolveForOwner(dadRes.user.userId), null);
});
