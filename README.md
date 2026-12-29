# Capyo — Your personal AI butler, always on call

<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./docs/assets/banner-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="./docs/assets/banner-light.png" />
  <img src="./docs/assets/banner-light.png" alt="Capyo — Stay calm. Get it done." width="100%" />
</picture>

<br />
<br />

[![live](https://img.shields.io/badge/live-capyo.dev-16A34A?style=flat-square)](https://capyo.dev)
[![node](https://img.shields.io/badge/node-%3E%3D24.0.0-3B82F6?style=flat-square)](https://nodejs.org)
[![license](https://img.shields.io/badge/license-MIT-EAB308?style=flat-square)](./LICENSE)
[![models](https://img.shields.io/badge/models-13%2B%20providers-6366F1?style=flat-square)](#global-models--byok)
[![self-hosted](https://img.shields.io/badge/deploy-self--hosted%20%7C%20cloud-0F172A?style=flat-square)](#quick-start)

<br />

**English** · [简体中文](./README.zh-CN.md) · [Upstream OpenFuse](./README.upstream.md)

<br />

<a href="https://capyo.dev"><img src="https://img.shields.io/badge/TRY%20CAPYO.DEV-2563EB?style=for-the-badge" alt="Try capyo.dev" height="34" /></a>&nbsp;
<a href="#quick-start"><img src="https://img.shields.io/badge/QUICK%20START-5865F2?style=for-the-badge" alt="Quick Start" height="34" /></a>&nbsp;
<a href="https://capyo.dev/eval-dashboard"><img src="https://img.shields.io/badge/EVAL%20DASHBOARD-111827?style=for-the-badge" alt="Eval Dashboard" height="34" /></a>

</div>

<br />

Capyo is an open-source personal AI butler that runs live at **[capyo.dev](https://capyo.dev)** or on your own hardware, with native Web and iOS apps. Unlike stateless chatboxes that stop the moment you close a tab, Capyo remembers your preferences (`SOUL.md` & `MEMORY.md`), spawns isolated background subagents with live context forks, runs deterministic 0-token schedules, and only interrupts you when something actually deserves your attention.

**Yours, with no catch.** Every account has strict per-user isolation for threads, memory, tasks, files, and `AES-256-GCM` encrypted credentials. New sign-ups start with **1,000,000 free trial tokens** (unlimited turns) out of the box, and you can switch to your own API key anytime across **13+ global and domestic providers** — OpenAI, native Claude & Gemini, OpenRouter, Groq, xAI, DeepSeek, Qwen, Doubao, Zhipu GLM, Kimi, SiliconFlow, or any OpenAI-compatible HTTPS relay. High-risk actions like sending mail or changing calendar events are enforced by code-level approval gates and optimistic version guards (`409`).

**Built on OpenFuse, engineered for production.** Capyo is an MIT-licensed fork of [CopilotKit/openfuse](https://github.com/CopilotKit/openfuse) rebuilt around a thin Hono `streamSSE` runtime (-36.3% web bundle), a three-layer shared agent loop (`@tanstack/ai`), streaming fan-in with read-only main-brain verification, an optional Obsidian-compatible LLM Wiki, and a 10-state reactive plush companion. See the full diff from upstream in [CHANGES_FROM_UPSTREAM.zh-CN.md](./docs/CHANGES_FROM_UPSTREAM.zh-CN.md).

<br />

<div align="center">
  <img src="./docs/assets/showcase-en.png" alt="Capyo workspace with streaming fan-in, companion memory panel, and background subagent harness" width="100%" />
</div>

<br />

## Live Companion & Global Models

<a id="global-models--byok"></a>

- **10-State Reactive Companion**: Capyo reflects real runtime signals across every header and panel — `working` (glasses + laptop), `listening` (voice mic), `thinking` (pre-token reasoning), `searching` (magnifying glass on web/mail/wiki lookups), `creating` (streaming output & space builder), `celebrate` (task just finished), `resting` (awaiting review / post-task tea), `error` (friendly fallback), `sleeping` (offline / 15-min idle), and `idle`.
- **1,000,000 Free Trial Tokens + Global BYOK**: Try immediately with zero key setup, or configure your own encrypted key in **Settings → Account**. Native SDK adapters handle OpenAI, Anthropic Claude, and Google Gemini directly alongside OpenRouter, Groq, xAI, DeepSeek, Qwen, Doubao, Zhipu, Kimi, SiliconFlow, and custom HTTPS relays.
- **Persistent Memory & LLM Wiki**: Separates long-term persona (`SOUL.md`), structured facts (`MEMORY.md`), episodic summaries, and an optional Obsidian-compatible bidirectional Wiki.

<br />

## Quick Start

Run locally with **Node 24 + pnpm 11.19.0**, deploy via **Docker Compose**, or host on cloud PostgreSQL (Neon) + Redis (Upstash) + Cloudflare Tunnel.

### Local Development

```bash
git clone https://github.com/liudongkun/Capyo.git
cd Capyo
cp .env.example .env
pnpm install --frozen-lockfile

# Terminal 1: API server + background task loop (:8787)
pnpm dev

# Terminal 2: Web client (:8081)
pnpm dev:web
```

### Docker Compose (Single-Port Production)

```bash
EXPO_PUBLIC_API_URL=same-origin pnpm build:web
cp .env.docker.example .env
docker compose up -d --build
```

> For managed Postgres/Redis (e.g. Neon + Upstash), configure `DATABASE_URL`, `DIRECT_URL`, and `REDIS_URL` in `.env`, then run `pnpm db:migrate` and `pnpm db:check`. Single-port web hosting (`WEB_DIST_DIR=apps/mobile/dist/web`) and `FREE_TRIAL_TOKENS=1000000` work out of the box.

<br />

## Three-Layer Loop Architecture

Capyo runs **1 shared loop kernel (`@tanstack/ai` + `engine/loop/core.ts`)**, **2 safety rails (interactive chat rail / durable background task rail)**, and **7 declarative subagent profiles** nested across three time horizons:

```mermaid
flowchart TB
  User["Web / iOS (Expo React Native)<br/>Native Hono streamSSE · Multi-Account Isolation · AES-256-GCM BYOK"]

  subgraph Core["Capyo Server (Node 24 · Hono · Shared Loop Kernel)"]
    L1["Layer 1 · Chat Loop (sec–min)<br/>96K atomic compaction · Prefix KV-Cache · Doom-loop circuit breaker"]
    L2["Layer 2 · Subagent Loop (min–hr)<br/>spawn + forkSnapshot · 7 role runtime tool guards · depth <= 2 · Completion gate"]
    L3["Layer 3 · Life Loop (hr–day)<br/>Durable TaskWorker leases · 0-Token schedules · Proactive triage"]
    FanIn["Read-Only Main-Brain Review (reviewHandoff) + Streaming Fan-In<br/>Verifies evidence & freshness · Deterministic HandoffCard fallback"]
    Gov["Governance & Connectors<br/>4-tier policy · resourceGuard (409) · T3 approvals · IMAP/SMTP · Webhooks"]
  end

  Store[("Neon PostgreSQL (pgvector) / PGlite<br/>+ Upstash Redis (Locks / Lua Rate Limit)")]
  LLM["13+ Model Providers<br/>OpenAI · Claude · Gemini · OpenRouter · DeepSeek · Qwen · Doubao · Custom HTTPS"]

  User <--> L1
  L1 -->|"delegate_task / control_task / reply_task"| L2
  L2 -->|"finish_task evidence gate"| FanIn
  L3 -->|"cron wakeup / proactive triage"| FanIn
  FanIn --> L1
  L1 & L2 & L3 <--> Gov
  L1 & L2 & L3 <--> Store
  L1 & L2 & L3 & FanIn --> LLM
```

<br />

## Engineering Benchmarks & Verification

<details>
<summary><b>Measured Metrics & Live /eval-dashboard Preview</b></summary>

<br />

<div align="center">
<img src="./docs/assets/eval-live-table.png" alt="Capyo Eval Dashboard · Live streaming & LLM-as-a-Judge table" width="100%" />
<sub>Live <code>deepseek-chat</code> 5-turn streaming benchmark (reschedule / entity exception / global fallback / conflict detection / T3 approval guard) · 5/5 PASS · Judge 5.0/5</sub>
</div>

<br />

| Area | Metric | Measured Result | Notes |
| :--- | :--- | :--- | :--- |
| **End-to-End Baseline** | Personal butler core benchmark | **10 / 10 (0 gaps)** | Upgraded from upstream 5/10 |
| **Memory & Compaction** | Holdout recall / 50-memory token cost | **8 / 8 · -87.6%** | **0** stale memory leaks |
| **Long Context** | 24-turn compaction / tool-boundary fuzz | **16,801 → 966 (-94.3%)** | **500 / 500** fuzz boundaries clean |
| **Prefix KV-Cache** | Live DeepSeek cold-start hit rate | **0% → 77.6% / 75.2%** | Static prefix + dynamic `<turn_context>` |
| **Proactive Triage** | Event recall / noise suppression | **100% (5/5) · -64.3%** | HMAC signing **5/5** · SSRF guard **4/4** |
| **Streaming Latency** | TTFT P50 / TPOT P50 / TPS | **267 ms / 6.2 ms/tok / 172.1 tok/s** | 15 live streaming samples |
| **Safety & Stability** | Pass^3 / Judge faithfulness / Red-team | **100% · 5.0/5 · 8/8** | 6 live FC + 2 live red-team probes |
| **Client Footprint** | Web production JS bundle | **5.32 MB → 3.39 MB (-36.3%)** | Removed 6 cloud runtime dependencies |

Sanitized benchmark snapshots live in [docs/evals/](./docs/evals/).

</details>

<details>
<summary><b>Reproduce Tests & Offline Evals</b></summary>

<br />

```bash
pnpm typecheck && pnpm lint

# Core 3-layer loop, multi-tenant BYOK, compaction, KV-Cache & API regression
node --import tsx --import ./tests/setup.ts --test \
  tests/three-layer-loop.test.ts \
  tests/byok-and-admin.test.ts \
  tests/multi-user-auth.test.ts \
  tests/compaction-memory.test.ts \
  tests/temporal-kvcache.test.ts \
  tests/redis-and-pg.test.ts \
  tests/agent-api.test.ts \
  tests/workflows.test.ts

# Offline eval suites
node --import tsx --import ./tests/setup.ts tests/evals/personal-assistant-baseline.ts
node --import tsx --import ./tests/setup.ts tests/evals/compaction-eval.ts
node --import tsx --import ./tests/setup.ts tests/evals/temporal-kvcache-eval.ts
node --import tsx --import ./tests/setup.ts tests/evals/governance-eval.ts
node --import tsx --import ./tests/setup.ts tests/evals/proactive-e2e-eval.ts
```

</details>

<details>
<summary><b>Key Engineering Trade-offs</b></summary>

<br />

1. **Direct Hono `streamSSE` over cloud chat SDKs**: Eliminated batched proxy hops, dropping first-token latency to ~400 ms and cutting web bundle size by **36.3%**.
2. **Atomic tool-pair compaction**: Solved 400 API errors caused by slicing between `tool_calls` and `tool` messages via `alignCutToToolBoundary`, verified across 500 deterministic fuzz cuts.
3. **KV-Cache-preserving subagent forks**: `spawn` forks the active compacted snapshot without inheriting privileges; `coordinator → leaf` preserves identical `tools` + `system` prefixes while `wrapToolsWithGuard` blocks unauthorized tool calls at execution time.
4. **Streaming fan-in with main-brain verification**: Parallel subagents hand off progress as each finishes; pure reminders bypass the LLM for 0-token delivery, and review outages degrade cleanly to a deterministic `HandoffCard`.

Further notes: [CHANGES_FROM_UPSTREAM.zh-CN.md](./docs/CHANGES_FROM_UPSTREAM.zh-CN.md) · [INTERVIEW_PREP_LOG.zh-CN.md](./docs/INTERVIEW_PREP_LOG.zh-CN.md).

</details>

<br />

<div align="center">

<sub>MIT License · Built on <a href="https://github.com/CopilotKit/openfuse">CopilotKit/openfuse</a> (<a href="./LICENSE">LICENSE</a>) · Live at <a href="https://capyo.dev">capyo.dev</a></sub>

</div>
