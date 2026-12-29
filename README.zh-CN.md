# Capyo — 你的常驻个人 AI 管家，离线也替你把事办妥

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
[![models](https://img.shields.io/badge/models-13%2B%20providers-6366F1?style=flat-square)](#全球模型与-10-态陪伴)
[![self-hosted](https://img.shields.io/badge/deploy-self--hosted%20%7C%20cloud-0F172A?style=flat-square)](#快速自托管)

<br />

[English](./README.md) · **简体中文** · [Upstream OpenFuse](./README.upstream.md)

<br />

<a href="https://capyo.dev"><img src="https://img.shields.io/badge/%E7%AB%8B%E5%8D%B3%E4%BD%93%E9%AA%8C%20CAPYO.DEV-2563EB?style=for-the-badge" alt="立即体验 capyo.dev" height="34" /></a>&nbsp;
<a href="#快速自托管"><img src="https://img.shields.io/badge/%E5%BF%AB%E9%80%9F%E8%87%AA%E6%89%98%E7%AE%A1-5865F2?style=for-the-badge" alt="快速自托管" height="34" /></a>&nbsp;
<a href="https://capyo.dev/eval-dashboard"><img src="https://img.shields.io/badge/%E5%AE%9E%E6%97%B6%E8%AF%84%E6%B5%8B%E7%9C%8B%E6%9D%BF-111827?style=for-the-badge" alt="实时评测看板" height="34" /></a>

</div>

<br />

Capyo 是一个开源的常驻个人 AI 管家，既可以直接访问云端版 **[capyo.dev](https://capyo.dev)** 开箱体验，也能一键自托管到你自己的服务器，支持 Web 与 iOS 客户端。和关掉页面就断线的普通聊天框不同，Capyo 记得住你的长期偏好（`SOUL.md` 与 `MEMORY.md`），能派生独立上下文快照的后台子智能体持续干活、执行 **0-Token 定时提醒**，只在真正值得汇报时才打扰你。

**完全归你掌控，没有隐形门槛。** 每个注册账号的对话、记忆、任务、文件与 `AES-256-GCM` 加密密钥均严格隔离。新账号默认赠送 **1,000,000 免费体验 Tokens**（不限次数），随时可在「设置 → 账户」切到你自己的 API Key，原生兼容 **13+ 国内外主流模型与中转接口**——OpenAI、原生 Claude 与 Gemini、OpenRouter、Groq、xAI、DeepSeek、通义千问、火山豆包、智谱 GLM、Kimi、硅基流动及任意 OpenAI 兼容 HTTPS 接口。发邮件、改日程等高风险外部写入由代码层审批门禁与乐观版本锁（`409`）强制保护。

**基于 OpenFuse，为生产环境重构。** Capyo 是 [CopilotKit/openfuse](https://github.com/CopilotKit/openfuse) 的 MIT 开源二开分支：移除重型云端流式框架改用原生 Hono `streamSSE`（Web 包体下降 36.3%），重构三层共享 Loop 内核（`@tanstack/ai`）、流式 Fan-In 与主脑只读复核、可选 Obsidian 兼容 LLM Wiki 以及 10 态实时联动毛绒形象。完整变更边界见 [CHANGES_FROM_UPSTREAM.zh-CN.md](./docs/CHANGES_FROM_UPSTREAM.zh-CN.md)。

<br />

<div align="center">
  <img src="./docs/assets/showcase-zh.png" alt="Capyo 产品界面：流式 Fan-In 复核卡片、记忆伴侣面板与后台子任务执行轨" width="100%" />
</div>

<br />

## 全球模型与 10 态陪伴

- **10 态实时毛绒卡皮巴拉**：根据真实运行信号实时切换状态——`working`（戴眼镜办公）、`listening`（语音倾听）、`thinking`（首字前沉思）、`searching`（放大镜联网/查邮件检索）、`creating`（流式输出与创作空间）、`celebrate`（任务刚完成庆祝）、`resting`（待审批/茶歇）、`error`（友好问号兜底）、`sleeping`（离线/久置休眠）与 `idle`。
- **100 万免费 Tokens + 全球 BYOK**：免配 Key 立即体验，或前往「设置 → 账户」配置自己的加密 API Key；内置 OpenAI、Anthropic Claude、Google Gemini 原生协议及国内主流厂商预设。
- **分层记忆 + LLM Wiki**：区分长期人设（`SOUL.md`）、结构化事实（`MEMORY.md`）、阶段情景摘要，并支持自动编译为 Obsidian 兼容的双向链接知识库。

<br />

## 快速自托管

支持 **Node 24 本地开发**、**Docker Compose 一键部署** 或 **云端托管（Neon PostgreSQL + Upstash Redis + Cloudflare Tunnel）**。

### 方式一：本地开发（Node 24 + pnpm 11.19.0）

```bash
git clone https://github.com/liudongkun/Capyo.git
cd Capyo
cp .env.example .env
pnpm install --frozen-lockfile

# 终端 1：启动 API + 后台任务循环 (:8787)
pnpm dev

# 终端 2：启动 Web 前端 (:8081)
pnpm dev:web
```

### 方式二：Docker Compose 单端口生产部署

```bash
EXPO_PUBLIC_API_URL=same-origin pnpm build:web
cp .env.docker.example .env
docker compose up -d --build
```

> 使用云端 PostgreSQL（如 Neon）与 Redis（如 Upstash）时，在 `.env` 配置 `DATABASE_URL`、`DIRECT_URL`、`REDIS_URL`，运行一次 `pnpm db:migrate` 与 `pnpm db:check` 即可；默认启用单端口托管（`WEB_DIST_DIR=apps/mobile/dist/web`）与 `FREE_TRIAL_TOKENS=1000000`。

<br />

## 三层 Loop 与工程架构

Capyo 采用 **1 套共享 Loop 内核（`@tanstack/ai` + `engine/loop/core.ts`）+ 2 条安全轨（实时聊天轨 / 后台持久化任务轨）+ 7 个声明式角色配置**，在三个时间尺度上嵌套运行：

```mermaid
flowchart TB
  User["Web / iOS (Expo React Native)<br/>原生 Hono streamSSE · 多账号隔离 · BYOK 加密"]

  subgraph Core["Capyo Server (Node 24 · Hono · 共享 Loop 内核)"]
    L1["Layer 1 · 主对话 Loop (秒~分钟)<br/>96K 原子压缩 · Prefix KV-Cache 静态前缀 · 死循环熔断"]
    L2["Layer 2 · 子智能体 Loop (分钟~小时)<br/>spawn + fork 快照 · 7 角色运行时权限硬拦截 · 深度 <= 2 · 证据门禁"]
    L3["Layer 3 · 生活 Loop (小时~天)<br/>TaskWorker 持久化租约 · 0-Token 定时提醒 · 主动巡检分诊"]
    FanIn["主脑只读复核 (reviewHandoff) + 流式 Fan-In<br/>对照当前状态与证据 · 过期/矛盾拦截 · 宕机兜底静态卡"]
    Gov["权限治理 & 外部连接<br/>4 级策略 · resourceGuard (409) · 审批门禁 · IMAP/SMTP · 飞书/企微/钉钉"]
  end

  Store[("Neon PostgreSQL (pgvector) / PGlite<br/>+ Upstash Redis (分布式锁 / Lua 限流)")]
  LLM["13+ 全球模型 API<br/>OpenAI · Claude · Gemini · OpenRouter · DeepSeek · 通义 · 豆包 · 自定义 HTTPS"]

  User <--> L1
  L1 -->|"delegate_task / control_task / reply_task"| L2
  L2 -->|"finish_task 证据门禁"| FanIn
  L3 -->|"定时唤醒 / 主动分诊"| FanIn
  FanIn --> L1
  L1 & L2 & L3 <--> Gov
  L1 & L2 & L3 <--> Store
  L1 & L2 & L3 & FanIn --> LLM
```

<br />

## 工程细节与实测数据

<details>
<summary><b>实测指标汇总与 /eval-dashboard 看板预览</b></summary>

<br />

<div align="center">
<img src="./docs/assets/eval-live-table.png" alt="Capyo Eval Dashboard · Live streaming & LLM-as-a-Judge table" width="100%" />
<sub>实网 <code>deepseek-chat</code> 5 轮流式评测（日程改期 / 实体例外 / 全局回退 / 冲突识别 / 权限拦截）· 5/5 PASS · Judge 5.0/5</sub>
</div>

<br />

| 维度 | 核心指标 | 实测结果 | 备注 |
| :--- | :--- | :--- | :--- |
| **端到端基线** | 个人管家核心能力基线 | **10 / 10 (0 gaps)** | 上游基线 5/10 提升至全过 |
| **记忆与压缩** | 留出集准确率 / 50 条记忆库 Token | **8 / 8 · -87.6%** | 过期记忆泄露 **0** |
| **长程上下文** | 24 轮压缩 / 工具边界协议 Fuzz | **16,801 → 966 (-94.3%)** | **500 / 500** 随机边界零违规 |
| **KV-Cache** | 实网 DeepSeek 冷启动命中率 | **0% → 77.6% / 75.2%** | 静态前缀 + 动态 `<turn_context>` |
| **主动触达** | 关键事件召回 / 无效打扰降噪 | **100% (5/5) · -64.3%** | 飞书 HMAC 验签 **5/5** · SSRF **4/4** |
| **推理性能** | TTFT P50 / TPOT P50 / TPS | **267 ms / 6.2 ms/tok / 172.1 tok/s** | 15 次实网流式样本 |
| **稳定性与安全** | Pass^3 / Judge 忠实度 / 红队拦截 | **100% · 5.0/5 · 8/8** | 6 项真模型 FC + 2 项实网红队 |
| **轻量化瘦身** | Web 打包体积 | **5.32 MB → 3.39 MB (-36.3%)** | 移除 6 个云端框架依赖 |

完整脱敏快照见 [docs/evals/](./docs/evals/)。

</details>

<details>
<summary><b>测试与评测复现命令</b></summary>

<br />

```bash
pnpm typecheck && pnpm lint

# 核心三层 Loop、多租户 BYOK、压缩、KV-Cache 与 API 回归
node --import tsx --import ./tests/setup.ts --test \
  tests/three-layer-loop.test.ts \
  tests/byok-and-admin.test.ts \
  tests/multi-user-auth.test.ts \
  tests/compaction-memory.test.ts \
  tests/temporal-kvcache.test.ts \
  tests/redis-and-pg.test.ts \
  tests/agent-api.test.ts \
  tests/workflows.test.ts

# 离线专项评测
node --import tsx --import ./tests/setup.ts tests/evals/personal-assistant-baseline.ts
node --import tsx --import ./tests/setup.ts tests/evals/compaction-eval.ts
node --import tsx --import ./tests/setup.ts tests/evals/temporal-kvcache-eval.ts
node --import tsx --import ./tests/setup.ts tests/evals/governance-eval.ts
node --import tsx --import ./tests/setup.ts tests/evals/proactive-e2e-eval.ts
```

</details>

<details>
<summary><b>关键工程踩坑与设计取舍</b></summary>

<br />

1. **移除外部云流式依赖**：替换原 `@copilotkit/runtime` 批处理回传为 Hono 原生 `streamSSE`，首字降至 ~400ms，Web 包体下降 **36.3%**。
2. **工具调用对原子切分**：修复长上下文压缩硬切导致 `tool_calls` 与 `tool` 消息错位报 400 的问题，建立 `alignCutToToolBoundary` + 500 组确定性 Fuzz 回归。
3. **同轨 KV-Cache 友好的子智能体分叉**：`fork` 复制活跃上下文快照但不复制权限；`coordinator → leaf` 保持 `tools` 与 `system` 前缀字节一致，越权调用由 `wrapToolsWithGuard` 在执行前硬拦截。
4. **流式 Fan-In + 主脑复核**：并行子任务逐个回传先汇报进展、全齐后自动汇总结论；纯提醒闹钟跳过复核保持 0 Token，复核宕机时自动退回确定性静态回执卡。

更多开发复盘与变更边界见 [CHANGES_FROM_UPSTREAM.zh-CN.md](./docs/CHANGES_FROM_UPSTREAM.zh-CN.md) 与 [技术复盘手册](./docs/INTERVIEW_PREP_LOG.zh-CN.md)。

</details>

<br />

<div align="center">

<sub>MIT License · 基于开源项目 <a href="https://github.com/CopilotKit/openfuse">CopilotKit/openfuse</a>（<a href="./LICENSE">LICENSE</a>）二次开发 · Live at <a href="https://capyo.dev">capyo.dev</a></sub>

</div>
