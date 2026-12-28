<div align="center">

<br />

<img src="./docs/assets/capybara.png" alt="Capyo" width="68" height="68" align="absmiddle" />
&nbsp;&nbsp;
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./docs/assets/logo-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="./docs/assets/logo-light.svg" />
  <img alt="Capyo" src="./docs/assets/logo-light.svg" width="156" align="absmiddle" />
</picture>

<br />
<br />

### 你的常驻个人 AI 管家。

记住你的习惯，关掉页面也在后台把事办妥，只有值得说的才打扰你。<br />
支持 Web 与 iOS，可直接使用云端版，或一键自托管到自己的服务器。

<br />

<a href="https://capyo.dev">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./docs/assets/btn-live-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="./docs/assets/btn-live.svg" />
    <img src="./docs/assets/btn-live.svg" alt="立即体验 capyo.dev" height="42" />
  </picture>
</a>

<br />

[快速自托管](#快速自托管) · [核心架构](#三层-loop-与工程架构) · [评测看板](https://capyo.dev/eval-dashboard) · [变更清单](./docs/CHANGES_FROM_UPSTREAM.zh-CN.md) · [English Upstream](./README.upstream.md)

<br />

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./docs/assets/hero-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="./docs/assets/hero-light.svg" />
  <img src="./docs/assets/hero-light.svg" alt="Capyo — Your calm personal AI butler on Web and Mobile" width="100%" />
</picture>

</div>

<br />

## 为什么做 Capyo

普通聊天机器人只在你盯着输入框时才工作，关掉网页就断线，也不记得你的长期偏好。**Capyo** 围绕「持续在线的个人管家」重新设计了整套运行方式：

<table>
<tr>
<td width="50%" valign="top">

### 后台持续办事，而不是只给建议
把调研、整理空间、文件处理交给独立的后台子智能体执行；支持中途暂停、补充指令与恢复。定时提醒在纯提醒模式下 **0 Token 消耗**，到点自动汇报。

</td>
<td width="50%" valign="top">

### 越用越懂你，知识沉淀为你的 Wiki
区分长期偏好（`SOUL.md` / `MEMORY.md`）、阶段情景与当前任务状态；内置可选的 **Obsidian 兼容 LLM Wiki**，把零散笔记自动编译为双向链接的知识页。

</td>
</tr>
<tr>
<td width="50%" valign="top">

### 全球模型自由，100 万 Tokens 零门槛开聊
新注册账号默认赠送 **1,000,000 免费体验 Tokens**（不限次数），同时随时可切到你自己的加密 API Key（BYOK）：原生兼容 **OpenAI、Claude、Gemini、OpenRouter、Groq、xAI、DeepSeek、通义千问、火山豆包、智谱 GLM、Kimi、硅基流动** 及任意 OpenAI 兼容 HTTPS 接口。

</td>
<td width="50%" valign="top">

### 多账号严格隔离，高风险操作必须审批
每个注册账号独立隔离对话、记忆、任务、文件与 `AES-256-GCM` 加密密钥；外部发信与日程修改强制走审批门禁与资源版本校验，绝不越权、不重复写入。

</td>
</tr>
</table>

<br />

## 在线体验

- **Web / 移动端浏览器**：直接访问 **[https://capyo.dev](https://capyo.dev)**
- **实时观测与评测台**：**[https://capyo.dev/eval-dashboard](https://capyo.dev/eval-dashboard)**
- **新用户上手**：注册登录后可先领取免费体验额度直接对话，或前往 **「设置 → 账户」** 绑定你自己的任意国内外模型 API Key（管理员可在后台按用户查看用量并随时续额）。

<br />

## 快速自托管

支持 **单机开发**、**Docker Compose** 或 **云端托管（Neon PostgreSQL + Upstash Redis + Cloudflare Tunnel）**。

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

### 方式二：Docker Compose 一键部署

```bash
EXPO_PUBLIC_API_URL=same-origin pnpm build:web
cp .env.docker.example .env
docker compose up -d --build
```

> 使用云端 PostgreSQL（如 Neon）与 Redis（如 Upstash）时，在 `.env` 配置 `DATABASE_URL`、`DIRECT_URL`、`REDIS_URL`，运行一次 `pnpm db:migrate` 与 `pnpm db:check` 即可；默认启用单端口托管（`WEB_DIST_DIR=apps/mobile/dist/web`）与 `FREE_TRIAL_TOKENS=1000000`。

<br />

## 三层 Loop 与工程架构

Capyo 并非一堆独立脚本，而是 **1 套共享 Loop 内核（`@tanstack/ai` + `engine/loop/core.ts`）+ 2 条安全轨（实时聊天轨 / 后台持久化任务轨）+ 7 个声明式角色配置**，在三个时间尺度上嵌套运行：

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
  LLM["全球模型 API<br/>OpenAI · Claude · Gemini · OpenRouter · DeepSeek · 通义 · 豆包 · 自定义 HTTPS"]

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

## 工程细节与实测数据（面向开发者与面试官）

<details>
<summary><b>📊 实测指标汇总与 /eval-dashboard 看板预览</b></summary>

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
<summary><b>🧪 测试与评测复现命令</b></summary>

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
<summary><b>🐛 关键工程踩坑与设计取舍</b></summary>

<br />

1. **移除外部云流式依赖**：替换原 `@copilotkit/runtime` 批处理回传为 Hono 原生 `streamSSE`，首字降至 ~400ms，Web 包体下降 **36.3%**。
2. **工具调用对原子切分**：修复长上下文压缩硬切导致 `tool_calls` 与 `tool` 消息错位报 400 的问题，建立 `alignCutToToolBoundary` + 500 组确定性 Fuzz 回归。
3. **同轨 KV-Cache 友好的子智能体分叉**：`fork` 复制活跃上下文快照但不复制权限；`coordinator → leaf` 保持 `tools` 与 `system` 前缀字节一致，越权调用由 `wrapToolsWithGuard` 在执行前硬拦截。
4. **流式 Fan-In + 主脑复核**：并行子任务逐个回传先汇报进展、全齐后自动汇总结论；纯提醒闹钟跳过复核保持 0 Token，复核宕机时自动退回确定性静态回执卡。

更多开发复盘与变更边界见 [CHANGES_FROM_UPSTREAM.zh-CN.md](./docs/CHANGES_FROM_UPSTREAM.zh-CN.md) 与 [技术复盘手册](./docs/INTERVIEW_PREP_LOG.zh-CN.md)。

</details>

<br />

<div align="center">

<sub>MIT License · Capyo 基于开源项目 <a href="https://github.com/CopilotKit/openfuse">CopilotKit/openfuse</a>（<a href="./LICENSE">LICENSE</a>）二次开发 · Live at <a href="https://capyo.dev">capyo.dev</a></sub>

</div>
