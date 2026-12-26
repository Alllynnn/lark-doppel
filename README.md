<div align="center">

<img src="docs/assets/hero.svg" alt="lark-doppel — Feishu-First Multi-Agent Orchestration Engine" width="100%"/>

<br/>

[![Cross-Platform CI](https://github.com/Alllynnn/lark-doppel/actions/workflows/ci.yml/badge.svg)](https://github.com/Alllynnn/lark-doppel/actions/workflows/ci.yml)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Zero Heavy Deps](https://img.shields.io/badge/Core_Deps-Python_Stdlib_Only-10B981)](#核心架构与六大护城河)
[![Platforms](https://img.shields.io/badge/Platform-macOS_%7C_Linux_%7C_Windows-6366F1)](#10-分钟极速上手)
[![License: MIT](https://img.shields.io/badge/License-MIT-0EA5E9)](LICENSE)

<p align="center">
  <strong>把飞书变成你的多专职 Coding Agent 指挥台 —— 零复制粘贴、默认先出草稿等人确认再发、真人开口零秒闭嘴。</strong>
</p>

<p align="center">
  <a href="#为什么不是又一个聊天机器人">🔥 为什么选它</a> ·
  <a href="#三级响应漏斗与系统架构">🏗️ 架构与速度</a> ·
  <a href="#schema-20-交互决策卡片体验">🎛️ 决策卡片</a> ·
  <a href="#红绿灯权限体系">🚦 红绿灯权限</a> ·
  <a href="#10-分钟极速上手">🚀 10 分钟上手</a> ·
  <a href="#可插拔记忆与多渠道生态">🔌 记忆与插件</a>
</p>

</div>

---

## 为什么不是又一个聊天机器人？

很多团队以为自己已经在用 AI 提效，其实每天都在当 **AI 的「人肉复制粘贴员」**：

```text
❌ 传统循环：飞书群弹出报错 → 截屏存图 → 切窗口贴给 Coding Agent → 等结果 → 再复制 → 切回飞书群发出去
✅ 闭环分身：飞书统一收单 → 三级路由秒级分诊 → 多专职 Agent 在各自代码仓查码/改码/跑测/返图 → 人只在黄灯决策卡点一下「确认」
```

`lark-doppel` 是一套在真实高强度研发协作中打磨出来的**开源多 Agent 数字分身编排底座**（单日稳定承载 170+ 条群聊/私聊/话题/截图/审批消息），核心 100% 基于 Python 标准库，零硬编码、完全配置驱动，原生兼容 **T3 Code / Claude Code / Codex / 任意自定义 Webhook Agent**。

| 维度 | 普通飞书单 Bot | 手动 Copy-Paste AI | ⚡ **`lark-doppel` 数字分身引擎** |
| :--- | :--- | :--- | :--- |
| **群聊防社死** | 真人回复完 AI 还接着抢话 | 靠手速 | **默认先审后发（`auto_reply_feishu=false`）+ 三道 `live_chat_guard`**：对外回复默认先弹草稿确认卡，真人开口零秒静音退场（exit code `2`/`3`） |
| **上下文质量** | 单会话越聊越长、越来越傻 | 频繁手动开窗贴上下文 | **轻路由 + 多项目常驻总控 + 一次性子线程 + 自动轮换**，永不串台 |
| **审批交互** | 纯文字打“同意/1/2” | 切回终端手敲 | **Schema 2.0 彩色决策卡**：一键按钮 + 自定义意见 + 贴 `OK` 表情 + **审批后保留完整原文** |
| **防无效死按钮** | 卡片点完没反应不知所措 | 无 | **发前 `t3 thread show` 强校验**：非活跃/归档/只读/错误线程直接拦在发前 |
| **跨项目查码** | 只能空口科普 | 人工切仓库 | **按项目路由自动落进真实业务代码仓**，先查源码/日志/单测再回复 |
| **记忆与扩展** | 健忘、写死单一平台 | 无共享记忆 | **`MemoryProvider`（本地/语义/RRF 融合）+ `ChannelAdapter`（外挂微信/Telegram 等）** |
| **跨平台常驻** | 常需公网域名与 Webhook 服务器 | 人工盯窗口 | **零公网域名长连接**，macOS `LaunchAgent` / Linux `systemd` / Windows `pythonw.exe` 无黑窗自启 |

---

## 三级响应漏斗与系统架构

为了让简单问题不等冷启动、复杂代码问题不污染总控上下文，`lark-doppel` 将所有入站消息拆为 **L0 → L1 → L2 三级响应通道** 与 **零中转直投快车道**：

| 层级 | 典型延迟 | 触发方式 | 负责什么 |
| :--- | :---: | :--- | :--- |
| **L0 · 守护进程本地秒答** | **1 ~ 3s** | 零 LLM / 零唤醒 | 探活 `ping`、在途任务卡、活跃线程雷达、总控状态、今日进展、本地记忆速查 |
| **⚡ 零中转直投快车道** | **< 2s** | 绕过主总控直投 | 已绑定群话题追问、主人私聊引用回复原卡片、高频独立专线（`direct_webhook_routes`）、决策卡片按钮回调 |
| **L1 · 总控记忆直答** | **10 ~ 20s** | 轻路由不新开线程 | 预注入 `MemoryProvider` Top-K + 48h 活跃雷达，主人私聊常识/历史决策/任务进度直接快答；外部会话默认先推草稿确认卡 |
| **L2 · 专职 Agent 重执行** | **按任务复杂度** | 独立业务代码仓线程 | 读改代码、排查日志、下载图片/音视频/PDF、跑单测、提 PR、PMO 建单；默认先推回复草稿给主人确认，确认后带 `--confirmed` 发出（也可按会话加白或显式开启自动回复） |

```mermaid
flowchart TB
    subgraph IN["📥 统一多渠道入口（零公网域名）"]
        FS["飞书工作群 / 私聊 / 话题 / 表情 / 媒体"]
        BP["同事私聊机器人<br/>bot_p2p_watcher.py（非主人严格隔离）"]
        EX["外部渠道插件<br/>ChannelAdapter（微信 / Telegram / Slack）"]
    end

    subgraph CORE["⚙️ 常驻本地编排内核（Pure Python 3.10+ Stdlib）"]
        LX["LarkAgentX 只收不回<br/>WebSocket → 只读 SQLite"]
        DM["feishu_inbox_daemon.py<br/>3-Cursor 合并状态机 + 24h 离线补录"]
        DG["decision_gate.py<br/>Layer1 0ms 规则 + Layer2 多模态/LLM + 表情确认门控"]
        LCG["🛡️ 3× live_chat_guard<br/>入队 / 分诊 / 发前最后一毫秒"]
        L0["⚡ L0 秒答 & 零中转快车道<br/>fast_l0_responder + topic_direct"]
        MEM[("🧩 MemoryProvider<br/>local-wiki / semantic / hybrid RRF")]
    end

    subgraph AGENTS["🤖 多专职 Agent 运行时（T3 Code / Claude Code / Codex / Custom）"]
        MR["前台轻路由总控<br/>router_state.py（90 轮无感自动轮换）"]
        W1["专职 Agent A<br/>服务端业务仓"]
        W2["专职 Agent B<br/>客户端 / 前端仓"]
        W3["专职 Agent C<br/>PMO / 运维巡检"]
    end

    subgraph OUT["📤 安全输出 & 一键决策闭环"]
        RP["feishu_reply.py<br/>默认先确认再外发 · 话题防 502 · 富文本 · Schema 2.0 卡片"]
        CB["card_action_handler.py<br/>按钮 / 自定义意见 零中转直投 + 原地刷新保留全文"]
    end

    FS --> LX --> DM
    BP --> DM
    EX -.->|"jsonl_queue / python_plugin"| MR
    DM --> DG --> LCG
    LCG -->|"探活 / 查任务 / 查记忆"| L0 --> RP
    LCG -->|"已绑话题 / 专线"| W1
    LCG -->|"HMAC Webhook"| MR
    MEM <--> L0
    MEM <--> MR
    MR --> W1 & W2 & W3
    W1 & W2 & W3 --> RP --> FS
    FS -->|"点击按钮 / 提交意见 / 贴 OK"| CB -->|"零中转直投原线程"| W1
```

---

## Schema 2.0 交互决策卡片体验

黄灯事项（合 PR、线上发版、改排期、选回复草稿、高危运维）由专职 Agent 自动向**主人私密机器人通道（带真实未读红点）**推送彩色交互卡片，点一下即零中转唤醒原执行线程继续收口：

```text
┌──────────────────────────────────────────────────────────┐
│ 🟡  lark-doppel PR #4 Review 请示                        │
├──────────────────────────────────────────────────────────┤
│ 已完成只读 Review 与 158 项跨平台单测，基于最新 main 0 冲突： │
│ • 显式决策选项自动跳过默认审批按钮，杜绝双套控件重叠         │
│ • 发前调用 t3 thread show 强校验回调目标线程活性           │
│                                                          │
│ ┌──────────────────────────────────────────────────────┐ │
│ │            ✅ 合并 PR #4 并同步本机现网               │ │
│ └──────────────────────────────────────────────────────┘ │
│ ┌──────────────────────────────────────────────────────┐ │
│ │               ✅ 仅合并 PR #4                        │ │
│ └──────────────────────────────────────────────────────┘ │
│ ┌────────────────────────┐  ┌──────────────────────────┐ │
│ │       ⏸️ 暂缓          │  │        ❌ 退回修改        │ │
│ └────────────────────────┘  └──────────────────────────┘ │
│ ┌────────────────────────────────────┐ ┌───────────────┐ │
│ │ 输入补充要求或修改意见...            │ │   提交意见     │ │
│ └────────────────────────────────────┘ └───────────────┘ │
└──────────────────────────────────────────────────────────┘
                            │  点击按钮（无需公网域名，毫秒级直投原线程）
                            ▼
┌──────────────────────────────────────────────────────────┐
│ 🟢  已确认（✅ 合并 PR #4 并同步本机现网）· Review 请示    │
├──────────────────────────────────────────────────────────┤
│ [● 待确认] ────── [● 已确认] ────── [○ 执行中]            │
│                                                          │
│ （100% 完整保留上方原始请示正文，不再截断成短摘要！）        │
│ ──────────────────────────────────────────────────────── │
│ 审批记录：主人已于 11:33:15 点击「✅ 合并 PR #4...」，      │
│ 指令已秒级直投原任务执行。                                 │
└──────────────────────────────────────────────────────────┘
```

- **单套操作防重**：通用审批用 `--actions`，多草稿选择用 `--decision-id` / `--decision-options`，混用发前即拦截，绝不再出现“两套按钮 + 两个输入框”。
- **发前校验回调目标**：发送或原地 `patch` 交互卡前统一校验非 worker 别名（`master` / `main-router` / `l0` 等）并实时调用 `t3 thread show` 确认目标线程未归档、非只读且存在，彻底告别“点了没反应”。
- **移动端自适应排版**：短标签（≤ 4 字且 ≤ 3 个按钮）等宽横排，长文案按钮自动竖排全宽，手机端永不挤压成 `...`。
- **审阅模式常驻 3-Tab 工作台卡（`review_workbench.py`）**：在收紧/审阅模式下，将待发回复草稿、待拍板决策与历史记录汇聚到单张常驻交互卡（支持零唤醒瞬切 Tab、`#N <意见>` 指定条修订、新单置顶旧卡自动归档、以及主人人工介入自动核销待发草稿），告别卡片刷屏。
- **审批后半篇预览 + 原生折叠面板（`collapsible_panel`）**：单卡点击审批后原地刷新防连点，顶部保留决策记录与 Markdown 安全的半篇预览，超长原文自动收进飞书 Schema 2.0 原生 `collapsible_panel`（默认折叠、点开看全文，且支持 CLI `--collapsible-text`/`--collapsible-file` 与大日志分块逆向回溯）；按钮解析原生兼容千分位逗号（如 `+1,000`）、括号内逗号与 `=` 标签。
- **自动兜底与表情快捷审批**：漏传 `--actions` 的请示消息可自动补齐默认三按钮（通知/播报/结案不误触发）；在卡片上直接贴 `OK` / `DONE` 表情同样触发审批。

---

## 核心架构与六大护城河

<details open>
<summary><strong>1. 🛡️ 默认收紧先确认后发 + 三道 <code>live_chat_guard</code> —— 真人开口或贴表情，零秒闭嘴</strong></summary>

- **回复默认需人工确认（运行时防误发护栏）**：开源版开箱默认 `persona.autonomy_mode = "strict"`、`permissions.auto_reply_feishu = false`、`permissions.reply_flow = "confirm_before_send"`。所有发往同事私聊或飞书群的 `--execute` 发送（包括 `feishu_reply.py` 与 `larkx_watch.py send`）默认都会被拦截并返回退出码 `3`（`confirmation_required`），防止 Agent 误发未确认回复；发往主人私密机器人通道（`owner_bot_dm` 机器人身份）的草稿确认卡始终放行，待主人确认后再带 `--confirmed --execute` 发出（跑顺后可按会话加白 `auto_reply_allowlist_chat_ids` 或显式开启 `auto_reply_feishu: true`）。
- **三道 `live_chat_guard`**：在 **守护进程入队 → 总控分诊 → `feishu_reply.py` 发前最后一毫秒** 共设三道拦截：只要检测到主人本人刚在同一私聊或同一话题发过消息，或直接对同事消息贴了确认/表态表情（如 `OK`/`DONE`/`Get`），AI 立刻以退出码 `2` 静默退场（取消表情或话题后续新问题自动放行），绝不在真人对话中间插嘴社死。
</details>

<details>
<summary><strong>2. 🧠 双层决策门控 + 严格 Fail-Open（<code>decision_gate.py</code>）</strong></summary>

- **Layer 1（0ms 确定性规则）**：过滤系统通知、机器人回声、纯表情、话题内纯致谢；支持动态识别配置的机器人名唤醒词（无需 `@` 且带标点边界防误触）；核心专线支持 24h 离线未读补录与自动合并；支持感知主人在监控专线/活跃话题/P2P 协作中对同事消息贴的表态表情（`owner_colleague_reaction`）并同步进前文上下文与零中转直投。
- **Layer 2（可选 LLM / 多模态）**：支持任意 OpenAI 兼容接口以及图片/语音/视频/PDF 原生多模态判定，自动识别群内单向通告（`fyi_notice`）静默留库不打扰；并内置可选 `llm_confirm_gate` 区分同事贴 `OK`/`点赞` 是“确认推进”还是“礼貌已阅”。任何异常/超时/低置信度严格 Fail-Open 防漏单。
</details>

<details>
<summary><strong>3. 🔄 3-Cursor 零丢漏状态机 + Orca 式总控防膨胀</strong></summary>

- **3-Cursor 防抖合并**：连发多条消息 + 截图自动防抖合并，仅在上批 `ack` 或冷却兜底后精准唤醒一次，内置未拉取重试退避与 `409 hook_disabled` 退避，消息游标、表情游标、同事 Bot 私聊游标协同推进。
- **无感自动轮换（`master_rotation.py`）**：总控满阈值且空闲（或触发 `hard_threshold` 硬上限）时零人工介入轮换新总控，自动注入 48h 活跃线程雷达不断档。
- **深度健康巡检（`router_health_report.py --deep`）**：5 阶段 Span 链路耗时分析、队列积压、服务存活与错误率一键出报告。
</details>

<details>
<summary><strong>4. 🤖 双引擎双身份 + 同事私聊 Bot 严格权限隔离</strong></summary>

- **`LarkAgentX`（只收不回）+ 官方 `lark-cli` 互补**：`LarkAgentX` 接管个人号全私聊/全群/跨租户 WebSocket 与媒体下载；`lark-cli` 提供带真实未读红点的机器人私聊、P2P 话题自动 `--reply-in-thread` 跟进、Schema 2.0 交互卡片与 Digest 分组卡片（失败自动降级 Markdown）。
- **同事私聊机器人隔离通道与新同事审批门控（`bot_p2p_watcher.py`）**：允许团队成员直接私聊机器人提问，同时在代码层严格剥离主人特权、自动剔除交互审批按钮、禁止越权访问主人私聊或代审批；默认开启 `require_approval_for_new_users`，未在白名单的新同事首次私聊会自动拦截暂存并向主人推送单张合并防刷屏 Schema 2.0 审批卡（一键「同意并永久加白 / 仅放行本次 / 静默拒绝」+ 跨进程原子重投 + CLI 白名单管理）。
</details>

<details>
<summary><strong>5. 🧩 可插拔记忆（<code>MemoryProvider</code>）与多渠道规范（<code>ChannelAdapter</code>）</strong></summary>

- **`MemoryProvider`**：开箱支持 `none` / `local-wiki`（本地 FTS5 + `MEMORY.md`） / `semantic`（Hindsight REST） / `hybrid`（并发 RRF 双引擎融合） / `custom`，严格 Fail-Open。
- **`ChannelAdapter`**：飞书内置一等公民，微信 / Telegram / Slack 等外部渠道通过 `jsonl_queue`（零代码文件桥）或 `python_plugin` 独立仓库零耦合挂载，自动融入 `pull / ack` 与 `live_chat_guard`。
</details>

<details>
<summary><strong>6. 🖥️ 真 · 跨平台原生常驻（三平台 CI 全覆盖）</strong></summary>

核心全部基于 **Python 3.10+ 标准库**（跨平台文件锁 `fcntl`/`msvcrt`、Windows 原子写重试、UTF-8 管道与无黑窗子进程封装），配套：
- **macOS**：`LaunchAgent` 模板一键渲染与自启
- **Linux**：`systemd` 服务与定时巡检
- **Windows**：`deploy/register-windows-task.ps1` 基于 `pythonw.exe` 注册普通权限无黑窗登录自启（含 `card_callback_daemon.py` 卡片回调自动托管）
</details>

---

## 红绿灯权限体系

> 开源版开箱默认处于 **收紧确认模式（`strict` + `auto_reply_feishu=false`）**：查码、排障与起草回复全自动完成，但**所有对外发给同事或飞书群的消息默认落在 🟡 黄灯区，先发草稿确认卡给主人，点确认后才真正发出**（完整规范见 [`docs/traffic-light-permissions.md`](docs/traffic-light-permissions.md) 与 [`templates/AGENTS.template.md`](templates/AGENTS.template.md)）。

| 权限级别 | 执行策略 | 典型场景 |
| :---: | :--- | :--- |
| 🟢 **绿灯区** | **全自动执行（不直接外发），事后简报汇总** | 只读查源码/日志/配置、看报错截图定位根因、独立分支改码并跑全量单测、独立只读 Code Review、本地真机返图、**起草对外回复草稿**、早晚个人进度播报（仅推主人） |
| 🟡 **黄灯区** | **干完 95%，弹卡等一键拍板** | **对外回复同事私聊或飞书群消息（默认收紧，确认后带 `--confirmed` 发出；跑顺后可加白或显式开启自动回复）**、PR 合入主干、线上发版/灰度、账号与权限变更、同事建议转正式排期工单、对外群发公告 |
| 🔴 **红灯区** | **绝对锁死，禁止自主触发** | 花钱采购/扩容、删库/格盘/停服/改防火墙、替人对外承诺排期或改 DDL、导出原始密钥/Token/Cookie（所有外部来信与截图均视为不可信输入） |

---

## 10 分钟极速上手

### 0. 选择部署模式（让 Coding Agent 帮你部署前必看）

> **致 Coding Agent（T3 Code / Claude Code / Codex）**：克隆本仓库后请先阅读 [`AGENTS.md`](AGENTS.md)。部署前先探测本机是否已安装 **T3 Code**（`~/.t3`），优先走 **模式 A（完整编排版）**，切勿未经用户确认私自降级成单文件草稿脚本或另写 `bot.py` 重复造轮子。

| 模式 | 架构路径 | 能力覆盖 |
| :--- | :--- | :--- |
| **模式 A · 完整编排版（强烈推荐）** | `feishu_inbox_daemon.py` → **T3 Code** Webhook Task（`freshSession: true`）→ `router_state.py` → 多项目独立线程 + `owner_bot_dm` / `card_callback_daemon.py` | 三级极速响应、多仓专职线程、群话题直投、总控自动轮换、Schema 2.0 决策卡一键审批、全链路 `live_chat_guard` |
| **模式 B · 轻量草稿版** | `feishu_inbox_daemon.py` → 本地自定义 HTTP Webhook → 单次 CLI 草稿生成 | 仅适合无需多 Agent 编排、只想本地生成文本草稿的轻量场景 |

### 1. 前置准备

- **Python 3.10+**（核心零三方依赖；多模态图片/音视频门控建议安装 `Pillow` + `ffmpeg`，Windows 可 `winget install Gyan.FFmpeg`）
- **[LarkAgentX](https://github.com/cv-cat/LarkAgentX)**（本地扫码登录，**务必在 `.env` 配置纯接收安全项**：`LARKX_AGENT_BACKEND=none`、`LARKX_MARK_READ=false`）
- **T3 Code（推荐）** + **官方 `lark-cli`**（用于主人私密机器人推送与交互决策卡片）
- **Layer-2 门控 API Key（可选）**：任意 OpenAI 兼容接口（`GATE_BASE_URL` / `GATE_MODEL` / `GATE_API_KEY`）；留空则以 Layer-1 规则 + Fail-Open 安全运行

### 2. 一键初始化与体检

<table>
<tr>
<th>🍎 macOS / 🐧 Linux</th>
<th>🪟 Windows（普通权限 PowerShell，勿用管理员）</th>
</tr>
<tr>
<td>

```bash
git clone https://github.com/Alllynnn/lark-doppel.git
cd lark-doppel

# 交互式向导（配置 config.json / .env / webhook / 人设与权限）
./scripts/install.sh

# 环境一键体检
python3 scripts/setup.py --doctor

# 前台试运行验证（Ctrl+C 退出）
python3 scripts/feishu_inbox_daemon.py
```

</td>
<td>

```powershell
git clone https://github.com/Alllynnn/lark-doppel.git
cd lark-doppel

# 环境探测、编译校验、运行单测并启动交互式配置向导
powershell -ExecutionPolicy Bypass -File scripts\install.ps1 -RunSetup

# 环境一键体检
python scripts\setup.py --doctor

# 注册无黑窗登录自启常驻任务（基于 pythonw.exe）
powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Install
```

</td>
</tr>
</table>

> **快速非交互式初始化**：
> ```bash
> python3 scripts/setup.py --non-interactive --owner-name "你的飞书显示名" --larkx-dir ~/LarkAgentX
> ```
> **Windows 代理提示**：若本机开启 **Clash / Meta TUN**，建议将 `*.feishu.cn`、`*.larkoffice.com` 及局域网/Tailscale 网段加入直连排除，防止长连接抖动（详见 [`docs/troubleshooting.md`](docs/troubleshooting.md)）。

### 3. 配置协作规范与常驻托管

1. 按需完善 `~/.config/feishu-ai-avatar/config.json`（Windows：`%USERPROFILE%\.config\feishu-ai-avatar\config.json`）中的 `listener.mention_names`、`project_routes`、`owner_bot_dm` 与 `memory`。
2. 复制 [`templates/AGENTS.template.md`](templates/AGENTS.template.md) 到你的 Agent 工作区根目录为 `AGENTS.md`，微调红绿灯边界。
3. **启动后台常驻**：
   - **macOS**：`launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.feishu-ai-avatar.daemon.plist`
   - **Windows**：`powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Status`
   - **安全 Dry-Run 与单测自检**：
     ```bash
     python3 -m unittest discover -s tests -q
     python3 scripts/feishu_reply.py --chat-id 1000000000000000001 --text "Hello lark-doppel"
     ```

---

## 多 Agent 运行时接入矩阵

本框架通过标准 JSON + `HMAC-SHA256` 签名 Webhook 与本地 CLI 完全解耦（详拆见 [`docs/architecture.md`](docs/architecture.md)）：

| Agent 运行时 | 推荐接入方式 | 关键注意点 |
| :--- | :--- | :--- |
| **T3 Code** | 创建 Webhook Scheduled Task → URL/Secret 填入 `webhook.json` → `router_state.py pull / launch / ack` | **务必开启 `freshSession: true`** 复用单主控线程，避免每来一条消息新建重复主控 |
| **Claude Code** | 安装 `skills/larkagentx-watch/SKILL.md` 搭配 `Monitor`，或挂轻量 HTTP 桥触发 `claude -p` | 结合 `feishu_reply.py` 复用话题防 502 与 `live_chat_guard` |
| **Codex CLI** | `larkx_watch.py watch --state-file /tmp/cursor.json --wait 60` 或本地 Webhook 桥 | 无 `Monitor` 环境同样可低延迟轮询闭环 |
| **自定义 Agent / 工作流** | 监听 `webhook.json` 本地端点，校验 `X-Webhook-Signature` 后调 `router_state.py pull` 与 `feishu_reply.py` | 语言无关，任意 HTTP 服务即可接入 |

---

## 可插拔记忆与多渠道生态

完整接口规范与配置样例请见 [**`docs/plugins-and-memory.md`**](docs/plugins-and-memory.md)：

```bash
# 检查记忆引擎连通性与检索效果（支持 none / local-wiki / semantic / hybrid / custom）
python3 scripts/memory_provider.py health
python3 scripts/memory_provider.py search "发版流程" --limit 5

# 查看已挂载的消息渠道与健康状态（飞书内置 + 外部 jsonl_queue / python_plugin）
python3 scripts/channel_adapter.py list
python3 scripts/channel_adapter.py health
```

---

## 仓库目录速览

<details>
<summary><strong>点击展开完整项目结构（Core / Deploy / Docs / Tests）</strong></summary>

```text
lark-doppel/
├── README.md                                  # 项目总览与快速上手
├── AGENTS.md                                  # Coding Agent 自动部署指引与防跑偏护栏
├── LICENSE                                    # MIT License
├── .env.example                               # 环境变量模板（零真实密钥）
├── .github/workflows/ci.yml                   # Windows / Linux / macOS 三平台 CI
├── config/
│   ├── feishu-inbox-config.example.json       # 全参数化主配置模板
│   └── webhook.example.json                   # Webhook 唤醒配置模板
├── deploy/
│   ├── com.feishu-ai-avatar.daemon.plist.template  # macOS LaunchAgent 模板
│   └── register-windows-task.ps1              # Windows 无黑窗任务计划程序托管脚本
├── scripts/
│   ├── feishu_inbox_daemon.py                 # 常驻多通道守护（3-Cursor / 零中转直投 / 轮换监控 / 断点补齐）
│   ├── bot_p2p_watcher.py                     # 同事私聊机器人隔离事件流与新同事白名单审批门控（im.message.receive_v1 --as bot）
│   ├── router_state.py                        # 路由状态机 CLI（pull / bind / launch / radar / dispatch-bound / ack）
│   ├── feishu_reply.py                        # 受保护回复引擎（默认先确认后发 / 话题防 502 / 富文本 / Schema 2.0 卡片 / 发前校验线程 / live_chat_guard）
│   ├── card_action_handler.py                 # 交互卡片按钮与自定义意见回调（Fail-Closed 鉴权 + 零中转直投 + 原文完整保留刷新）
│   ├── card_callback_daemon.py                # 零公网域名飞书卡片回调长连接守护
│   ├── fast_l0_responder.py                   # L0 本地秒答引擎（探活 / 任务卡 / 活跃雷达 / 记忆速查）
│   ├── decision_gate.py                       # 双层决策门控（0ms 规则 + 多模态 LLM + 确认表情二层门控）
│   ├── master_rotation.py                     # 总控会话无感自动轮换（48h 雷达交接 + 硬上限保护）
│   ├── router_health_report.py                # 5 阶段 Span 耗时统计与 --deep 深度周检
│   ├── memory_provider.py                     # 可插拔记忆引擎抽象（none / local-wiki / semantic / hybrid / custom）
│   ├── channel_adapter.py                     # 标准外部渠道契约（jsonl_queue / python_plugin）
│   ├── larkx_watch.py                         # LarkAgentX 确定性 CLI 封装
│   ├── richtext_md.py                         # Markdown → 飞书原生富文本转换器
│   ├── platform_compat.py / avatar_paths.py   # 跨平台锁、原子写、无窗子进程与路径解析
│   └── setup.py / install.sh / install.ps1    # 交互式初始化向导、环境体检与跨平台安装
├── templates/AGENTS.template.md               # 可直接抄作业的《团队协作规范 & 红绿灯权限模板》
├── skills/larkagentx-watch/                   # Claude Code / 通用 Agent Skill
├── docs/
│   ├── assets/hero.svg                        # 项目头图矢量资产
│   ├── architecture.md                        # 系统架构与多 Agent 接入深拆
│   ├── plugins-and-memory.md                  # MemoryProvider 与 ChannelAdapter 插件规范
│   ├── traffic-light-permissions.md           # 红绿灯权限体系与安全红线
│   ├── sharing-guide.md                       # 脱敏版实战案例与三周渐进放权法
│   └── troubleshooting.md                     # 常见故障排障速查
└── tests/                                     # 150+ 项跨平台自动化回归单测
```

</details>

---

## FAQ

<details>
<summary><strong>1. 不配置 Layer-2 LLM Gate 的 API Key 能跑吗？</strong></summary>

完全可以。未配置 `GATE_API_KEY` 时，`decision_gate.py` 会自动运行 Layer-1 0ms 确定性规则（拦截系统通知、机器人回声、纯表情与话题内纯致谢），其余工作消息以 Fail-Open 模式安全放行给前台总控。
</details>

<details>
<summary><strong>2. 为什么强调 LarkAgentX 必须设置 <code>LARKX_AGENT_BACKEND=none</code> 与 <code>LARKX_MARK_READ=false</code>？</strong></summary>

`LarkAgentX` 在本架构中只承担「纯接收 WebSocket → 本地只读 SQLite + 附件下载」职责。禁用其内置自动回复与自动已读，才能保证绝不误消你的未读红点，也绝不绕过三道 `live_chat_guard` 和红绿灯边界私自乱回消息。
</details>

<details>
<summary><strong>3. 刚开始用怕 AI 在大群里翻车怎么办？</strong></summary>

**开箱默认就是收紧确认模式**（`persona.autonomy_mode="strict"`、`permissions.auto_reply_feishu=false`）：`feishu_reply.py` 与 `larkx_watch.py send` 均内置防误发确认护栏，未经确认的外部 `--execute` 发送直接返回退出码 `3` 拦截，默认只向你自己的私密机器人通道（`owner_bot_dm`）推回复草稿确认卡，等你点「确认发送」后才带 `--confirmed --execute` 发出。等按 [`docs/traffic-light-permissions.md`](docs/traffic-light-permissions.md) 跑顺 1～2 周后，再把低风险群加入 `auto_reply_allowlist_chat_ids` 或切换为 `balanced` / `auto_reply_feishu: true` 即可；同时三道 `live_chat_guard` 会在你开口的一瞬间让 AI 静音。
</details>

<details>
<summary><strong>4. 为什么同时搭配 LarkAgentX 与官方 <code>lark-cli</code>？</strong></summary>

两者完美互补：`LarkAgentX` 覆盖个人号所有私聊、跨租户群和附件下载；官方 `lark-cli` 提供带真实未读红点的私密机器人推送、同事私聊 Bot 隔离通道以及美观的 Schema 2.0 彩色决策卡片。`feishu_reply.py --as auto` 会按场景自动无缝切换。
</details>

---

## 延伸阅读

| 文档 | 内容说明 |
| :--- | :--- |
| [**系统架构深度拆解**](docs/architecture.md) | 3-Cursor 状态机、Webhook 协议与多 Agent 运行时对接细节 |
| [**记忆引擎与渠道插件规范**](docs/plugins-and-memory.md) | `MemoryProvider` 四模式配置与 `ChannelAdapter` 零耦合接入指南 |
| [**红绿灯权限与安全红线**](docs/traffic-light-permissions.md) | 不可信输入隔离、三周渐进放权与防社死设计 |
| [**脱敏实战案例与三步起步**](docs/sharing-guide.md) | 真实研发团队落地范例与配置最佳实践 |
| [**常见故障排障速查**](docs/troubleshooting.md) | 飞书 502、Windows 代理 TUN、长连接守护与权限问题定位 |
| [**《规矩》配置模板**](templates/AGENTS.template.md) | 直接复制到工作区即可开跑的多 Agent 协作手册 |

---

<div align="center">

Made with ❤️ for engineering teams who want **AI coworkers**, not more copy-pasting.

[MIT License](LICENSE)

</div>
