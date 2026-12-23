# Feishu AI Avatar — 飞书统一入口 + 多专职 Agent 闭环协作模板

> **A production-tested open-source template for building a Feishu/Lark-first AI Avatar & multi-agent engineering workflow — zero copy-pasting, zero interrupting live human chats, human-in-the-loop only at Yellow-light approvals.**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-green.svg)](https://www.python.org/)
[![Platform: macOS | Linux | Windows](https://img.shields.io/badge/Platform-macOS%20%7C%20Linux%20%7C%20Windows-lightgrey.svg)](#快速上手10-分钟跑通本地闭环)

---

## 为什么做这个项目？

很多人以为自己已经在用 AI 提效，其实每天都在当 **AI 的「人肉复制粘贴员」**：

```
旧循环：飞书群弹出报错 → 复制/存截图 → 贴到本地 Coding Agent → 等结果 → 再复制 → 贴回飞书群
新闭环：飞书统一收单 → 15 秒前台轻路由分诊 → 多专职 Agent 独立代码仓查码/改码/测试/返图 → 人只在关键节点回两个字「确认」
```

这套开源模板将真实高频工作流（单日稳定承载 170+ 条真实消息）抽象成**零硬编码、完全配置驱动、开箱即用**的本地守护框架与协作规范，支持 **T3 Code / Claude Code / Codex / 任意自定义 Webhook Agent** 接入。

---

## 核心架构一览

```mermaid
flowchart LR
    FS["飞书工作群 / 私聊 / 话题 / 表情 / 机器人私聊"] --> LX["LarkAgentX\n只收不回 WebSocket -> SQLite"]
    LX --> DM["feishu_inbox_daemon.py\n常驻多通道守护 + 断点补齐"]
    DM --> DG["decision_gate.py\nLayer1 0ms规则 + Layer2 LLM/多模态门控"]
    DG --> LCG["三道 live_chat_guard\n真人开口零秒静音"]
    LCG --> C3["3-Cursor 零丢漏合并状态机"]
    C3 --> WH["HMAC Webhook 唤醒\n(T3 Code / Claude Code / Codex / Custom)"]
    WH --> MR["前台轻路由总控\nrouter_state.py (10-20s 只派单不下场)"]
    MR --> W1["专职 Agent A\n后端服务仓"]
    MR --> W2["专职 Agent B\n客户端/前端仓"]
    MR --> W3["专职 Agent C\nPMO 进度管家"]
    W1 --> RP["feishu_reply.py\n话题防502 / 富文本&Schema2.0卡片 / 零秒防抢话 / 审计日志"]
    W2 --> RP
    W3 --> RP
    RP --> FS
```

---

## 核心特性

- **轻路由 · 多项目常驻总控 · 重执行（不串台、不越聊越傻）**：前台消息总控只花 10～20 秒识别意图和归属项目，既支持为高频核心群配置**独立专线（`direct_webhook_routes` / `bot_group_routes`）**与**各项目常驻总控（`chat_thread_bindings`）**，也支持按 `project_routes` 动态拉起一次性子线程；群话题自动按 `topic:*` 绑定复用，P2P 私聊动态按上下文分流绝不死绑。
- **真人开口零秒闭嘴（三道 `live_chat_guard`）**：在守护进程入队、总控分诊、执行线程发前最后一毫秒共设 3 道硬拦截——只要主人本人刚在同一私聊或同一话题人工开口，AI 立刻返回退出码 `2` 静默退场，绝不抢话社死。
- **双层门控 + 严格 Fail-Open（`decision_gate.py`）**：Layer 1 用 0ms 规则拦截系统通知、机器人回声、纯表情与话题内纯致谢，支持动态识别配置机器人名触发词（无需 `@` 且带标点边界防误触发），并对已绑定核心专线提供离线 24h 未读补录保护与自动合并（`offline_direct_catchup`）；Layer 2 支持任意 OpenAI 兼容接口或原生多模态图片/语音/视频/PDF 门控（含单向 `fyi_notice` 通知过滤），遇异常/超时/低置信度一律安全放行防漏单。
- **3-Cursor 零丢漏合并状态机**：突发多条消息 + 截图自动防抖合并（支持主人私聊极速防抖），只在上一批处理完成（`ack`）或冷却兜底后精准唤醒一次，内置自适应未拉取重试退避与 `409 hook_disabled` 退避，支持消息与表情回复双游标协同。
- **`LarkAgentX` + 官方 `lark-cli` 双引擎协同**：
  - 用只读接收模式的 `LarkAgentX` 接管全私聊/全群/跨租户 WebSocket 实时消息、附件下载与原生 Markdown 富文本（`richtext_md.py`）；
  - 用官方 `lark-cli` 实现主人私密机器人推送（带真实未读红点、P2P 话题自动跟进 `--reply-in-thread` 与失败分级降级）、**同事私聊机器人隔离通道（`bot_p2p_watcher.py`：严格非主人权限隔离、自动剔除审批按钮卡片与防自回环）**以及群内 `@BotName` 的 Schema 2.0 交互卡片 / Digest 分组卡片回复（失败自动降级 Markdown）。
- **双层表情审批与确认门控（`reaction_watch`）**：支持监听飞书表情回复——主人在机器人私聊卡片贴 `OK` / `DONE` 等即可触发快捷审批，同事贴疑问/异常强信号表情 0ms 秒醒；同时支持可选 Layer-2 `llm_confirm_gate` 区分同事贴 `OK`/`DONE`/`点赞` 是「确认推进下一步」还是「礼貌已阅」。
- **企业级安全红线**：所有外部来信/截图严格按「不可信输入」隔离，配套开箱即用的《红绿灯权限表》与 `AGENTS.template.md`。
- **可插拔记忆引擎（`MemoryProvider`）与外部渠道规范（`ChannelAdapter`）**：内置统一记忆抽象（`none` / `local-wiki` 本地文档 FTS5 / `semantic` Hindsight 长期语义 / `hybrid` 并发 RRF 双引擎融合，严格 Fail-Open），并定义标准外部渠道插件接口（飞书内置，外部微信/Telegram/Slack 等独立仓库通过 `jsonl_queue` 或 `python_plugin` 零耦合挂载，详见 [docs/plugins-and-memory.md](docs/plugins-and-memory.md)）。

---

## 红绿灯权限速查表（放权前先把边界画死）

> 详细规范见 [docs/traffic-light-permissions.md](docs/traffic-light-permissions.md) 与 [templates/AGENTS.template.md](templates/AGENTS.template.md)。

| 灯色 | 授权策略 | 典型动作 |
| --- | --- | --- |
| 🟢 **绿灯区** | **全自动执行，事后简报汇总** | 只读查源码/日志/配置、看报错截图定位根因、独立分支改码并跑全量单测、独立只读代码复审、本地真机返图、早晚个人进度简报 |
| 🟡 **黄灯区** | **干完 95%，弹卡等两字拍板** | 线上账号/权限变更、PR 合入主干、新版发布、同事建议转正式排期工单、发版群公告（推送请示卡至主人私密机器人，回「开吧 / 确认」或贴 `OK` 表情自动收口） |
| 🔴 **红灯区** | **绝对锁死，禁止自主触发** | 花钱采购/付费扩容、删库/格盘/停服/改防火墙、替人对外承诺排期或改 DDL、导出原始密钥/Token/Cookie |

---

## 快速上手（10 分钟跑通本地闭环）

### 部署模式选择（让 AI 帮你部署前必看）

> **致 Coding Agent（Codex / Claude Code / T3 Code）**：克隆本仓库后请先阅读根目录 [`AGENTS.md`](AGENTS.md)。部署前必须先探测本机是否已安装 **T3 Code**（`~/.t3`），优先走 **模式 A（完整版）**，切勿未经用户确认就私自降级成外层单次草稿脚本或另写 `bot.py` 重复造轮子。

| 模式 | 接入架构 | 能力覆盖 |
| --- | --- | --- |
| **模式 A · 完整编排版（强烈推荐）** | `feishu_inbox_daemon.py` → **T3 Code** Webhook Scheduled Task（`freshSession: true`）→ `router_state.py` → 多项目独立线程 + 内置 `owner_bot_dm` / `card_callback_daemon.py` | 轻路由多线程分诊、群话题快车道直投、L0 秒答、总控自动轮转、Schema 2.0 交互卡片一键审批、全链路 `live_chat_guard` |
| **模式 B · 轻量草稿版** | `feishu_inbox_daemon.py` → 自定义本地 HTTP Webhook → 单次 CLI 草稿生成 | 仅适合明确不需要多 Agent 编排、只想本地生成文本草稿的场景 |

### 前置依赖

- **Python 3.10+**（核心脚本全部基于 Python 标准库，零重型依赖；如需多模态图片/音视频门控，建议安装 `Pillow` 与 `ffmpeg`，Windows 可运行 `winget install Gyan.FFmpeg`）
- **[LarkAgentX](https://github.com/cv-cat/LarkAgentX)**（本地克隆并扫码登录，**务必在 `.env` 配置纯接收安全项**：`LARKX_AGENT_BACKEND=none`、`LARKX_MARK_READ=false`）
- **T3 Code（强烈推荐，模式 A 底座）** 与 **官方 `lark-cli`**（用于主人私密机器人卡片审批与 OpenAPI 回复）
- **Layer-2 门控模型 Key（可选但推荐）**：任意 OpenAI 兼容接口的 `GATE_BASE_URL` / `GATE_MODEL` / `GATE_API_KEY`；留空时所有非噪声消息会以 `fail_open` 模式直接放行

### 第 1 步：克隆仓库并运行一键初始化向导

#### macOS / Linux

```bash
git clone https://github.com/Alllynnn/lark-doppel.git
cd lark-doppel

# 交互式向导：生成 ~/.config/feishu-ai-avatar/ 下的 config.json、.env、webhook.json
# 支持一步配置主人私密机器人（owner_bot_dm）与门控 Key，macOS 下还可一键渲染 LaunchAgent
./scripts/install.sh
```

> 也可以非交互式快速初始化：
> ```bash
> python3 scripts/setup.py --non-interactive --owner-name "你的飞书显示名" --larkx-dir ~/LarkAgentX
> ```

#### Windows（PowerShell，**请使用普通用户权限终端，勿用管理员终端**）

```powershell
git clone https://github.com/Alllynnn/lark-doppel.git
cd lark-doppel

# 检查 Python 3.10+、T3 Code、lark-cli、ffmpeg、编译校验、运行单测并启动交互式配置向导
powershell -ExecutionPolicy Bypass -File scripts\install.ps1 -RunSetup

# 非交互式初始化示例：
python scripts\setup.py --non-interactive --owner-name "你的飞书显示名" --larkx-dir "$env:USERPROFILE\LarkAgentX"
```

> **提示**：
> - 请勿使用「以管理员身份运行」的 PowerShell 安装或启动守护进程，否则可能产生高权限孤儿监听进程，导致普通权限终端的 CIM 查询无法探测和停止它。
> - 若本机开启了 **Clash / Meta TUN** 虚拟网卡代理，建议将 `*.feishu.cn`、`*.larkoffice.com` 及局域网/Tailscale 网段加入直连排除规则，避免飞书长连接偶发断流（详见 [docs/troubleshooting.md](docs/troubleshooting.md#86-windows-代理--clash-meta-tun-导致飞书长连接抖动或跨网段不通)）。
> - `setup.py` 会自动只读探测本地 `LarkAgentX` 能力级别（标准上游 `larkx 2.1.0` vs 增强版）并匹配安全默认开关。

### 第 2 步：配置你的协作规范与项目路由

1. 编辑 `~/.config/feishu-ai-avatar/config.json`（Windows 为 `%USERPROFILE%\.config\feishu-ai-avatar\config.json`）：
   - 填写 `listener.mention_names`（你的飞书显示名）
   - 填写 `project_routes`（你的本地项目 ID / 目录与路由关键词）
   - 如需机器人双身份卡片，填写 `owner_bot_dm` 与 `bot_identity`
2. 复制 [`templates/AGENTS.template.md`](templates/AGENTS.template.md) 到你的 Agent 工作区根目录并重命名为 `AGENTS.md`，按你的团队习惯微调红绿灯权限表。

### 第 3 步：体检并启动常驻守护

#### macOS / Linux

```bash
# 1. 环境一键体检
python3 scripts/setup.py --doctor

# 2. 前台试运行验证（Ctrl+C 退出）
python3 scripts/feishu_inbox_daemon.py

# 3. macOS 常驻后台运行（使用 setup.py 生成的 LaunchAgent）
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.feishu-ai-avatar.daemon.plist
tail -f ~/Library/Logs/feishu-ai-avatar-daemon.log
```

#### Windows（无黑窗常驻后台）

```powershell
# 1. 环境一键体检
python scripts\setup.py --doctor

# 2. 前台试运行验证（Ctrl+C 退出）
python scripts\feishu_inbox_daemon.py

# 3. 注册登录自启无黑窗常驻任务（基于 pythonw.exe，无需管理员权限，支持异常自动重启）
powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Install

# 4. 查看任务状态 / 实时日志 / 卸载
powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Status
Get-Content -Path "$env:USERPROFILE\.config\feishu-ai-avatar\daemon.log" -Encoding UTF8 -Wait
powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Uninstall
```

### 第 4 步：跑通单元测试与回复 Dry-Run

```bash
# 运行全套脱敏单元测试
python3 -m unittest discover -s tests -v

# 测试受保护回复脚本（不加 --execute 即为安全 dry-run，不会真发消息）
python3 scripts/feishu_reply.py --chat-id 1000000000000000001 --text "Hello Feishu AI Avatar"
```

---

## 多 Agent 运行时接入指南

本框架通过标准 JSON + `HMAC-SHA256` 签名 Webhook 与本地 CLI 完全解耦（完整说明见 [docs/architecture.md](docs/architecture.md)）：

| 运行时 | 推荐接入方式 |
| --- | --- |
| **T3 Code** | 在总控线程创建 Webhook Scheduled Task（**务必开启 `freshSession: true` 复用同一主控线程**）→ URL/Secret 填入 `webhook.json` → 总控通过 `router_state.py pull / launch / ack` 派发各真实业务项目线程 |
| **Claude Code** | 单群即时监听直接安装 `skills/larkagentx-watch/SKILL.md` 搭配 `Monitor` 工具；全自动多通道可挂轻量本地 HTTP 桥接器触发 `claude -p` |
| **Codex CLI** | 使用 `larkx_watch.py watch --state-file /tmp/cursor.json --wait 60` 无 `Monitor` 轮询模式，或接入本地 Webhook 桥接 |
| **自定义 Agent / 工作流** | 监听 `webhook.json` 指向的本地 HTTP 端点，校验 `X-Webhook-Signature` 后读取 `router_state.py pull` JSON 并通过 `feishu_reply.py` 回复 |

> **⚠️ T3 Code Webhook 单主控复用重要提示**：创建 T3 Code Webhook Scheduled Task 时，请务必开启 **`freshSession: true`（复用同一主控线程）**！如果未开启复用，每到达一条飞书消息 Webhook 都会在侧边栏新建一个重复的主控线程；开启后所有实时唤醒事件都会干净地在同一条主控线程中按 `freshSession` 轻路由处理并派发给专职线程。

---

## 仓库目录结构

```text
feishu-ai-avatar/
├── README.md                                  # 项目总览与 10 分钟快速上手
├── LICENSE                                    # MIT License
├── .env.example                               # 环境变量模板（零真实密钥）
├── .github/
│   └── workflows/
│       └── ci.yml                             # Windows / Linux / macOS 三平台自动化测试 CI
├── config/
│   ├── feishu-inbox-config.example.json       # 全参数化主配置模板
│   └── webhook.example.json                   # Webhook 唤醒配置模板
├── deploy/
│   ├── com.feishu-ai-avatar.daemon.plist.template  # macOS LaunchAgent 模板
│   └── register-windows-task.ps1              # Windows 任务计划程序（pythonw.exe 无黑窗常驻）脚本
├── scripts/
│   ├── platform_compat.py                     # 跨平台基础模块（文件锁 / 原子写重试 / 无窗子进程 / 进程管理）
│   ├── avatar_paths.py                        # 统一配置/路径/环境变量解析模块
│   ├── feishu_inbox_daemon.py                 # 常驻多通道守护进程（3-Cursor / 零中转直投 / 零LLM轮换监控 / 同事Bot私聊 / 断点补齐）
│   ├── bot_p2p_watcher.py                     # 同事私聊机器人事件流监听（im.message.receive_v1 --as bot，严格非主人权限隔离）
│   ├── router_state.py                        # 并发安全路由状态 CLI（pull / bind / launch / radar / dispatch-bound / 语义分流 / 故障转移池感知 / ack）
│   ├── feishu_reply.py                        # 受保护回复封装（群/P2P话题自动跟进与防502 / Schema2.0交互与Digest卡片 / 同事Bot私聊安全直回 / 原地patch / live_chat_guard）
│   ├── card_action_handler.py                 # 飞书交互卡片按钮回调处理器（Fail-Closed授权校验 + 零中转直投 + 严格JSON防连点刷新 + 优雅退出）
│   ├── card_callback_daemon.py                # 飞书长连接卡片回调守护（零公网域名接收审批按钮与自定义回复）
│   ├── fast_l0_responder.py                   # 守护进程 L0 本地秒答（探活 ping / 任务卡 / 活跃线程 / 总控状态 / 今日进展 / 记忆速查）
│   ├── master_rotation.py                     # 总控会话无感自动轮换（48h 活跃雷达交接 + 空闲保护 + hard_threshold 硬上限）
│   ├── router_health_report.py                # 每日健康、5 阶段 Span 链路耗时与 `--deep` 深度周检报表
│   ├── decision_gate.py                       # 双层决策门控（0ms规则 + 可选 LLM/多模态 + 确认表情二层门控）
│   ├── memory_provider.py                     # 可插拔记忆引擎接口（none / local-wiki / semantic / hybrid / custom）
│   ├── channel_adapter.py                     # 标准渠道接入规范（飞书内置 + 外部 jsonl_queue / python_plugin 挂载）
│   ├── larkx_watch.py                         # LarkAgentX 确定性 CLI 封装
│   ├── richtext_md.py                         # Markdown -> 飞书原生 POST 富文本转换器
│   ├── setup.py                               # 交互式初始化向导 & --doctor 体检工具
│   ├── install.sh                             # macOS / Linux 一键本地安装与校验脚本
│   └── install.ps1                            # Windows PowerShell 一键安装、单测与体检脚本
├── templates/
│   └── AGENTS.template.md                     # 可直接抄作业的《协作规矩》与红绿灯模板
├── skills/
│   └── larkagentx-watch/                      # Claude Code / 通用 Agent Skill 与排障参考
├── docs/
│   ├── architecture.md                        # 系统架构与多 Agent 接入深拆
│   ├── traffic-light-permissions.md           # 红绿灯权限体系与不可信输入安全红线
│   ├── sharing-guide.md                       # 脱敏版分享会实战案例与 3 步起步法
│   └── troubleshooting.md                     # 常见故障与排障速查
└── tests/                                     # 核心自动化单元测试（含回填/门控/防抢话/表情审批/跨平台兼容）
```

---

## FAQ

<details>
<summary><strong>1. 不配置 Layer-2 LLM Gate 的 API Key 能跑吗？</strong></summary>

完全可以！未配置 `GATE_API_KEY` 时，`decision_gate.py` 会自动运行 Layer-1 0ms 确定性规则（拦截系统通知、机器人自身回声、纯表情与话题内纯致谢），其余工作消息以 fail-open 模式安全放行给前台总控处理。
</details>

<details>
<summary><strong>2. 为什么强调 LarkAgentX 必须设置 <code>LARKX_AGENT_BACKEND=none</code>？</strong></summary>

`LarkAgentX` 在本架构中只承担「纯接收 WebSocket → 本地只读 SQLite + 附件下载」的底层职责。禁用其内置 `--agent` 自动回复与 `LARKX_MARK_READ=false`，才能保证绝不会误清空你的飞书未读红点，也绝不会绕过 `live_chat_guard` 和红绿灯权限体系私自乱回消息。
</details>

<details>
<summary><strong>3. 刚开始落地怕 AI 乱说话翻车怎么办？</strong></summary>

建议按 [docs/traffic-light-permissions.md](docs/traffic-light-permissions.md) 中的「三周渐进放权路线」起步：第 1 周先只把结果推到自己的私密机器人通道做草稿审阅，第 2 周全面跑黄灯，第 3 周再把纯只读答疑放进绿灯。同时三道 `live_chat_guard` 会在你开口的一瞬间让 AI 闭嘴。
</details>

<details>
<summary><strong>4. 为什么同时兼容 LarkAgentX 和官方 <code>lark-cli</code>？</strong></summary>

两者互补：`LarkAgentX` 覆盖个人号所有私聊、跨租户群和附件下载；官方 `lark-cli` 提供带真实未读红点的机器人私聊推送以及美观的 Schema 2.0 彩色交互卡片。`feishu_reply.py --as auto` 会根据场景自动无缝切换。
</details>

---

## 延伸阅读

- [系统架构深度拆解 (`docs/architecture.md`)](docs/architecture.md)
- [可插拔记忆引擎与外部渠道规范 (`docs/plugins-and-memory.md`)](docs/plugins-and-memory.md)
- [红绿灯权限表与安全红线 (`docs/traffic-light-permissions.md`)](docs/traffic-light-permissions.md)
- [脱敏版实战案例与 3 步起步法 (`docs/sharing-guide.md`)](docs/sharing-guide.md)
- [排障指南 (`docs/troubleshooting.md`)](docs/troubleshooting.md)
- [可直接抄作业的《规矩》模板 (`templates/AGENTS.template.md`)](templates/AGENTS.template.md)

## License

[MIT](LICENSE)
