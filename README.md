<div align="center">

<img src="docs/assets/hero.png" alt="lark-doppel：你的个人工作分身" width="100%"/>

<br/>

[![Cross-Platform CI](https://github.com/Alllynnn/lark-doppel/actions/workflows/ci.yml/badge.svg)](https://github.com/Alllynnn/lark-doppel/actions/workflows/ci.yml)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Platforms](https://img.shields.io/badge/Platform-macOS_%7C_Linux_%7C_Windows-6366F1)](#快速开始)
[![License: MIT](https://img.shields.io/badge/License-MIT-0EA5E9)](LICENSE)

# 你的个人工作分身：活它干，话你点头才发。

把飞书、微信等聊天消息分派给真实代码仓里的 Claude Code / Codex，<br/>
查完、改完、拟好回复，再交给你一键拍板。

**简体中文** · [English](README.en.md)

[30 秒看懂](#30-秒看懂) · [核心卖点](#为什么敢把聊天软件交给它) · [它怎么工作](#它怎么工作) · [快速开始](#快速开始) · [让 Agent 帮你装](AGENTS.md) · [路线图](#路线图)

</div>

> [!WARNING]
> **上游协议与授权提示**：本仓库核心代码采用 [MIT License](LICENSE) 开源，但**飞书个人号全量收发**当前依赖第三方组件 [LarkAgentX](https://github.com/cv-cat/LarkAgentX)。它使用飞书网页版内部协议（非官方开放接口），存在风控/限流风险，且其许可证为 PolyForm Noncommercial（禁止商用）。本仓库 MIT 许可不覆盖该外部依赖；团队或商用评估请优先关注路线图中的「纯官方机器人模式」，个人使用前请遵守所在组织规定。

---

## 30 秒看懂

**以前**：群里报错 → 截屏存图 → 切窗口贴给 Coding Agent → 等结果 → 复制 → 切回聊天群发送

**现在**：

1. 同事在飞书群或微信里甩来一句「升级后打不开了」，附一张报错截图。
2. 分身识别对应项目，自动派给守在真实代码仓里的专职 Agent 查源码、看日志、跑单测。
3. 你的手机收到一张审阅卡片：根因结论、修复进展，以及已经拟好的回复草稿。
4. 你点一下 **「确认发送」**，回复精准回到原话题。

如果你已经在群里亲自回复过，分身会在发送前最后一刻复查并自动退场，绝不抢话。

---

## 为什么敢把聊天软件交给它

### 🛡️ 不抢话，不乱发
- **默认先审后发**：开箱默认拦截未经确认的外部消息发送（`auto_reply_feishu=false`），先给主人推草稿确认卡；如需更强硬件级防线，可开启 `card_button_only` 模式，强制要求真实点击卡片按钮签发的一次性凭证才能外发。
- **真人接管自动退场**：在入队、分诊、发送前设三道 `live_chat_guard` 检查——一旦发现你本人刚在同一会话/话题回复过，或已给同事消息贴了确认表情，分身立刻静默退场。

### 🔁 消息进来，结果出去，中间不用你搬
- **对外是一个分身，对内是一支 Agent 小队**：按项目路由自动分派到各自独立的代码仓线程（兼容 T3 Code / Claude Code / Codex / 任意自定义 Webhook Agent），每个项目上下文隔离、不串台，告别把所有群聊塞进同一个越聊越傻的窗口。
- **跨 IM 多入口扩展**：飞书作为深度一等公民（群/私聊/话题/表情/富文本/交互卡全打通），微信、Telegram、Slack 等外部入口通过标准 [`ChannelAdapter`](docs/plugins-and-memory.md) 插件协议接入，统一汇入同一套分诊、记忆与防撞闭环。

### 🎛️ 一张卡，批完今天的事
- **审阅模式 3-Tab 工作台卡**：把「待审回复、待拍板事项、近期已处理」收进一张常驻卡片，点 Tab 瞬切、支持 `#N <修改意见>` 定向修订，告别卡片刷屏。
- **可选个人号直发**：用 [`--direct-review` 生成独立审稿卡](docs/traffic-light-permissions.md#可选的个人号审稿卡直发)。确认后按已审原稿发送，取消或接管就地处理，仅改稿唤醒承办线程。
- **零公网域名卡片回调**：点击按钮或提交补充意见毫秒级直投原执行线程，审批后原地刷新防连点，长原文自动收纳进飞书 Card 2.0 原生折叠面板（`collapsible_panel`）。

### 🚪 同事能问，但拿不到你的权限
- 可选开启同事私聊机器人隔离通道：新同事首次来信默认拦截并向你推送审批卡，由你一键决定「同意并永久加白 / 仅放行本次 / 静默拒绝」；非主人会话在代码层剥离审批按钮与主人特权，杜绝越权或冒用个人号。

---

## 它怎么工作

```mermaid
flowchart LR
    subgraph IN["多 IM 入口"]
        A1["飞书（一等公民）<br/>群 / 私聊 / 话题 / 卡片"]
        A2["微信等外部入口<br/>ChannelAdapter 插件"]
    end

    A1 & A2 --> B{"筛选 & 防撞<br/>规则门控 + live_chat_guard"}
    B -->|"噪音 / 你已亲自回复"| Z["保持安静"]
    B -->|"需要处理"| C["前台总控分派"]
    C --> D["专职 Agent A<br/>服务端业务仓"]
    C --> E["专职 Agent B<br/>客户端 / 前端仓"]
    D & E --> F["草稿 / 决策工作台卡"]
    F -->|"你点确认"| G["发前复查"]
    G --> H["精准回到原会话"]
```

核心编排引擎基于 **Python 3.10+ 标准库**（内置 SQLite WAL 事务账本、跨平台文件锁、原子写、无黑窗子进程封装，已通过 239 项跨平台自动化单测）。想深入了解 3-Cursor 状态机、L0/L1/L2 分级响应、双活熔断门控、总控/专线无感轮换与可插拔 `MemoryProvider`，请参阅 [**系统架构深度拆解**](docs/architecture.md)。

---

## 适合你吗？

- **适合**：每天在飞书/微信和 Coding Agent 之间反复搬运消息、能自行维护本地常驻服务的开发者或研发负责人。
- **暂不适合**：需要官方 SLA 商业支持、开箱多租户，或组织策略完全禁止使用非官方网页协议接入个人号的团队（可关注下方路线图中的「纯官方机器人模式」）。

---

## 快速开始

### 方式一：让 Coding Agent 帮你装（推荐）

把下面这句话直接发给你的 **T3 Code / Claude Code / Codex**：

> 克隆 https://github.com/Alllynnn/lark-doppel ，先阅读 `AGENTS.md`，检查我的本机环境，说明「模式 A（完整编排版）」与「模式 B（轻量草稿版）」的区别，等我确认后再安装。

### 方式二：手动安装

**前置条件**：Python 3.10+；若使用完整飞书编排，需准备 [LarkAgentX](https://github.com/cv-cat/LarkAgentX)（`.env` 中务必配置 `LARKX_AGENT_BACKEND=none` 与 `LARKX_MARK_READ=false`）、官方 `lark-cli`（用于机器人私聊与交互卡片）以及 T3 Code（或 Claude Code / Codex）。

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

# 交互式初始化配置与体检
./scripts/install.sh
python3 scripts/setup.py --doctor

# 终端 1：启动消息收件与分诊守护
python3 scripts/feishu_inbox_daemon.py

# 终端 2：启动飞书交互卡片按钮回调（点击按钮必开）
python3 scripts/card_action_handler.py --consume --reconnect
```

</td>
<td>

```powershell
git clone https://github.com/Alllynnn/lark-doppel.git
cd lark-doppel

# 环境探测、单测自检并启动交互式配置向导
powershell -ExecutionPolicy Bypass -File scripts\install.ps1 -RunSetup
python scripts\setup.py --doctor

# 注册无黑窗登录自启任务（自动托管收件守护 + 卡片回调）
powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Install
```

</td>
</tr>
</table>

> **后台常驻提示**：
> - **macOS**：仓库提供收件守护模板 [`deploy/com.feishu-ai-avatar.daemon.plist.template`](deploy/com.feishu-ai-avatar.daemon.plist.template)；使用交互卡片时请同时后台托管 `card_action_handler.py --consume --reconnect`。
> - **Linux**：可自行通过 `systemd` 托管上述两个常驻进程。
> - **Windows 代理提示**：若开启 Clash / Meta TUN，请将 `*.feishu.cn`、`*.larkoffice.com` 与局域网/Tailscale 网段加入直连排除（详见 [故障排障](docs/troubleshooting.md)）。

---

## 能力与默认状态

开箱默认走**保守安全策略**，进阶能力按需在 `config.json` 中开启：

| 能力 | 默认状态 | 配置开关 / 说明 |
| :--- | :---: | :--- |
| 对外回复先确认（防误发拦截） | ✅ 默认开启 | `permissions.auto_reply_feishu = false`（更严可切 `approval_mode = "card_button_only"`） |
| 真人接管保护（`live_chat_guard`） | ✅ 默认开启 | `permissions.live_chat_guard.enabled = true` |
| 审阅模式 3-Tab 工作台卡 | ✅ 默认开启 | `interactive_cards.review_workbench.enabled = true`（需配置机器人与卡片回调） |
| 主人私聊事件级话题自动归集 | ✅ 默认开启 | `owner_bot_dm.event_threading.enabled = true`（同任务卡片与追问归集在同一话题，支持 `--topic-key` / `--new-topic`） |
| Layer-1 0ms 规则门控 | ✅ 默认开启 | `decision_gate.enabled = true`（配 `GATE_API_KEY` 后启用 Layer-2 LLM；多模态默认关闭） |
| L0 守护进程本地秒答 | ⚪ 按需开启 | `fast_l0.enabled` |
| 已绑话题 / 专线零中转直投 | ⚪ 按需开启 | `fast_path.zero_hop_direct_dispatch.enabled` |
| 总控会话无感自动轮换 | ⚪ 按需开启 | `auto_rotation.enabled` |
| 同事私聊机器人 & 新人审批门控 | ⚪ 按需开启 | `bot_p2p_dm.enabled` |
| 个人号 / 机器人双身份路由策略 | ⚪ 按需开启 | `permissions.identity_routing.enabled` |
| 微信等外部 IM 渠道插件 | ⚪ 按需开启 | `channels.external[]`（详见 [插件与记忆规范](docs/plugins-and-memory.md)） |

---

## 同类方案对比

| 维度 | 手动复制粘贴 | 普通飞书 Bot | OpenClaw（飞书渠道） | **lark-doppel** |
| :--- | :--- | :--- | :--- | :--- |
| **核心定位** | 人做中转 | 问答入口 | 通用多渠道助手 | **跨 IM 个人工作分身（飞书深度优先）** |
| **飞书身份** | 你本人 | 仅机器人 | 机器人 | **个人号 + 机器人双身份互补** |
| **对外回复策略** | 手动发送 | 通常直接回复 | 视具体配置 | **默认先出草稿卡，你点头才发** |
| **你已亲自回复** | 不适用 | 通常不感知 | — | **三道 `live_chat_guard` 发前复查并退场** |
| **真实代码仓闭环** | 人工切窗口 | 无 | 视技能配置 | **按项目分派到独立业务仓 Coding Agent** |
| **主要代价** | 消耗注意力 | 能力受限 | 视插件配置 | **本地部署较重；飞书个人号暂依赖非官方协议** |

---

## 路线图

- [ ] **纯官方飞书机器人模式**：不依赖个人号网页协议，零封号风险、团队可合规商用（覆盖 @群聊、机器人私聊与 Schema 2.0 交互卡片）。
- [ ] **独立自研 MIT 飞书个人号接收器**：从零洁净室实现轻量收发模块，移除外部非商用协议依赖，实现一体化部署。
- [ ] **更多官方化 IM 渠道插件**：沉淀微信、Telegram、Slack 等外部入口的即插即用参考实现。

---

## 文档导航

| 文档 | 内容 |
| :--- | :--- |
| [**系统架构深度拆解**](docs/architecture.md) | 3-Cursor 状态机、分级响应、Webhook 协议与多 Agent 运行时接入 |
| [**红绿灯权限与安全红线**](docs/traffic-light-permissions.md) | 绿/黄/红灯边界、不可信输入隔离与三周渐进放权法 |
| [**记忆引擎与渠道插件规范**](docs/plugins-and-memory.md) | `MemoryProvider` 四模式配置与 `ChannelAdapter`（微信等）接入指南 |
| [**脱敏实战案例与上手指南**](docs/sharing-guide.md) | 真实研发协作落地范例与配置经验 |
| [**常见故障排障速查**](docs/troubleshooting.md) | 飞书 502、Windows TUN 代理、卡片回调与权限排查 |
| [**《规矩》协作模板**](templates/AGENTS.template.md) | 直接复制到工作区即可使用的多 Agent 红绿灯手册 |
| [**Coding Agent 部署指南**](AGENTS.md) | 让 T3 Code / Claude Code / Codex 自动部署时的防跑偏规范 |

---

<div align="center">

Made with ❤️ for builders who want a **personal AI work double**, not more copy-pasting.

[MIT License](LICENSE)

</div>
