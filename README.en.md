<div align="center">

<img src="docs/assets/hero.png" alt="lark-doppel — Your personal AI work double" width="100%"/>

<br/>

[![Cross-Platform CI](https://github.com/Alllynnn/lark-doppel/actions/workflows/ci.yml/badge.svg)](https://github.com/Alllynnn/lark-doppel/actions/workflows/ci.yml)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Platforms](https://img.shields.io/badge/Platform-macOS_%7C_Linux_%7C_Windows-6366F1)](#quick-start)
[![License: MIT](https://img.shields.io/badge/License-MIT-0EA5E9)](LICENSE)

# Your personal work double. It does the work. You approve what gets sent.

Route Feishu (Lark), WeChat, and other chat messages to Claude Code / Codex in your real repos.<br/>
Agents investigate, fix, and draft the reply. By default, nothing goes out until you tap approve.

[简体中文](README.md) · **English**

[30-Second Flow](#30-second-flow) · [Why Trust It](#why-trust-it-with-your-chats) · [How It Works](#how-it-works) · [Quick Start](#quick-start) · [Let Your Agent Install It](AGENTS.md) · [Roadmap](#roadmap)

</div>

> [!WARNING]
> **Upstream Protocol & License Notice**: This repository is licensed under the [MIT License](LICENSE). However, optional **personal Feishu (Lark) account** ingestion currently relies on the third-party project [LarkAgentX](https://github.com/cv-cat/LarkAgentX), which uses unofficial Feishu Web internal protocols (carrying account risk) and is licensed under PolyForm Noncommercial (non-commercial use only). Our MIT license does not cover that external dependency. For commercial or team deployments, see the **Pure Official Bot Mode** on the roadmap below.

---

## 30-Second Flow

**Before**: Bug report in chat → screenshot → switch windows → paste to coding agent → wait → copy → paste back into chat.

**With `lark-doppel`**:

1. A teammate drops `"App crashes after upgrade"` with a screenshot in Feishu (Lark) or WeChat.
2. Your double routes the issue to the specialist coding agent living inside the right repository.
3. Your phone receives a single interactive card: root cause, fix status, and a drafted reply.
4. You tap **Approve & Send**, and the reply lands cleanly in the original thread.

**Already replied yourself?** It checks right before sending (`live_chat_guard`) and silently backs off—never talking over you.

---

## Why Trust It With Your Chats

### 🛡️ Never Talks Over You, Never Sends Unapproved
- **Confirm-before-send by default**: Outgoing replies to external chats are blocked by default (`auto_reply_feishu=false`) and routed to your private bot DM as draft approval cards. For stricter enforcement, enable `card_button_only` to require a one-time cryptographic token issued only by an actual button click.
- **3-stage `live_chat_guard`**: Checks at enqueue, triage, and the final millisecond before sending. If you already replied manually—or reacted to the teammate's message—your double steps aside automatically.

### 🔁 One Double Outside, A Squad of Repo Agents Inside
- **Per-repo isolated agents**: Routes each project to its own dedicated agent thread (compatible with T3 Code, Claude Code, Codex, or any custom Webhook agent)—no context pollution across unrelated chats.
- **Multi-IM ingress**: Feishu (Lark) is a first-class built-in channel; WeChat, Telegram, Slack, and other messengers attach via the standard [`ChannelAdapter`](docs/plugins-and-memory.md) plugin contract into the same routing, memory, and guardrails pipeline.

### 🎛️ One Card to Review Your Day
- **3-Tab Review Workbench**: Consolidates pending reply drafts, decisions, and recent history into a single persistent interactive card with instant tab switching and `#N <feedback>` targeted revisions.
- **Zero-public-domain callbacks**: Button clicks and custom feedback route straight back to the originating worker thread over long-lived connections, with long content tucked into native Feishu Card 2.0 `collapsible_panel`s.

### 🚪 Teammates Can Ask, Without Getting Your Privileges
- Optional isolated colleague-bot DM channel: first-time teammates are held for your one-tap approval (`Allow & Whitelist / Once / Reject`), and non-owner sessions are stripped of approval buttons and personal-account privileges in code.

---

## How It Works

```mermaid
flowchart LR
    subgraph IN["Multi-IM Ingress"]
        A1["Feishu / Lark (First-Class)<br/>Groups / DMs / Topics / Cards"]
        A2["WeChat & Others<br/>ChannelAdapter Plugins"]
    end

    A1 & A2 --> B{"Gate & Guard<br/>Rules + live_chat_guard"}
    B -->|"Noise / You replied"| Z["Stay Quiet"]
    B -->|"Actionable"| C["Router Master"]
    C --> D["Specialist Agent A<br/>Backend Repo"]
    C --> E["Specialist Agent B<br/>Client Repo"]
    D & E --> F["Draft / Decision Card"]
    F -->|"You approve"| G["Pre-Send Re-Check"]
    G --> H["Reply in Original Thread"]
```

Core orchestration runs on **Python 3.10+ stdlib only** (SQLite WAL state ledger, cross-platform file locks, atomic writes, windowless subprocesses, covered by 239 cross-platform unit tests). See [`docs/architecture.md`](docs/architecture.md) for the deep dive (in Chinese).

---

## Quick Start

### Option 1: Let Your Coding Agent Install It (Recommended)

Send this prompt to **T3 Code / Claude Code / Codex**:

> Clone https://github.com/Alllynnn/lark-doppel, read `AGENTS.md` first, inspect my local environment, explain the difference between Mode A (Full Orchestration) and Mode B (Lightweight Draft-Only), and wait for my choice before installing.

### Option 2: Manual Setup (macOS / Linux / Windows)

Prerequisites: Python 3.10+, [LarkAgentX](https://github.com/cv-cat/LarkAgentX) (with `LARKX_AGENT_BACKEND=none` and `LARKX_MARK_READ=false` in `.env`), official `lark-cli`, and T3 Code (or Claude Code / Codex).

```bash
git clone https://github.com/Alllynnn/lark-doppel.git
cd lark-doppel

# Interactive setup & doctor check (Windows: scripts\install.ps1 -RunSetup)
./scripts/install.sh
python3 scripts/setup.py --doctor

# Terminal 1: Inbox & triage daemon
python3 scripts/feishu_inbox_daemon.py

# Terminal 2: Interactive card button callback consumer (required for button clicks)
python3 scripts/card_action_handler.py --consume --reconnect
```

On Windows, register windowless background auto-start (covering both inbox daemon and card callbacks) with:

```powershell
powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Install
```

---

## Capabilities & Default State

| Capability | Default | Config Flag |
| :--- | :---: | :--- |
| Confirm-before-send for external chats | ✅ On | `permissions.auto_reply_feishu = false` (or `approval_mode = "card_button_only"`) |
| Human-takeover guard (`live_chat_guard`) | ✅ On | `permissions.live_chat_guard.enabled = true` |
| 3-Tab Review Workbench card | ✅ On | `interactive_cards.review_workbench.enabled = true` |
| Owner DM event-level topic grouping | ✅ On | `owner_bot_dm.event_threading.enabled = true` (groups cards & follow-ups per task; supports `--topic-key` / `--new-topic`) |
| Layer-1 0ms deterministic gate | ✅ On | `decision_gate.enabled = true` (add `GATE_API_KEY` for Layer-2 LLM) |
| L0 instant local responder | ⚪ Opt-in | `fast_l0.enabled` |
| Zero-hop topic / direct dispatch | ⚪ Opt-in | `fast_path.zero_hop_direct_dispatch.enabled` |
| Automatic master thread rotation | ⚪ Opt-in | `auto_rotation.enabled` |
| Colleague bot DM & approval gate | ⚪ Opt-in | `bot_p2p_dm.enabled` |
| Dual-identity routing policy | ⚪ Opt-in | `permissions.identity_routing.enabled` |
| WeChat & external IM plugins | ⚪ Opt-in | `channels.external[]` |

---

## Roadmap

- [ ] **Pure Official Feishu Bot Mode**: Zero personal-account web protocol dependency, zero ban risk, commercial-friendly (group `@mentions`, bot DMs, Schema 2.0 interactive cards).
- [ ] **Clean-Room MIT Personal Feishu Receiver**: Self-contained MIT-licensed receiver module to replace the external non-commercial dependency.
- [ ] **Turnkey External IM Plugins**: Reference adapters for WeChat, Telegram, and Slack via `ChannelAdapter`.

---

<div align="center">

Made with ❤️ for builders who want a **personal AI work double**, not more copy-pasting.

[MIT License](LICENSE)

</div>
