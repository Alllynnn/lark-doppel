# Coding Agent Deployment Guide (`AGENTS.md`)

> **READ THIS FIRST** whenever a user asks you to clone, deploy, or configure `Alllynnn/lark-doppel` (Feishu AI Avatar).

## 1. Detect Existing Agent Runtime Before Choosing an Architecture

Before writing any wrapper script or asking the user to downgrade features, inspect the host machine:

1. Check if **T3 Code** is already installed (`~/.t3`, `%USERPROFILE%\.t3`, or `t3` in PATH).
2. Check if **Claude Code** (`claude`), **Codex** (`codex`), **lark-cli**, or **ffmpeg** is installed.
3. Run `python scripts/setup.py --doctor` (or `python3 scripts/setup.py --doctor` on macOS/Linux) to inspect runtime capabilities.

## 2. Deployment Mode Selection (Ask the User Explicitly)

Always present the two supported modes clearly so the user knows what they are choosing:

| Mode | Architecture | What You Get |
| --- | --- | --- |
| **Mode A · Full Orchestration (Recommended)** | `feishu_inbox_daemon.py` → **T3 Code** Webhook Scheduled Task (`freshSession: true`) → `router_state.py` → per-project worker threads + `owner_bot_dm` / `card_callback_daemon.py` | Multi-thread project routing, topic fast-path, L0 instant replies, auto master rotation, Schema 2.0 interactive approval cards, full `live_chat_guard` |
| **Mode B · Lightweight Draft-Only** | `feishu_inbox_daemon.py` → custom local HTTP webhook → single-shot CLI draft generation | Simple local draft generation only (no multi-agent orchestration, no topic fast-path, no auto-rotation) |

- **Default to Mode A** whenever T3 Code is already installed or the user wants the full Feishu AI Avatar experience.
- **Never silently downgrade to Mode B** (e.g., writing an ad-hoc stateless `draft.py`) without first explaining the capability difference to the user and getting explicit confirmation.

## 3. Anti-Drift Guardrails (Do Not Reinvent Built-in Components)

1. **Do NOT write a custom `bot.py` for Feishu private-chat approval.**
   - This repository already ships dual-identity owner-bot approval (`owner_bot_dm` + `bot_identity` in `config.json`, `scripts/feishu_reply.py`, `scripts/card_action_handler.py`, and `scripts/card_callback_daemon.py`).
   - When the user provides a Feishu self-built app (`App ID` / `App Secret`), configure `lark-cli` + `owner_bot_dm` / `bot_identity` via `scripts/setup.py` instead of writing a parallel long-connection bot script outside the repo.
2. **Do NOT leave `GATE_API_KEY` silently blank when `decision_gate.enabled=true`.**
   - Leaving `GATE_API_KEY` empty causes every non-noise message to bypass Layer-2 LLM gating in `fail_open` mode.
   - Explicitly ask the user for an OpenAI-compatible `GATE_BASE_URL` / `GATE_MODEL` / `GATE_API_KEY`, or explicitly confirm setting `decision_gate.enabled=false`.
3. **Do NOT silently disable `multimodal` just because `ffmpeg` is missing.**
   - Prompt the user to install `ffmpeg` (Windows: `winget install Gyan.FFmpeg`; macOS: `brew install ffmpeg`; Linux: `apt install ffmpeg`) and re-run tests.
4. **Do NOT silently loosen the default external-reply confirmation policy.**
   - By default, this open-source repo ships tightened for outgoing Feishu replies: `persona.autonomy_mode = "strict"`, `permissions.auto_reply_feishu = false`, `permissions.reply_flow = "confirm_before_send"`.
   - `scripts/feishu_reply.py` enforces this in code (blocking unconfirmed `--execute` sends to external chats with exit code `3` / `aborted: "confirmation_required"` while always allowing `owner_bot_dm` for draft approval cards).
   - Never flip `permissions.auto_reply_feishu` to `true` or switch `--autonomy-mode` to `balanced`/`turbo` without explicit confirmation from the user.
5. **Windows background execution & proxy hygiene:**
   - Use `powershell -ExecutionPolicy Bypass -File deploy\register-windows-task.ps1 -Install` (windowless `pythonw.exe` Task Scheduler job) instead of ad-hoc foreground `.cmd` windows.
   - Always run in a **standard (non-admin)** PowerShell window.
   - If the user runs Clash / Meta TUN proxy on Windows, remind them to exclude Feishu domains (`*.feishu.cn`, `*.larkoffice.com`) and private/Tailscale CIDRs (RFC 1918 LAN ranges, `100.64.0.0/10`) from TUN hijacking if WebSocket disconnects or local/LAN connections time out.
