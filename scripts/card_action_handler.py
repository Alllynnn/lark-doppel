#!/usr/bin/env python3
"""Feishu Interactive Card Action Callback Handler (Zero-Hop Direct Dispatch).

Consumes `card.action.trigger` events from `lark-cli event consume card.action.trigger --as bot`,
validates the operator against the authorized owner allowlist, dispatches the approval/action
directly to the bound execution thread via `t3 thread send` (<1s, zero LLM middleman),
and updates the card in-place so buttons cannot be double-clicked.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Optional, Set, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import feishu_reply  # noqa: E402
import router_state  # noqa: E402

DEFAULT_CONFIG_PATH = router_state.CONFIG_PATH
SEEN_EVENTS_LIMIT = 500


def _authorized_operator_ids(cfg: Dict[str, Any]) -> Set[str]:
    out: Set[str] = set()
    dm = cfg.get("owner_bot_dm") if isinstance(cfg.get("owner_bot_dm"), dict) else {}
    owner_oid = str(dm.get("owner_open_id") or "").strip()
    if owner_oid:
        out.add(owner_oid)
    ic = cfg.get("interactive_cards") if isinstance(cfg.get("interactive_cards"), dict) else {}
    for x in (ic.get("authorized_open_ids") or []):
        s = str(x or "").strip()
        if s:
            out.add(s)
    return out


def _extract_operator_open_id(event: Dict[str, Any]) -> str:
    for key in ("operator_open_id", "open_id", "user_open_id"):
        v = str(event.get(key) or "").strip()
        if v:
            return v
    op = event.get("operator")
    if isinstance(op, dict):
        for key in ("open_id", "operator_open_id", "user_id"):
            v = str(op.get(key) or "").strip()
            if v:
                return v
    return ""


def _parse_action_value(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    s = str(raw or "").strip()
    if not s:
        return {}
    try:
        parsed = json.loads(s)
        return parsed if isinstance(parsed, dict) else {"action": s}
    except Exception:
        return {"action": s}


def _default_update_card(
    token: str,
    message_id: str,
    status_text: str,
    title: str = "审批操作已确认",
) -> Tuple[bool, str]:
    lark_cli = feishu_reply._find_lark_cli()
    card_json = feishu_reply._build_bot_card_json(
        status_text,
        title,
        progress_stage="已确认",
        progress_steps="待确认,已确认,执行中",
    )
    if token:
        body = json.dumps({"token": token, "card": json.loads(card_json)}, ensure_ascii=False)
        cmd = [lark_cli, "api", "POST", "/open-apis/interactive/v1/card/update", "--as", "bot", "--data", "-"]
        proc = subprocess.run(cmd, input=body, capture_output=True, text=True, timeout=20)
        if proc.returncode == 0:
            return True, "card_update_token"
    if message_id:
        body = json.dumps({"content": card_json}, ensure_ascii=False)
        cmd = [lark_cli, "im", "messages", "patch", "--as", "bot", "--message-id", message_id, "--data", "-"]
        proc = subprocess.run(cmd, input=body, capture_output=True, text=True, timeout=20)
        if proc.returncode == 0:
            return True, "messages_patch"
        return False, (proc.stderr or proc.stdout or f"rc={proc.returncode}")[:200]
    return False, "no token or message_id"


def handle_card_action_event(
    event: Dict[str, Any],
    cfg: Dict[str, Any],
    *,
    send_fn: Optional[Callable[[str, str], Tuple[bool, Dict[str, Any], str]]] = None,
    update_card_fn: Optional[Callable[[str, str, str, str], Tuple[bool, str]]] = None,
    seen_event_ids: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    """Process one `card.action.trigger` event with strict owner authorization & zero-hop dispatch."""
    event_id = str(event.get("event_id") or "").strip()
    if seen_event_ids is not None and event_id:
        if event_id in seen_event_ids:
            return {"ok": True, "action": "skip", "reason": "duplicate_event", "event_id": event_id}
        if len(seen_event_ids) >= SEEN_EVENTS_LIMIT:
            seen_event_ids.clear()
        seen_event_ids.add(event_id)

    op_oid = _extract_operator_open_id(event)
    allowed = _authorized_operator_ids(cfg)
    if allowed and op_oid not in allowed:
        return {
            "ok": False,
            "action": "rejected",
            "reason": "unauthorized_operator",
            "operator_open_id": op_oid,
            "event_id": event_id,
        }

    val = _parse_action_value(event.get("action_value") or (event.get("action") or {}).get("value"))
    target_tid = str(val.get("source_thread") or val.get("thread_id") or "").strip()
    action_code = str(val.get("action") or event.get("action_name") or "").strip()
    label = str(val.get("label") or action_code or "确认").strip()
    prompt_text = str(val.get("prompt") or label).strip()
    owner_dm_chat = str(((cfg.get("owner_bot_dm") or {}).get("chat_id")) or "").strip()
    chat_id = str(val.get("chat_id") or event.get("chat_id") or owner_dm_chat).strip()
    message_id = str(event.get("message_id") or event.get("open_message_id") or "").strip()
    token = str(event.get("token") or "").strip()

    excluded = router_state._excluded_master_threads(cfg)
    if router_state._is_non_worker_source_thread(target_tid, excluded):
        return {
            "ok": False,
            "action": "rejected",
            "reason": "invalid_or_non_worker_target_thread",
            "target_thread": target_tid,
            "event_id": event_id,
        }

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    dispatch_msg = "\n".join(
        [
            "【飞书卡片按钮一键审批 · 零中转直投】",
            f"- 操作时间：{now_str}",
            f"- 会话：`chat_id={chat_id}`，原卡片：`{message_id or 'unknown'}`",
            f"- 点击按钮：**{label}**（`action={action_code}`）",
            f"- 指令内容：{prompt_text}",
            "",
            "【执行要求】",
            "1. 主人已通过飞书交互卡片一键拍板，请立刻按该选项推进执行。",
            "2. 完成后直接调用 `feishu_reply.py`（带 `--force-after-owner`）汇报，或使用 `--update-message-id` 原地刷新进度卡片（勿回传总控）。",
        ]
    )

    if send_fn is None:
        t3_bin = router_state._resolve_t3_bin(cfg)
        send_fn = lambda tid, body: router_state.t3_cli_thread_send(tid, body, t3_bin=t3_bin, timeout=20)

    ok, res, err = send_fn(target_tid, dispatch_msg)
    if not ok:
        return {
            "ok": False,
            "action": "dispatch_failed",
            "target_thread": target_tid,
            "error": err,
            "event_id": event_id,
        }

    if message_id:
        router_state.record_span_events(
            "card_action_dispatched",
            "card_action",
            [message_id],
            extra={"target_thread": target_tid, "card_action": action_code},
        )

    upd_fn = update_card_fn or _default_update_card
    upd_ok, upd_note = upd_fn(
        token,
        message_id,
        f"主人已于 {now_str} 点击 **「{label}」**，指令已秒级直投原任务执行。",
        f"已确认 · {label}",
    )

    return {
        "ok": True,
        "action": "dispatched",
        "event_id": event_id,
        "target_thread": target_tid,
        "card_action": action_code,
        "label": label,
        "run_id": res.get("runId") if isinstance(res, dict) else None,
        "card_updated": upd_ok,
        "card_update_via": upd_note,
    }


def consume_loop(cfg_path: Path) -> int:
    """Long-running consumer attached to `lark-cli event consume card.action.trigger --as bot`."""
    lark_cli = feishu_reply._find_lark_cli()
    cmd = [lark_cli, "event", "consume", "card.action.trigger", "--as", "bot"]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
    seen: Set[str] = set()
    assert proc.stdout is not None
    for line in proc.stdout:
        raw = line.strip()
        if not raw or not raw.startswith("{"):
            continue
        try:
            ev = json.loads(raw)
        except Exception:
            continue
        if not isinstance(ev, dict):
            continue
        cfg = router_state._load_json(cfg_path, {})
        res = handle_card_action_event(ev, cfg, seen_event_ids=seen)
        print(json.dumps(res, ensure_ascii=False), flush=True)
    return proc.wait()


def main() -> int:
    parser = argparse.ArgumentParser(description="Feishu interactive card button callback handler")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--consume", action="store_true", help="Attach to `lark-cli event consume card.action.trigger --as bot`")
    parser.add_argument("--event-json", default="", help="Process a single event JSON payload (for testing)")
    args = parser.parse_args()

    cfg_path = Path(args.config).expanduser()
    if args.consume:
        return consume_loop(cfg_path)
    if args.event_json:
        ev = json.loads(args.event_json)
        cfg = router_state._load_json(cfg_path, {})
        res = handle_card_action_event(ev, cfg)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1
    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
