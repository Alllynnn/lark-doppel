#!/usr/bin/env python3
"""Feishu Interactive Card Callback Persistent-Connection Daemon.

Listens for `card.action.trigger` callbacks over Feishu's official WebSocket
persistent connection (`lark_oapi.ws.Client`), records each decision / custom
reply to a local JSONL log, and immediately returns a Schema 2.0 card update
+ success toast so users get instant visual feedback with zero public domain.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import lark_oapi as lark
from lark_oapi.event.callback.model.p2_card_action_trigger import (
    CallBackCard,
    CallBackToast,
    P2CardActionTrigger,
    P2CardActionTriggerResponse,
)

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import platform_compat  # noqa: E402


def _load_env_file(path: Path) -> Dict[str, str]:
    out: Dict[str, str] = {}
    if not path.is_file():
        return out
    for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def _load_app_credentials(
    app_id_arg: str = "",
    lark_cli_config: Optional[Path] = None,
) -> Tuple[str, str]:
    env_file_vals = _load_env_file(avatar_paths.get_state_dir() / ".env")
    env_id = (os.environ.get("FEISHU_APP_ID") or env_file_vals.get("FEISHU_APP_ID") or app_id_arg or "").strip()
    env_secret = (os.environ.get("FEISHU_APP_SECRET") or env_file_vals.get("FEISHU_APP_SECRET") or "").strip()
    if env_id and env_secret:
        return env_id, env_secret

    cfg_path = lark_cli_config or (Path.home() / ".lark-cli" / "config.json")
    if cfg_path.is_file():
        data = json.loads(cfg_path.read_text(encoding="utf-8"))
        apps = data.get("apps") if isinstance(data, dict) else []
        if isinstance(apps, list):
            for app in apps:
                if not isinstance(app, dict):
                    continue
                aid = str(app.get("appId") or "").strip()
                raw_sec = app.get("appSecret")
                asec = raw_sec.strip() if isinstance(raw_sec, str) else ""
                if not aid or not asec:
                    continue
                if not app_id_arg or aid == app_id_arg:
                    return aid, asec
    raise RuntimeError(
        "Unable to resolve plaintext Feishu appId/appSecret from env or "
        f"{avatar_paths.get_state_dir() / '.env'} (set FEISHU_APP_ID and FEISHU_APP_SECRET)"
    )


def _build_confirmed_card(
    decision_id: str,
    summary_text: str,
    operator_open_id: str = "",
) -> Dict[str, Any]:
    ts = datetime.now().strftime("%H:%M:%S")
    md_lines = [
        "已收到操作，审批结果以业务处理为准。",
        "",
        f"决策编号：`{decision_id}` · 接收时间：{ts}",
    ]
    if operator_open_id:
        md_lines.append(f"操作人：<at id={operator_open_id}></at>")
    return {
        "schema": "2.0",
        "config": {
            "wide_screen_mode": True,
            "update_multi": True,
        },
        "header": {
            "title": {
                "tag": "plain_text",
                "content": "已收到操作",
            },
            "template": "blue",
        },
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "content": "\n".join(md_lines),
                }
            ]
        },
    }


def _append_callback_record(log_path: Path, record: Dict[str, Any]) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with platform_compat.path_lock(log_path):
        fd = os.open(log_path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        with os.fdopen(fd, "a", encoding="utf-8", newline="") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())


def build_card_action_handler(log_path: Path):
    def _handle(data: P2CardActionTrigger) -> P2CardActionTriggerResponse:
        ev = getattr(data, "event", None)
        action = getattr(ev, "action", None)
        operator = getattr(ev, "operator", None)
        ctx = getattr(ev, "context", None)

        val = getattr(action, "value", None) or {}
        if not isinstance(val, dict):
            val = {}
        form_val = getattr(action, "form_value", None) or {}
        if not isinstance(form_val, dict):
            form_val = {}

        kind = str(val.get("kind") or "card_action")
        decision_id = str(val.get("decision_id") or "unknown")
        source_thread = str(val.get("source_thread") or "")
        choice = str(val.get("choice") or "").strip()
        custom_reply = str(form_val.get("custom_reply") or "").strip()

        if kind == "avatar_decision_custom":
            if not custom_reply:
                return P2CardActionTriggerResponse(
                    {
                        "toast": {
                            "type": "warning",
                            "content": "请先输入自定义意见再点发送",
                        }
                    }
                )
            summary = f"自定义回复：{custom_reply}"
        else:
            summary = choice or custom_reply or "已确认"

        op_open_id = str(getattr(operator, "open_id", "") or "")
        open_msg_id = str(getattr(ctx, "open_message_id", "") or "")
        open_chat_id = str(getattr(ctx, "open_chat_id", "") or "")

        record = {
            "ts": int(time.time()),
            "time": datetime.now().isoformat(timespec="seconds"),
            "kind": kind,
            "decision_id": decision_id,
            "choice": choice,
            "custom_reply": custom_reply,
            "summary": summary,
            "source_thread": source_thread,
            "operator_open_id": op_open_id,
            "open_message_id": open_msg_id,
            "open_chat_id": open_chat_id,
        }
        try:
            _append_callback_record(log_path, record)
        except Exception as exc:
            sys.stderr.write(f"[card_callback_daemon] WARN failed to log callback: {type(exc).__name__}\n")
            sys.stderr.flush()
            return P2CardActionTriggerResponse(
                {"toast": {"type": "error", "content": "记录失败，请重试"}}
            )

        sys.stdout.write(
            f"[card_callback_daemon] {record['time']} callback_recorded\n"
        )
        sys.stdout.flush()

        updated_card = _build_confirmed_card(decision_id, summary, op_open_id)
        return P2CardActionTriggerResponse(
            {
                "toast": {
                    "type": "success",
                    "content": "已收到操作",
                },
                "card": {
                    "type": "raw",
                    "data": updated_card,
                },
            }
        )

    return _handle


def main() -> int:
    parser = argparse.ArgumentParser(description="Feishu card callback persistent-connection daemon")
    parser.add_argument("--app-id", default="", help="Feishu app_id (defaults to env or ~/.lark-cli/config.json)")
    parser.add_argument(
        "--log-file",
        default=str(avatar_paths.get_state_dir() / "card-callbacks.jsonl"),
        help="JSONL path to record card callback decisions",
    )
    args = parser.parse_args()

    app_id, app_secret = _load_app_credentials(args.app_id)
    log_path = Path(args.log_file).expanduser()
    event_handler = (
        lark.EventDispatcherHandler.builder("", "")
        .register_p2_card_action_trigger(build_card_action_handler(log_path))
        .build()
    )
    cli = lark.ws.Client(
        app_id,
        app_secret,
        event_handler=event_handler,
        log_level=lark.LogLevel.INFO,
    )
    sys.stdout.write(f"[card_callback_daemon] starting persistent WS for app_id={app_id} log={log_path}\n")
    sys.stdout.flush()
    cli.start()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
