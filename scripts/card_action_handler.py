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
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Optional, Set, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import feishu_reply  # noqa: E402
import platform_compat  # noqa: E402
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


def _log(msg: str) -> None:
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] [card_action_handler] {msg}", file=sys.stderr, flush=True)


class _GracefulStop(BaseException):
    def __init__(self, signum: int) -> None:
        super().__init__(f"received signal {signum}")
        self.signum = signum


def _extract_operator_open_id(event: Dict[str, Any]) -> str:
    for key in ("operator_id", "operator_open_id", "open_id", "user_open_id"):
        val = event.get(key)
        if isinstance(val, dict):
            val = val.get("open_id") or val.get("operator_id") or val.get("operator_open_id") or val.get("user_id")
        v = str(val or "").strip()
        if v:
            return v
    op = event.get("operator")
    if isinstance(op, dict):
        for key in ("operator_id", "open_id", "operator_open_id", "user_id"):
            val = op.get(key)
            if isinstance(val, dict):
                val = val.get("open_id") or val.get("operator_id") or val.get("operator_open_id") or val.get("user_id")
            v = str(val or "").strip()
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


def _check_lark_cli_json_response(proc: subprocess.CompletedProcess[str]) -> Tuple[bool, str]:
    """Validate that a `lark-cli` invocation exited 0 AND returned a successful JSON body."""
    if proc.returncode != 0:
        return False, (proc.stderr or proc.stdout or f"rc={proc.returncode}").strip()[:200]
    raw = (proc.stdout or "").strip()
    if not raw:
        return False, (proc.stderr or "empty_response").strip()[:200]
    try:
        parsed = json.loads(raw)
    except Exception:
        return False, f"non_json_response:{raw[:160]}"
    if not isinstance(parsed, dict):
        return False, f"unexpected_json_response:{raw[:160]}"
    ok_val = parsed.get("ok")
    code_val = parsed.get("code")
    code_ok = code_val is None or (not isinstance(code_val, bool) and code_val == 0)
    if ok_val is False or not code_ok:
        return False, raw[:200]
    if parsed.get("error") and ok_val is not True:
        return False, raw[:200]
    return True, ""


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
    last_err = ""
    if token:
        body = json.dumps({"token": token, "card": json.loads(card_json)}, ensure_ascii=False)
        cmd = [lark_cli, "api", "POST", "/open-apis/interactive/v1/card/update", "--as", "bot", "--data", "-"]
        try:
            proc = subprocess.run(
                cmd,
                input=body,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=platform_compat.utf8_env(),
                timeout=20,
                **platform_compat.subprocess_hidden_kwargs(),
            )
            ok, err = _check_lark_cli_json_response(proc)
            if ok:
                return True, "card_update_token"
            last_err = err
            _log(f"card/update via token failed ({last_err}); falling back to im messages patch")
        except (subprocess.TimeoutExpired, OSError) as exc:
            last_err = str(exc)[:200]
            _log(f"card/update via token raised error ({last_err}); falling back to im messages patch")
    if message_id:
        body = json.dumps({"content": card_json}, ensure_ascii=False)
        cmd = [lark_cli, "im", "messages", "patch", "--as", "bot", "--message-id", message_id, "--data", "-"]
        try:
            proc = subprocess.run(
                cmd,
                input=body,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=platform_compat.utf8_env(),
                timeout=20,
                **platform_compat.subprocess_hidden_kwargs(),
            )
            ok, err = _check_lark_cli_json_response(proc)
            if ok:
                return True, "messages_patch"
            return False, err
        except (subprocess.TimeoutExpired, OSError) as exc:
            return False, str(exc)[:200]
    return False, last_err or "no token or message_id"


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
    if not allowed or op_oid not in allowed:
        return {
            "ok": False,
            "action": "rejected",
            "reason": "unauthorized_operator",
            "operator_open_id": op_oid,
            "event_id": event_id,
        }

    raw_action = event.get("action")
    action_fallback = raw_action.get("value") if isinstance(raw_action, dict) else None
    val = _parse_action_value(event.get("action_value") or action_fallback)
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


def _close_stream_quietly(stream: Any) -> None:
    if stream is None:
        return
    try:
        if not getattr(stream, "closed", False):
            stream.close()
    except Exception:
        pass


def _drain_stderr(stream: Any, logger: Callable[[str], None]) -> None:
    """Continuously drain child stderr so the 64KB pipe buffer never deadlocks."""
    if stream is None:
        return
    try:
        for err_line in stream:
            text = err_line.rstrip("\r\n")
            if text:
                logger(f"[lark-cli stderr] {text}")
    except Exception as exc:
        logger(f"[lark-cli stderr] reader stopped: {exc}")
    finally:
        _close_stream_quietly(stream)


def _graceful_shutdown_proc(
    proc: Any,
    *,
    graceful_timeout: float = 5.0,
    terminate_timeout: float = 3.0,
    logger: Callable[[str], None] = _log,
) -> Optional[int]:
    """Gracefully stop `lark-cli event consume` by closing stdin first, then SIGTERM if needed."""
    _close_stream_quietly(getattr(proc, "stdin", None))
    rc: Optional[int] = None
    try:
        rc = proc.wait(timeout=graceful_timeout)
    except subprocess.TimeoutExpired:
        logger(
            f"child pid={getattr(proc, 'pid', '?')} did not exit within {graceful_timeout:.1f}s "
            "after closing stdin; sending SIGTERM"
        )
        try:
            proc.terminate()
        except Exception as exc:
            logger(f"failed to terminate child: {exc}")
        try:
            rc = proc.wait(timeout=terminate_timeout)
        except subprocess.TimeoutExpired:
            logger(
                f"child pid={getattr(proc, 'pid', '?')} still running after SIGTERM "
                f"({terminate_timeout:.1f}s); skipping SIGKILL"
            )
            rc = proc.poll() if hasattr(proc, "poll") else None
    except Exception as exc:
        logger(f"error waiting for child exit: {exc}")
        rc = proc.poll() if hasattr(proc, "poll") else None
    finally:
        _close_stream_quietly(getattr(proc, "stdout", None))
    return rc


def consume_loop(
    cfg_path: Path,
    *,
    popen_fn: Optional[Callable[..., Any]] = None,
    log_fn: Optional[Callable[[str], None]] = None,
    graceful_timeout: float = 5.0,
    terminate_timeout: float = 3.0,
) -> int:
    """Long-running consumer attached to `lark-cli event consume card.action.trigger --as bot`."""
    logger = log_fn or _log
    spawn = popen_fn or subprocess.Popen
    lark_cli = feishu_reply._find_lark_cli()
    cmd = [lark_cli, "event", "consume", "card.action.trigger", "--as", "bot"]
    proc = spawn(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    seen: Set[str] = set()
    stop_requested = False
    processing_event = False
    shutting_down = False
    received_signal: Optional[int] = None

    stderr_thread = threading.Thread(
        target=_drain_stderr,
        args=(getattr(proc, "stderr", None), logger),
        name="card-action-stderr-drain",
        daemon=True,
    )
    stderr_thread.start()

    prev_handlers: Dict[int, Any] = {}
    is_main_thread = threading.current_thread() is threading.main_thread()

    def _on_signal(signum: int, _frame: Any) -> None:
        nonlocal stop_requested, received_signal
        stop_requested = True
        received_signal = signum
        if not processing_event and not shutting_down:
            raise _GracefulStop(signum)

    if is_main_thread:
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                prev_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, _on_signal)
            except Exception:
                pass

    rc: Optional[int] = None
    try:
        stdout = getattr(proc, "stdout", None)
        assert stdout is not None
        for line in stdout:
            if stop_requested:
                break
            raw = line.strip()
            if not raw or not raw.startswith("{"):
                continue
            try:
                ev = json.loads(raw)
            except Exception:
                continue
            if not isinstance(ev, dict):
                continue
            processing_event = True
            try:
                cfg = router_state._load_json(cfg_path, {})
                res = handle_card_action_event(ev, cfg, seen_event_ids=seen)
                print(json.dumps(res, ensure_ascii=False), flush=True)
            except Exception as exc:
                logger(f"error handling card action event: {exc}")
            finally:
                processing_event = False
            if stop_requested:
                break
    except (_GracefulStop, KeyboardInterrupt) as exc:
        stop_requested = True
        sig_label = getattr(exc, "signum", "SIGINT")
        logger(f"received shutdown signal ({sig_label}); initiating graceful shutdown")
    finally:
        shutting_down = True
        if stop_requested and received_signal is not None:
            logger(f"closing child stdin for graceful unsubscribe (signal={received_signal})")
        rc = _graceful_shutdown_proc(
            proc,
            graceful_timeout=graceful_timeout,
            terminate_timeout=terminate_timeout,
            logger=logger,
        )
        stderr_thread.join(timeout=1.0)
        if is_main_thread:
            for sig, prev in prev_handlers.items():
                try:
                    signal.signal(sig, prev)
                except Exception:
                    pass

    if stop_requested:
        return 0
    return rc if isinstance(rc, int) else 1


def main() -> int:
    platform_compat.ensure_utf8_stdio()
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
