#!/usr/bin/env python3
"""Persistent Review Mode Workbench Card, Standalone Card Dedup, and Custom Sink Hook.

Designed primarily for non-Turbo Review Mode (`persona.autonomy_mode = "strict"` /
`confirm_before_send`), where every external colleague reply waits for owner confirmation:
- Consolidates pending reply drafts and yellow-light decision prompts into a single
  Schema 2.0 3-Tab Feishu interactive card (`待审回复 | 待拍板决策 | 近期已处理`) in
  `owner_bot_dm`, preventing card-flooding while keeping element counts far below Feishu's
  200-node limit (`ErrCode 11310`).
- Supports two refresh strategies:
  * `bump_on_new` (default): archives the previous workbench card (stripping stale buttons)
    and posts a fresh bottom card when a brand-new item enters, preserving Feishu's native
    unread red dot / push notification while maintaining a single active workbench.
  * `in_place_only`: always updates the existing card via `im.messages.patch` (ideal when
    paired with a desktop pet / external notifier).
- Tab switches, dedup updates, and item resolutions ALWAYS patch in-place.
- Seamlessly integrates with `card_action_handler.py` and `identity_policy.py` single-use
  `--approval-token` enforcement (`card_button_only` mode).
- Also provides:
  * Standalone active-card dedup registry by `(chat_id, source_thread)` for non-workbench
    (e.g. Turbo) mode.
  * Pluggable `owner_bot_dm.custom_sink` subprocess hook for external card aggregators /
    desktop companions (strictly fail-open).
"""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import platform_compat  # noqa: E402

VALID_TABS = ("replies", "decisions", "history")
VALID_REFRESH_STRATEGIES = ("bump_on_new", "in_place_only")
DEFAULT_MAX_ITEMS_PER_TAB = 6
DEFAULT_MAX_HISTORY = 15
DEFAULT_DEDUP_TTL_SECS = 3600.0


def _default_workbench_state_path(cfg_data: Optional[Dict[str, Any]] = None) -> Path:
    ic = cfg_data.get("interactive_cards") if isinstance(cfg_data, dict) else None
    wb = ic.get("review_workbench") if isinstance(ic, dict) else None
    raw = str((wb or {}).get("state_file") or "").strip() if isinstance(wb, dict) else ""
    if raw:
        return Path(raw).expanduser()
    return avatar_paths.get_state_dir() / "review-workbench.json"


def _default_dedup_state_path(cfg_data: Optional[Dict[str, Any]] = None) -> Path:
    ic = cfg_data.get("interactive_cards") if isinstance(cfg_data, dict) else None
    dedup = ic.get("dedup_by_source_thread") if isinstance(ic, dict) else None
    if isinstance(dedup, dict):
        raw = str(dedup.get("state_file") or "").strip()
        if raw:
            return Path(raw).expanduser()
    return avatar_paths.get_state_dir() / "active-decision-cards.json"


def get_workbench_config(cfg_data: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Read `interactive_cards.review_workbench` configuration with safe defaults."""
    ic = cfg_data.get("interactive_cards") if isinstance(cfg_data, dict) else None
    raw = ic.get("review_workbench") if isinstance(ic, dict) else None
    wb = raw if isinstance(raw, dict) else {}

    enabled = bool(wb.get("enabled", False))
    strategy = str(wb.get("refresh_strategy") or "bump_on_new").strip().lower()
    if strategy not in VALID_REFRESH_STRATEGIES:
        strategy = "bump_on_new"
    try:
        max_items = int(wb.get("max_items_per_tab") or DEFAULT_MAX_ITEMS_PER_TAB)
    except (TypeError, ValueError):
        max_items = DEFAULT_MAX_ITEMS_PER_TAB
    max_items = max(1, min(10, max_items))
    try:
        max_history = int(wb.get("max_history") or DEFAULT_MAX_HISTORY)
    except (TypeError, ValueError):
        max_history = DEFAULT_MAX_HISTORY
    max_history = max(1, min(50, max_history))

    return {
        "enabled": enabled,
        "refresh_strategy": strategy,
        "max_items_per_tab": max_items,
        "max_history": max_history,
        "include_notices": bool(wb.get("include_notices", False)),
        "auto_supersede_on_owner_activity": bool(wb.get("auto_supersede_on_owner_activity", True)),
        "state_file": _default_workbench_state_path(cfg_data),
    }


def get_card_dedup_config(cfg_data: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Read `interactive_cards.dedup_by_source_thread` configuration."""
    ic = cfg_data.get("interactive_cards") if isinstance(cfg_data, dict) else None
    raw = ic.get("dedup_by_source_thread") if isinstance(ic, dict) else None
    if isinstance(raw, bool):
        return {
            "enabled": raw,
            "ttl_secs": DEFAULT_DEDUP_TTL_SECS,
            "state_file": _default_dedup_state_path(cfg_data),
        }
    if isinstance(raw, dict):
        try:
            ttl = float(raw.get("ttl_secs") or DEFAULT_DEDUP_TTL_SECS)
        except (TypeError, ValueError):
            ttl = DEFAULT_DEDUP_TTL_SECS
        return {
            "enabled": bool(raw.get("enabled", False)),
            "ttl_secs": max(30.0, ttl),
            "state_file": _default_dedup_state_path(cfg_data),
        }
    return {
        "enabled": False,
        "ttl_secs": DEFAULT_DEDUP_TTL_SECS,
        "state_file": _default_dedup_state_path(cfg_data),
    }


def get_custom_sink_config(cfg_data: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Read optional `owner_bot_dm.custom_sink` plugin hook configuration."""
    dm = cfg_data.get("owner_bot_dm") if isinstance(cfg_data, dict) else None
    raw = dm.get("custom_sink") if isinstance(dm, dict) else None
    sink = raw if isinstance(raw, dict) else {}
    cmd_raw = sink.get("command")
    cmd_argv: List[str] = []
    if isinstance(cmd_raw, list):
        cmd_argv = [str(x).strip() for x in cmd_raw if str(x).strip()]
    elif isinstance(cmd_raw, str) and cmd_raw.strip():
        try:
            cmd_argv = shlex.split(cmd_raw.strip(), posix=(not platform_compat.IS_WINDOWS))
        except Exception:
            cmd_argv = [cmd_raw.strip()]
    try:
        timeout_secs = float(sink.get("timeout_secs") or 10.0)
    except (TypeError, ValueError):
        timeout_secs = 10.0
    return {
        "enabled": bool(sink.get("enabled", False)) and bool(cmd_argv),
        "command": cmd_argv,
        "timeout_secs": max(1.0, min(60.0, timeout_secs)),
        "include_notices": bool(sink.get("include_notices", True)),
    }


def invoke_custom_sink(
    cfg_data: Dict[str, Any],
    payload: Dict[str, Any],
    *,
    run_fn: Optional[Callable[..., Any]] = None,
) -> Tuple[bool, Dict[str, Any]]:
    """Invoke external `owner_bot_dm.custom_sink` subprocess via JSON-over-stdin (fail-open).

    Returns `(handled, response_dict)`. When `handled` is False, caller MUST fall back to
    normal Feishu card delivery.
    """
    sink = get_custom_sink_config(cfg_data)
    if not sink["enabled"]:
        return False, {"reason": "disabled"}
    if payload.get("is_notice") and not sink["include_notices"]:
        return False, {"reason": "notices_excluded"}

    runner = run_fn or subprocess.run
    try:
        proc = runner(
            sink["command"],
            input=json.dumps(payload, ensure_ascii=False),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=platform_compat.utf8_env(),
            timeout=sink["timeout_secs"],
            **platform_compat.subprocess_hidden_kwargs(),
        )
    except Exception as exc:
        return False, {"reason": f"sink_exec_error:{type(exc).__name__}", "error": str(exc)}

    if getattr(proc, "returncode", 1) != 0:
        return False, {
            "reason": f"sink_rc_{getattr(proc, 'returncode', 1)}",
            "stderr": str(getattr(proc, "stderr", "") or "")[:300],
        }
    raw_out = str(getattr(proc, "stdout", "") or "").strip()
    parsed: Dict[str, Any] = {}
    if raw_out:
        try:
            obj = json.loads(raw_out)
            if isinstance(obj, dict):
                parsed = obj
        except Exception:
            parsed = {"raw": raw_out[:300]}
    if parsed.get("ok") is False or parsed.get("handled") is False:
        return False, parsed
    return True, {
        "ok": True,
        "mode": "owner_bot_dm_custom_sink",
        **parsed,
    }


# ---------------------------------------------------------------------------
# Atomic JSON state helpers
# ---------------------------------------------------------------------------


def _empty_state() -> Dict[str, Any]:
    return {
        "version": 1,
        "active_tab": "replies",
        "card_message_id": "",
        "card_chat_id": "",
        "updated_at": 0.0,
        "items": [],
        "history": [],
    }


def _lock_path_for(state_path: Path) -> Path:
    return state_path.with_suffix(state_path.suffix + ".lock")


def _read_state_unlocked(state_path: Path) -> Dict[str, Any]:
    if not state_path.is_file():
        return _empty_state()
    try:
        data = json.loads(state_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return _empty_state()
    except Exception:
        return _empty_state()
    state = _empty_state()
    state.update(data)
    if state.get("active_tab") not in VALID_TABS:
        state["active_tab"] = "replies"
    if not isinstance(state.get("items"), list):
        state["items"] = []
    if not isinstance(state.get("history"), list):
        state["history"] = []
    return state


def _write_state_unlocked(state_path: Path, state: Dict[str, Any]) -> None:
    platform_compat.atomic_write_text(
        state_path,
        json.dumps(state, ensure_ascii=False, indent=2) + "\n",
        mode=0o600,
    )


def _mutate_state(
    state_path: Path,
    mutator: Callable[[Dict[str, Any]], Any],
) -> Tuple[Dict[str, Any], Any]:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    lock_file = _lock_path_for(state_path)
    with open(lock_file, "a+", encoding="utf-8") as lf:
        with platform_compat.file_lock(lf, exclusive=True):
            state = _read_state_unlocked(state_path)
            result = mutator(state)
            _write_state_unlocked(state_path, state)
            return state, result


def load_state(state_path: Path) -> Dict[str, Any]:
    if not state_path.is_file():
        return _empty_state()
    lock_file = _lock_path_for(state_path)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_file, "a+", encoding="utf-8") as lf:
        with platform_compat.file_lock(lf, exclusive=False):
            return _read_state_unlocked(state_path)


def _make_item_id(kind: str, seed: str, now_ts: float) -> str:
    digest = hashlib.sha1(f"{kind}|{seed}|{now_ts}".encode("utf-8")).hexdigest()[:10]
    prefix = "rep" if kind == "reply" else "dec"
    return f"{prefix}-{digest}"


def _classify_item_kind(
    *,
    target_chat_id: str = "",
    actions: Optional[List[Dict[str, Any]]] = None,
    title: str = "",
    body: str = "",
) -> str:
    """Classify a workbench item into `'reply'` (external draft approval) vs `'decision'`."""
    if str(target_chat_id or "").strip():
        return "reply"
    hay = f"{title}\n{body}".lower()
    if any(k in hay for k in ("草稿", "拟回复", "待发送", "待审回复", "确认发送", "draft reply")):
        return "reply"
    for act in actions or []:
        lbl = str(act.get("label") or "").lower()
        code = str(act.get("action") or "").lower()
        if "发送" in lbl or code in ("approve_send", "send_reply"):
            return "reply"
    return "decision"


def _normalize_item_actions(
    kind: str,
    actions: Optional[List[Dict[str, Any]]] = None,
) -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    for raw in actions or []:
        if not isinstance(raw, dict):
            continue
        lbl = str(raw.get("label") or "").strip()
        act = str(raw.get("action") or lbl).strip()
        style = str(raw.get("style") or "default").strip().lower()
        if style not in ("primary", "default", "danger"):
            style = "default"
        prompt = str(raw.get("prompt") or lbl or act).strip()
        if lbl:
            out.append({"label": lbl, "action": act, "style": style, "prompt": prompt})
    if out:
        return out[:4]
    if kind == "reply":
        return [
            {"label": "✅ 确认发送", "action": "approve", "style": "primary", "prompt": "确认发送该回复"},
            {"label": "❌ 放弃", "action": "reject", "style": "danger", "prompt": "取消发送"},
        ]
    return [
        {"label": "✅ 批准", "action": "approve", "style": "primary", "prompt": "批准执行"},
        {"label": "⏸️ 暂缓", "action": "defer", "style": "default", "prompt": "暂缓处理"},
        {"label": "❌ 驳回", "action": "reject", "style": "danger", "prompt": "驳回取消"},
    ]


def _find_matching_pending_item(
    items: List[Dict[str, Any]],
    *,
    kind: str,
    source_thread: str,
    target_chat_id: str,
    target_reply_to: str,
    decision_id: str,
) -> Optional[Dict[str, Any]]:
    st = str(source_thread or "").strip()
    tcid = str(target_chat_id or "").strip()
    trto = str(target_reply_to or "").strip()
    did = str(decision_id or "").strip()

    for it in items:
        if not isinstance(it, dict) or it.get("status", "pending") != "pending":
            continue
        if it.get("kind") != kind:
            continue
        if did and str(it.get("decision_id") or "").strip() == did:
            return it
        if kind == "reply" and tcid:
            if trto and str(it.get("target_chat_id") or "").strip() == tcid and str(it.get("target_reply_to") or "").strip() == trto:
                return it
            if st and str(it.get("target_chat_id") or "").strip() == tcid and str(it.get("source_thread") or "").strip() == st:
                return it
        elif kind == "decision" and st:
            if str(it.get("source_thread") or "").strip() == st:
                return it
    return None


def upsert_item(
    state_path: Path,
    *,
    title: str,
    body: str,
    source_thread: str = "",
    chat_id: str = "",
    target_chat_id: str = "",
    target_reply_to: str = "",
    target_identity: str = "",
    decision_id: str = "",
    actions: Optional[List[Dict[str, Any]]] = None,
    kind: str = "",
    allow_custom_reply: bool = True,
    max_history: int = DEFAULT_MAX_HISTORY,
    now_ts: Optional[float] = None,
) -> Tuple[Dict[str, Any], Dict[str, Any], bool]:
    """Insert or deduplicate-update a pending item in the review workbench.

    Returns `(state, item, is_new)`.
    """
    ts = float(now_ts if now_ts is not None else time.time())
    eff_kind = kind if kind in ("reply", "decision") else _classify_item_kind(
        target_chat_id=target_chat_id,
        actions=actions,
        title=title,
        body=body,
    )
    norm_actions = _normalize_item_actions(eff_kind, actions)
    clean_title = str(title or "").strip() or ("待审对外回复" if eff_kind == "reply" else "待拍板决策")
    clean_body = str(body or "").strip()

    def _apply(state: Dict[str, Any]) -> Tuple[Dict[str, Any], bool]:
        if chat_id and not state.get("card_chat_id"):
            state["card_chat_id"] = str(chat_id).strip()
        existing = _find_matching_pending_item(
            state["items"],
            kind=eff_kind,
            source_thread=source_thread,
            target_chat_id=target_chat_id,
            target_reply_to=target_reply_to,
            decision_id=decision_id,
        )
        if existing is not None:
            existing["title"] = clean_title
            existing["body"] = clean_body
            existing["actions"] = norm_actions
            existing["allow_custom_reply"] = bool(allow_custom_reply)
            if source_thread:
                existing["source_thread"] = str(source_thread).strip()
            if target_chat_id:
                existing["target_chat_id"] = str(target_chat_id).strip()
            if target_reply_to:
                existing["target_reply_to"] = str(target_reply_to).strip()
            if target_identity:
                existing["target_identity"] = str(target_identity).strip()
            if decision_id:
                existing["decision_id"] = str(decision_id).strip()
            existing["updated_at"] = ts
            existing["update_count"] = int(existing.get("update_count") or 1) + 1
            state["updated_at"] = ts
            return dict(existing), False

        seed = f"{source_thread}|{target_chat_id}|{target_reply_to}|{decision_id}|{clean_title}"
        item = {
            "item_id": _make_item_id(eff_kind, seed, ts),
            "kind": eff_kind,
            "title": clean_title,
            "body": clean_body,
            "source_thread": str(source_thread or "").strip(),
            "target_chat_id": str(target_chat_id or "").strip(),
            "target_reply_to": str(target_reply_to or "").strip(),
            "target_identity": str(target_identity or "").strip(),
            "decision_id": str(decision_id or "").strip(),
            "actions": norm_actions,
            "allow_custom_reply": bool(allow_custom_reply),
            "status": "pending",
            "created_at": ts,
            "updated_at": ts,
            "update_count": 1,
        }
        state["items"].insert(0, item)
        state["active_tab"] = "replies" if eff_kind == "reply" else "decisions"
        state["updated_at"] = ts
        if len(state["history"]) > max_history:
            state["history"] = state["history"][:max_history]
        return dict(item), True

    state, (item, is_new) = _mutate_state(state_path, _apply)
    return state, item, is_new


def switch_tab(
    state_path: Path,
    tab_name: str,
    *,
    now_ts: Optional[float] = None,
) -> Dict[str, Any]:
    target = str(tab_name or "").strip().lower()
    if target not in VALID_TABS:
        target = "replies"
    ts = float(now_ts if now_ts is not None else time.time())

    def _apply(state: Dict[str, Any]) -> None:
        state["active_tab"] = target
        state["updated_at"] = ts

    state, _ = _mutate_state(state_path, _apply)
    return state


def resolve_item(
    state_path: Path,
    item_id: str,
    *,
    status: str = "resolved",
    outcome_label: str = "已处理",
    operator_open_id: str = "",
    custom_opinion: str = "",
    max_history: int = DEFAULT_MAX_HISTORY,
    now_ts: Optional[float] = None,
) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
    """Resolve a pending workbench item by `item_id` and archive it into `history`."""
    iid = str(item_id or "").strip()
    ts = float(now_ts if now_ts is not None else time.time())

    def _apply(state: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        found_idx = -1
        for idx, it in enumerate(state["items"]):
            if isinstance(it, dict) and str(it.get("item_id") or "") == iid:
                found_idx = idx
                break
        if found_idx < 0:
            return None
        item = state["items"].pop(found_idx)
        item["status"] = str(status or "resolved")
        item["outcome_label"] = str(outcome_label or "已处理")
        item["resolved_at"] = ts
        if operator_open_id:
            item["operator_open_id"] = str(operator_open_id)
        if custom_opinion:
            item["custom_opinion"] = str(custom_opinion)
        state["history"].insert(0, item)
        state["history"] = state["history"][:max(1, int(max_history))]
        state["updated_at"] = ts
        return dict(item)

    return _mutate_state(state_path, _apply)


def supersede_items_for_chat(
    state_path: Path,
    target_chat_id: str,
    *,
    reason: str = "主人已亲自处理",
    reply_targets: Optional[Iterable[str]] = None,
    max_history: int = DEFAULT_MAX_HISTORY,
    now_ts: Optional[float] = None,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """Auto-clear pending reply drafts targeting `target_chat_id` after owner reply/reaction."""
    tcid = str(target_chat_id or "").strip()
    if not tcid:
        return load_state(state_path), []
    target_filter: Optional[Set[str]] = None
    if reply_targets is not None:
        target_filter = {str(mid or "").strip() for mid in reply_targets if str(mid or "").strip()}
    ts = float(now_ts if now_ts is not None else time.time())

    def _apply(state: Dict[str, Any]) -> List[Dict[str, Any]]:
        remaining: List[Dict[str, Any]] = []
        superseded: List[Dict[str, Any]] = []
        for it in state["items"]:
            if (
                isinstance(it, dict)
                and it.get("kind") == "reply"
                and str(it.get("target_chat_id") or "").strip() == tcid
                # None means an explicit chat-wide sweep. Empty means no proven match.
                and (
                    target_filter is None
                    or str(it.get("target_reply_to") or "").strip() in target_filter
                )
            ):
                it["status"] = "superseded"
                it["outcome_label"] = f"自动消除（{reason}）"
                it["resolved_at"] = ts
                superseded.append(dict(it))
                state["history"].insert(0, it)
            else:
                remaining.append(it)
        if superseded:
            state["items"] = remaining
            state["history"] = state["history"][:max(1, int(max_history))]
            state["updated_at"] = ts
        return superseded

    return _mutate_state(state_path, _apply)


def maybe_supersede_for_owner_activity(
    cfg_data: Optional[Dict[str, Any]],
    target_chat_id: str,
    *,
    reason: str = "主人已亲自处理",
    reply_targets: Optional[Iterable[str]] = None,
    lark_cli: Optional[str] = None,
    run_fn: Optional[Callable[..., Any]] = None,
) -> List[Dict[str, Any]]:
    """Fail-open helper: if Review Workbench is enabled and has pending reply drafts for
    `target_chat_id`, supersede them and refresh the persistent card in-place."""
    if not isinstance(cfg_data, dict):
        return []
    wb_cfg = get_workbench_config(cfg_data)
    if not wb_cfg["enabled"] or not wb_cfg["auto_supersede_on_owner_activity"]:
        return []
    state_path: Path = wb_cfg["state_file"]
    if not state_path.is_file():
        return []
    try:
        state_after, cleared = supersede_items_for_chat(
            state_path,
            target_chat_id,
            reason=reason,
            reply_targets=reply_targets,
            max_history=wb_cfg["max_history"],
        )
        if not cleared:
            return []
        dm_cfg = cfg_data.get("owner_bot_dm") if isinstance(cfg_data.get("owner_bot_dm"), dict) else {}
        owner_oid = str(dm_cfg.get("owner_open_id") or "").strip()
        cli_bin = lark_cli or platform_compat.find_lark_cli() or "lark-cli"
        if state_after.get("card_message_id") and owner_oid:
            sync_workbench_card(
                cfg_data,
                state_after,
                owner_open_id=owner_oid,
                lark_cli=cli_bin,
                force_in_place=True,
                execute=True,
                run_fn=run_fn,
            )
        return cleared
    except Exception:
        return []


def record_card_message_id(
    state_path: Path,
    message_id: str,
    *,
    chat_id: str = "",
    now_ts: Optional[float] = None,
) -> Dict[str, Any]:
    mid = str(message_id or "").strip()
    ts = float(now_ts if now_ts is not None else time.time())

    def _apply(state: Dict[str, Any]) -> None:
        if mid:
            state["card_message_id"] = mid
        if chat_id:
            state["card_chat_id"] = str(chat_id).strip()
        state["updated_at"] = ts

    state, _ = _mutate_state(state_path, _apply)
    return state


def find_item_by_tab_index(
    state: Dict[str, Any],
    tab_name: str,
    index_1based: int = 1,
) -> Optional[Dict[str, Any]]:
    """Lookup the N-th (1-based) pending item in `replies` or `decisions` tab."""
    kind = "reply" if tab_name == "replies" else ("decision" if tab_name == "decisions" else "")
    if not kind:
        return None
    filtered = [it for it in (state.get("items") or []) if isinstance(it, dict) and it.get("kind") == kind]
    pos = max(0, int(index_1based) - 1)
    if 0 <= pos < len(filtered):
        return filtered[pos]
    return None


def parse_targeted_custom_opinion(text: str) -> Tuple[Optional[int], str]:
    """Parse optional `#N <opinion>` prefix so owner can target item #N from the shared input box."""
    raw = str(text or "").strip()
    m = re.match(r"^#\s*(\d+)\s*[:：,\s]+(.+)$", raw, flags=re.DOTALL)
    if m:
        if len(m.group(1)) > 6:
            return None, raw
        idx = int(m.group(1))
        body = m.group(2).strip()
        if idx >= 1 and body:
            return idx, body
    return None, raw


# ---------------------------------------------------------------------------
# Schema 2.0 3-Tab Card Builder
# ---------------------------------------------------------------------------


def _trim_md(text: str, max_chars: int = 420) -> str:
    s = str(text or "").strip()
    if len(s) <= max_chars:
        return s
    return s[: max_chars - 1].rstrip() + "…"


def _fmt_hhmm(ts: Any) -> str:
    try:
        v = float(ts or 0)
        if v > 0:
            return datetime.fromtimestamp(v).strftime("%H:%M")
    except Exception:
        pass
    return ""


def build_archived_pointer_card(new_summary: str = "") -> Dict[str, Any]:
    """Compact static card used to replace the superseded workbench card on `bump_on_new`."""
    note = "📌 **审阅工作台已刷新至下方最新卡片**（请以最新卡片为准，避免重复操作旧按钮）。"
    if new_summary:
        note += f"\n\n最新动态：{new_summary[:120]}"
    return {
        "schema": "2.0",
        "config": {"wide_screen_mode": True, "update_multi": True},
        "header": {
            "title": {"tag": "plain_text", "content": "审阅工作台（已更新至最新卡片）"},
            "template": "grey",
        },
        "body": {
            "elements": [
                {"tag": "markdown", "content": note},
            ]
        },
    }


def build_workbench_card(
    state: Dict[str, Any],
    *,
    cfg_data: Optional[Dict[str, Any]] = None,
    notice: str = "",
) -> Dict[str, Any]:
    """Render the Schema 2.0 3-Tab Review Workbench Card (guaranteed < 120 elements)."""
    wb_cfg = get_workbench_config(cfg_data)
    max_per_tab = wb_cfg["max_items_per_tab"]

    items = [it for it in (state.get("items") or []) if isinstance(it, dict)]
    replies = [it for it in items if it.get("kind") == "reply"]
    decisions = [it for it in items if it.get("kind") == "decision"]
    history = [it for it in (state.get("history") or []) if isinstance(it, dict)]

    active_tab = str(state.get("active_tab") or "replies")
    if active_tab not in VALID_TABS:
        active_tab = "replies"
    card_chat_id = str(state.get("card_chat_id") or "").strip()
    total_pending = len(replies) + len(decisions)

    if total_pending > 0:
        header_title = f"审阅工作台 · 待审回复 {len(replies)} · 待拍板 {len(decisions)}"
        header_template = "orange"
    else:
        header_title = "审阅工作台 · 全部已清零"
        header_template = "green"

    elements: List[Dict[str, Any]] = []

    # 1. Top 3-Tab bar
    tab_specs = [
        ("replies", f"待审回复 ({len(replies)})"),
        ("decisions", f"待拍板 ({len(decisions)})"),
        ("history", f"近期已处理 ({len(history)})"),
    ]
    tab_cols: List[Dict[str, Any]] = []
    for tab_key, tab_label in tab_specs:
        tab_cols.append(
            {
                "tag": "column",
                "width": "weighted",
                "weight": 1,
                "elements": [
                    {
                        "tag": "button",
                        "text": {"tag": "plain_text", "content": tab_label},
                        "type": "primary" if active_tab == tab_key else "default",
                        "width": "fill",
                        "value": {
                            "wb_action": "switch_tab",
                            "wb_tab": tab_key,
                            "chat_id": card_chat_id,
                        },
                    }
                ],
            }
        )
    elements.append(
        {
            "tag": "column_set",
            "flex_mode": "bisect",
            "horizontal_spacing": "small",
            "columns": tab_cols,
        }
    )
    elements.append({"tag": "hr"})
    notice_text = str(notice or "").strip()
    if notice_text:
        elements.append({"tag": "markdown", "content": f"⚠️ {notice_text}"})

    # 2. Active tab body
    if active_tab in ("replies", "decisions"):
        tab_items = replies if active_tab == "replies" else decisions
        if not tab_items:
            empty_msg = (
                "✅ 当前没有待审的对外回复草稿。"
                if active_tab == "replies"
                else "✅ 当前没有待拍板的黄灯决策项。"
            )
            elements.append({"tag": "markdown", "content": empty_msg})
        else:
            shown = tab_items[:max_per_tab]
            for idx, it in enumerate(shown, 1):
                iid = str(it.get("item_id") or "")
                t_str = _fmt_hhmm(it.get("updated_at") or it.get("created_at"))
                meta_bits: List[str] = []
                if it.get("target_chat_id"):
                    meta_bits.append(f"目标会话 `{it['target_chat_id']}`")
                if it.get("target_identity"):
                    meta_bits.append(f"身份 `{it['target_identity']}`")
                if int(it.get("update_count") or 1) > 1:
                    meta_bits.append(f"已合并更新 {int(it['update_count'])} 次")
                if t_str:
                    meta_bits.append(t_str)
                meta_line = f"\n<font color='grey'>{' · '.join(meta_bits)}</font>" if meta_bits else ""
                body_preview = _trim_md(str(it.get("body") or ""), max_chars=420)
                elements.append(
                    {
                        "tag": "markdown",
                        "content": f"**#{idx} {it.get('title', '待处理项')}**{meta_line}\n{body_preview}",
                    }
                )

                act_cols: List[Dict[str, Any]] = []
                for btn in _normalize_item_actions(str(it.get("kind") or "decision"), it.get("actions")):
                    btn_val: Dict[str, Any] = {
                        "wb_action": "item_action",
                        "wb_item_id": iid,
                        "wb_revision": str(int(it.get("update_count") or 1)),
                        "wb_tab": active_tab,
                        "action": btn["action"],
                        "label": btn["label"],
                        "prompt": btn["prompt"],
                        "source_thread": str(it.get("source_thread") or ""),
                        "chat_id": card_chat_id,
                        "card_title": str(it.get("title") or "")[:120],
                        "card_summary": _trim_md(str(it.get("body") or ""), max_chars=240),
                    }
                    if it.get("decision_id"):
                        btn_val["decision_id"] = str(it["decision_id"])
                    if it.get("target_chat_id"):
                        btn_val["target_chat_id"] = str(it["target_chat_id"])
                    if it.get("target_reply_to"):
                        btn_val["target_reply_to"] = str(it["target_reply_to"])
                    if it.get("target_identity"):
                        btn_val["target_identity"] = str(it["target_identity"])
                    act_cols.append(
                        {
                            "tag": "column",
                            "width": "auto",
                            "elements": [
                                {
                                    "tag": "button",
                                    "text": {"tag": "plain_text", "content": btn["label"]},
                                    "type": btn["style"],
                                    "value": btn_val,
                                }
                            ],
                        }
                    )
                if act_cols:
                    elements.append(
                        {
                            "tag": "column_set",
                            "flex_mode": "none",
                            "horizontal_spacing": "small",
                            "columns": act_cols,
                        }
                    )
                if idx < len(shown):
                    elements.append({"tag": "hr"})

            overflow = len(tab_items) - len(shown)
            if overflow > 0:
                elements.append(
                    {
                        "tag": "markdown",
                        "content": f"<font color='grey'>另有 {overflow} 条待处理项，处理完上方条目后自动展示。</font>",
                    }
                )

            # Single compact shared custom-opinion form targeting #1 by default (or `#N 意见` for item #N)
            first_item = shown[0]
            if any(bool(x.get("allow_custom_reply", True)) for x in shown):
                form_val: Dict[str, Any] = {
                    "wb_action": "item_custom_opinion",
                    # Indices belong to this render, even when a newer item arrives (flat string for Card 2.0 safety).
                    "wb_shown": json.dumps(
                        [[str(x["item_id"]), int(x.get("update_count") or 1)] for x in shown],
                        separators=(",", ":"),
                        ensure_ascii=False,
                    ),
                    "wb_item_id": str(first_item.get("item_id") or ""),
                    "wb_tab": active_tab,
                    "action": "custom_opinion",
                    "label": "提交修改意见",
                    "source_thread": str(first_item.get("source_thread") or ""),
                    "chat_id": card_chat_id,
                    "card_title": str(first_item.get("title") or "")[:120],
                }
                if first_item.get("decision_id"):
                    form_val["decision_id"] = str(first_item["decision_id"])
                if first_item.get("target_chat_id"):
                    form_val["target_chat_id"] = str(first_item["target_chat_id"])
                if first_item.get("target_reply_to"):
                    form_val["target_reply_to"] = str(first_item["target_reply_to"])
                if first_item.get("target_identity"):
                    form_val["target_identity"] = str(first_item["target_identity"])
                elements.append({"tag": "hr"})
                elements.append(
                    {
                        "tag": "form",
                        "name": "wb_custom_opinion_form",
                        "elements": [
                            {
                                "tag": "input",
                                "name": "custom_opinion",
                                "placeholder": {
                                    "tag": "plain_text",
                                    "content": "输入修改/补充意见（默认针对 #1，可加 #2 前缀指定条目）",
                                },
                                "width": "fill",
                                "required": False,
                            },
                            {
                                "tag": "button",
                                "name": "wb_custom_opinion_submit",
                                "text": {"tag": "plain_text", "content": "提交意见"},
                                "type": "default",
                                "action_type": "form_submit",
                                "value": form_val,
                            },
                        ],
                    }
                )
    else:
        # history tab
        if not history:
            elements.append({"tag": "markdown", "content": "暂无近期已处理记录。"})
        else:
            lines: List[str] = []
            for rec in history[:10]:
                t_str = _fmt_hhmm(rec.get("resolved_at") or rec.get("updated_at"))
                kind_tag = "回复" if rec.get("kind") == "reply" else "决策"
                outcome = str(rec.get("outcome_label") or rec.get("status") or "已处理")
                title_s = str(rec.get("title") or "未命名")[:50]
                lines.append(f"- `{t_str}` [{kind_tag}] **{title_s}** — {outcome}")
            elements.append({"tag": "markdown", "content": "\n".join(lines)})

    # 3. Compact footer
    upd_str = _fmt_hhmm(state.get("updated_at")) or datetime.now().strftime("%H:%M")
    strat_label = "新项置底提醒" if wb_cfg["refresh_strategy"] == "bump_on_new" else "纯原地静默刷新"
    elements.append(
        {
            "tag": "markdown",
            "content": f"<font color='grey'>审阅模式常驻聚合卡 · 策略：{strat_label} · 更新于 {upd_str}</font>",
        }
    )

    return {
        "schema": "2.0",
        "config": {"wide_screen_mode": True, "update_multi": True},
        "header": {
            "title": {"tag": "plain_text", "content": header_title},
            "template": header_template,
        },
        "body": {"elements": elements},
    }


# ---------------------------------------------------------------------------
# Card Transport Helpers (patch / bump-send via lark-cli)
# ---------------------------------------------------------------------------


def _patch_card_raw(
    lark_cli: str,
    message_id: str,
    card_dict: Dict[str, Any],
    *,
    run_fn: Optional[Callable[..., Any]] = None,
) -> Tuple[bool, str]:
    runner = run_fn or subprocess.run
    req_body = json.dumps({"content": json.dumps(card_dict, ensure_ascii=False)}, ensure_ascii=False)
    cmd = [
        lark_cli,
        "im",
        "messages",
        "patch",
        "--as",
        "bot",
        "--message-id",
        str(message_id),
        "--data",
        "-",
        "--format",
        "json",
    ]
    try:
        proc = runner(
            cmd,
            input=req_body,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=platform_compat.utf8_env(),
            timeout=30,
            **platform_compat.subprocess_hidden_kwargs(),
        )
        if getattr(proc, "returncode", 1) == 0:
            return True, "patched"
        return False, (getattr(proc, "stderr", "") or getattr(proc, "stdout", "") or f"rc={proc.returncode}")[:240]
    except Exception as exc:
        return False, str(exc)


def _send_owner_dm_card_raw(
    lark_cli: str,
    owner_open_id: str,
    card_dict: Dict[str, Any],
    *,
    run_fn: Optional[Callable[..., Any]] = None,
) -> Tuple[bool, str, str]:
    runner = run_fn or subprocess.run
    payload = json.dumps(card_dict, ensure_ascii=False)
    cmd = [
        lark_cli,
        "im",
        "+messages-send",
        "--as",
        "bot",
        "--user-id",
        str(owner_open_id),
        "--msg-type",
        "interactive",
        "--content",
        "-",
        "--format",
        "json",
    ]
    try:
        proc = runner(
            cmd,
            input=payload,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=platform_compat.utf8_env(),
            timeout=40,
            **platform_compat.subprocess_hidden_kwargs(),
        )
        raw_out = str(getattr(proc, "stdout", "") or "").strip()
        raw_err = str(getattr(proc, "stderr", "") or "").strip()
        if getattr(proc, "returncode", 1) != 0:
            return False, "", (raw_err or raw_out or f"rc={proc.returncode}")[:240]
        sent_mid = ""
        try:
            parsed = json.loads(raw_out)
            data = parsed.get("data") if isinstance(parsed, dict) else {}
            if isinstance(data, dict):
                sent_mid = str(data.get("message_id") or "")
        except Exception:
            pass
        return True, sent_mid, "sent"
    except Exception as exc:
        return False, "", str(exc)


def sync_workbench_card(
    cfg_data: Dict[str, Any],
    state: Dict[str, Any],
    *,
    owner_open_id: str,
    lark_cli: str,
    is_new_item: bool = False,
    new_item_summary: str = "",
    force_in_place: bool = False,
    notice: str = "",
    execute: bool = True,
    run_fn: Optional[Callable[..., Any]] = None,
) -> Dict[str, Any]:
    """Render and push/patch the persistent workbench card according to `refresh_strategy`."""
    wb_cfg = get_workbench_config(cfg_data)
    state_path = wb_cfg["state_file"]
    card_dict = build_workbench_card(state, cfg_data=cfg_data, notice=notice)
    old_mid = str(state.get("card_message_id") or "").strip()
    strategy = wb_cfg["refresh_strategy"]
    should_bump = bool(is_new_item and not force_in_place and strategy == "bump_on_new")

    if not execute:
        return {
            "ok": True,
            "dry_run": True,
            "mode": "review_workbench_bump" if (should_bump or not old_mid) else "review_workbench_patch",
            "active_tab": state.get("active_tab"),
            "old_message_id": old_mid,
            "pending_replies": sum(1 for x in state.get("items", []) if x.get("kind") == "reply"),
            "pending_decisions": sum(1 for x in state.get("items", []) if x.get("kind") == "decision"),
            "card_preview": json.dumps(card_dict, ensure_ascii=False)[:500],
        }

    # Path A: in-place patch when existing card is present and we don't need to bump
    if old_mid and not should_bump:
        ok_p, detail = _patch_card_raw(lark_cli, old_mid, card_dict, run_fn=run_fn)
        if ok_p:
            return {
                "ok": True,
                "mode": "review_workbench_patch",
                "message_id": old_mid,
                "active_tab": state.get("active_tab"),
            }
        if force_in_place:
            return {"ok": False, "mode": "review_workbench_patch", "message_id": old_mid, "error": detail}
        # Patch failed (e.g. deleted card) -> fall through to send fresh card

    # Path B: bump_on_new or initial send
    if old_mid and should_bump:
        # Best-effort archive old card so stale buttons are removed
        _patch_card_raw(lark_cli, old_mid, build_archived_pointer_card(new_item_summary), run_fn=run_fn)

    ok_s, sent_mid, detail_s = _send_owner_dm_card_raw(lark_cli, owner_open_id, card_dict, run_fn=run_fn)
    if not ok_s:
        return {"ok": False, "mode": "review_workbench_send", "error": detail_s}
    if sent_mid:
        record_card_message_id(state_path, sent_mid, chat_id=str(state.get("card_chat_id") or ""))
    return {
        "ok": True,
        "mode": "review_workbench_bump" if old_mid else "review_workbench_send",
        "message_id": sent_mid,
        "archived_message_id": old_mid if (old_mid and should_bump) else "",
        "active_tab": state.get("active_tab"),
    }


# ---------------------------------------------------------------------------
# Standalone Active Decision Card Dedup Registry (for non-workbench / Turbo)
# ---------------------------------------------------------------------------


def _dedup_key(chat_id: str, source_thread: str) -> str:
    return f"{str(chat_id or '').strip()}::{str(source_thread or '').strip()}"


def lookup_active_decision_card(
    cfg_data: Dict[str, Any],
    chat_id: str,
    source_thread: str,
    *,
    now_ts: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """Return active unresolved `om_*` card metadata for `(chat_id, source_thread)` if within TTL."""
    dcfg = get_card_dedup_config(cfg_data)
    if not dcfg["enabled"]:
        return None
    cid = str(chat_id or "").strip()
    st = str(source_thread or "").strip()
    if not cid or not st:
        return None
    ts = float(now_ts if now_ts is not None else time.time())
    path: Path = dcfg["state_file"]
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return None
        rec = data.get(_dedup_key(cid, st))
        if not isinstance(rec, dict):
            return None
        mid = str(rec.get("message_id") or "").strip()
        upd = float(rec.get("updated_at") or 0.0)
        if not mid.startswith("om_") or (ts - upd) > dcfg["ttl_secs"]:
            return None
        return dict(rec)
    except Exception:
        return None


def record_active_decision_card(
    cfg_data: Dict[str, Any],
    chat_id: str,
    source_thread: str,
    message_id: str,
    *,
    decision_id: str = "",
    now_ts: Optional[float] = None,
) -> None:
    dcfg = get_card_dedup_config(cfg_data)
    if not dcfg["enabled"]:
        return
    cid = str(chat_id or "").strip()
    st = str(source_thread or "").strip()
    mid = str(message_id or "").strip()
    if not cid or not st or not mid.startswith("om_"):
        return
    ts = float(now_ts if now_ts is not None else time.time())
    path: Path = dcfg["state_file"]
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_file = _lock_path_for(path)
    with open(lock_file, "a+", encoding="utf-8") as lf:
        with platform_compat.file_lock(lf, exclusive=True):
            data: Dict[str, Any] = {}
            if path.is_file():
                try:
                    loaded = json.loads(path.read_text(encoding="utf-8"))
                    if isinstance(loaded, dict):
                        data = loaded
                except Exception:
                    data = {}
            # Prune expired entries
            cutoff = ts - dcfg["ttl_secs"]
            data = {
                k: v
                for k, v in data.items()
                if isinstance(v, dict) and float(v.get("updated_at") or 0.0) >= cutoff
            }
            data[_dedup_key(cid, st)] = {
                "message_id": mid,
                "chat_id": cid,
                "source_thread": st,
                "decision_id": str(decision_id or "").strip(),
                "updated_at": ts,
            }
            platform_compat.atomic_write_text(
                path,
                json.dumps(data, ensure_ascii=False, indent=2) + "\n",
                mode=0o600,
            )


def clear_active_decision_card(
    cfg_data: Dict[str, Any],
    *,
    chat_id: str = "",
    source_thread: str = "",
    message_id: str = "",
) -> None:
    dcfg = get_card_dedup_config(cfg_data)
    path: Path = dcfg["state_file"]
    if not path.is_file():
        return
    cid = str(chat_id or "").strip()
    st = str(source_thread or "").strip()
    mid = str(message_id or "").strip()
    lock_file = _lock_path_for(path)
    try:
        with open(lock_file, "a+", encoding="utf-8") as lf:
            with platform_compat.file_lock(lf, exclusive=True):
                loaded = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(loaded, dict):
                    return
                changed = False
                if cid and st and _dedup_key(cid, st) in loaded:
                    loaded.pop(_dedup_key(cid, st), None)
                    changed = True
                if mid:
                    to_del = [
                        k for k, v in loaded.items()
                        if isinstance(v, dict) and str(v.get("message_id") or "").strip() == mid
                    ]
                    for k in to_del:
                        loaded.pop(k, None)
                        changed = True
                if changed:
                    platform_compat.atomic_write_text(
                        path,
                        json.dumps(loaded, ensure_ascii=False, indent=2) + "\n",
                        mode=0o600,
                    )
    except Exception:
        pass
