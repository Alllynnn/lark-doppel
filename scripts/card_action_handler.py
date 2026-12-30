#!/usr/bin/env python3
"""Feishu Interactive Card Action Callback Handler (Zero-Hop Direct Dispatch).

Consumes `card.action.trigger` events from `lark-cli event consume card.action.trigger --as bot`,
validates the operator against the authorized owner allowlist, dispatches the approval/action
directly to the bound execution thread via `t3 thread send` (<1s, zero LLM middleman),
and updates the card in-place so buttons cannot be double-clicked.
"""

from __future__ import annotations

import argparse
import contextlib
import inspect
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, Optional, Set, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import bot_p2p_watcher  # noqa: E402
import feishu_reply  # noqa: E402
import identity_policy  # noqa: E402
import owner_dm_topics  # noqa: E402
import platform_compat  # noqa: E402
import review_workbench  # noqa: E402
import router_state  # noqa: E402

DEFAULT_CONFIG_PATH = router_state.CONFIG_PATH
SEEN_EVENTS_LIMIT = 500


def _authorized_operator_ids(cfg: Dict[str, Any]) -> Set[str]:
    out: Set[str] = set()
    dm = cfg.get("owner_bot_dm") if isinstance(cfg.get("owner_bot_dm"), dict) else {}
    owner_oid = dm["owner_open_id"].strip() if isinstance(dm.get("owner_open_id"), str) else ""
    if owner_oid:
        out.add(owner_oid)
    ic = cfg.get("interactive_cards") if isinstance(cfg.get("interactive_cards"), dict) else {}
    ids = ic.get("authorized_open_ids")
    if isinstance(ids, list):
        out.update(x.strip() for x in ids if isinstance(x, str) and x.strip())
    return out


def _make_logger(log_file: Optional[Path] = None) -> Callable[[str], None]:
    def _emit(msg: str) -> None:
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{ts}] [card_action_handler] {msg}"
        if sys.stderr is not None:
            try:
                print(line, file=sys.stderr, flush=True)
            except Exception:
                pass
        if log_file is not None:
            try:
                log_file.parent.mkdir(parents=True, exist_ok=True)
                with log_file.open("a", encoding="utf-8") as fh:
                    fh.write(line + "\n")
            except Exception:
                pass

    return _emit


def _log(msg: str) -> None:
    _make_logger()(msg)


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


def _parse_workbench_revision(raw: Any) -> Optional[int]:
    """Parse a positive integer workbench item revision from int or Feishu-stringified int."""
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if raw >= 1 else None
    s = str(raw or "").strip()
    if s.isdigit():
        parsed = int(s)
        return parsed if parsed >= 1 else None
    return None


def _parse_workbench_shown(raw: Any) -> Optional[List[Tuple[str, int]]]:
    """Parse `wb_shown` snapshot from either JSON string (Card 2.0 flat-string) or list."""
    data: Any = raw
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return None
        try:
            data = json.loads(s)
        except Exception:
            return None
    if not isinstance(data, list):
        return None
    out: List[Tuple[str, int]] = []
    for entry in data:
        if not isinstance(entry, (list, tuple)) or len(entry) != 2:
            return None
        item_id = str(entry[0] or "").strip()
        rev = _parse_workbench_revision(entry[1])
        if not item_id or rev is None:
            return None
        out.append((item_id, rev))
    return out


def _extract_form_opinion(event: Dict[str, Any]) -> str:
    """Extract custom opinion text from `form_value` (lark-cli top-level or action.form_value) or `input_value`."""
    raw_action = event.get("action")
    candidates = [
        event.get("form_value"),
        raw_action.get("form_value") if isinstance(raw_action, dict) else None,
    ]
    for raw_fv in candidates:
        if raw_fv is None or raw_fv == "":
            continue
        fv: Any = raw_fv
        if isinstance(raw_fv, str):
            s = raw_fv.strip()
            if not s:
                continue
            try:
                fv = json.loads(s)
            except Exception:
                return s
        if isinstance(fv, dict):
            for key in ("custom_opinion", "custom_reply", "opinion", "comment", "remark", "text", "input"):
                v = str(fv.get(key) or "").strip()
                if v:
                    return v
            for v in fv.values():
                s = str(v or "").strip()
                if s:
                    return s
    inp = str(event.get("input_value") or (raw_action.get("input_value") if isinstance(raw_action, dict) else "") or "").strip()
    return inp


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
    *,
    collapsible_body: str = "",
    collapsible_title: str = "展开查看完整原始内容",
) -> Tuple[bool, str]:
    lark_cli = feishu_reply._find_lark_cli()
    clean_title = str(title or "").strip()
    if clean_title.startswith(("发送中", "已发送", "未发送", "本人已回复", "已由本人接管", "发送结果待核实", "意见投递失败")):
        progress_stage, progress_steps = "", ""
    elif clean_title.startswith("已取消"):
        progress_stage, progress_steps = "已取消", "待确认,已取消"
    elif clean_title.startswith("已暂缓"):
        progress_stage, progress_steps = "已暂缓", "待确认,已暂缓"
    elif clean_title.startswith("已提交意见"):
        progress_stage, progress_steps = "已提交意见", "待确认,已提交意见,处理中"
    else:
        progress_stage, progress_steps = "已确认", "待确认,已确认,执行中"
    card_json = feishu_reply._build_bot_card_json(
        status_text,
        title,
        progress_stage=progress_stage,
        progress_steps=progress_steps,
        collapsible_body=collapsible_body,
        collapsible_title=collapsible_title or "展开查看完整原始内容",
        collapsible_expanded=False,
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


def _truncate_utf8_markdown(text: str, max_bytes: int = 22000) -> str:
    """Keep full markdown verbatim unless it risks exceeding Feishu's 30KB interactive card limit."""
    raw = str(text or "").strip()
    if not raw:
        return ""
    encoded = raw.encode("utf-8")
    if len(encoded) <= max_bytes:
        return raw
    suffix = "\n\n…（内容较长，已按飞书卡片体积上限截断）"
    budget = max(256, max_bytes - len(suffix.encode("utf-8")))
    cut = encoded[:budget].decode("utf-8", errors="ignore")
    last_nl = cut.rfind("\n")
    if last_nl > len(cut) // 2:
        cut = cut[:last_nl]
    return cut.rstrip() + suffix


def _lookup_dispatch_card_full(
    message_id: str,
    cfg: Dict[str, Any],
    *,
    chunk_size: int = 1048576,
    max_scan_bytes: int = 16 * 1048576,
) -> Dict[str, str]:
    """Look up original card metadata (`title`, `brief`, `body`, `topic_root_om_id`, `topic_key`) by `sent_msg_id`."""
    mid = str(message_id or "").strip()
    empty = {"title": "", "brief": "", "body": "", "topic_root_om_id": "", "topic_key": ""}
    if not mid:
        return empty
    pmo_cfg = cfg.get("pmo_collaboration") if isinstance(cfg.get("pmo_collaboration"), dict) else {}
    log_path = Path(str(pmo_cfg.get("dispatch_log_file") or router_state.DISPATCH_LOG_FILE)).expanduser()
    if not log_path.is_file():
        return empty
    mid_bytes = mid.encode("utf-8")
    try:
        size = log_path.stat().st_size
        pos = size
        scanned = 0
        carry = b""
        with open(log_path, "rb") as f:
            while pos > 0 and scanned < max_scan_bytes:
                read_len = min(chunk_size, pos, max_scan_bytes - scanned)
                pos -= read_len
                scanned += read_len
                f.seek(pos)
                block = f.read(read_len) + carry
                lines = block.splitlines()
                if pos > 0 and lines:
                    carry = lines[0]
                    lines = lines[1:]
                else:
                    carry = b""
                for raw_line in reversed(lines):
                    if not raw_line or mid_bytes not in raw_line:
                        continue
                    try:
                        rec = json.loads(raw_line.decode("utf-8", errors="ignore"))
                    except Exception:
                        continue
                    if not isinstance(rec, dict) or str(rec.get("sent_msg_id") or "").strip() != mid:
                        continue
                    if str(rec.get("mode") or "").strip() == "bot_card_patch":
                        continue
                    ct = str(rec.get("card_title") or "").strip()
                    cb = str(rec.get("card_brief") or "").strip()
                    cbody = str(rec.get("card_body") or "").strip()
                    summary = str(rec.get("summary") or "").strip()
                    if not ct and summary:
                        ct = summary
                    topic_root = (
                        str(rec.get("topic_root_om_id") or "").strip()
                        or str(rec.get("om_reply_to") or "").strip()
                    )
                    if not topic_root.startswith("om_"):
                        topic_root = ""
                    return {
                        "title": ct,
                        "brief": cb,
                        "body": cbody,
                        "topic_root_om_id": topic_root,
                        "topic_key": owner_dm_topics.normalize_topic_key(str(rec.get("topic_key") or "")),
                    }
    except Exception:
        return empty
    return empty


def _lookup_dispatch_card_record(
    message_id: str,
    cfg: Dict[str, Any],
    *,
    chunk_size: int = 1048576,
    max_scan_bytes: int = 16 * 1048576,
) -> Tuple[str, str, str]:
    """Look up original card `(title, brief, full_body)` from dispatch log by `sent_msg_id`."""
    meta = _lookup_dispatch_card_full(
        message_id, cfg, chunk_size=chunk_size, max_scan_bytes=max_scan_bytes
    )
    return meta["title"], meta["brief"], meta["body"]


def _default_send_topic_receipt(
    root_om_id: str,
    status_text: str,
    title: str = "审批操作已确认",
) -> Tuple[bool, str]:
    """Fallback: send a concise confirmation card inside the same event topic if in-place patch failed."""
    rid = str(root_om_id or "").strip()
    if not rid.startswith("om_"):
        return False, "invalid_root_om_id"
    lark_cli = feishu_reply._find_lark_cli()
    card_json = feishu_reply._build_bot_card_json(
        status_text,
        title,
        progress_stage="已确认",
        progress_steps="待确认,已确认,执行中",
    )
    cmd = [
        lark_cli,
        "im",
        "+messages-reply",
        "--as",
        "bot",
        "--message-id",
        rid,
        "--reply-in-thread",
        "--msg-type",
        "interactive",
        "--content",
        "-",
        "--format",
        "json",
    ]
    try:
        proc = subprocess.run(
            cmd,
            input=card_json,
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
            return True, "topic_receipt_reply"
        return False, err
    except (subprocess.TimeoutExpired, OSError) as exc:
        return False, str(exc)[:200]


def _lookup_dispatch_card_context(message_id: str, cfg: Dict[str, Any]) -> Tuple[str, str]:
    """Look up original card `(title, body_or_brief)` from dispatch log by `sent_msg_id`."""
    ct, cb, cbody = _lookup_dispatch_card_record(message_id, cfg)
    return ct, (cbody or cb)


_EXPLICIT_APPROVAL_ACTION_CODES = {
    "approve_reply",
    "confirm_send",
    "send_reply",
    "approve",
    "confirm",
    "yes",
    "ok",
    "proceed",
}
_EXPLICIT_APPROVAL_LABELS = {
    "确认发送",
    "同意执行",
    "批准执行",
    "批准发送",
    "确认",
    "批准",
    "同意",
}


def _is_explicit_send_approval_action(action_code: str, label: str, custom_opinion: str = "") -> bool:
    """Return True ONLY for explicit approval button actions (never unknown/navigation buttons)."""
    if str(custom_opinion or "").strip():
        return False
    action_kind = _classify_card_action(action_code, label, custom_opinion)
    if action_kind not in ("approve", "approve_reply"):
        return False
    clean_action = str(action_code or "").strip().lower()
    clean_label = str(label or "").strip()
    if clean_action in _EXPLICIT_APPROVAL_ACTION_CODES:
        return True
    if clean_label in _EXPLICIT_APPROVAL_LABELS:
        return True
    return False


def _is_card_from_owner_dm(cfg: Dict[str, Any], chat_id: str, event: Dict[str, Any]) -> bool:
    """Verify card origin belongs to owner_bot_dm when owner_bot_dm is configured.

    Server-authoritative `context.open_chat_id` / `event.chat_id` always takes precedence over
    card-embedded `action.value.chat_id` so a button on an external group card can never spoof owner_bot_dm.
    """
    owner_chats = identity_policy._owner_dm_chat_ids_from_cfg(cfg)
    if not owner_chats:
        return True
    ctx = event.get("context") if isinstance(event.get("context"), dict) else {}
    origin_chat = str(ctx.get("open_chat_id") or event.get("chat_id") or "").strip()
    if origin_chat:
        return origin_chat in owner_chats
    fallback_cid = str(chat_id or "").strip()
    return bool(fallback_cid and fallback_cid in owner_chats)


def _classify_card_action(action_code: str, label: str, custom_opinion: str = "") -> str:
    """Shared action classifier for both post-click card status and worker dispatch prompt."""
    clean_action = str(action_code or "").strip().lower()
    clean_label = str(label or "").strip()
    clean_opinion = str(custom_opinion or "").strip()
    if clean_opinion or clean_action in ("custom_opinion", "custom_reply", "avatar_decision_custom"):
        return "custom"
    if clean_action in ("approve_reply", "confirm_send", "send_reply"):
        return "approve_reply"
    if clean_action in ("owner_handle", "skip_reply"):
        return "owner_handle"
    if clean_action in ("reject", "cancel", "deny"):
        return "reject"
    if clean_action in ("defer", "hold", "postpone"):
        return "defer"
    # Explicit approve action codes take precedence over label substrings (e.g. "确认取消订单")
    if clean_action in ("approve", "confirm", "yes", "ok", "proceed"):
        return "approve"
    if any(k in clean_label for k in ("我亲自回", "亲自处理", "不用发", "不发")):
        return "owner_handle"
    if any(k in clean_label for k in ("不同意", "不批准", "拒绝", "驳回", "取消")):
        return "reject"
    if "暂缓" in clean_label:
        return "defer"
    return "approve"


_FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})")
_HEADING_RE = re.compile(r"^#{1,6}\s+")
_HR_RE = re.compile(r"^[-_*]{3,}$")
_TABLE_SEP_RE = re.compile(r"^\s*\|?[\s:-]+\|[\s|:-]*$")


def _cut_single_long_line(line: str, target_chars: int) -> str:
    """Cut an unbroken long line neatly near `target_chars`, preferring punctuation boundaries."""
    if len(line) <= target_chars:
        return line
    min_cut = max(40, int(target_chars * 0.6))
    max_cut = min(len(line) - 1, target_chars + 40)
    best_idx = -1
    for punct in ("。", "！", "？", "；", ". ", "，", ", ", " "):
        idx = line.rfind(punct, min_cut, max_cut)
        if idx > best_idx:
            best_idx = idx + (len(punct.rstrip()) if punct.strip() else 0)
    cut_at = best_idx if best_idx >= min_cut else target_chars
    return line[:cut_at].rstrip() + "…"


def _extract_half_preview_markdown(
    full_body: str,
    card_title: str = "",
) -> Tuple[str, bool]:
    """Extract a clean ~half preview of markdown body for decided cards.

    Returns `(preview_markdown, is_folded)`:
    - Short bodies (<=260 chars and <=5 non-empty lines) are returned in full with `is_folded=False`.
    - Longer bodies keep ~45-50% (bounded to 180..650 chars) at clean markdown/line boundaries
      (never leaving unclosed code fences, lonely trailing headings, or broken table headers),
      returning `is_folded=True` so the caller wraps the full verbatim body in a Feishu
      Card JSON 2.0 `collapsible_panel`.
    """
    raw = str(full_body or "").strip()
    if not raw:
        return "", False

    lines = raw.splitlines()
    non_empty_count = sum(1 for ln in lines if ln.strip())
    total_chars = len(raw)

    if total_chars <= 260 and non_empty_count <= 5:
        return raw, False

    target_chars = min(max(int(total_chars * 0.45), 180), 650)
    target_lines = max(3, min(14, (non_empty_count + 1) // 2))

    kept: list[str] = []
    kept_chars = 0
    kept_non_empty = 0
    in_fence = False
    fence_delim = ""
    fence_body_lines = 0

    for idx, line in enumerate(lines):
        stripped = line.strip()
        fence_match = _FENCE_RE.match(line)
        if fence_match:
            token = fence_match.group(1)
            if not in_fence:
                if kept_non_empty >= 2 and kept_chars >= int(target_chars * 0.55):
                    break
                in_fence = True
                fence_delim = token[0] * len(token)
                fence_body_lines = 0
                kept.append(line)
                kept_chars += len(line) + 1
                continue
            if stripped.startswith(fence_delim):
                kept.append(line)
                kept_chars += len(line) + 1
                in_fence = False
                fence_delim = ""
                if kept_chars >= target_chars or kept_non_empty >= target_lines:
                    break
                continue

        if in_fence:
            kept.append(line)
            kept_chars += len(line) + 1
            fence_body_lines += 1
            if kept_chars >= target_chars + 160 or fence_body_lines >= 8:
                kept.append("...")
                kept.append(fence_delim)
                in_fence = False
                fence_delim = ""
                break
            continue

        remaining_budget = max(80, target_chars - kept_chars)
        if len(line) > remaining_budget + 80 and not stripped.startswith("|"):
            kept.append(_cut_single_long_line(line, remaining_budget))
            break

        kept.append(line)
        kept_chars += len(line) + 1
        if stripped:
            kept_non_empty += 1

        if kept_chars >= target_chars or kept_non_empty >= target_lines:
            next_stripped = lines[idx + 1].strip() if idx + 1 < len(lines) else ""
            if (
                _HEADING_RE.match(stripped)
                or _HR_RE.fullmatch(stripped)
                or _TABLE_SEP_RE.match(stripped)
                or (_TABLE_SEP_RE.match(next_stripped) and "|" in stripped)
            ):
                continue
            break

    if in_fence:
        if fence_body_lines == 0 and kept:
            kept.pop()
        else:
            kept.append(fence_delim or "```")

    while len(kept) > 1:
        tail = kept[-1].strip()
        if not tail or _HR_RE.fullmatch(tail) or _HEADING_RE.match(tail):
            kept.pop()
            continue
        if _TABLE_SEP_RE.match(tail):
            kept.pop()
            if len(kept) > 1 and "|" in kept[-1]:
                kept.pop()
            continue
        break

    preview = "\n".join(kept).strip()
    if not preview:
        preview = _cut_single_long_line(raw, target_chars)

    if len(preview) >= int(total_chars * 0.85) or (total_chars - len(preview)) < 60:
        return raw, False
    return preview, True


def _build_confirmed_card_spec(
    *,
    card_title: str,
    card_summary: str,
    label: str,
    action_code: str,
    prompt_text: str,
    now_str: str,
    custom_opinion: str = "",
    card_body: str = "",
) -> Dict[str, str]:
    """Compose post-click card `(title, body, collapsible_body, collapsible_title)`.

    Shows the decision record + concise ~half preview at the top, and puts the complete original
    markdown inside a Feishu Card JSON 2.0 `collapsible_panel` (collapsed by default) when folded.
    """
    clean_title = str(card_title or "").strip()
    clean_summary = str(card_summary or "").strip()
    clean_body = str(card_body or "").strip()
    clean_label = str(label or "确认").strip()
    clean_prompt = str(prompt_text or "").strip()
    clean_opinion = str(custom_opinion or "").strip()

    action_kind = _classify_card_action(action_code, clean_label, clean_opinion)
    is_custom = action_kind == "custom"
    if is_custom:
        status_verb = "已提交意见"
        action_tail = "自定义意见已秒级直投原任务处理。"
    elif action_kind == "reject":
        status_verb = "已取消"
        action_tail = "操作已按您的选择取消/拒绝，并已同步原任务。"
    elif action_kind == "defer":
        status_verb = "已暂缓"
        action_tail = "已按您的选择暂缓处理，指令已同步原任务。"
    elif action_kind == "owner_handle":
        status_verb = "已转主人处理"
        action_tail = "已通知原任务不要发送外部回复，交由您亲自处理。"
    else:
        status_verb = "已确认"
        action_tail = "指令已秒级直投原任务执行。"

    if clean_title:
        short_title = clean_title if len(clean_title) <= 36 else clean_title[:35].rstrip() + "…"
        if is_custom:
            updated_title = f"{status_verb} · {short_title}"
        else:
            updated_title = f"{status_verb}（{clean_label}）· {short_title}"
    else:
        updated_title = status_verb if is_custom else f"{status_verb} · {clean_label}"

    decision_parts: list[str] = []
    if clean_opinion:
        decision_parts.append(f"**主人意见**：{clean_opinion}")
        decision_parts.append(f"**审批记录**：主人已于 `{now_str}` 提交上述其他意见，{action_tail}")
    else:
        decision_parts.append(f"**审批记录**：主人已于 `{now_str}` 点击 **「{clean_label}」**，{action_tail}")

    preview_parts: list[str] = []
    collapsible_body = ""
    collapsible_title = ""

    if clean_body:
        preview_md, is_folded = _extract_half_preview_markdown(clean_body, clean_title)
        preview_parts.append(_truncate_utf8_markdown(preview_md, max_bytes=4500))
        if is_folded:
            collapsible_body = _truncate_utf8_markdown(clean_body, max_bytes=18000)
            collapsible_title = f"展开查看完整原始内容（共 {len(clean_body):,} 字）"
    else:
        if clean_title:
            preview_parts.append(f"**原请示事项**：{clean_title}")
        if clean_summary and clean_summary != clean_title:
            preview_parts.append(f"**原内容简要**：\n{clean_summary}")
        elif not clean_title and clean_prompt and clean_prompt != clean_label and not is_custom:
            preview_parts.append(f"**决策内容**：{clean_prompt}")

    body_parts = list(decision_parts)
    if preview_parts:
        body_parts.append("---")
        body_parts.extend(preview_parts)

    return {
        "title": updated_title,
        "body": "\n\n".join(body_parts),
        "collapsible_body": collapsible_body,
        "collapsible_title": collapsible_title,
    }


def _build_confirmed_card_content(
    *,
    card_title: str,
    card_summary: str,
    label: str,
    action_code: str,
    prompt_text: str,
    now_str: str,
    custom_opinion: str = "",
    card_body: str = "",
) -> Tuple[str, str]:
    """Backward-compatible wrapper returning `(updated_title, updated_top_markdown)`."""
    spec = _build_confirmed_card_spec(
        card_title=card_title,
        card_summary=card_summary,
        label=label,
        action_code=action_code,
        prompt_text=prompt_text,
        now_str=now_str,
        custom_opinion=custom_opinion,
        card_body=card_body,
    )
    return spec["title"], spec["body"]


def _invoke_update_card_fn(
    upd_fn: Callable[..., Tuple[bool, str]],
    token: str,
    message_id: str,
    updated_body: str,
    updated_title: str,
    *,
    collapsible_body: str = "",
    collapsible_title: str = "",
) -> Tuple[bool, str]:
    """Call `upd_fn`, passing collapsible kwargs when supported (preserving 4-arg mock compat)."""
    try:
        sig = inspect.signature(upd_fn)
        params = sig.parameters
        supports_collapsible = (
            "collapsible_body" in params
            or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        )
    except Exception:
        supports_collapsible = False
    if supports_collapsible:
        return upd_fn(
            token,
            message_id,
            updated_body,
            updated_title,
            collapsible_body=collapsible_body,
            collapsible_title=collapsible_title,
        )
    return upd_fn(token, message_id, updated_body, updated_title)


def _handle_bot_p2p_approval_action(
    *,
    event_id: str,
    val: Dict[str, Any],
    cfg: Dict[str, Any],
    op_oid: str,
    token: str,
    message_id: str,
    update_card_fn: Optional[Callable[..., Tuple[bool, str]]] = None,
) -> Dict[str, Any]:
    """Handle the owner's approval/rejection button click for a new colleague's bot P2P DM."""
    decision = str(val.get("action") or "").strip().lower()
    approval_id = str(val.get("approval_id") or "").strip()
    sender_open_id = str(val.get("sender_open_id") or "").strip()
    sender_name_hint = str(val.get("sender_name") or "").strip()

    res = bot_p2p_watcher.resolve_pending_approval(
        decision=decision,
        sender_open_id=sender_open_id,
        approval_id=approval_id,
        sender_name=sender_name_hint,
        operator_open_id=op_oid,
        gate_cfg=cfg,
    )
    if not res.get("ok"):
        return {
            "ok": False,
            "action": "rejected",
            "reason": str(res.get("reason") or "bot_p2p_approval_failed"),
            "event_id": event_id,
            "approval_id": approval_id,
            "sender_open_id": sender_open_id,
        }

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    bot_name = bot_p2p_watcher._get_bot_display_name(cfg)
    eff_name = str(res.get("sender_name") or sender_name_hint or sender_open_id or "同事").strip()
    eff_aid = str(res.get("approval_id") or approval_id).strip()
    replayed_count = int(res.get("replayed_count") or 0)
    discarded_count = int(res.get("discarded_count") or 0)
    already_resolved = bool(res.get("already_resolved"))
    previews = res.get("messages_preview") if isinstance(res.get("messages_preview"), list) else []

    preview_md = (
        bot_p2p_watcher._format_pending_messages_markdown(previews, max_items=5)
        if previews
        else ""
    )

    if already_resolved:
        prev_dec = str(res.get("previous_decision") or "").strip()
        prev_at = str(res.get("previous_resolved_at") or "").strip()
        updated_title = f"已处理 · {eff_name}"
        if prev_dec:
            dec_label = {
                "approve_permanent": "同意并永久放行（已加入白名单）",
                "approve_once": "仅放行本次",
                "reject": "拒绝（静默拦截）",
            }.get(prev_dec, prev_dec)
            body_lines = [
                f"**审批记录**：该申请（`{eff_aid}`）此前已于 `{prev_at or now_str}` 处理为 **「{dec_label}」**，本次重复点击已忽略。",
                f"- **发信同事**：**{eff_name}**（`{sender_open_id}`）",
            ]
        elif res.get("allowlisted"):
            body_lines = [
                f"**审批记录**：主人已于 `{now_str}` 将 **{eff_name}**（`{sender_open_id}`）加入机器人「{bot_name}」私聊白名单（原暂存消息此前已清空，无待重投消息）。",
            ]
        else:
            body_lines = [
                f"**审批记录**：该申请（`{eff_aid or 'unknown'}`）已无待处理暂存记录，状态已同步更新。",
                f"- **发信同事**：**{eff_name}**（`{sender_open_id}`）",
            ]
    elif decision == bot_p2p_watcher.APPROVAL_DECISION_ALLOW_PERMANENT:
        updated_title = f"已同意并永久放行 · {eff_name}"
        body_lines = [
            f"**审批记录**：主人已于 `{now_str}` 点击 **「✅ 同意并永久放行（加入白名单）」**。",
            f"- **已加入白名单**：**{eff_name}**（`{sender_open_id}`），后续私聊机器人「{bot_name}」将直接自动放行。",
            f"- **消息重投**：已将暂存的 **{replayed_count} 条** 消息重新投递进 `main_inbox` 唤醒总控处理。",
        ]
    elif decision == bot_p2p_watcher.APPROVAL_DECISION_ALLOW_ONCE:
        updated_title = f"已放行本次 · {eff_name}"
        body_lines = [
            f"**审批记录**：主人已于 `{now_str}` 点击 **「⚡ 仅放行本次」**。",
            f"- **白名单状态**：未将 **{eff_name}**（`{sender_open_id}`）加入白名单，下次该同事私聊机器人「{bot_name}」仍会弹出审批卡片。",
            f"- **消息重投**：已将暂存的 **{replayed_count} 条** 消息重新投递进 `main_inbox` 唤醒总控处理。",
        ]
    else:
        updated_title = f"已取消 · 拒绝 {eff_name} 私聊"
        body_lines = [
            f"**审批记录**：主人已于 `{now_str}` 点击 **「❌ 拒绝（静默拦截）」**。",
            f"- **处理结果**：已静默丢弃暂存的 **{discarded_count} 条** 消息，未向 **{eff_name}**（`{sender_open_id}`）发送任何回复，且未加入白名单。",
        ]

    if preview_md:
        body_lines.extend(["", "---", "**原消息内容预览**：", preview_md])
    updated_body = "\n".join(body_lines)

    eff_msg_id = message_id or str(res.get("card_message_id") or "").strip()
    upd_fn = update_card_fn or _default_update_card
    upd_ok, upd_note = _invoke_update_card_fn(
        upd_fn,
        token,
        eff_msg_id,
        updated_body,
        updated_title,
    )

    if eff_msg_id:
        router_state.record_span_events(
            "bot_p2p_approval_resolved",
            "card_action",
            [eff_msg_id],
            extra={
                "approval_id": eff_aid,
                "decision": decision,
                "sender_open_id": sender_open_id,
                "replayed_count": replayed_count,
                "already_resolved": already_resolved,
            },
        )

    return {
        "ok": True,
        "action": "bot_p2p_approval_resolved",
        "event_id": event_id,
        "decision": decision,
        "approval_id": eff_aid,
        "sender_open_id": sender_open_id,
        "sender_name": eff_name,
        "allowlisted": bool(res.get("allowlisted")),
        "replayed_count": replayed_count,
        "discarded_count": discarded_count,
        "already_resolved": already_resolved,
        "card_updated": upd_ok,
        "card_update_via": upd_note,
    }


try:
    import state_ledger  # noqa: E402
except Exception:
    state_ledger = None  # type: ignore[assignment]

CARD_ACTION_STATE_FILE = avatar_paths.get_state_dir() / "card-action-state.json"
CARD_ACTION_STATE_TTL_SECS = 7 * 86400
_STATE_FILE_UNSET = object()


def _card_state_is_completed(
    event_id: str,
    message_id: str,
    state_file: Path = CARD_ACTION_STATE_FILE,
) -> Optional[str]:
    """Check persistent card action state (SQLite ledger + JSON mirror) for already-processed event or decided card."""
    if not event_id and not message_id:
        return None
    if state_ledger is not None and state_file == CARD_ACTION_STATE_FILE:
        hit = state_ledger.is_decision_completed(event_id, message_id, ttl_secs=CARD_ACTION_STATE_TTL_SECS)
        if hit:
            return hit
    if not state_file.is_file():
        return None
    try:
        data = json.loads(state_file.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return None
        now_ts = time.time()
        ev_map = data.get("events") if isinstance(data.get("events"), dict) else {}
        msg_map = data.get("messages") if isinstance(data.get("messages"), dict) else {}
        if event_id and event_id in ev_map and (now_ts - float(ev_map[event_id])) < CARD_ACTION_STATE_TTL_SECS:
            return "duplicate_event"
        if message_id and message_id in msg_map:
            rec = msg_map[message_id]
            ts = float(rec.get("ts") or 0) if isinstance(rec, dict) else float(rec or 0)
            if (now_ts - ts) < CARD_ACTION_STATE_TTL_SECS:
                return "card_already_decided"
    except Exception:
        return None
    return None


def _card_state_commit(
    event_id: str,
    message_id: str,
    action_code: str,
    target_tid: str,
    state_file: Path = CARD_ACTION_STATE_FILE,
) -> None:
    """Persistently record successful card action dispatch (event_id + terminal message_id)."""
    lock_file = state_file.with_suffix(".lock")
    try:
        state_file.parent.mkdir(parents=True, exist_ok=True)
        with open(lock_file, "a+", encoding="utf-8") as lf:
            with platform_compat.file_lock(lf, exclusive=True):
                data: Dict[str, Any] = {}
                if state_file.is_file():
                    try:
                        loaded = json.loads(state_file.read_text(encoding="utf-8"))
                        if isinstance(loaded, dict):
                            data = loaded
                    except Exception:
                        data = {}
                now_ts = time.time()
                cutoff = now_ts - CARD_ACTION_STATE_TTL_SECS
                ev_map = {
                    k: float(v)
                    for k, v in (data.get("events") or {}).items()
                    if isinstance(v, (int, float)) and float(v) >= cutoff
                }
                msg_map = {
                    k: v
                    for k, v in (data.get("messages") or {}).items()
                    if (float(v.get("ts") or 0) if isinstance(v, dict) else float(v or 0)) >= cutoff
                }
                if event_id:
                    ev_map[event_id] = now_ts
                if message_id:
                    msg_map[message_id] = {
                        "ts": now_ts,
                        "action": action_code,
                        "target_thread": target_tid,
                    }
                if len(ev_map) > 2000:
                    ev_map = dict(sorted(ev_map.items(), key=lambda kv: kv[1], reverse=True)[:2000])
                if len(msg_map) > 2000:
                    msg_map = dict(
                        sorted(
                            msg_map.items(),
                            key=lambda kv: float(kv[1].get("ts") or 0) if isinstance(kv[1], dict) else 0.0,
                            reverse=True,
                        )[:2000]
                    )
                router_state._save_json_atomic(state_file, {"events": ev_map, "messages": msg_map})
                if state_ledger is not None and state_file == CARD_ACTION_STATE_FILE:
                    state_ledger.record_decision(
                        message_id=message_id,
                        event_id=event_id,
                        action_code=action_code,
                        target_thread=target_tid,
                        status="dispatched",
                    )
    except Exception:
        pass


def handle_card_action_event(
    event: Dict[str, Any],
    cfg: Dict[str, Any],
    *,
    send_fn: Optional[Callable[[str, str], Tuple[bool, Dict[str, Any], str]]] = None,
    update_card_fn: Optional[Callable[[str, str, str, str], Tuple[bool, str]]] = None,
    send_topic_receipt_fn: Optional[Callable[[str, str, str], Tuple[bool, str]]] = None,
    submit_direct: Optional[Callable] = None,
    submit_progress: Optional[Callable] = None,
    seen_event_ids: Optional[Set[str]] = None,
    state_file: Any = _STATE_FILE_UNSET,
    event_topics_path: Optional[Path] = None,
    config_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Process one `card.action.trigger` event with strict owner authorization, alias resolution & persistent idempotency."""
    if state_file is _STATE_FILE_UNSET:
        eff_state_file: Optional[Path] = (
            (avatar_paths.get_state_dir() / "card-action-state.json") if send_fn is None else None
        )
    else:
        eff_state_file = Path(state_file) if state_file is not None else None

    event_id = str(event.get("event_id") or "").strip()
    if seen_event_ids is not None and event_id and event_id in seen_event_ids:
        return {"ok": True, "action": "skip", "reason": "duplicate_event", "event_id": event_id}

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
    ctx = event.get("context") if isinstance(event.get("context"), dict) else {}
    if val.get("kind") in ("direct_review", "direct_review_edit"):
        import direct_review

        return direct_review.handle(
            event, val, cfg, config_path or DEFAULT_CONFIG_PATH, op_oid,
            opinion=_extract_form_opinion(event), send_fn=send_fn,
            update_fn=update_card_fn or _default_update_card, submit=submit_direct,
            submit_progress=submit_progress,
        )
    # A malformed direct callback must never mint a legacy approval token.
    card_ids = [str(x) for x in (ctx.get("open_message_id"), event.get("message_id"),
                                event.get("open_message_id")) if x]
    if card_ids:
        import state_ledger

        with contextlib.closing(state_ledger._connect()) as db:
            if any(db.execute("SELECT 1 FROM direct_reviews WHERE card_id=?", (mid,)).fetchone()
                   for mid in card_ids):
                return {"ok": False, "action": "rejected", "reason": "invalid_direct_review"}
    wb_action = str(val.get("wb_action") or "").strip().lower()
    wb_item_id = str(val.get("wb_item_id") or "").strip()
    wb_tab = str(val.get("wb_tab") or "").strip().lower()

    # Persistent Review Workbench Tab Switch (instant in-place patch, never wakes a T3 worker thread)
    if wb_action == "switch_tab":
        wb_cfg = review_workbench.get_workbench_config(cfg)
        state = review_workbench.switch_tab(wb_cfg["state_file"], wb_tab or "replies")
        dm_cfg_wb = cfg.get("owner_bot_dm") if isinstance(cfg.get("owner_bot_dm"), dict) else {}
        wb_mid = str(
            event.get("message_id")
            or event.get("open_message_id")
            or ctx.get("open_message_id")
            or state.get("card_message_id")
            or ""
        ).strip()
        if wb_mid and wb_mid != state.get("card_message_id"):
            state = review_workbench.record_card_message_id(
                wb_cfg["state_file"], wb_mid, chat_id=str(val.get("chat_id") or dm_cfg_wb.get("chat_id") or "")
            )
        if update_card_fn is not None:
            card_obj = review_workbench.build_workbench_card(state, cfg_data=cfg)
            upd_ok, upd_note = update_card_fn(
                str(event.get("token") or ""),
                wb_mid,
                json.dumps(card_obj, ensure_ascii=False),
                str(((card_obj.get("header") or {}).get("title") or {}).get("content") or "审阅工作台"),
            )
        else:
            sync_res = review_workbench.sync_workbench_card(
                cfg,
                state,
                owner_open_id=str(dm_cfg_wb.get("owner_open_id") or op_oid),
                lark_cli=feishu_reply._find_lark_cli(),
                force_in_place=True,
                execute=True,
            )
            upd_ok = bool(sync_res.get("ok"))
            upd_note = str(sync_res.get("mode") or sync_res.get("error") or "")
        return {
            "ok": True,
            "action": "workbench_switch_tab",
            "tab": state.get("active_tab", "replies"),
            "card_updated": upd_ok,
            "card_update_via": upd_note,
            "event_id": event_id,
        }

    custom_opinion_pre = _extract_form_opinion(event)
    if wb_action in ("item_custom_opinion", "item_action"):
        wb_cfg = review_workbench.get_workbench_config(cfg)
        current = review_workbench.load_state(wb_cfg["state_file"])
        wb_mid = str(
            event.get("message_id")
            or event.get("open_message_id")
            or ctx.get("open_message_id")
            or ""
        ).strip()
        dm_cfg_wb = cfg.get("owner_bot_dm") if isinstance(cfg.get("owner_bot_dm"), dict) else {}

        reject_notices = {
            "stale_workbench_item": "草稿已更新或条目已变更，工作台已自动刷新，请在最新卡片确认。",
            "missing_or_stale_workbench_selection": "卡片快照已过期，工作台已自动刷新，请在最新卡片确认。",
            "invalid_workbench_selection": "卡片条目快照无效，工作台已自动刷新，请在最新卡片确认。",
            "invalid_workbench_index": "条目编号无效，请按当前卡片上的 #1、#2 编号填写修改意见。",
            "workbench_opinion_disabled": "该条目已关闭自定义意见输入，请直接点击卡片按钮操作。",
        }

        def reject_workbench(reason: str) -> Dict[str, Any]:
            notice = reject_notices.get(reason, "草稿已更新，请在最新卡片确认。")
            card_refreshed = False
            refresh_via = ""
            active_mid = str(current.get("card_message_id") or "").strip()
            # Only in-place refresh the active workbench card (or when no card_message_id is recorded yet);
            # never resurrect an archived pointer card created by `bump_on_new`.
            should_refresh = (
                reason in (
                    "stale_workbench_item",
                    "missing_or_stale_workbench_selection",
                    "invalid_workbench_selection",
                )
                and (not active_mid or (wb_mid and wb_mid == active_mid))
            )
            if should_refresh:
                try:
                    if update_card_fn is not None:
                        card_obj = review_workbench.build_workbench_card(current, cfg_data=cfg, notice=notice)
                        card_refreshed, refresh_via = update_card_fn(
                            str(event.get("token") or ""),
                            wb_mid or active_mid,
                            json.dumps(card_obj, ensure_ascii=False),
                            str(((card_obj.get("header") or {}).get("title") or {}).get("content") or "审阅工作台"),
                        )
                    elif active_mid:
                        sync_res = review_workbench.sync_workbench_card(
                            cfg,
                            current,
                            owner_open_id=str(dm_cfg_wb.get("owner_open_id") or op_oid),
                            lark_cli=feishu_reply._find_lark_cli(),
                            force_in_place=True,
                            notice=notice,
                            execute=True,
                        )
                        card_refreshed = bool(sync_res.get("ok"))
                        refresh_via = str(sync_res.get("mode") or sync_res.get("error") or "")
                except Exception as exc:
                    refresh_via = f"refresh_error:{type(exc).__name__}"
            out_rej: Dict[str, Any] = {
                "ok": False,
                "action": "rejected",
                "reason": reason,
                "notice": notice,
                "event_id": event_id,
            }
            if should_refresh:
                out_rej["card_refreshed"] = card_refreshed
                if refresh_via:
                    out_rej["card_refresh_via"] = refresh_via
            elif active_mid and wb_mid and wb_mid != active_mid:
                out_rej["stale_card_message"] = True
            return out_rej

        revision = _parse_workbench_revision(val.get("wb_revision"))
        is_form = wb_action == "item_custom_opinion"
        if is_form:
            index, body = review_workbench.parse_targeted_custom_opinion(custom_opinion_pre)
            if index is None and re.match(r"^#\s*\d", custom_opinion_pre.strip()):
                return reject_workbench("invalid_workbench_index")
            raw_shown = val.get("wb_shown")
            shown = _parse_workbench_shown(raw_shown)
            pos = (index or 1) - 1
            if shown is None:
                if raw_shown is None:
                    return reject_workbench("missing_or_stale_workbench_selection")
                return reject_workbench("invalid_workbench_selection")
            if not 0 <= pos < len(shown):
                return reject_workbench("missing_or_stale_workbench_selection")
            wb_item_id, revision = shown[pos]
            custom_opinion_pre = body

        target = next(
            (
                it
                for it in current.get("items", [])
                if isinstance(it, dict) and str(it.get("item_id") or "") == wb_item_id
            ),
            None,
        )
        kinds = {"replies": "reply", "decisions": "decision"}
        target_rev = _parse_workbench_revision(target.get("update_count", 1)) if target else None
        if (
            not target
            or target.get("status", "pending") != "pending"
            or target.get("kind") != kinds.get(wb_tab)
            or revision is None
            or target_rev != revision
        ):
            return reject_workbench("stale_workbench_item")
        if is_form and not target.get("allow_custom_reply", True):
            return reject_workbench("workbench_opinion_disabled")
        val = dict(val)
        for key in ("source_thread", "decision_id", "target_chat_id", "target_reply_to", "target_identity"):
            val[key] = str(target.get(key) or "")
        val["wb_item_id"] = wb_item_id
        val["card_title"] = str(target.get("title") or "")[:120]

    target_tid = str(val.get("source_thread") or val.get("thread_id") or "").strip()
    kind = str(val.get("kind") or "").strip()
    choice = str(val.get("choice") or "").strip()
    decision_id = str(val.get("decision_id") or "").strip()
    action_code = str(val.get("action") or kind or choice or event.get("action_name") or "").strip()
    label = str(val.get("label") or choice or action_code or "确认").strip()
    prompt_text = str(val.get("prompt") or choice or label).strip()
    dm_cfg = cfg.get("owner_bot_dm") if isinstance(cfg.get("owner_bot_dm"), dict) else {}
    dm_chat_ids = [str(x).strip() for x in (dm_cfg.get("chat_ids") or []) if str(x).strip()]
    owner_dm_chat = (
        str(dm_cfg.get("chat_id") or "").strip()
        or (dm_chat_ids[0] if dm_chat_ids else "")
        or str(dm_cfg.get("oc_chat_id") or "").strip()
    )
    chat_id = str(val.get("chat_id") or event.get("chat_id") or ctx.get("open_chat_id") or owner_dm_chat).strip()
    message_id = str(
        event.get("message_id") or event.get("open_message_id") or ctx.get("open_message_id") or ""
    ).strip()
    token = str(event.get("token") or "").strip()

    if kind == "bot_p2p_approval":
        return _handle_bot_p2p_approval_action(
            event_id=event_id,
            val=val,
            cfg=cfg,
            op_oid=op_oid,
            token=token,
            message_id=message_id,
            update_card_fn=update_card_fn,
        )

    # Persistent idempotency & single-decision guard (checked before dispatch, committed only after success).
    # For the persistent multi-item Review Workbench card, scope message idempotency to `message_id:wb_item_id`.
    state_msg_key = f"{message_id}:{wb_item_id}" if (message_id and wb_item_id) else message_id
    if eff_state_file is not None:
        dup_reason = _card_state_is_completed(event_id, state_msg_key, state_file=eff_state_file)
        if dup_reason:
            return {
                "ok": True,
                "action": "skip",
                "reason": dup_reason,
                "event_id": event_id,
                "message_id": message_id,
            }

    # Resolve rotated thread aliases before validating & dispatching
    target_tid = router_state.resolve_thread_alias(target_tid, cfg)

    excluded = router_state._excluded_master_threads(cfg)
    if router_state._is_non_worker_source_thread(target_tid, excluded):
        return {
            "ok": False,
            "action": "rejected",
            "reason": "invalid_or_non_worker_target_thread",
            "target_thread": target_tid,
            "event_id": event_id,
        }

    custom_opinion = custom_opinion_pre or _extract_form_opinion(event)
    is_custom_submit = (
        action_code.lower() in ("custom_opinion", "custom_reply", "avatar_decision_custom")
        or kind.lower() == "avatar_decision_custom"
        or bool(custom_opinion)
    )
    if is_custom_submit and not custom_opinion:
        return {
            "ok": False,
            "action": "rejected",
            "reason": "empty_custom_opinion",
            "target_thread": target_tid,
            "event_id": event_id,
        }

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    decision_line = [f"- 决策编号：`{decision_id}`"] if decision_id else []
    action_kind = _classify_card_action(action_code, label, custom_opinion)

    # Resolve canonical event topic root for standalone owner_bot_dm cards (never bind the persistent workbench card)
    val_title = str(val.get("card_title") or "").strip()
    val_summary = str(val.get("card_summary") or "").strip()
    val_topic_root = str(val.get("topic_root") or "").strip()
    val_topic_key = owner_dm_topics.normalize_topic_key(str(val.get("topic_key") or ""))
    fallback_topics_dir = eff_state_file.parent if (eff_state_file is not None and state_file is not _STATE_FILE_UNSET) else None
    eff_topics_path = owner_dm_topics.resolve_store_path(
        cfg,
        explicit_path=event_topics_path,
        fallback_dir=fallback_topics_dir,
    )
    dispatch_meta = _lookup_dispatch_card_full(message_id, cfg) if not wb_item_id else {
        "title": "",
        "brief": "",
        "body": "",
        "topic_root_om_id": "",
        "topic_key": "",
    }
    reg_rec = (
        owner_dm_topics.get_topic_record(message_id, store_path=eff_topics_path)
        if (message_id and not wb_item_id)
        else None
    )
    event_root_om = ""
    event_topic_key = ""
    if not wb_item_id:
        for cand_root in (
            val_topic_root,
            str((reg_rec or {}).get("root_om_id") or "").strip(),
            dispatch_meta["topic_root_om_id"],
            message_id,
        ):
            if cand_root.startswith("om_"):
                event_root_om = owner_dm_topics.resolve_canonical_root(cand_root, store_path=eff_topics_path) or cand_root
                break
        event_topic_key = (
            val_topic_key
            or str((reg_rec or {}).get("topic_key") or "").strip()
            or dispatch_meta["topic_key"]
        )

    topic_flags_parts: list[str] = []
    if event_root_om:
        topic_flags_parts.append(f"--root {event_root_om}")
    if event_topic_key:
        topic_flags_parts.append(f'--topic-key "{event_topic_key}"')
    topic_flags_str = " ".join(topic_flags_parts)
    topic_line = (
        [f"- 事件话题根：`{event_root_om}`" + (f"（`topic_key={event_topic_key}`）" if event_topic_key else "")]
        if event_root_om
        else []
    )
    owner_report_guidance = (
        f"向主人私密机器人通道调用 `feishu_reply.py --chat-id {chat_id} {topic_flags_str} --source-thread \"{target_tid}\" --force-after-owner ...` 汇报，确保后续进展/请示自动归集在**同一事件话题**内（或使用 `--update-message-id {message_id or '<om_id>'}` 原地刷新进度卡片；勿回传总控）。"
        if topic_flags_str
        else "向主人私密机器人通道调用 `feishu_reply.py`（带 `--force-after-owner`）汇报，或使用 `--update-message-id` 原地刷新进度卡片（勿回传总控）。"
    )

    approval_token = ""
    target_chat_id = str(val.get("target_chat_id") or "").strip()
    target_reply_to = str(val.get("target_reply_to") or "").strip()
    target_identity = str(val.get("target_identity") or "").strip()
    if _is_explicit_send_approval_action(action_code, label, custom_opinion) and _is_card_from_owner_dm(
        cfg, chat_id, event
    ):
        try:
            tok_rec = identity_policy.issue_approval_token(
                cfg,
                source_thread=target_tid,
                operator_open_id=op_oid,
                action_code=action_code or action_kind,
                card_message_id=message_id,
                decision_id=decision_id,
                event_id=event_id,
                target_chat_id=target_chat_id,
                target_reply_to=target_reply_to,
                target_identity=target_identity,
            )
            approval_token = str(tok_rec.get("token") or "").strip()
        except Exception:
            approval_token = ""

    button_only = (
        identity_policy.is_card_button_only_mode(
            cfg,
            identity=target_identity or None,
            chat_id=target_chat_id,
        )
        or identity_policy.is_any_card_button_only_mode(cfg)
    )
    token_line = (
        [f"- 卡片审批凭证：`{approval_token}`（严格仅按钮审批模式必传 `--approval-token {approval_token}`，单次有效）"]
        if (approval_token and button_only)
        else []
    )
    token_flag = f" --approval-token {approval_token}" if (approval_token and button_only) else ""
    if action_kind == "custom":
        dispatch_msg = "\n".join(
            [
                "【飞书卡片自定义意见 · 零中转直投】",
                f"- 操作时间：{now_str}",
                f"- 审批卡片会话：`chat_id={chat_id}`，原卡片：`{message_id or 'unknown'}`",
                *topic_line,
                *decision_line,
                f"- 主人提交的其他意见：{custom_opinion}",
                "",
                "【执行要求】",
                "1. 主人已通过飞书决策卡片输入框提交了上述自定义意见/补充要求，请严格按该意见处理。",
                "2. 若本卡片是外部回复草稿确认卡：仅当主人明确指示修改后直接发出且非严格仅按钮审批模式时，再使用原外部会话的 `chat_id`/`reply_to` 带 `--confirmed --text-stdin --execute` 发出（**对外部同事/群会话不要加 `--force-after-owner`**，保留 `live_chat_guard`）；若处于严格仅按钮审批模式（`approval_mode=card_button_only`）或存在较大改动/未明确放行，请先修订草稿再次发卡确认，切勿擅自外发。",
                f"3. 处理完成后{owner_report_guidance}",
            ]
        )
    elif action_kind == "approve_reply":
        dispatch_msg = "\n".join(
            [
                "【飞书回复草稿已获主人批准 · 零中转直投】",
                f"- 操作时间：{now_str}",
                f"- 审批卡片会话：`chat_id={chat_id}`，原卡片：`{message_id or 'unknown'}`",
                *topic_line,
                *decision_line,
                *token_line,
                f"- 点击按钮：**{label}**（`action={action_code}`）",
                f"- 指令内容：{prompt_text}",
                "",
                "【执行要求】",
                f"1. 主人已批准发送本线程提交的回复草稿，请使用**原外部会话的 `chat_id` 与 `reply_to`**（切勿发回主人私聊），调用 `feishu_reply.py --chat-id <原会话chat_id> --reply-to <原消息msg_id> --source-thread \"<当前线程ID>\" --confirmed{token_flag} --text-stdin --execute` 发出已确认正文。",
                "2. **对外部同事或群会话发送时不要加 `--force-after-owner`**（保留 `live_chat_guard`，若主人在审批期间已亲自回复则静默收尾）。",
                f"3. 发出完成后，可{owner_report_guidance}",
            ]
        )
    elif action_kind in ("defer", "reject", "owner_handle"):
        dispatch_msg = "\n".join(
            [
                "【飞书卡片决策结果（暂缓/取消/主人亲自处理）· 零中转直投】",
                f"- 操作时间：{now_str}",
                f"- 审批卡片会话：`chat_id={chat_id}`，原卡片：`{message_id or 'unknown'}`",
                *topic_line,
                *decision_line,
                f"- 点击按钮：**{label}**（`action={action_code}`）",
                f"- 指令内容：{prompt_text}",
                "",
                "【执行要求】",
                f"1. 主人已选择「{label}」，**请不要向原外部同事或群会话发送回复，也不要执行被暂缓/拒绝的操作**。",
                f"2. 如需给主人简短确认收到，仅{owner_report_guidance}",
            ]
        )
    else:
        dispatch_msg = "\n".join(
            [
                "【飞书卡片按钮一键审批 · 零中转直投】",
                f"- 操作时间：{now_str}",
                f"- 会话：`chat_id={chat_id}`，原卡片：`{message_id or 'unknown'}`",
                *topic_line,
                *decision_line,
                *token_line,
                f"- 点击按钮：**{label}**（`action={action_code}`）",
                f"- 指令内容：{prompt_text}",
                "",
                "【执行要求】",
                f"1. 主人已通过飞书交互卡片一键拍板，请立刻按该选项推进执行；若该选项包含对外发送已确认的飞书回复，请使用原外部会话的 `chat_id`/`reply_to` 并带 `--confirmed{token_flag} --text-stdin --execute`（外部会话不加 `--force-after-owner`）。",
                f"2. 完成后{owner_report_guidance}",
            ]
        )

    if send_fn is None:
        t3_bin = router_state._resolve_t3_bin(cfg)
        send_fn = lambda tid, body: router_state.t3_cli_thread_send(tid, body, t3_bin=t3_bin, timeout=20)

    ok, res, err = send_fn(target_tid, dispatch_msg)
    if not ok:
        # Surface dispatch failure visibly on standalone cards so owner knows to retry (do NOT commit idempotency state)
        if not wb_item_id:
            try:
                upd_fn = update_card_fn or _default_update_card
                _invoke_update_card_fn(
                    upd_fn,
                    token,
                    message_id,
                    f"⚠️ **指令未送达执行线程，请稍后重试**\n- 点击项：{label}\n- 原因：{str(err or 'dispatch_failed')[:160]}",
                    f"⚠️ 投递失败 · {str(val.get('card_title') or '请示卡片')}",
                )
            except Exception:
                pass
        return {
            "ok": False,
            "action": "dispatch_failed",
            "target_thread": target_tid,
            "error": err,
            "event_id": event_id,
        }

    # Commit idempotency state ONLY after dispatch succeeds
    if seen_event_ids is not None and event_id:
        if len(seen_event_ids) >= SEEN_EVENTS_LIMIT:
            seen_event_ids.clear()
        seen_event_ids.add(event_id)
    if eff_state_file is not None:
        _card_state_commit(event_id, state_msg_key, action_code, target_tid, state_file=eff_state_file)

    if message_id:
        router_state.record_span_events(
            "card_action_dispatched",
            "card_action",
            [message_id],
            extra={
                "target_thread": target_tid,
                "card_action": action_code,
                **({"topic_root_om_id": event_root_om} if event_root_om else {}),
            },
        )

    topic_receipt_sent = False
    if wb_item_id:
        wb_cfg = review_workbench.get_workbench_config(cfg)
        outcome_lbl = f"已提交意见：{custom_opinion[:30]}" if custom_opinion else f"已点击「{label}」"
        wb_state_after, _ = review_workbench.resolve_item(
            wb_cfg["state_file"],
            wb_item_id,
            status=action_kind,
            outcome_label=outcome_lbl,
            operator_open_id=op_oid,
            custom_opinion=custom_opinion,
            max_history=wb_cfg["max_history"],
        )
        if message_id and message_id != wb_state_after.get("card_message_id"):
            wb_state_after = review_workbench.record_card_message_id(
                wb_cfg["state_file"], message_id, chat_id=chat_id
            )
        if update_card_fn is not None:
            card_obj = review_workbench.build_workbench_card(wb_state_after, cfg_data=cfg)
            upd_ok, upd_note = update_card_fn(
                token,
                message_id,
                json.dumps(card_obj, ensure_ascii=False),
                str(((card_obj.get("header") or {}).get("title") or {}).get("content") or "审阅工作台"),
            )
        else:
            sync_res = review_workbench.sync_workbench_card(
                cfg,
                wb_state_after,
                owner_open_id=str(dm_cfg.get("owner_open_id") or op_oid),
                lark_cli=feishu_reply._find_lark_cli(),
                force_in_place=True,
                execute=True,
            )
            upd_ok = bool(sync_res.get("ok"))
            upd_note = str(sync_res.get("mode") or sync_res.get("error") or "")
    else:
        review_workbench.clear_active_decision_card(
            cfg,
            chat_id=chat_id,
            source_thread=target_tid,
            message_id=message_id,
        )
        log_title = dispatch_meta["title"]
        log_brief = dispatch_meta["brief"]
        log_body = dispatch_meta["body"]
        orig_title = val_title or log_title
        orig_summary = log_brief or val_summary

        # Register/touch event topic root so follow-ups in this topic immediately resolve to target_tid
        # Skip persisting to the global user state dir when called in isolated mock-send tests
        is_mock_default_store = (
            send_fn is not None
            and event_topics_path is None
            and state_file is _STATE_FILE_UNSET
            and not owner_dm_topics.get_event_threading_config(cfg)["store_file"]
            and eff_topics_path.resolve() == (avatar_paths.get_state_dir() / owner_dm_topics.DEFAULT_STORE_NAME).resolve()
        )
        if event_root_om.startswith("om_") and not is_mock_default_store:
            owner_dm_topics.touch_topic_root(
                event_root_om,
                child_om_id=message_id if message_id.startswith("om_") else "",
                source_thread=target_tid,
                topic_key=event_topic_key,
                chat_id=chat_id,
                title=orig_title or label,
                cfg=cfg,
                store_path=eff_topics_path,
            )

        card_spec = _build_confirmed_card_spec(
            card_title=orig_title,
            card_summary=orig_summary,
            card_body=log_body,
            label=label,
            action_code=action_code,
            prompt_text=prompt_text,
            now_str=now_str,
            custom_opinion=custom_opinion,
        )

        upd_fn = update_card_fn or _default_update_card
        upd_ok, upd_note = _invoke_update_card_fn(
            upd_fn,
            token,
            message_id,
            card_spec["body"],
            card_spec["title"],
            collapsible_body=card_spec["collapsible_body"],
            collapsible_title=card_spec["collapsible_title"],
        )

        # Fallback: if in-place card update failed, post confirmation receipt inside the same event topic
        if not upd_ok and event_root_om.startswith("om_") and (send_topic_receipt_fn is not None or update_card_fn is None):
            receipt_fn = send_topic_receipt_fn or _default_send_topic_receipt
            r_ok, r_note = receipt_fn(event_root_om, card_spec["body"], card_spec["title"])
            if r_ok:
                topic_receipt_sent = True
                upd_note = f"{upd_note}+{r_note}" if upd_note else r_note

    out_res: Dict[str, Any] = {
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
    if wb_item_id:
        out_res["wb_item_id"] = wb_item_id
    else:
        out_res["collapsible_panel"] = bool(card_spec["collapsible_body"])
    if event_root_om:
        out_res["topic_root_om_id"] = event_root_om
    if event_topic_key:
        out_res["topic_key"] = event_topic_key
    if topic_receipt_sent:
        out_res["topic_receipt_sent"] = True
    if custom_opinion:
        out_res["custom_opinion"] = custom_opinion
    if choice:
        out_res["choice"] = choice
    if decision_id:
        out_res["decision_id"] = decision_id
    if approval_token:
        out_res["approval_token"] = approval_token
    return out_res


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
    reconnect: bool = False,
    reconnect_delay: float = 3.0,
    max_reconnect_delay: float = 30.0,
    sleep_fn: Optional[Callable[[float], None]] = None,
    stop_state: Optional[Dict[str, bool]] = None,
) -> int:
    """Long-running consumer attached to `lark-cli event consume card.action.trigger --as bot`."""
    logger = log_fn or _log
    spawn = popen_fn or subprocess.Popen
    sleeper = sleep_fn or time.sleep
    pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="direct-review")
    progress_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="review-progress")

    def complete_direct(job):
        try:
            result = job()
            logger("event_result=" + json.dumps(result, ensure_ascii=False))
        except Exception as exc:
            # Exception details may contain approval credentials.
            logger(f"direct review completion failed: {type(exc).__name__}")

    def enqueue(job):
        pool.submit(complete_direct, job)

    seen: Set[str] = set()
    stop_requested = False
    processing_event = False
    shutting_down = False
    received_signal: Optional[int] = None

    prev_handlers: Dict[int, Any] = {}
    is_main_thread = threading.current_thread() is threading.main_thread()

    def _on_signal(signum: int, _frame: Any) -> None:
        nonlocal stop_requested, received_signal
        stop_requested = True
        received_signal = signum
        if not processing_event and not shutting_down:
            raise _GracefulStop(signum)

    if is_main_thread:
        for sig_name in ("SIGTERM", "SIGINT", "SIGBREAK"):
            sig = getattr(signal, sig_name, None)
            if sig is None:
                continue
            try:
                prev_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, _on_signal)
            except Exception:
                pass

    rc: Optional[int] = None
    backoff = max(0.1, float(reconnect_delay))
    max_backoff = max(backoff, float(max_reconnect_delay))
    try:
        while not stop_requested:
            lark_cli = feishu_reply._find_lark_cli()
            cmd = [lark_cli, "event", "consume", "card.action.trigger", "--as", "bot"]
            popen_kwargs: Dict[str, Any] = {
                "stdin": subprocess.PIPE,
                "stdout": subprocess.PIPE,
                "stderr": subprocess.PIPE,
                "text": True,
                "encoding": "utf-8",
                "errors": "replace",
                "bufsize": 1,
                "env": platform_compat.utf8_env(),
                **platform_compat.subprocess_hidden_kwargs(),
            }
            started_at = time.monotonic()
            proc = None
            stderr_thread = None
            try:
                if popen_fn is None:
                    platform_compat.cleanup_orphan_lark_cli_consumers(
                        "card.action.trigger",
                        log_fn=logger,
                    )
                proc = spawn(cmd, **popen_kwargs)
                if popen_fn is None and getattr(proc, "pid", None):
                    platform_compat.bind_child_to_kill_on_close_job(int(proc.pid))
                stderr_thread = threading.Thread(
                    target=_drain_stderr,
                    args=(getattr(proc, "stderr", None), logger),
                    name="card-action-stderr-drain",
                    daemon=True,
                )
                stderr_thread.start()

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
                        res = handle_card_action_event(ev, cfg, seen_event_ids=seen,
                                                       config_path=cfg_path, submit_direct=enqueue,
                                                       submit_progress=progress_pool.submit)
                        res_json = json.dumps(res, ensure_ascii=False)
                        if sys.stdout is not None:
                            try:
                                print(res_json, flush=True)
                            except Exception:
                                pass
                        if log_fn is not None:
                            logger(f"event_result={res_json}")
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
            except Exception as exc:
                rc = 1
                logger(f"consumer process error: {exc}")
            finally:
                if proc is not None:
                    shutting_down = True
                    if stop_requested and received_signal is not None:
                        logger(f"closing child stdin for graceful unsubscribe (signal={received_signal})")
                    rc = _graceful_shutdown_proc(
                        proc,
                        graceful_timeout=graceful_timeout,
                        terminate_timeout=terminate_timeout,
                        logger=logger,
                    )
                    if stderr_thread is not None:
                        stderr_thread.join(timeout=1.0)
                    shutting_down = False

            if stop_requested or not reconnect:
                break

            lived_secs = time.monotonic() - started_at
            if lived_secs >= 30.0:
                backoff = max(0.1, float(reconnect_delay))
            logger(f"card callback stream ended (rc={rc}, lived={lived_secs:.1f}s); reconnecting in {backoff:.1f}s")
            try:
                sleeper(backoff)
            except (_GracefulStop, KeyboardInterrupt) as exc:
                stop_requested = True
                sig_label = getattr(exc, "signum", "SIGINT")
                logger(f"received shutdown signal ({sig_label}) during reconnect backoff; exiting")
                break
            backoff = min(max_backoff, backoff * 2.0)
    finally:
        pool.shutdown(wait=True)
        progress_pool.shutdown(wait=True)
        if is_main_thread:
            for sig, prev in prev_handlers.items():
                try:
                    signal.signal(sig, prev)
                except Exception:
                    pass

    if stop_requested:
        if stop_state is not None:
            stop_state["stopped_by_signal"] = True
        return 0
    return rc if isinstance(rc, int) else 1


@contextlib.contextmanager
def _single_instance_lock(
    lock_file: Optional[Path],
    logger: Callable[[str], None],
) -> Iterator[bool]:
    """Acquire a non-blocking cross-platform single-instance file lock; yields False if busy."""
    if lock_file is None:
        yield True
        return
    with contextlib.ExitStack() as stack:
        lock_file.parent.mkdir(parents=True, exist_ok=True)
        lock_fh = stack.enter_context(open(lock_file, "a+", encoding="utf-8"))
        try:
            stack.enter_context(platform_compat.file_lock(lock_fh, exclusive=True, non_blocking=True))
        except BlockingIOError:
            logger("Another card_action_handler instance is already running; exiting.")
            yield False
            return
        try:
            lock_fh.seek(0)
            lock_fh.truncate()
            lock_fh.write(f"{os.getpid()}\n")
            lock_fh.flush()
        except OSError:
            pass
        yield True


def supervise_consume_loop(
    cfg_path: Path,
    *,
    lock_file: Optional[Path] = None,
    min_backoff: float = 3.0,
    max_backoff: float = 30.0,
    consume_fn: Optional[Callable[..., int]] = None,
    sleep_fn: Optional[Callable[[float], None]] = None,
    log_fn: Optional[Callable[[str], None]] = None,
) -> int:
    """Supervise `consume_loop` with single-instance lock & reconnect backoff for background services."""
    logger = log_fn or _log
    runner = consume_fn or consume_loop
    sleeper = sleep_fn or time.sleep
    stop_flag = False
    is_main_thread = threading.current_thread() is threading.main_thread()
    prev_handlers: Dict[int, Any] = {}

    def _on_stop(_signum: int, _frame: Any) -> None:
        nonlocal stop_flag
        stop_flag = True

    with _single_instance_lock(lock_file, logger) as acquired:
        if not acquired:
            return 0

        if is_main_thread:
            for sig_name in ("SIGINT", "SIGTERM", "SIGBREAK"):
                sig = getattr(signal, sig_name, None)
                if sig is None:
                    continue
                try:
                    prev_handlers[sig] = signal.getsignal(sig)
                except Exception:
                    pass

        logger(f"starting supervised card.action.trigger consumer pid={os.getpid()} config={cfg_path}")
        backoff = max(0.05, float(min_backoff))
        max_delay = max(backoff, float(max_backoff))
        try:
            while not stop_flag:
                started = time.monotonic()
                stop_state: Dict[str, bool] = {"stopped_by_signal": False}
                try:
                    rc = runner(cfg_path, log_fn=logger, stop_state=stop_state)
                except Exception as exc:
                    logger(f"consume_loop raised unhandled error: {exc}\n{traceback.format_exc()}")
                    rc = 1
                elapsed = time.monotonic() - started
                if stop_state.get("stopped_by_signal"):
                    logger(f"consume_loop stopped by signal (rc={rc}, ran {elapsed:.1f}s); stopping supervisor")
                    return 0
                if elapsed >= 60.0:
                    backoff = max(0.05, float(min_backoff))
                logger(f"consume_loop exited (rc={rc}, ran {elapsed:.1f}s); reconnecting in {backoff:.1f}s")
                if is_main_thread:
                    platform_compat.register_shutdown_signals(_on_stop)
                remaining = backoff
                while not stop_flag and remaining > 0.0:
                    chunk = min(0.5, remaining)
                    try:
                        sleeper(chunk)
                    except (_GracefulStop, KeyboardInterrupt):
                        stop_flag = True
                        break
                    remaining -= chunk
                backoff = min(max_delay, backoff * 2.0)
            return 0
        finally:
            if is_main_thread:
                for sig, prev in prev_handlers.items():
                    try:
                        signal.signal(sig, prev)
                    except Exception:
                        pass


def main() -> int:
    platform_compat.ensure_utf8_stdio()
    parser = argparse.ArgumentParser(description="Feishu interactive card button callback handler")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--state-dir", default="", help="Override state directory for config/lock/logs")
    parser.add_argument("--consume", action="store_true", help="Attach to `lark-cli event consume card.action.trigger --as bot`")
    parser.add_argument("--supervise", action="store_true", help="Run `--consume` in a single-instance auto-reconnect loop (for background tasks)")
    parser.add_argument("--reconnect", action="store_true", help="Auto-reconnect with exponential backoff when the consumer exits unexpectedly")
    parser.add_argument("--reconnect-delay", type=float, default=3.0, help="Initial reconnect backoff delay in seconds (default: 3.0)")
    parser.add_argument("--log-file", default="", help="Optional UTF-8 log file path (auto-used under Windows pythonw.exe)")
    parser.add_argument("--event-json", default="", help="Process a single event JSON payload (for testing)")
    args = parser.parse_args()

    state_dir_arg = str(args.state_dir or "").strip()
    if state_dir_arg:
        state_dir = Path(state_dir_arg).expanduser()
        state_dir.mkdir(parents=True, exist_ok=True)
        os.environ["FEISHU_AVATAR_STATE_DIR"] = str(state_dir)
        cfg_path = (state_dir / "config.json") if args.config == str(DEFAULT_CONFIG_PATH) else Path(args.config).expanduser()
    else:
        cfg_path = Path(args.config).expanduser()
        state_dir = avatar_paths.get_state_dir()

    log_file_arg = str(args.log_file or "").strip()
    if not log_file_arg and (sys.stdout is None or sys.stderr is None):
        log_file_arg = str(state_dir / "card-action.log")
    log_path = Path(log_file_arg).expanduser() if log_file_arg else None
    logger = _make_logger(log_path) if log_path is not None else None
    lock_file = state_dir / "card-action-handler.lock"

    if args.supervise:
        return supervise_consume_loop(
            cfg_path,
            lock_file=lock_file,
            min_backoff=float(args.reconnect_delay),
            log_fn=logger,
        )
    if args.consume:
        if args.reconnect:
            with _single_instance_lock(lock_file, logger or _log) as acquired:
                if not acquired:
                    return 0
                if logger is not None:
                    logger(f"starting card callback consumer config={cfg_path} reconnect=True")
                return consume_loop(
                    cfg_path,
                    log_fn=logger,
                    reconnect=True,
                    reconnect_delay=float(args.reconnect_delay),
                )
        if logger is not None:
            logger(f"starting card callback consumer config={cfg_path} reconnect=False")
        return consume_loop(
            cfg_path,
            log_fn=logger,
            reconnect=False,
            reconnect_delay=float(args.reconnect_delay),
        )
    if args.event_json:
        ev = json.loads(args.event_json)
        cfg = router_state._load_json(cfg_path, {})
        res = handle_card_action_event(ev, cfg, config_path=cfg_path)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1
    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
