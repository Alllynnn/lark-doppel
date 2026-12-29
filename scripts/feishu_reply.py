#!/usr/bin/env python3
"""Unified safe Feishu reply wrapper for all T3 worker threads, PMO, and daemon instant-ACK.

Programmatically enforces all workspace Feishu reply guardrails so worker threads can reply
directly without bouncing back through the master inbox thread:
1. Auto-loads `config.json` (`default_group_reply_in_thread`, `force_topic_chat_ids`,
   `no_topic_chat_ids`, `dispatch_log_file`).
2. Inspects local `messages.db` (read-only) for `--reply-to <msg_id>` to resolve `root_id`,
   `sender_id`, `sender_name`, `chat_type`, `position`, and `scope`:
   - For ALL group replies by default (`default_group_reply_in_thread=True`, unless explicitly
     opted out via `no_topic_chat_ids` or `--no-topic`) and for messages already inside a topic:
     * If `root_id` exists and `root_id != reply_to`: sends with `--root <root_id> --at <uid:name>`
       (NEVER passes `--quote <child_msg_id>` which triggers Feishu gateway 502).
     * If `root_id` is empty: starts/replies in a topic on that message via `--root <reply_to> --quote <reply_to>`.
     * Built-in automatic 502 fallback: retries once in-topic (`--root <root>` without `--quote`)
       before falling back to pure `--quote <reply_to>`.
   - For P2P messages:
     * If the target message is inside a P2P topic (`position == -3` or `scope == 'topic'`, with a
       non-empty `root_id`/`anchor`, distinct from normal main-stream quote replies whose `position > 0`),
       and `--no-topic` is NOT set: replies inside the same topic (`--reply-in-thread` via `lark-cli`
       for Owner Bot DM, or `--root <topic_root>` via `larkx` for personal-account P2P).
     * For normal non-topic P2P messages (including normal main-stream quote replies) or when `--no-topic`
       is set: keeps main-stream behavior (`+messages-send` for Owner Bot DM, `--quote` for user P2P).
3. Auto-enforces rich-text Markdown (`--format rich`) for structured/long messages or when `--title` is set.
4. Preserves `larkx_watch.py send`'s zero-second `live_chat_guard` (exit code 2 on human live chat).
5. Atomically appends an audit record to `dispatch-log.jsonl` (locked via cross-platform `platform_compat.file_lock`).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import decision_gate  # noqa: E402
import identity_policy  # noqa: E402
import larkx_watch  # noqa: E402
import owner_dm_topics  # noqa: E402
import platform_compat  # noqa: E402
import review_workbench  # noqa: E402
import richtext_md  # noqa: E402
import router_state  # noqa: E402

LARKX_WATCH_PY = SCRIPT_DIR / "larkx_watch.py"
DEFAULT_CONFIG_PATH = avatar_paths.get_config_path()
DEFAULT_DISPATCH_LOG = avatar_paths.get_dispatch_log_path()
DEFAULT_STATE_DIR = avatar_paths.get_state_dir()
DEFAULT_BOT_CHATS_CACHE = DEFAULT_STATE_DIR / "bot-chats-cache.json"
DEFAULT_OM_ID_CACHE = DEFAULT_STATE_DIR / "om-id-cache.json"
BOT_CHATS_CACHE_TTL_SECS = 600
DEFAULT_OWNER_BOT_DM_CHAT_IDS: Set[str] = set()
DEFAULT_OWNER_BOT_DM_OC_CHAT_IDS: Dict[str, str] = {}
DEFAULT_OWNER_OPEN_ID = ""
DEFAULT_OWNER_BOT_NAME = "AvatarBot"


def _load_config(path: Path) -> Dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _lookup_message(db_path: Path, msg_id: str) -> Optional[Dict[str, Any]]:
    if not msg_id or not db_path.is_file():
        return None
    con = sqlite3.connect(platform_compat.sqlite_ro_uri(db_path), uri=True, timeout=3.0)
    con.row_factory = sqlite3.Row
    try:
        row = con.execute(
            """
            SELECT id, msg_id, chat_id, chat_name, chat_type, scope, position,
                   root_id, parent_id, anchor, sender_id, sender_name, direction,
                   create_time, content
            FROM messages
            WHERE msg_id = ?
            LIMIT 1
            """,
            (str(msg_id),),
        ).fetchone()
        return dict(row) if row is not None else None
    except Exception:
        return None
    finally:
        con.close()


def _lookup_chat_meta(db_path: Path, chat_id: str) -> Tuple[int, str]:
    if not chat_id or not db_path.is_file():
        return 0, ""
    con = sqlite3.connect(platform_compat.sqlite_ro_uri(db_path), uri=True, timeout=3.0)
    con.row_factory = sqlite3.Row
    try:
        row = con.execute(
            """
            SELECT chat_type, chat_name
            FROM messages
            WHERE chat_id = ? AND chat_type > 0
            ORDER BY id DESC
            LIMIT 1
            """,
            (str(chat_id),),
        ).fetchone()
        if row is not None:
            return int(row["chat_type"] or 0), str(row["chat_name"] or "")
        return 0, ""
    except Exception:
        return 0, ""
    finally:
        con.close()


def _get_force_topic_chat_ids(cfg_data: Dict[str, Any]) -> Set[str]:
    """Return all chat_ids that must always reply in thread (force_topic_chat_ids + bot_group_routes with reply_in_thread)."""
    perms = cfg_data.get("permissions") or {}
    threading_policy = perms.get("reply_threading_policy") or {}
    ids: Set[str] = {str(x).strip() for x in (threading_policy.get("force_topic_chat_ids") or []) if str(x).strip()}
    for route in (cfg_data.get("bot_group_routes") or []):
        if not isinstance(route, dict) or not route.get("enabled", True):
            continue
        if route.get("reply_in_thread"):
            cid = str(route.get("chat_id") or "").strip()
            if cid:
                ids.add(cid)
    return ids


def _should_force_group_topic(
    cfg_data: Dict[str, Any],
    chat_id: str,
    *,
    no_topic: bool = False,
) -> bool:
    """Return True when group replies should always go inside a topic thread.

    By default ALL group chats reply inside a topic (`default_group_reply_in_thread=True`)
    so replies never pollute the main group stream. Callers may opt out per-call via
    `--no-topic`, per-chat via `reply_threading_policy.no_topic_chat_ids`, or globally
    via `reply_threading_policy.default_group_reply_in_thread = false`.
    """
    if no_topic:
        return False
    cid = str(chat_id or "").strip()
    if cid in _get_force_topic_chat_ids(cfg_data):
        return True
    perms = cfg_data.get("permissions") or {}
    threading_policy = perms.get("reply_threading_policy") or {}
    no_topic_ids = {
        str(x).strip()
        for x in (threading_policy.get("no_topic_chat_ids") or [])
        if str(x).strip()
    }
    if cid in no_topic_ids:
        return False
    return bool(threading_policy.get("default_group_reply_in_thread", True))


def _is_p2p_topic_message(msg_meta: Optional[Dict[str, Any]], target_mid: str = "") -> bool:
    """Return True when a P2P message lives inside a topic/thread rather than the main stream.

    In Feishu's local `messages.db` for P2P chats (`chat_type == 1`):
    - Normal main-stream message: `position > 0`, `root_id == ''`, `scope == 'chat'`
    - Normal main-stream quote reply: `position > 0`, `root_id != ''`, `parent_id != ''`, `scope == 'chat'`
    - Topic/thread reply (started a topic on a message or replied inside a topic):
      * From Feishu WS push (`LarkAgentX`): `position == -3`, `root_id != ''` (points to the topic root)
      * From local `larkx_watch.py send --root`: `scope == 'topic'`, `root_id`/`anchor != ''`
    """
    if not msg_meta:
        return False
    db_root = str(msg_meta.get("root_id") or "").strip()
    db_anchor = str(msg_meta.get("anchor") or "").strip()
    db_scope = str(msg_meta.get("scope") or "").strip().lower()
    db_pos = int(msg_meta.get("position") or 0)
    topic_root = db_root or db_anchor
    if not topic_root:
        return False
    return bool(db_pos == -3 or db_scope == "topic")


def _resolve_threading(
    cfg_data: Dict[str, Any],
    db_path: Path,
    my_uid: str,
    chat_id: str,
    reply_to: Optional[str],
    explicit_root: Optional[str],
    explicit_quote: Optional[str],
    explicit_at: List[str],
    no_topic: bool = False,
) -> Dict[str, Any]:
    """Compute safe (--root, --quote, --at, chat_name, chat_type, mode_reason)."""
    force_topic_ids = _get_force_topic_chat_ids(cfg_data)
    bot_info = decision_gate.get_bot_identity(cfg_data)

    msg_meta = _lookup_message(db_path, reply_to or explicit_quote or "") if (reply_to or explicit_quote) else None
    chat_type = int((msg_meta or {}).get("chat_type") or 0)
    chat_name = str((msg_meta or {}).get("chat_name") or "")
    if chat_type == 0 or not chat_name:
        ct_db, cn_db = _lookup_chat_meta(db_path, chat_id)
        if chat_type == 0:
            chat_type = ct_db
        if not chat_name:
            chat_name = cn_db

    is_group = (
        chat_type in (2, 3)
        or (chat_id in force_topic_ids)
        or (chat_id in bot_info["group_oc_chat_ids"])
    )
    at_list = list(explicit_at or [])

    # Respect explicit --root if caller already resolved it, but strip child --quote to prevent 502
    if explicit_root:
        eff_root = str(explicit_root).strip()
        eff_quote = str(explicit_quote).strip() if explicit_quote else None
        if eff_quote and eff_quote != eff_root:
            eff_quote = None
        if is_group and not at_list and msg_meta:
            sid = str(msg_meta.get("sender_id") or "").strip()
            sname = str(msg_meta.get("sender_name") or "").strip()
            if sid and sid != my_uid:
                at_list.append(f"{sid}:{sname}" if sname else sid)
        return {
            "root": eff_root,
            "quote": eff_quote,
            "at": at_list,
            "chat_type": chat_type,
            "chat_name": chat_name,
            "mode": "explicit_topic",
        }

    target_mid = str(reply_to or explicit_quote or "").strip()
    if not target_mid:
        return {
            "root": None,
            "quote": None,
            "at": at_list,
            "chat_type": chat_type,
            "chat_name": chat_name,
            "mode": "direct_message",
        }

    db_root = str((msg_meta or {}).get("root_id") or "").strip()
    db_anchor = str((msg_meta or {}).get("anchor") or "").strip()
    db_scope = str((msg_meta or {}).get("scope") or "").strip().lower()
    db_pos = int((msg_meta or {}).get("position") or 0)
    sender_id = str((msg_meta or {}).get("sender_id") or "").strip()
    sender_name = str((msg_meta or {}).get("sender_name") or "").strip()

    in_existing_topic = bool(
        is_group
        and (
            (db_root and db_root != target_mid)
            or db_scope == "topic"
            or db_pos == -3
            or (db_anchor and db_anchor != target_mid)
        )
    )
    force_topic = _should_force_group_topic(cfg_data, chat_id, no_topic=no_topic)

    if is_group and (in_existing_topic or force_topic):
        topic_root = db_root or db_anchor or target_mid
        if topic_root != target_mid:
            # Replying inside an existing topic: pass --root + --at ONLY (never child --quote -> 502)
            if not at_list and sender_id and sender_id != my_uid:
                at_list.append(f"{sender_id}:{sender_name}" if sender_name else sender_id)
            return {
                "root": topic_root,
                "quote": None,
                "at": at_list,
                "chat_type": chat_type,
                "chat_name": chat_name,
                "mode": "existing_topic_reply",
            }
        # Message is in main group stream -> start/reply in a topic on it
        return {
            "root": target_mid,
            "quote": target_mid,
            "at": at_list,
            "chat_type": chat_type,
            "chat_name": chat_name,
            "mode": "create_topic_reply",
        }

    # P2P topic reply: when the user created a topic or replied inside a P2P topic
    # (`position == -3` or `scope == 'topic'`), reply inside that same topic unless `--no-topic` is set.
    # Normal P2P quote replies (`position > 0`, `scope == 'chat'`) stay main-stream `--quote` replies.
    if (not is_group) and (not no_topic) and _is_p2p_topic_message(msg_meta, target_mid):
        topic_root = db_root or db_anchor
        return {
            "root": topic_root,
            "quote": topic_root if topic_root == target_mid else None,
            "at": at_list,
            "chat_type": chat_type,
            "chat_name": chat_name,
            "mode": "p2p_topic_reply",
        }

    # Normal group main stream or P2P -> pure --quote (larkx_watch auto-adds @mention in groups)
    return {
        "root": None,
        "quote": target_mid,
        "at": at_list,
        "chat_type": chat_type,
        "chat_name": chat_name,
        "mode": "group_quote_reply" if is_group else "p2p_quote_reply",
    }


def _read_text(args: argparse.Namespace) -> str:
    if args.text is not None:
        return args.text
    if args.text_file:
        return Path(args.text_file).expanduser().read_text(encoding="utf-8")
    if args.text_stdin:
        return sys.stdin.read()
    raise SystemExit("Error: provide one of --text, --text-file, or --text-stdin.")


def _choose_format(req_format: str, text: str, title: Optional[str]) -> str:
    if req_format in ("rich", "plain"):
        return req_format
    if title or len(text) > 120 or richtext_md.has_rich_markdown(text, title):
        return "rich"
    return "plain"


def _get_live_guard_policy(cfg_data: Dict[str, Any]) -> Dict[str, Any]:
    perms = cfg_data.get("permissions") if isinstance(cfg_data, dict) else None
    lcg = (perms or {}).get("live_chat_guard") if isinstance(perms, dict) else None
    lcg = lcg if isinstance(lcg, dict) else {}
    return {
        "enabled": bool(lcg.get("enabled", True)),
        "window_secs": int(lcg.get("window_secs") or 180),
        "only_block_after_message": bool(lcg.get("only_block_after_message", True)),
    }


def _build_send_cmd(
    chat_id: str,
    root: Optional[str],
    quote: Optional[str],
    at_list: List[str],
    fmt: str,
    title: Optional[str],
    force_after_owner: bool,
    live_guard_secs: int,
    execute: bool,
    no_auto_at: bool,
    guard_reply_to: Optional[str] = None,
    only_block_after_message: bool = True,
    guard_after_ts: Optional[float] = None,
    config_path: Optional[str] = None,
    confirmed: bool = False,
    approval_token: str = "",
    source_thread: str = "",
) -> List[str]:
    cmd = [
        sys.executable,
        str(LARKX_WATCH_PY),
        "send",
        "--chat-id",
        str(chat_id),
        "--text-stdin",
        "--format",
        fmt,
        "--live-guard-secs",
        str(live_guard_secs),
    ]
    if config_path:
        cmd.extend(["--config", str(config_path)])
    if title:
        cmd.extend(["--title", title])
    if root:
        cmd.extend(["--root", str(root)])
    if quote:
        cmd.extend(["--quote", str(quote)])
    if guard_reply_to:
        cmd.extend(["--guard-reply-to", str(guard_reply_to)])
    if guard_after_ts is not None and float(guard_after_ts) > 0.0:
        cmd.extend(["--guard-after-ts", str(guard_after_ts)])
    if not only_block_after_message:
        cmd.append("--guard-any-recent")
    for item in at_list:
        cmd.extend(["--at", str(item)])
    if no_auto_at:
        cmd.append("--no-auto-at")
    if force_after_owner:
        cmd.append("--force-after-owner")
    if confirmed:
        cmd.append("--confirmed")
    if approval_token:
        cmd.extend(["--approval-token", str(approval_token)])
    if source_thread:
        cmd.extend(["--source-thread", str(source_thread)])
    if execute:
        cmd.append("--execute")
    return cmd


def _append_dispatch_log(log_path: Path, record: Dict[str, Any]) -> None:
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with open(log_path, "a", encoding="utf-8") as f:
            with platform_compat.file_lock(f, exclusive=True):
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
                f.flush()
    except Exception as e:
        print(f"WARN failed writing dispatch log {log_path}: {e}", file=sys.stderr)
    try:
        resolved_log = Path(log_path).expanduser().resolve()
        default_dir = avatar_paths.get_state_dir().resolve()
        if resolved_log == DEFAULT_DISPATCH_LOG.expanduser().resolve() or resolved_log.parent == default_dir:
            import state_ledger  # noqa: WPS433

            state_ledger.record_receipt(record)
    except Exception:
        pass


def _resolve_owner_bot_dm(cfg_data: Dict[str, Any], chat_id: str) -> Optional[Dict[str, str]]:
    """Return bot-DM config if `chat_id` is the owner's private chat with the Feishu bot.

    Sending to that chat via user-mode `larkx` posts as `dir=out, sender=我` (owner messaging
    himself with no unread notification). Routing via `lark-cli --as bot --user-id <owner_open_id>`
    delivers a real bot push with unread badge.
    """
    cid = str(chat_id or "").strip()
    dm_cfg = cfg_data.get("owner_bot_dm") if isinstance(cfg_data, dict) else None
    dm_chat_ids: Set[str] = set(DEFAULT_OWNER_BOT_DM_CHAT_IDS)
    oc_chat_map: Dict[str, str] = dict(DEFAULT_OWNER_BOT_DM_OC_CHAT_IDS)
    owner_open_id = DEFAULT_OWNER_OPEN_ID
    bot_name = DEFAULT_OWNER_BOT_NAME
    default_oc_chat_id = ""
    if isinstance(dm_cfg, dict):
        if str(dm_cfg.get("chat_id") or "").strip():
            dm_chat_ids.add(str(dm_cfg["chat_id"]).strip())
        for x in (dm_cfg.get("chat_ids") or []):
            if str(x).strip():
                dm_chat_ids.add(str(x).strip())
        if str(dm_cfg.get("oc_chat_id") or "").strip():
            default_oc_chat_id = str(dm_cfg["oc_chat_id"]).strip()
        if isinstance(dm_cfg.get("oc_chat_ids"), dict):
            for k, v in dm_cfg["oc_chat_ids"].items():
                ks, vs = str(k or "").strip(), str(v or "").strip()
                if ks and vs:
                    oc_chat_map[ks] = vs
        if str(dm_cfg.get("owner_open_id") or "").strip():
            owner_open_id = str(dm_cfg["owner_open_id"]).strip()
        if str(dm_cfg.get("bot_name") or "").strip():
            bot_name = str(dm_cfg["bot_name"]).strip()
    if not owner_open_id and isinstance(cfg_data, dict):
        for br in (cfg_data.get("bot_group_routes") or []):
            if isinstance(br, dict) and str(br.get("owner_open_id") or "").strip():
                owner_open_id = str(br["owner_open_id"]).strip()
                break
    if owner_open_id and (
        cid in dm_chat_ids
        or (cid.startswith("oc_") and (cid == default_oc_chat_id or cid in oc_chat_map.values()))
    ):
        if cid in dm_chat_ids:
            oc_cid = oc_chat_map.get(cid) or default_oc_chat_id
            canonical_cid = cid
        else:
            oc_cid = cid
            canonical_cid = next((k for k, v in oc_chat_map.items() if v == cid), next(iter(dm_chat_ids), cid))
        return {
            "chat_id": canonical_cid,
            "oc_chat_id": oc_cid,
            "owner_open_id": owner_open_id,
            "bot_name": bot_name,
        }
    return None


def _configured_owner_bot_dm_chat_ids(cfg_data: Dict[str, Any]) -> Set[str]:
    """Return all numeric and `oc_*` chat IDs configured under `owner_bot_dm` (regardless of `owner_open_id`)."""
    out: Set[str] = set(DEFAULT_OWNER_BOT_DM_CHAT_IDS) | set(DEFAULT_OWNER_BOT_DM_OC_CHAT_IDS.values())
    dm_cfg = cfg_data.get("owner_bot_dm") if isinstance(cfg_data, dict) else None
    if isinstance(dm_cfg, dict):
        for k in ("chat_id", "oc_chat_id"):
            val = str(dm_cfg.get(k) or "").strip()
            if val:
                out.add(val)
        for x in (dm_cfg.get("chat_ids") or []):
            val = str(x).strip()
            if val:
                out.add(val)
        if isinstance(dm_cfg.get("oc_chat_ids"), dict):
            for k, v in dm_cfg["oc_chat_ids"].items():
                ks, vs = str(k or "").strip(), str(v or "").strip()
                if ks:
                    out.add(ks)
                if vs:
                    out.add(vs)
    return out


def _message_chat_match(
    cfg_data: Dict[str, Any],
    message_id: str,
    allowed_chat_ids: Set[str],
    *,
    is_owner_dm_scope: bool = False,
    db_path: Optional[Path] = None,
    check_queues: bool = False,
) -> Optional[bool]:
    """True for a verified target, False for a conflict, None for an unknown target."""
    mid = str(message_id or "").strip()
    if not mid or not allowed_chat_ids:
        return None
    matched = False
    if db_path is not None:
        candidates = {mid}
        if mid.startswith("om_"):
            mapping = _load_json_safe(DEFAULT_OM_ID_CACHE).get("map")
            if isinstance(mapping, dict):
                candidates.update(k for k, v in mapping.items() if v == mid and k.isdecimal())
        for candidate in candidates:
            meta = _lookup_message(db_path, candidate)
            if meta is not None:
                if str(meta.get("chat_id") or "").strip() not in allowed_chat_ids:
                    return False
                matched = True
        if matched and not mid.startswith("om_"):
            return True

    # An unverified send or a card edit cannot establish ownership for the next send.
    pmo = cfg_data.get("pmo_collaboration") or {}
    log_path = Path(str(pmo.get("dispatch_log_file") or DEFAULT_DISPATCH_LOG)).expanduser()
    sources = [(log_path, False)]
    if check_queues:
        queues = {DEFAULT_STATE_DIR / "inbox-queue.jsonl", *DEFAULT_STATE_DIR.glob("*-queue.jsonl")}
        pool = cfg_data.get("auto_shard_pool") or {}
        routes = [*(cfg_data.get("direct_webhook_routes") or []), *(pool.get("shards") or [])]
        for route in routes:
            if isinstance(route, dict) and route.get("queue_file"):
                queues.add(Path(str(route["queue_file"])).expanduser())
        sources.extend((path, True) for path in queues)
    needle = mid.encode("utf-8")
    for path, is_queue in sources:
        if not path.is_file():
            continue
        try:
            if is_queue:
                with platform_compat.path_lock(path, exclusive=False):
                    contents = path.read_bytes()
            else:
                contents = path.read_bytes()
        except OSError:
            continue
        if needle not in contents:
            continue
        for line in contents.split(b"\n"):
            if needle not in line:
                continue
            try:
                obj = json.loads(line.decode("utf-8"))
            except ValueError:
                continue  # Never infer ownership from a malformed or incomplete record.
            if not isinstance(obj, dict):
                continue
            records = obj.get("events") if is_queue and isinstance(obj.get("events"), list) else [obj]
            for rec in records:
                if not isinstance(rec, dict) or rec.get("unverified_target") is True:
                    continue
                mode = str(rec.get("mode") or "").strip()
                if mode == "bot_card_patch":
                    continue
                fields = ("msg_id", "root_id") if is_queue else ("sent_msg_id", "om_reply_to", "root_id")
                if not any(str(rec.get(field) or "").strip() == mid for field in fields):
                    continue
                ids = {str(rec.get(field) or "").strip() for field in ("chat_id", "oc_chat_id")} - {""}
                if ids:
                    if ids.isdisjoint(allowed_chat_ids):
                        return False
                    matched = True
                elif is_owner_dm_scope and mode.startswith("owner_bot_dm"):
                    matched = True
    return True if matched else None


def _is_known_chat_message_id(
    cfg_data: Dict[str, Any], message_id: str, allowed_chat_ids: Set[str], *,
    is_owner_dm_scope: bool = False, db_path: Optional[Path] = None, check_queues: bool = False,
) -> bool:
    return _message_chat_match(
        cfg_data, message_id, allowed_chat_ids,
        is_owner_dm_scope=is_owner_dm_scope, db_path=db_path, check_queues=check_queues,
    ) is True


def _reply_target_error(cfg: Dict[str, Any], args: argparse.Namespace, db_path: Path) -> str:
    """Check all routing references before an early send, patch or token claim."""
    aliases = set(identity_policy._equivalent_chat_ids(cfg, args.chat_id))
    for ref in {args.reply_to, args.quote, args.root, args.update_message_id}:
        if not ref:
            continue
        if _message_chat_match(cfg, ref, aliases, db_path=db_path, check_queues=True) is False:
            return "reply_chat_mismatch"
        if args.root and ref != args.root:
            meta = _lookup_message(db_path, ref)
            known_root = str((meta or {}).get("root_id") or "").strip()
            if known_root not in ("", "0", args.root):
                return "reply_topic_mismatch"
    return ""


def _is_known_owner_dm_message_id(
    cfg_data: Dict[str, Any],
    message_id: str,
    *,
    db_path: Optional[Path] = None,
) -> bool:
    """Verify `message_id` belongs to `owner_bot_dm` (ignoring `bot_card_patch` rows)."""
    owner_chats = _configured_owner_bot_dm_chat_ids(cfg_data)
    return _is_known_chat_message_id(
        cfg_data,
        message_id,
        owner_chats,
        is_owner_dm_scope=True,
        db_path=db_path,
    )


def _is_auto_reply_allowed(
    cfg_data: Dict[str, Any],
    chat_id: str,
    *,
    identity: str = "user",
) -> Tuple[bool, str]:
    """Return `(allowed, reason)` for automatic external Feishu replies (identity-aware)."""
    return identity_policy.is_auto_reply_allowed(cfg_data, chat_id, identity=identity)


def _enforce_reply_confirmation_gate_ex(
    cfg_data: Dict[str, Any],
    chat_id: str,
    *,
    execute: bool,
    confirmed: bool,
    is_owner_dm: bool = False,
    identity: str = "user",
    approval_token: str = "",
    source_thread: str = "",
    reply_to: str = "",
    claim_token: bool = False,
    unverified_target: bool = False,
) -> Tuple[Optional[int], Optional[Dict[str, Any]]]:
    """Enforce default human-confirmation & strict button-only approval gate before external replies.

    Returns `(exit_code_or_None, token_claim_or_None)`.
    """
    if not execute or is_owner_dm:
        return None, None
    allowed, reason = _is_auto_reply_allowed(cfg_data, chat_id, identity=identity)
    if allowed and not unverified_target:
        return None, None
    if unverified_target:
        reason = "unverified_allowlist_om_target"

    perms = cfg_data.get("permissions") if isinstance(cfg_data.get("permissions"), dict) else {}
    reply_flow = str(perms.get("reply_flow") or "confirm_before_send").strip() or "confirm_before_send"
    cid = str(chat_id or "").strip()
    approval_mode = identity_policy.get_approval_mode(cfg_data, identity=identity, chat_id=cid)

    if not confirmed:
        payload = {
            "ok": False,
            "aborted": "confirmation_required",
            "reason": reason,
            "identity": identity,
            "approval_mode": approval_mode,
            "chat_id": cid,
            "reply_flow": reply_flow,
            "hint": (
                "External Feishu replies require human confirmation by default (permissions.auto_reply_feishu is false). "
                "Send a draft approval card to owner_bot_dm (or preview without --execute), then re-run with --confirmed "
                + ("--approval-token <token> " if approval_mode == identity_policy.APPROVAL_MODE_BUTTON_ONLY else "")
                + "--execute after the owner approves — or explicitly add this chat_id to permissions.auto_reply_allowlist_chat_ids, "
                "configure permissions.identity_routing, or set permissions.auto_reply_feishu=true."
            ),
        }
        print(json.dumps(payload, ensure_ascii=False))
        print(
            f"BLOCKED feishu_reply: external reply to chat_id={chat_id} (identity={identity}) requires human confirmation "
            f"({reason}; pass --confirmed after owner approval).",
            file=sys.stderr,
        )
        return 3, None

    if approval_mode == identity_policy.APPROVAL_MODE_BUTTON_ONLY:
        tok_ok, tok_reason, tok_rec = identity_policy.verify_approval_token(
            cfg_data,
            approval_token,
            chat_id=cid,
            identity=identity,
            source_thread=source_thread,
            reply_to=reply_to,
            claim=claim_token,
        )
        if not tok_ok:
            payload = {
                "ok": False,
                "aborted": "button_approval_required",
                "reason": tok_reason,
                "identity": identity,
                "approval_mode": approval_mode,
                "chat_id": cid,
                "reply_flow": reply_flow,
                "hint": (
                    "Strict button-only approval mode (permissions.approval_mode='card_button_only') is enabled. "
                    "Text and emoji confirmations are disabled; send an interactive draft approval card to owner_bot_dm "
                    "with --source-thread, --target-chat-id, --target-identity and --target-reply-to for replies or edits. "
                    "Re-run with --confirmed --approval-token <token> --execute after the owner clicks the approval button."
                ),
            }
            print(json.dumps(payload, ensure_ascii=False))
            print(
                f"BLOCKED feishu_reply: strict card_button_only mode rejected send to chat_id={chat_id} "
                f"(identity={identity}, reason={tok_reason}).",
                file=sys.stderr,
            )
            return 3, None
        claim_info = (
            {
                "token": str(approval_token or "").strip(),
                "claim_id": str((tok_rec or {}).get("_claim_id") or ""),
                "chat_id": cid,
                "identity": identity,
            }
            if claim_token
            else None
        )
        return None, claim_info

    return None, None


def _enforce_reply_confirmation_gate(
    cfg_data: Dict[str, Any],
    chat_id: str,
    *,
    execute: bool,
    confirmed: bool,
    is_owner_dm: bool = False,
    identity: str = "user",
    approval_token: str = "",
    source_thread: str = "",
    reply_to: str = "",
) -> Optional[int]:
    """Enforce default human-confirmation requirement before executing external Feishu replies.

    Returns `None` when sending is permitted, or exit code `3` when blocked pending confirmation.
    """
    rc, _ = _enforce_reply_confirmation_gate_ex(
        cfg_data,
        chat_id,
        execute=execute,
        confirmed=confirmed,
        is_owner_dm=is_owner_dm,
        identity=identity,
        approval_token=approval_token,
        source_thread=source_thread,
        reply_to=reply_to,
        claim_token=False,
    )
    return rc


def _find_lark_cli() -> str:
    return platform_compat.find_lark_cli() or "lark-cli"


_CARD_AT_USER_ID_RE = re.compile(r'<at\s+user_id="([^"]+)">[^<]*</at>')
_CARD_BACKTICKS_RE = re.compile(
    r"\\[\\`]|(?P<ticks>`+)(?!`)"
    r"(?:[^\r\n]|\r?\n(?![ \t]*[\r\n])|\r(?![ \t]*[\r\n]))*?"
    r"(?<!`)(?P=ticks)(?!`)|`+"
)


def _convert_card_mentions(prose: str) -> str:
    parts = []
    cursor = 0
    for match in _CARD_BACKTICKS_RE.finditer(prose):
        if not match.group("ticks"):
            continue
        parts.append(_CARD_AT_USER_ID_RE.sub(r"<at id=\1></at>", prose[cursor:match.start()]))
        parts.append(match.group(0))
        cursor = match.end()
    parts.append(_CARD_AT_USER_ID_RE.sub(r"<at id=\1></at>", prose[cursor:]))
    return "".join(parts)


def _pick_card_template(title: str) -> str:
    t = title or ""
    if any(k in t for k in ("告警", "失败", "报错", "异常", "受阻", "阻塞", "风险", "超时", "故障")):
        return "orange"
    if any(k in t for k in ("完成", "已上线", "已发布", "成功", "已解决", "已通过", "验收")):
        return "green"
    return "blue"


def _parse_decision_options(raw: Optional[str]) -> List[str]:
    if not raw:
        return []
    out: List[str] = []
    for part in re.split(r"[,，|]+", str(raw)):
        s = part.strip()
        if s and s not in out:
            out.append(s)
    return out


def _pick_decision_button_type(label: str, idx: int) -> str:
    if any(k in label for k in ("拒绝", "驳回", "取消", "终止", "否决", "Reject", "Deny")):
        return "danger"
    if idx == 0 or any(k in label for k in ("批准", "同意", "确认", "通过", "开始", "Approve", "OK")):
        return "primary"
    return "default"


DEFAULT_PROGRESS_STEPS = ["接单", "排查中", "验证中", "已交付"]


def _build_progress_banner(progress_stage: str, progress_steps_raw: str = "") -> str:
    stage = str(progress_stage or "").strip()
    if not stage:
        return ""
    if progress_steps_raw.strip():
        steps = [s.strip() for s in re.split(r"[,，|→>]+", progress_steps_raw) if s.strip()]
    else:
        steps = list(DEFAULT_PROGRESS_STEPS)
    if not steps:
        return f"进度：**{stage}**"
    active_idx = -1
    for i, st in enumerate(steps):
        if st == stage or stage in st or st in stage:
            active_idx = i
            break
    if active_idx < 0:
        steps.append(stage)
        active_idx = len(steps) - 1
    parts: List[str] = []
    for i, st in enumerate(steps):
        if i < active_idx:
            parts.append(f"✅ {st}")
        elif i == active_idx:
            done_last = i == len(steps) - 1 and any(k in st for k in ("完成", "交付", "结束", "关闭", "done"))
            parts.append(f"{'✅' if done_last else '🔄'} **{st}**")
        else:
            parts.append(f"⬜ {st}")
    return "<font color='grey'>进度：</font>" + " → ".join(parts)


_ACTION_TYPE_SUFFIX_RE = re.compile(r"\|\s*(primary|default|danger)\s*$", re.IGNORECASE)
_THOUSANDS_COMMA_RE = re.compile(r"(?<=\d),(?=\d{3}(?!\d))")
_COMMA_TOKEN_PLACEHOLDER = "\x00COMMA\x00"
_SEMI_TOKEN_PLACEHOLDER = "\x00SEMI\x00"


def _split_top_level_preserving_delims(text: str, sep_chars: str) -> List[str]:
    """Split `text` on `sep_chars` outside parentheses/brackets while preserving delimiters."""
    tokens: List[str] = []
    buf: List[str] = []
    depth = 0
    openers = "（([【"
    closers = "）)]】"
    for ch in text:
        if ch in openers:
            depth += 1
            buf.append(ch)
        elif ch in closers:
            depth = max(0, depth - 1)
            buf.append(ch)
        elif depth == 0 and ch in sep_chars:
            tokens.append("".join(buf))
            tokens.append(ch)
            buf = []
        else:
            buf.append(ch)
    tokens.append("".join(buf))
    return tokens


def _is_structured_action_segment(seg: str) -> bool:
    """Return True if segment terminates an explicit `label=action` or `label|type` button spec."""
    s = seg.strip()
    if not s:
        return False
    if "=" in s:
        return True
    return bool(_ACTION_TYPE_SUFFIX_RE.search(s))


def _parse_card_actions(actions_raw: str) -> List[Dict[str, str]]:
    raw = str(actions_raw or "").strip()
    if not raw:
        return []
    if raw.startswith("["):
        try:
            arr = json.loads(raw)
            out: List[Dict[str, str]] = []
            if isinstance(arr, list):
                for item in arr[:5]:
                    if not isinstance(item, dict):
                        continue
                    label = str(item.get("label") or item.get("text") or "").strip()
                    act = str(item.get("action") or item.get("value") or label).strip()
                    if not label:
                        continue
                    btn_type = str(item.get("type") or "default").strip().lower()
                    if btn_type not in ("primary", "default", "danger"):
                        btn_type = "default"
                    out.append(
                        {
                            "label": label,
                            "action": act,
                            "type": btn_type,
                            "prompt": str(item.get("prompt") or label).strip(),
                        }
                    )
            return out
        except Exception:
            return []

    # Protect escaped separators and numeric thousands commas (e.g. "+1,000", "$12,345.67")
    # so they never split a single button label into broken fragments.
    protected = (
        raw.replace("\\,", _COMMA_TOKEN_PLACEHOLDER)
        .replace("\\;", _SEMI_TOKEN_PLACEHOLDER)
    )
    protected = _THOUSANDS_COMMA_RE.sub(_COMMA_TOKEN_PLACEHOLDER, protected)

    # 1) Split on top-level semicolons first (unambiguous button separators outside brackets).
    semi_tokens = _split_top_level_preserving_delims(protected, ";；")
    semi_groups = [p.strip() for p in semi_tokens[0::2] if p.strip()]

    segments: List[str] = []
    for group in semi_groups:
        tokens = _split_top_level_preserving_delims(group, ",，")
        pieces = tokens[0::2]
        delims = tokens[1::2]
        pending_parts: List[str] = []
        for idx, piece in enumerate(pieces):
            trimmed = piece.strip()
            has_more_structured = any(
                _is_structured_action_segment(p) for p in pieces[idx + 1 :]
            )
            if _is_structured_action_segment(piece):
                if pending_parts:
                    combined = "".join(pending_parts) + piece
                    pending_parts = []
                else:
                    combined = piece
                combined_clean = (
                    combined.replace(_COMMA_TOKEN_PLACEHOLDER, ",")
                    .replace(_SEMI_TOKEN_PLACEHOLDER, ";")
                    .strip()
                )
                if combined_clean:
                    segments.append(combined_clean)
            elif has_more_structured:
                if pending_parts or trimmed:
                    pending_parts.append(piece)
                    if idx < len(delims):
                        pending_parts.append(delims[idx])
            else:
                if pending_parts:
                    flushed = (
                        "".join(pending_parts)
                        .replace(_COMMA_TOKEN_PLACEHOLDER, ",")
                        .replace(_SEMI_TOKEN_PLACEHOLDER, ";")
                        .strip(" ,，")
                    )
                    if flushed:
                        segments.append(flushed)
                    pending_parts = []
                standalone = (
                    piece.replace(_COMMA_TOKEN_PLACEHOLDER, ",")
                    .replace(_SEMI_TOKEN_PLACEHOLDER, ";")
                    .strip()
                )
                if standalone:
                    segments.append(standalone)

    out = []
    for seg in segments[:5]:
        btn_type = "default"
        if "|" in seg:
            left, maybe_type = seg.rsplit("|", 1)
            t = maybe_type.strip().lower()
            if t in ("primary", "default", "danger"):
                seg = left
                btn_type = t
        if "=" in seg:
            label, act = seg.rsplit("=", 1)
        else:
            label, act = seg, seg
        label = label.strip()
        act = act.strip() or label
        if label:
            out.append({"label": label, "action": act, "type": btn_type, "prompt": label})
    return out


def _button_label_visual_width(label: str) -> int:
    """Estimate display width in half-width units (CJK/fullwidth/emoji = 2, ASCII = 1)."""
    width = 0
    for ch in str(label or ""):
        code = ord(ch)
        if code in (0xFE0E, 0xFE0F, 0x200D):
            continue
        width += 2 if code > 0x7F else 1
    return width


def _extract_card_brief_summary(
    text: str,
    title: Optional[str] = None,
    *,
    max_chars: int = 240,
    max_lines: int = 6,
) -> str:
    """Extract a concise readable brief from card markdown for post-click review cards."""
    raw = str(text or "").strip()
    if not raw:
        return ""
    clean_title = (title or "").strip()
    in_fence = False
    kept: List[str] = []
    for raw_line in raw.splitlines():
        line = raw_line.strip()
        if line.startswith("```"):
            if not in_fence:
                kept.append("[代码片段]")
            in_fence = not in_fence
            continue
        if in_fence or not line:
            continue
        if re.fullmatch(r"[-_*]{3,}", line):
            continue
        line = re.sub(r"^#{1,6}\s+", "", line).strip()
        if not line:
            continue
        if not kept and clean_title and line.strip("【】[]*") == clean_title.strip("【】[]*"):
            continue
        kept.append(line)
        if len(kept) >= max_lines:
            break
    summary = "\n".join(kept).strip()
    if len(summary) > max_chars:
        summary = summary[: max(1, max_chars - 1)].rstrip() + "…"
    return summary


def _make_card_action_button(
    item: Dict[str, str],
    *,
    source_thread: str = "",
    chat_id: str = "",
    card_title: str = "",
    card_summary: str = "",
    target_chat_id: str = "",
    target_reply_to: str = "",
    target_identity: str = "",
    topic_root: str = "",
    topic_key: str = "",
) -> Dict[str, Any]:
    val: Dict[str, str] = {
        "action": item["action"],
        "label": item["label"],
        "prompt": item.get("prompt") or item["label"],
        "source_thread": str(source_thread or "").strip(),
        "chat_id": str(chat_id or "").strip(),
    }
    clean_ct = str(card_title or "").strip()
    clean_cs = str(card_summary or "").strip()
    clean_tr = str(topic_root or "").strip()
    clean_tk = owner_dm_topics.normalize_topic_key(topic_key)
    if clean_ct:
        val["card_title"] = clean_ct[:80]
    if clean_cs:
        val["card_summary"] = clean_cs[:220]
    if str(target_chat_id or "").strip():
        val["target_chat_id"] = str(target_chat_id).strip()
    if str(target_reply_to or "").strip():
        val["target_reply_to"] = str(target_reply_to).strip()
    if str(target_identity or "").strip():
        val["target_identity"] = str(target_identity).strip()
    if clean_tr.startswith("om_"):
        val["topic_root"] = clean_tr
    if clean_tk:
        val["topic_key"] = clean_tk
    return {
        "tag": "button",
        "text": {"tag": "plain_text", "content": item["label"]},
        "type": item.get("type") or "default",
        "size": "medium",
        "width": "fill",
        "behaviors": [{"type": "callback", "value": val}],
    }


def _build_card_action_elements(
    actions: List[Dict[str, str]],
    *,
    source_thread: str = "",
    chat_id: str = "",
    card_title: str = "",
    card_summary: str = "",
    target_chat_id: str = "",
    target_reply_to: str = "",
    target_identity: str = "",
    topic_root: str = "",
    topic_key: str = "",
) -> List[Dict[str, Any]]:
    """Build mobile-friendly Feishu Schema 2.0 interactive button elements without squeezing."""
    items = list(actions or [])[:5]
    if not items:
        return []
    buttons = [
        _make_card_action_button(
            item,
            source_thread=source_thread,
            chat_id=chat_id,
            card_title=card_title,
            card_summary=card_summary,
            target_chat_id=target_chat_id,
            target_reply_to=target_reply_to,
            target_identity=target_identity,
            topic_root=topic_root,
            topic_key=topic_key,
        )
        for item in items
    ]
    max_w = max(_button_label_visual_width(item["label"]) for item in items)

    if len(items) == 1 or len(items) > 3 or max_w > 12:
        return buttons

    if len(items) == 2:
        flex_mode = "bisect"
    elif max_w <= 8:
        flex_mode = "trisect"
    else:
        flex_mode = "stretch"

    cols = [
        {
            "tag": "column",
            "width": "weighted",
            "weight": 1,
            "elements": [btn],
        }
        for btn in buttons
    ]
    return [
        {
            "tag": "column_set",
            "flex_mode": flex_mode,
            "horizontal_spacing": "small",
            "horizontal_align": "left",
            "columns": cols,
        }
    ]


def _build_card_action_row(
    actions: List[Dict[str, str]],
    *,
    source_thread: str = "",
    chat_id: str = "",
) -> Optional[Dict[str, Any]]:
    """Backward-compatible single-element helper returning the first action block if any."""
    elems = _build_card_action_elements(actions, source_thread=source_thread, chat_id=chat_id)
    return elems[0] if elems else None


def _build_card_custom_opinion_form(
    *,
    source_thread: str = "",
    chat_id: str = "",
    card_title: str = "",
    card_summary: str = "",
    topic_root: str = "",
    topic_key: str = "",
    placeholder: str = "有其他意见或补充要求？在此输入...",
) -> Optional[Dict[str, Any]]:
    """Build a mobile-friendly Feishu Schema 2.0 form with a custom-opinion input + submit button."""
    tid = str(source_thread or "").strip()
    if not tid:
        return None
    val: Dict[str, str] = {
        "action": "custom_opinion",
        "label": "其他意见",
        "prompt": "按主人提交的其他意见执行",
        "source_thread": tid,
        "chat_id": str(chat_id or "").strip(),
    }
    clean_ct = str(card_title or "").strip()
    clean_cs = str(card_summary or "").strip()
    clean_tr = str(topic_root or "").strip()
    clean_tk = owner_dm_topics.normalize_topic_key(topic_key)
    if clean_ct:
        val["card_title"] = clean_ct[:80]
    if clean_cs:
        val["card_summary"] = clean_cs[:220]
    if clean_tr.startswith("om_"):
        val["topic_root"] = clean_tr
    if clean_tk:
        val["topic_key"] = clean_tk
    return {
        "tag": "form",
        "name": "decision_opinion_form",
        "direction": "vertical",
        "vertical_spacing": "8px",
        "elements": [
            {
                "tag": "column_set",
                "flex_mode": "stretch",
                "horizontal_spacing": "small",
                "columns": [
                    {
                        "tag": "column",
                        "width": "weighted",
                        "weight": 4,
                        "elements": [
                            {
                                "tag": "input",
                                "name": "custom_opinion",
                                "required": True,
                                "width": "fill",
                                "placeholder": {
                                    "tag": "plain_text",
                                    "content": placeholder,
                                },
                            }
                        ],
                    },
                    {
                        "tag": "column",
                        "width": "weighted",
                        "weight": 1,
                        "elements": [
                            {
                                "tag": "button",
                                "name": "submit_custom_opinion",
                                "text": {"tag": "plain_text", "content": "提交意见"},
                                "type": "default",
                                "size": "medium",
                                "width": "fill",
                                "form_action_type": "submit",
                                "behaviors": [{"type": "callback", "value": val}],
                            }
                        ],
                    },
                ],
            }
        ],
    }


DEFAULT_AUTO_DECISION_ACTIONS: List[Dict[str, str]] = [
    {
        "label": "同意执行",
        "action": "approve",
        "type": "primary",
        "prompt": "同意，按上述方案立即执行。",
    },
    {
        "label": "暂缓",
        "action": "defer",
        "type": "default",
        "prompt": "先暂缓处理，等我后续进一步确认后再执行。",
    },
    {
        "label": "拒绝",
        "action": "reject",
        "type": "danger",
        "prompt": "不同意，取消该操作，不要执行。",
    },
]

_AUTO_ACTION_STRONG_TITLE_RE = re.compile(
    r"(?:请示|请拍板|待拍板|请审批|请批示|请确认|"
    r"是否(?:切|发|合|上线|部署|执行|推送|重启|放行|同意|批准|继续|合并|开启|关闭|删除|修改|推进|回滚|启用|停用)|"
    r"申请\s*(?:git|commit|push|上线|发布|部署|合并|执行|放行|写入|落库|重启|切换)|"
    r"(?<!已)拍板|待确认|等您(?:确认|拍板|审批|批示))",
    re.IGNORECASE,
)

_AUTO_ACTION_BROADCAST_TITLE_RE = re.compile(
    r"(?:每日项目播报|晨间预警|日报|周报|巡检|用量统计|同步更新|自动签到|自动签退|已自动切号)",
    re.IGNORECASE,
)

_AUTO_ACTION_DONE_TITLE_RE = re.compile(
    r"(?:已完成|已上线|已开通|已移除|已触发|已合并|已启用|已优化|已结单|已[^，,。]{0,8}结单|已落地|已收尾|已交付|已处理|已解决|已发布|已下线|已关闭|"
    r"验收完成|排查完成|补签完成|恢复正常|已收官)[)）!！。]?$",
    re.IGNORECASE,
)

_AUTO_ACTION_GREETING_PREFIX_RE = re.compile(
    r"^(?:(?:老板|您好|你好|早|早上好|下午好|晚上好)[\s,，、!！:：~～]*)+"
)

_AUTO_ACTION_ACK_PREFIX_RE = re.compile(
    r"^(?:好的|收到|明白|了解|已收到|已立即|已按|已触发|已合并|已同步|已完成|放心|没问题)"
)

_AUTO_ACTION_BRACKET_PROMPT_RE = re.compile(
    r"【[^】\n]{0,100}(?:请示|请拍板|待拍板|请审批|请批示|请确认|(?<!已)拍板)[^】\n]{0,100}】"
)

_AUTO_ACTION_STRONG_BODY_RE = re.compile(
    r"(?:请(?:您)?(?:拍板|确认是否|审批|批示|指示|决定|回复(?:同意|确认|批准|是否))|"
    r"(?:您看|请问)?是否(?:同意|批准|放行|允许|可以(?:执行|合并|上线|发布|推送|重启|写入|切|继续|推进|合入))|"
    r"等待(?:您)(?:拍板|确认|审批|放行)|"
    r"(?:如果|如|若)(?:您)?(?:同意|确认|没问题|无异议|无误).{0,16}(?:请回复|回复|我就|我立刻|我马上|即执行)|"
    r"回复[「“\"『]?(?:同意|确认|批准|可以|放行|执行|继续|1|A)[」”\"』]?)",
    re.IGNORECASE,
)

_AUTO_ACTION_EXTERNAL_PORTAL_RE = re.compile(
    r"(?:飞书管理后台|手动放行|手动点击|打开链接|自行操作)"
)


def _extra_dispatch_audit_fields(args: argparse.Namespace) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    raw_extra = str(getattr(args, "reply_to_extra", "") or "").strip()
    if raw_extra:
        extras = [x.strip() for x in raw_extra.split(",") if x.strip()]
        if extras:
            out["related_msg_ids"] = extras
    origin_cid = str(getattr(args, "origin_chat_id", "") or "").strip()
    if origin_cid:
        out["origin_chat_id"] = origin_cid
    return out


def _is_valid_decision_source_thread(source_thread: str, cfg_data: Dict[str, Any]) -> bool:
    """Apply the callback handler's local exclusions without contacting T3."""
    tid = str(source_thread or "").strip()
    return not router_state._is_non_worker_source_thread(tid, router_state._excluded_master_threads(cfg_data))


def _has_decision(args: argparse.Namespace) -> bool:
    return bool(
        str(getattr(args, "decision_id", "") or "").strip()
        or _parse_decision_options(getattr(args, "decision_options", None))
    )


def _check_card_target(args: argparse.Namespace, cfg_data: Dict[str, Any], actions: str) -> bool:
    """Never publish callback controls that cannot route back to a worker."""
    decision = _has_decision(args)
    if not actions and not decision:
        return True
    if actions and decision:
        print("Error: use either --actions or --decision-id/--decision-options, not both.", file=sys.stderr)
        return False
    tid = str(getattr(args, "source_thread", "") or "").strip()
    if not _is_valid_decision_source_thread(tid, cfg_data):
        print("Error: interactive cards require a worker --source-thread.", file=sys.stderr)
        return False
    if args.execute:
        ok, info, err = router_state.t3_cli_thread_show(tid, t3_bin=router_state._resolve_t3_bin(cfg_data))
        thread = info.get("thread") if isinstance(info, dict) and isinstance(info.get("thread"), dict) else {}
        if not ok or thread.get("archived") or thread.get("readOnly") or thread.get("threadId") != tid:
            detail = (
                err
                or ("archived" if thread.get("archived") else "")
                or ("readOnly" if thread.get("readOnly") else "")
                or "threadId mismatch"
            )
            print(
                f"Error: cannot verify an active T3 worker for --source-thread ({detail}). Card not sent.",
                file=sys.stderr,
            )
            return False
    return True


def _infer_auto_decision_actions(
    text: str,
    title: Optional[str],
    args: argparse.Namespace,
    cfg_data: Dict[str, Any],
) -> Tuple[str, str]:
    """Auto-inject default approval buttons for owner-DM approval prompts when `--actions` is omitted."""
    if str(getattr(args, "actions", "") or "").strip():
        return "", "explicit_actions"
    if _has_decision(args):
        return "", "explicit_decision"
    if bool(getattr(args, "no_auto_actions", False)):
        return "", "opt_out"
    if getattr(args, "format", "auto") == "plain":
        return "", "plain_format"
    if getattr(args, "kind", "direct_reply") == "instant_ack":
        return "", "instant_ack"
    if getattr(args, "card_style", "default") == "digest":
        return "", "digest_card"

    ic = cfg_data.get("interactive_cards") if isinstance(cfg_data.get("interactive_cards"), dict) else {}
    if not bool(ic.get("auto_decision_actions_enabled", True)):
        return "", "disabled_by_config"

    source_thread = str(getattr(args, "source_thread", "") or "").strip()
    if not _is_valid_decision_source_thread(source_thread, cfg_data):
        return "", "invalid_source_thread"

    clean_title = (title or "").strip()
    clean_text = (text or "").strip()
    title_is_approval = bool(clean_title and _AUTO_ACTION_STRONG_TITLE_RE.search(clean_title))

    if clean_title and not title_is_approval:
        if _AUTO_ACTION_BROADCAST_TITLE_RE.search(clean_title):
            return "", "broadcast_title"
        if _AUTO_ACTION_DONE_TITLE_RE.search(clean_title):
            return "", "completed_title"

    if title_is_approval:
        return json.dumps(DEFAULT_AUTO_DECISION_ACTIONS, ensure_ascii=False), "title_approval_signal"

    first_line = clean_text.splitlines()[0].strip() if clean_text else ""
    stripped_first = _AUTO_ACTION_GREETING_PREFIX_RE.sub("", first_line).strip()
    if stripped_first and _AUTO_ACTION_ACK_PREFIX_RE.match(stripped_first):
        return "", "ack_or_receipt_body"

    if _AUTO_ACTION_BRACKET_PROMPT_RE.search(clean_text):
        return json.dumps(DEFAULT_AUTO_DECISION_ACTIONS, ensure_ascii=False), "body_bracket_approval"

    if _AUTO_ACTION_STRONG_BODY_RE.search(clean_text):
        return json.dumps(DEFAULT_AUTO_DECISION_ACTIONS, ensure_ascii=False), "body_approval_signal"

    if _AUTO_ACTION_EXTERNAL_PORTAL_RE.search(clean_text):
        return "", "external_portal_instruction"

    return "", "no_approval_signal"


_DIGEST_SECTION_RE = re.compile(r"^\s*#{2,3}\s+(.+?)\s*$")


def _split_digest_sections(card_md: str) -> Tuple[str, List[Tuple[str, str]]]:
    """Split markdown into (intro_text, [(section_heading, section_body), ...])."""
    intro_lines: List[str] = []
    sections: List[Tuple[str, List[str]]] = []
    in_fence = False
    for line in (card_md or "").splitlines():
        stripped = line.strip()
        if stripped.startswith("```"):
            in_fence = not in_fence
        if not in_fence:
            m = _DIGEST_SECTION_RE.match(line)
            if m:
                sections.append((m.group(1).strip(), []))
                continue
        if sections:
            sections[-1][1].append(line)
        else:
            intro_lines.append(line)
    intro = "\n".join(intro_lines).strip()
    cleaned_sections = [
        (heading, "\n".join(body_lines).strip())
        for heading, body_lines in sections
        if "\n".join(body_lines).strip()
    ]
    return intro, cleaned_sections


def _build_digest_column_block(content: str) -> Dict[str, Any]:
    return {
        "tag": "column_set",
        "background_style": "grey",
        "horizontal_spacing": "small",
        "margin": "0px 0px 4px 0px",
        "columns": [
            {
                "tag": "column",
                "width": "weighted",
                "weight": 1,
                "vertical_spacing": "8px",
                "padding": "12px 14px",
                "elements": [
                    {
                        "tag": "markdown",
                        "content": content,
                    }
                ],
            }
        ],
    }


def _build_collapsible_panel_element(
    content_md: str,
    title: str = "展开查看完整原始内容",
    *,
    expanded: bool = False,
) -> Optional[Dict[str, Any]]:
    """Build a Feishu Card JSON 2.0 native `collapsible_panel` element."""
    panel_md = richtext_md.normalize_fenced_code_blocks(
        str(content_md or "").strip(), _convert_card_mentions
    ).strip()
    if not panel_md:
        return None
    clean_panel_title = str(title or "展开查看完整原始内容").strip() or "展开查看完整原始内容"
    return {
        "tag": "collapsible_panel",
        "expanded": bool(expanded),
        "background_color": "grey",
        "header": {
            "title": {
                "tag": "markdown",
                "content": f"**{clean_panel_title}**",
            },
            "vertical_align": "center",
            "padding": "4px 8px 4px 8px",
            "icon": {
                "tag": "standard_icon",
                "token": "down-small-ccm_outlined",
                "color": "grey",
                "size": "16px 16px",
            },
            "icon_position": "right",
            "icon_expanded_angle": -180,
        },
        "border": {
            "color": "grey",
            "corner_radius": "5px",
        },
        "vertical_spacing": "8px",
        "padding": "8px 10px 8px 10px",
        "elements": [
            {
                "tag": "markdown",
                "content": panel_md,
            }
        ],
    }


def _read_collapsible_body(args: argparse.Namespace) -> str:
    cfile = str(getattr(args, "collapsible_file", "") or "").strip()
    if cfile:
        return Path(cfile).expanduser().read_text(encoding="utf-8").strip()
    ctext = str(getattr(args, "collapsible_text", "") or "").strip()
    return ctext


def _build_bot_card_json(
    text: str,
    title: Optional[str],
    *,
    card_style: str = "default",
    card_footer: str = "",
    decision_id: Optional[str] = None,
    decision_options: Optional[List[str]] = None,
    allow_custom_reply: bool = True,
    source_thread: str = "",
    progress_stage: str = "",
    progress_steps: str = "",
    actions_raw: str = "",
    chat_id: str = "",
    target_chat_id: str = "",
    target_reply_to: str = "",
    target_identity: str = "",
    collapsible_body: str = "",
    collapsible_title: str = "展开查看完整原始内容",
    collapsible_expanded: bool = False,
    topic_root: str = "",
    topic_key: str = "",
) -> str:
    card_md = richtext_md.normalize_fenced_code_blocks(text or "", _convert_card_mentions)
    clean_title = (title or "").strip()
    progress_md = _build_progress_banner(progress_stage, progress_steps)
    card_summary = _extract_card_brief_summary(text or "", clean_title)
    collapsible_panel = _build_collapsible_panel_element(
        collapsible_body,
        collapsible_title,
        expanded=collapsible_expanded,
    )
    parsed_actions = _parse_card_actions(actions_raw)
    action_elements = _build_card_action_elements(
        parsed_actions,
        source_thread=source_thread,
        chat_id=chat_id,
        card_title=clean_title,
        card_summary=card_summary,
        target_chat_id=target_chat_id,
        target_reply_to=target_reply_to,
        target_identity=target_identity,
        topic_root=topic_root,
        topic_key=topic_key,
    )
    custom_opinion_form = (
        _build_card_custom_opinion_form(
            source_thread=source_thread,
            chat_id=chat_id,
            card_title=clean_title,
            card_summary=card_summary,
            topic_root=topic_root,
            topic_key=topic_key,
        )
        if (action_elements and allow_custom_reply)
        else None
    )

    if card_style == "digest":
        digest_elements: List[Dict[str, Any]] = []
        if clean_title:
            digest_elements.append(
                {
                    "tag": "markdown",
                    "content": f"<font color='blue'>✦</font> **{clean_title}**",
                    "text_size": "heading",
                }
            )
        if progress_md:
            digest_elements.append({"tag": "markdown", "content": progress_md, "text_size": "notation"})
        intro, sections = _split_digest_sections(card_md)
        if intro:
            if sections:
                digest_elements.append(
                    {
                        "tag": "markdown",
                        "content": intro,
                        "text_size": "normal",
                    }
                )
            else:
                digest_elements.append(_build_digest_column_block(intro))
        for heading, body in sections:
            digest_elements.append(
                {
                    "tag": "markdown",
                    "content": f"<font color='grey'>{heading}</font>",
                    "text_size": "notation",
                    "margin": "6px 0px 0px 0px",
                }
            )
            digest_elements.append(_build_digest_column_block(body))
        if collapsible_panel is not None:
            digest_elements.append(collapsible_panel)
        if action_elements:
            digest_elements.extend(action_elements)
        if custom_opinion_form is not None:
            digest_elements.append(custom_opinion_form)
        clean_footer = (card_footer or "").strip()
        if clean_footer:
            digest_elements.append(
                {
                    "tag": "markdown",
                    "content": f"<font color='grey'>{clean_footer}</font>",
                    "text_size": "notation",
                    "margin": "4px 0px 0px 0px",
                }
            )
        digest_card: Dict[str, Any] = {
            "schema": "2.0",
            "config": {
                "wide_screen_mode": True,
                "update_multi": True,
            },
            "body": {
                "direction": "vertical",
                "vertical_spacing": "10px",
                "padding": "16px 16px 14px 16px",
                "elements": digest_elements,
            },
        }
        return json.dumps(digest_card, ensure_ascii=False)

    elements: List[Dict[str, Any]] = []
    if progress_md:
        elements.append({"tag": "markdown", "content": progress_md, "text_size": "notation"})
        elements.append({"tag": "hr"})
    elements.append(
        {
            "tag": "markdown",
            "content": card_md,
        }
    )
    if collapsible_panel is not None:
        elements.append(collapsible_panel)
    if action_elements:
        elements.append({"tag": "hr"})
        elements.extend(action_elements)
        if custom_opinion_form is not None:
            elements.append(custom_opinion_form)
    opts = list(decision_options or [])
    dec_id = (decision_id or "").strip()
    if dec_id and not opts:
        opts = ["批准", "暂缓", "驳回"]

    if opts:
        eff_dec_id = dec_id or f"dec_{int(time.time())}"
        elements.append({"tag": "hr"})
        # Mobile-friendly button layout:
        # - Short labels (<= 4 chars) & <= 3 buttons: equal-width single row (trisect/bisect)
        # - Longer labels or > 3 buttons: full-width stacked buttons so mobile never truncates to "..."
        use_inline_row = len(opts) <= 3 and all(len(lbl) <= 4 for lbl in opts)
        if use_inline_row:
            columns: List[Dict[str, Any]] = []
            for idx, label in enumerate(opts):
                columns.append(
                    {
                        "tag": "column",
                        "width": "weighted",
                        "weight": 1,
                        "elements": [
                            {
                                "tag": "button",
                                "text": {"tag": "plain_text", "content": label},
                                "type": _pick_decision_button_type(label, idx),
                                "width": "fill",
                                "behaviors": [
                                    {
                                        "type": "callback",
                                        "value": {
                                            "kind": "avatar_decision",
                                            "decision_id": eff_dec_id,
                                            "choice": label,
                                            "source_thread": source_thread,
                                        },
                                    }
                                ],
                            }
                        ],
                    }
                )
            elements.append(
                {
                    "tag": "column_set",
                    "flex_mode": "bisect" if len(opts) == 2 else ("trisect" if len(opts) == 3 else "none"),
                    "horizontal_spacing": "small",
                    "columns": columns,
                }
            )
        else:
            for idx, label in enumerate(opts):
                elements.append(
                    {
                        "tag": "button",
                        "text": {"tag": "plain_text", "content": label},
                        "type": _pick_decision_button_type(label, idx),
                        "width": "fill",
                        "behaviors": [
                            {
                                "type": "callback",
                                "value": {
                                    "kind": "avatar_decision",
                                    "decision_id": eff_dec_id,
                                    "choice": label,
                                    "source_thread": source_thread,
                                },
                            }
                        ],
                    }
                )
        if allow_custom_reply:
            elements.append(
                {
                    "tag": "form",
                    "name": f"decision_form_{eff_dec_id}",
                    "elements": [
                        {
                            "tag": "column_set",
                            "flex_mode": "none",
                            "horizontal_spacing": "small",
                            "columns": [
                                {
                                    "tag": "column",
                                    "width": "weighted",
                                    "weight": 4,
                                    "elements": [
                                        {
                                            "tag": "input",
                                            "name": "custom_reply",
                                            "placeholder": {
                                                "tag": "plain_text",
                                                "content": "输入自定义意见...",
                                            },
                                            "width": "fill",
                                        }
                                    ],
                                },
                                {
                                    "tag": "column",
                                    "width": "auto",
                                    "elements": [
                                        {
                                            "tag": "button",
                                            "name": "submit_custom_reply",
                                            "text": {"tag": "plain_text", "content": "提交意见"},
                                            "type": "default",
                                            "form_action_type": "submit",
                                            "behaviors": [
                                                {
                                                    "type": "callback",
                                                    "value": {
                                                        "kind": "avatar_decision_custom",
                                                        "decision_id": eff_dec_id,
                                                        "source_thread": source_thread,
                                                    },
                                                }
                                            ],
                                        }
                                    ],
                                },
                            ],
                        }
                    ],
                }
            )

    clean_footer = (card_footer or "").strip()
    if clean_footer:
        elements.append(
            {
                "tag": "markdown",
                "content": f"<font color='grey'>{clean_footer}</font>",
                "text_size": "notation",
            }
        )

    card: Dict[str, Any] = {
        "schema": "2.0",
        "config": {
            "wide_screen_mode": True,
            "update_multi": True,
        },
        "body": {
            "elements": elements,
        },
    }
    if clean_title:
        card["header"] = {
            "title": {
                "tag": "plain_text",
                "content": clean_title,
            },
            "template": _pick_card_template(clean_title),
        }
    return json.dumps(card, ensure_ascii=False)


def _should_use_bot_card(
    text: str,
    title: Optional[str],
    args: argparse.Namespace,
    *,
    is_group: bool = False,
    default_group_card: bool = True,
    effective_actions: str = "",
) -> bool:
    if getattr(args, "card_style", "default") == "digest":
        return True
    if getattr(args, "decision_id", None) or getattr(args, "decision_options", None):
        return True
    if (
        str(getattr(args, "progress_stage", "") or "").strip()
        or str(getattr(args, "actions", "") or "").strip()
        or str(effective_actions or "").strip()
        or str(getattr(args, "collapsible_text", "") or "").strip()
        or str(getattr(args, "collapsible_file", "") or "").strip()
    ):
        return True
    if args.format == "plain":
        return False
    if args.kind == "instant_ack" and not (title and title.strip()):
        return False
    if args.format == "rich":
        return True
    if is_group and default_group_card:
        return True
    return bool((title and title.strip()) or len(text) > 120 or richtext_md.has_rich_markdown(text, title))


def _patch_bot_card(
    message_id: str,
    text: str,
    title: Optional[str],
    args: argparse.Namespace,
    cfg_data: Dict[str, Any],
) -> int:
    """In-place update an existing Feishu bot interactive card (`im.messages.patch`)."""
    mid = str(message_id or "").strip()
    if not mid:
        print("Error: --update-message-id is empty.", file=sys.stderr)
        return 1
    if not _check_card_target(args, cfg_data, str(getattr(args, "actions", "") or "").strip()):
        return 1
    store_path = owner_dm_topics.resolve_store_path(cfg_data)
    existing_topic = owner_dm_topics.get_topic_record(mid, store_path=store_path)
    preserved_root = (
        str(getattr(args, "root", None) or "").strip()
        or str((existing_topic or {}).get("root_om_id") or "").strip()
    )
    if preserved_root and not preserved_root.startswith("om_"):
        preserved_root = ""
    preserved_key = owner_dm_topics.normalize_topic_key(
        str(getattr(args, "topic_key", "") or "").strip()
        or str((existing_topic or {}).get("topic_key") or "").strip()
    )
    card_json = _build_bot_card_json(
        text,
        title,
        card_style=getattr(args, "card_style", "default"),
        card_footer=getattr(args, "card_footer", ""),
        decision_id=getattr(args, "decision_id", None),
        decision_options=_parse_decision_options(getattr(args, "decision_options", None)),
        allow_custom_reply=not bool(getattr(args, "no_custom_reply", False)),
        source_thread=getattr(args, "source_thread", "") or "",
        progress_stage=getattr(args, "progress_stage", "") or "",
        progress_steps=getattr(args, "progress_steps", "") or "",
        actions_raw=getattr(args, "actions", "") or "",
        chat_id=str(getattr(args, "chat_id", "") or ""),
        target_chat_id=str(getattr(args, "target_chat_id", "") or ""),
        target_reply_to=str(getattr(args, "target_reply_to", "") or ""),
        target_identity=str(getattr(args, "target_identity", "") or ""),
        collapsible_body=_read_collapsible_body(args),
        collapsible_title=str(getattr(args, "collapsible_title", "") or "展开查看完整原始内容"),
        topic_root=preserved_root,
        topic_key=preserved_key,
    )
    req_body = json.dumps({"content": card_json}, ensure_ascii=False)
    lark_cli = _find_lark_cli()
    cmd = [
        lark_cli,
        "im",
        "messages",
        "patch",
        "--as",
        "bot",
        "--message-id",
        mid,
        "--data",
        "-",
        "--format",
        "json",
    ]
    if not args.execute:
        print(
            json.dumps(
                {
                    "ok": True,
                    "dry_run": True,
                    "mode": "bot_card_patch",
                    "message_id": mid,
                    "chat_id": str(args.chat_id),
                    "cmd": cmd,
                    "preview": card_json[:500],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    proc = subprocess.run(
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
    raw_out = (proc.stdout or "").strip()
    raw_err = (proc.stderr or "").strip()
    if proc.returncode != 0:
        if raw_out:
            print(raw_out)
        if raw_err:
            print(raw_err, file=sys.stderr)
        return proc.returncode
    print(
        json.dumps(
            {
                "ok": True,
                "mode": "bot_card_patch",
                "message_id": mid,
                "chat_id": str(args.chat_id),
                "progress_stage": getattr(args, "progress_stage", ""),
            },
            ensure_ascii=False,
        )
    )
    if not getattr(args, "no_log", False):
        pmo_cfg = cfg_data.get("pmo_collaboration") or {}
        log_path = Path(str(pmo_cfg.get("dispatch_log_file") or DEFAULT_DISPATCH_LOG)).expanduser()
        summary = (getattr(args, "summary", "") or title or text.replace("\n", " "))[:120]
        patch_rec: Dict[str, Any] = {
            "ts": datetime.now().isoformat(timespec="seconds"),
            "action": getattr(args, "kind", "card_patch") or "card_patch",
            "identity": "bot",
            "chat_id": str(args.chat_id),
            "sent_msg_id": mid,
            "mode": "bot_card_patch",
            "format": "bot_card",
            "source_thread": getattr(args, "source_thread", ""),
            "summary": summary,
            **({"human_confirmed": True} if getattr(args, "confirmed", False) else {}),
        }
        if preserved_root:
            patch_rec["topic_root_om_id"] = preserved_root
        if preserved_key:
            patch_rec["topic_key"] = preserved_key
        _append_dispatch_log(log_path, patch_rec)
    return 0


def _resolve_owner_bot_dm_topic_root(
    args: argparse.Namespace,
    db_path: Optional[Path],
) -> str:
    """Resolve the topic root message ID for an Owner Bot DM reply, or '' if main-stream."""
    if bool(getattr(args, "no_topic", False)):
        return ""
    explicit_root = str(getattr(args, "root", None) or "").strip()
    if explicit_root:
        return explicit_root
    target_mid = str(getattr(args, "reply_to", None) or getattr(args, "quote", None) or "").strip()
    if not target_mid or db_path is None:
        return ""
    msg_meta = _lookup_message(db_path, target_mid)
    if _is_p2p_topic_message(msg_meta, target_mid):
        return str((msg_meta or {}).get("root_id") or (msg_meta or {}).get("anchor") or "").strip()
    return ""


def _resolve_owner_bot_dm_topic_target(
    bot_dm: Dict[str, str],
    args: argparse.Namespace,
    cfg_data: Dict[str, Any],
    *,
    db_path: Optional[Path],
    om_cache_path: Path,
    event_topics_path: Path,
) -> Dict[str, Any]:
    """Resolve whether an Owner Bot DM send should reply inside an existing event topic or start a new one.

    Priority order:
    0. `--no-topic` -> main stream, no topic attachment.
    1. `--new-topic` -> start a fresh main-stream topic root (registering it after send).
    2. Explicit `--root <id>` -> normalize child om_id to canonical root and reply in thread.
    3. Explicit `--topic-key` / `--event-id` -> reuse active topic root if present.
    4. `--reply-to` / `--quote`:
       - 4a. Target is already inside a P2P topic (`position == -3` or `scope == 'topic'`) -> follow its root.
       - 4b. Target is a main-stream quote reply -> follow the quoted card/message's event topic when enabled.
       - 4c. Target is a normal main-stream message -> if one-off worker already has an active topic,
             attach to that task topic; otherwise start a topic right under the owner's message (`reply_in_thread`).
    5. Proactive send (no `--reply-to` / `--root`):
       - Skip auto-threading for `digest` cards, `instant_ack`, non-worker threads, and persistent
         coordinators (master / PMO / bound project lanes) so unrelated events never merge.
       - For one-off worker threads with an active topic within `thread_ttl_secs`, attach automatically.
       - Otherwise send as a fresh main-stream root and register it on success.
    """
    no_topic = bool(getattr(args, "no_topic", False))
    new_topic = bool(getattr(args, "new_topic", False))
    et_cfg = owner_dm_topics.get_event_threading_config(cfg_data)
    et_enabled = bool(et_cfg["enabled"])
    oc_chat_id = str(bot_dm.get("oc_chat_id") or "").strip()
    source_thread = str(getattr(args, "source_thread", "") or "").strip()
    topic_key = owner_dm_topics.normalize_topic_key(str(getattr(args, "topic_key", "") or ""))
    card_style = str(getattr(args, "card_style", "default") or "default").strip()
    kind = str(getattr(args, "kind", "direct_reply") or "direct_reply").strip()
    is_isolated_broadcast = card_style == "digest" or kind == "instant_ack"

    def _result(
        *,
        om_id: str = "",
        numeric_root: str = "",
        reason: str = "new_topic_root",
        resolved_key: str = "",
        unresolved_ref: str = "",
        from_om_cache: bool = False,
    ) -> Dict[str, Any]:
        return {
            "om_reply_id": om_id,
            "root_numeric_id": numeric_root,
            "reason": reason,
            "topic_key": resolved_key or topic_key,
            "unresolved_ref": unresolved_ref,
            "from_om_cache": from_om_cache,
            "should_register": not no_topic and not is_isolated_broadcast,
            "allow_bind_thread": (
                not no_topic
                and not is_isolated_broadcast
                and et_enabled
                and bool(et_cfg["auto_thread_by_source_thread"])
                and owner_dm_topics.is_auto_threadable_worker(source_thread, cfg_data)
            ),
        }

    def _resolve_ref_to_om(ref: str) -> Tuple[str, str, str, bool]:
        """Resolve numeric or `om_*` ref into `(canonical_om, numeric_root, existing_topic_key, from_om_cache)`."""
        r = str(ref or "").strip()
        if not r:
            return "", "", "", False
        if r.startswith("om_"):
            canon = owner_dm_topics.resolve_canonical_root(r, store_path=event_topics_path)
            rec = owner_dm_topics.get_topic_record(canon, store_path=event_topics_path) or {}
            return canon, str(rec.get("root_numeric_id") or ""), str(rec.get("topic_key") or ""), False
        # Numeric ID: check event topics registry first, then om-id-cache / lark-cli
        rec = owner_dm_topics.lookup_by_ref(r, chat_id=bot_dm["chat_id"], store_path=event_topics_path)
        if rec and str(rec.get("root_om_id") or "").startswith("om_"):
            return (
                str(rec["root_om_id"]),
                str(rec.get("root_numeric_id") or r),
                str(rec.get("topic_key") or ""),
                False,
            )
        if oc_chat_id and db_path is not None:
            resolved_om = _resolve_om_message_id(db_path, oc_chat_id, r, cache_path=om_cache_path)
            if resolved_om:
                canon = owner_dm_topics.resolve_canonical_root(resolved_om, store_path=event_topics_path)
                crec = owner_dm_topics.get_topic_record(canon, store_path=event_topics_path) or {}
                return canon, str(crec.get("root_numeric_id") or r), str(crec.get("topic_key") or ""), True
        return "", r, "", False

    if no_topic:
        return _result(reason="no_topic_opt_out")

    if new_topic:
        return _result(reason="explicit_new_topic")

    # Step 2: Explicit `--root`
    explicit_root = str(getattr(args, "root", None) or "").strip()
    if explicit_root:
        om_id, num_root, ex_key, from_cache = _resolve_ref_to_om(explicit_root)
        if om_id:
            return _result(
                om_id=om_id,
                numeric_root=num_root,
                reason="explicit_root",
                resolved_key=ex_key,
                from_om_cache=from_cache,
            )
        return _result(
            numeric_root=num_root,
            reason="explicit_root_unresolved",
            unresolved_ref=explicit_root,
        )

    # Step 3: Explicit `--topic-key` / `--event-id`
    if et_enabled and topic_key:
        hit = owner_dm_topics.find_by_event_key(
            topic_key,
            chat_id=bot_dm["chat_id"],
            ttl_secs=et_cfg["event_key_ttl_secs"],
            store_path=event_topics_path,
        )
        if hit and str(hit.get("root_om_id") or "").startswith("om_"):
            return _result(
                om_id=str(hit["root_om_id"]),
                numeric_root=str(hit.get("root_numeric_id") or ""),
                reason="event_key",
                resolved_key=topic_key,
            )

    # Step 4: `--reply-to` / `--quote`
    target_mid = str(getattr(args, "reply_to", None) or getattr(args, "quote", None) or "").strip()
    if target_mid:
        if target_mid.startswith("om_"):
            om_id, num_root, ex_key, from_cache = _resolve_ref_to_om(target_mid)
            if om_id:
                return _result(
                    om_id=om_id,
                    numeric_root=num_root,
                    reason="reply_to_om_topic",
                    resolved_key=ex_key,
                    from_om_cache=from_cache,
                )
        msg_meta = _lookup_message(db_path, target_mid) if db_path is not None else None
        # 4a: Target message is already inside a P2P topic
        if _is_p2p_topic_message(msg_meta, target_mid):
            topic_root_num = str((msg_meta or {}).get("root_id") or (msg_meta or {}).get("anchor") or "").strip()
            om_id, num_root, ex_key, from_cache = _resolve_ref_to_om(topic_root_num)
            if om_id:
                return _result(
                    om_id=om_id,
                    numeric_root=num_root or topic_root_num,
                    reason="p2p_topic_reply",
                    resolved_key=ex_key,
                    from_om_cache=from_cache,
                )
            return _result(
                numeric_root=topic_root_num,
                reason="p2p_topic_unresolved",
                unresolved_ref=topic_root_num,
            )

        if et_enabled and not is_isolated_broadcast:
            # 4b: Normal main-stream quote reply pointing to an earlier card/message
            quoted_ref = str((msg_meta or {}).get("parent_id") or (msg_meta or {}).get("root_id") or "").strip()
            if quoted_ref and quoted_ref != target_mid and bool(et_cfg["follow_quoted_card_topic"]):
                om_id, num_root, ex_key, from_cache = _resolve_ref_to_om(quoted_ref)
                if om_id:
                    return _result(
                        om_id=om_id,
                        numeric_root=num_root or quoted_ref,
                        reason="quoted_card_topic",
                        resolved_key=ex_key,
                        from_om_cache=from_cache,
                    )

            # 4c: Normal main-stream message:
            # - If one-off worker already has an active event topic, keep everything for this task in one topic.
            if bool(et_cfg["auto_thread_by_source_thread"]) and owner_dm_topics.is_auto_threadable_worker(
                source_thread, cfg_data
            ):
                thit = owner_dm_topics.find_by_thread(
                    source_thread,
                    cfg=cfg_data,
                    chat_id=bot_dm["chat_id"],
                    ttl_secs=et_cfg["thread_ttl_secs"],
                    store_path=event_topics_path,
                )
                if thit and str(thit.get("root_om_id") or "").startswith("om_"):
                    return _result(
                        om_id=str(thit["root_om_id"]),
                        numeric_root=str(thit.get("root_numeric_id") or ""),
                        reason="source_thread_topic",
                        resolved_key=str(thit.get("topic_key") or ""),
                    )

            # - Otherwise start a topic directly under the owner's message so Q&A + follow-ups stay grouped
            if bool(et_cfg["reply_main_msg_in_thread"]) and msg_meta is not None:
                om_id, num_root, ex_key, from_cache = _resolve_ref_to_om(target_mid)
                if om_id:
                    return _result(
                        om_id=om_id,
                        numeric_root=num_root or target_mid,
                        reason="reply_main_msg_in_thread",
                        resolved_key=ex_key,
                        from_om_cache=from_cache,
                    )

    # Step 5: Proactive send (no `--reply-to` / `--root`) for one-off worker threads
    if (
        et_enabled
        and not is_isolated_broadcast
        and bool(et_cfg["auto_thread_by_source_thread"])
        and owner_dm_topics.is_auto_threadable_worker(source_thread, cfg_data)
    ):
        thit = owner_dm_topics.find_by_thread(
            source_thread,
            cfg=cfg_data,
            chat_id=bot_dm["chat_id"],
            ttl_secs=et_cfg["thread_ttl_secs"],
            store_path=event_topics_path,
        )
        if thit and str(thit.get("root_om_id") or "").startswith("om_"):
            return _result(
                om_id=str(thit["root_om_id"]),
                numeric_root=str(thit.get("root_numeric_id") or ""),
                reason="source_thread_topic",
                resolved_key=str(thit.get("topic_key") or ""),
            )

    return _result(reason="new_topic_root")


def _send_owner_bot_dm(
    bot_dm: Dict[str, str],
    text: str,
    title: Optional[str],
    args: argparse.Namespace,
    cfg_data: Dict[str, Any],
    *,
    db_path: Optional[Path] = None,
    om_cache_path: Path = DEFAULT_OM_ID_CACHE,
    event_topics_path: Optional[Path] = None,
) -> int:
    """Deliver a real Feishu bot DM to the owner via `lark-cli --as bot` with event-level topic grouping.

    Groups related messages, interactive cards, button callbacks, and follow-up replies belonging
    to the same event/task inside one Feishu topic (`--reply-in-thread`):
    - Explicit `--root` / `--topic-key` (`--event-id`) group under one canonical event topic root.
    - Replying (`--reply-to`) to an owner main-stream message, quoted card, or P2P topic message
      automatically replies in-thread and records the topic root.
    - One-off worker threads automatically attach subsequent proactive sends within `thread_ttl_secs`
      to their active event topic; persistent coordinators (master / PMO / project lanes) never merge
      unrelated events by `source_thread`.
    - `--new-topic` starts a fresh main-stream topic root; `--no-topic` opts out completely.
    """
    explicit_actions = str(getattr(args, "actions", "") or "").strip()
    auto_actions = ""
    auto_actions_reason = ""
    if not explicit_actions:
        auto_actions, auto_actions_reason = _infer_auto_decision_actions(text, title, args, cfg_data)
    effective_actions = explicit_actions or auto_actions
    auto_actions_applied = bool(auto_actions and not explicit_actions)
    if not _check_card_target(args, cfg_data, effective_actions):
        return 1
    use_card = _should_use_bot_card(
        text, title, args, is_group=False, effective_actions=effective_actions
    )
    lark_cli = _find_lark_cli()

    has_explicit_reply_target = bool(
        str(getattr(args, "root", None) or "").strip()
        or str(getattr(args, "reply_to", None) or "").strip()
        or str(getattr(args, "quote", None) or "").strip()
    )
    has_interactive_prompt = bool(effective_actions or _has_decision(args))
    parsed_wb_actions = _parse_card_actions(effective_actions) if effective_actions else []
    if not parsed_wb_actions and _has_decision(args):
        parsed_wb_actions = [
            {"label": opt, "action": opt, "style": "primary" if idx == 0 else "default", "prompt": opt}
            for idx, opt in enumerate(_parse_decision_options(getattr(args, "decision_options", None)))
        ]

    # Hook 1: Optional pluggable `owner_bot_dm.custom_sink` (external card aggregator / desktop companion; fail-open)
    if (
        bool(getattr(args, "execute", False))
        and not has_explicit_reply_target
        and not str(getattr(args, "update_message_id", "") or "").strip()
    ):
        sink_cfg = review_workbench.get_custom_sink_config(cfg_data)
        if sink_cfg["enabled"] and (has_interactive_prompt or sink_cfg["include_notices"]):
            sink_payload: Dict[str, Any] = {
                "kind": "decision" if has_interactive_prompt else "notice",
                "is_notice": not has_interactive_prompt,
                "title": (title or "").strip(),
                "text": text,
                "actions": parsed_wb_actions,
                "decision_id": str(getattr(args, "decision_id", "") or "").strip(),
                "source_thread": str(getattr(args, "source_thread", "") or "").strip(),
                "chat_id": str(bot_dm.get("chat_id") or getattr(args, "chat_id", "") or "").strip(),
                "target_chat_id": str(getattr(args, "target_chat_id", "") or "").strip(),
                "target_reply_to": str(getattr(args, "target_reply_to", "") or "").strip(),
                "target_identity": str(getattr(args, "target_identity", "") or "").strip(),
            }
            handled, sink_res = review_workbench.invoke_custom_sink(cfg_data, sink_payload)
            if handled:
                print(json.dumps(sink_res, ensure_ascii=False))
                if not getattr(args, "no_log", False):
                    pmo_cfg = cfg_data.get("pmo_collaboration") or {}
                    log_path = Path(str(pmo_cfg.get("dispatch_log_file") or DEFAULT_DISPATCH_LOG)).expanduser()
                    summary = (getattr(args, "summary", "") or title or text.replace("\n", " "))[:120]
                    _append_dispatch_log(
                        log_path,
                        {
                            "ts": datetime.now().isoformat(timespec="seconds"),
                            "action": getattr(args, "kind", "custom_sink"),
                            "chat_id": bot_dm["chat_id"],
                            "chat_name": bot_dm["bot_name"],
                            "mode": "owner_bot_dm_custom_sink",
                            "source_thread": str(getattr(args, "source_thread", "") or ""),
                            "summary": summary,
                        },
                    )
                return 0

    # Hook 2: Native Review Mode Persistent 3-Tab Workbench Card (`interactive_cards.review_workbench`)
    wb_cfg = review_workbench.get_workbench_config(cfg_data)
    if (
        wb_cfg["enabled"]
        and not has_explicit_reply_target
        and not str(getattr(args, "update_message_id", "") or "").strip()
        and (has_interactive_prompt or wb_cfg["include_notices"])
    ):
        wb_state_path = wb_cfg["state_file"]
        allow_custom = not (
            bool(getattr(args, "no_custom_reply", False)) or bool(getattr(args, "no_custom_input", False))
        )
        if not args.execute:
            preview_state = review_workbench.load_state(wb_state_path)
            wb_res = review_workbench.sync_workbench_card(
                cfg_data,
                preview_state,
                owner_open_id=bot_dm["owner_open_id"],
                lark_cli=lark_cli,
                is_new_item=True,
                execute=False,
            )
            print(json.dumps(wb_res, ensure_ascii=False, indent=2))
            return 0

        wb_state, wb_item, wb_is_new = review_workbench.upsert_item(
            wb_state_path,
            title=(title or "").strip(),
            body=text,
            source_thread=str(getattr(args, "source_thread", "") or "").strip(),
            chat_id=str(bot_dm.get("chat_id") or getattr(args, "chat_id", "") or "").strip(),
            target_chat_id=str(getattr(args, "target_chat_id", "") or "").strip(),
            target_reply_to=str(getattr(args, "target_reply_to", "") or "").strip(),
            target_identity=str(getattr(args, "target_identity", "") or "").strip(),
            decision_id=str(getattr(args, "decision_id", "") or "").strip(),
            actions=parsed_wb_actions,
            allow_custom_reply=allow_custom,
            max_history=wb_cfg["max_history"],
        )
        wb_sync = review_workbench.sync_workbench_card(
            cfg_data,
            wb_state,
            owner_open_id=bot_dm["owner_open_id"],
            lark_cli=lark_cli,
            is_new_item=wb_is_new,
            new_item_summary=wb_item.get("title", ""),
            execute=True,
        )
        if wb_sync.get("ok"):
            wb_out: Dict[str, Any] = {
                **wb_sync,
                "chat_id": bot_dm["chat_id"],
                "chat_name": bot_dm["bot_name"],
                "owner_open_id": bot_dm["owner_open_id"],
                "item_id": wb_item.get("item_id", ""),
                "item_kind": wb_item.get("kind", ""),
                "dedup_updated": not wb_is_new,
                "msg_id": wb_sync.get("message_id", ""),
            }
            print(json.dumps(wb_out, ensure_ascii=False))
            if not getattr(args, "no_log", False):
                pmo_cfg = cfg_data.get("pmo_collaboration") or {}
                log_path = Path(str(pmo_cfg.get("dispatch_log_file") or DEFAULT_DISPATCH_LOG)).expanduser()
                summary = (getattr(args, "summary", "") or title or text.replace("\n", " "))[:120]
                _append_dispatch_log(
                    log_path,
                    {
                        "ts": datetime.now().isoformat(timespec="seconds"),
                        "action": getattr(args, "kind", "review_workbench"),
                        "chat_id": bot_dm["chat_id"],
                        "chat_name": bot_dm["bot_name"],
                        "sent_msg_id": wb_sync.get("message_id", ""),
                        "mode": wb_sync.get("mode", "review_workbench"),
                        "format": "bot_card",
                        "source_thread": str(getattr(args, "source_thread", "") or ""),
                        "item_id": wb_item.get("item_id", ""),
                        "has_actions": True,
                        "summary": summary,
                    },
                )
            return 0
        print(
            f"WARN feishu_reply: review_workbench sync failed ({wb_sync.get('error', '')}); "
            "falling back to standalone owner_bot_dm card",
            file=sys.stderr,
        )

    # Hook 3: Standalone active decision card dedup by `(chat_id, source_thread)` (non-workbench mode)
    src_thread_dedup = str(getattr(args, "source_thread", "") or "").strip()
    if (
        use_card
        and has_interactive_prompt
        and not has_explicit_reply_target
        and not bool(getattr(args, "new_topic", False))
        and not str(getattr(args, "update_message_id", "") or "").strip()
        and src_thread_dedup
    ):
        active_rec = review_workbench.lookup_active_decision_card(
            cfg_data,
            bot_dm["chat_id"],
            src_thread_dedup,
        )
        if active_rec and str(active_rec.get("message_id") or "").startswith("om_"):
            prev_actions = getattr(args, "actions", "")
            try:
                if not prev_actions and effective_actions:
                    args.actions = effective_actions
                rc_dedup = _patch_bot_card(
                    str(active_rec["message_id"]),
                    text,
                    title,
                    args,
                    cfg_data,
                )
            finally:
                args.actions = prev_actions
            if rc_dedup == 0:
                if args.execute:
                    review_workbench.record_active_decision_card(
                        cfg_data,
                        bot_dm["chat_id"],
                        src_thread_dedup,
                        str(active_rec["message_id"]),
                        decision_id=str(getattr(args, "decision_id", "") or ""),
                    )
                return 0

    has_thread_hint = bool(
        not bool(getattr(args, "no_topic", False))
        and (
            str(getattr(args, "root", None) or "").strip()
            or str(getattr(args, "reply_to", None) or "").strip()
            or str(getattr(args, "quote", None) or "").strip()
        )
    )
    eff_db_path = db_path
    if has_thread_hint and eff_db_path is None:
        try:
            eff_db_path = larkx_watch.EnvConfig().db_path
        except Exception:
            eff_db_path = None

    fallback_store_dir = None
    if om_cache_path != DEFAULT_OM_ID_CACHE:
        fallback_store_dir = om_cache_path.parent
    elif db_path is not None:
        fallback_store_dir = db_path.parent
    eff_topics_path = owner_dm_topics.resolve_store_path(
        cfg_data,
        explicit_path=event_topics_path,
        fallback_dir=fallback_store_dir,
    )

    topic_plan = _resolve_owner_bot_dm_topic_target(
        bot_dm,
        args,
        cfg_data,
        db_path=eff_db_path,
        om_cache_path=om_cache_path,
        event_topics_path=eff_topics_path,
    )
    oc_chat_id = str(bot_dm.get("oc_chat_id") or "").strip()
    om_reply_id = str(topic_plan.get("om_reply_id") or "").strip()
    topic_root_num = str(topic_plan.get("root_numeric_id") or "").strip()
    topic_reason = str(topic_plan.get("reason") or "new_topic_root").strip()
    effective_topic_key = str(topic_plan.get("topic_key") or "").strip()
    unresolved_ref = str(topic_plan.get("unresolved_ref") or "").strip()
    explicit_root_arg = str(getattr(args, "root", None) or "").strip()
    topic_root_display = topic_root_num or (om_reply_id if om_reply_id else unresolved_ref)

    # Preserve fail-closed owner_bot_dm ownership guard for threading targets
    unverified_target = False
    if om_reply_id or topic_reason in ("explicit_root_unresolved", "p2p_topic_unresolved"):
        perms = cfg_data.get("permissions") if isinstance(cfg_data, dict) and isinstance(cfg_data.get("permissions"), dict) else {}
        ir_owner = identity_policy.get_identity_routing_config(cfg_data)
        button_only_owner = identity_policy.is_any_card_button_only_mode(cfg_data)
        bypass_via_legacy_auto = (not ir_owner["enabled"]) and (perms.get("auto_reply_feishu") is True)
        strict_root_check = bool(
            getattr(args, "execute", False)
            and not bypass_via_legacy_auto
            and (not getattr(args, "confirmed", False) or button_only_owner)
        )
        owner_chats = _configured_owner_bot_dm_chat_ids(cfg_data)
        if str(bot_dm.get("chat_id") or "").strip():
            owner_chats.add(str(bot_dm["chat_id"]).strip())
        if oc_chat_id:
            owner_chats.add(oc_chat_id)

        check_target = explicit_root_arg or topic_root_num or om_reply_id or unresolved_ref
        root_verified = False
        for cand_check in (explicit_root_arg, topic_root_num, om_reply_id):
            if cand_check and _is_known_owner_dm_message_id(cfg_data, cand_check, db_path=eff_db_path):
                root_verified = True
                break
        if not root_verified and om_reply_id:
            trec = owner_dm_topics.get_topic_record(om_reply_id, store_path=eff_topics_path)
            if isinstance(trec, dict):
                trec_cid = str(trec.get("chat_id") or "").strip()
                if trec_cid and trec_cid in owner_chats:
                    root_verified = True
        if not root_verified:
            unverified_target = True

        if strict_root_check and not root_verified:
            aborted_code = "button_approval_required" if button_only_owner else "confirmation_required"
            reason_code = (
                "unverified_owner_dm_topic_root_button_only"
                if (button_only_owner and getattr(args, "confirmed", False))
                else "unverified_owner_dm_topic_root"
            )
            payload = {
                "ok": False,
                "aborted": aborted_code,
                "reason": reason_code,
                "chat_id": str(bot_dm.get("chat_id") or getattr(args, "chat_id", "")),
                "root_id": check_target,
                "reply_flow": str(perms.get("reply_flow") or "confirm_before_send"),
                "hint": (
                    "Refused to thread into an unverified --root message_id via owner_bot_dm (which could deliver "
                    "into an external topic). Omit --root to send to the owner DM main stream, or verify the root "
                    "belongs to owner_bot_dm."
                ),
            }
            print(json.dumps(payload, ensure_ascii=False))
            print(
                f"BLOCKED feishu_reply: unverified --root={check_target} on owner_bot_dm; "
                "refusing to thread without verified owner_bot_dm ownership.",
                file=sys.stderr,
            )
            return 3

        # Also reject if om-id-cache mapped to an om_* explicitly recorded under a non-owner chat
        if strict_root_check and om_reply_id and bool(topic_plan.get("from_om_cache")):
            if not _is_known_owner_dm_message_id(cfg_data, om_reply_id, db_path=eff_db_path):
                pmo_cfg = cfg_data.get("pmo_collaboration") if isinstance(cfg_data, dict) else {}
                log_path = Path(str((pmo_cfg or {}).get("dispatch_log_file") or DEFAULT_DISPATCH_LOG)).expanduser()
                if log_path.is_file():
                    try:
                        for raw_ln in reversed(log_path.read_text(encoding="utf-8", errors="ignore").splitlines()):
                            if om_reply_id not in raw_ln:
                                continue
                            rec = json.loads(raw_ln)
                            if not isinstance(rec, dict) or str(rec.get("mode") or "") == "bot_card_patch":
                                continue
                            if str(rec.get("sent_msg_id") or "").strip() == om_reply_id:
                                rcid = str(rec.get("chat_id") or "").strip()
                                roc = str(rec.get("oc_chat_id") or "").strip()
                                if rcid not in owner_chats and roc not in owner_chats and not str(rec.get("mode") or "").startswith("owner_bot_dm"):
                                    print(
                                        json.dumps(
                                            {
                                                "ok": False,
                                                "aborted": "confirmation_required",
                                                "reason": "mismatched_owner_dm_om_cache",
                                                "chat_id": str(bot_dm.get("chat_id") or ""),
                                                "root_id": check_target,
                                                "om_reply_to": om_reply_id,
                                            },
                                            ensure_ascii=False,
                                        )
                                    )
                                    return 3
                                break
                    except Exception:
                        pass

    if unresolved_ref and not om_reply_id:
        print(
            f"WARN feishu_reply: could not resolve om_message_id for P2P topic root {unresolved_ref} "
            f"in owner_bot_dm ({oc_chat_id or bot_dm['chat_id']}); falling back to normal bot DM send",
            file=sys.stderr,
        )

    reply_in_thread = bool(om_reply_id)
    if reply_in_thread:
        base_cmd = [
            lark_cli,
            "im",
            "+messages-reply",
            "--as",
            "bot",
            "--message-id",
            om_reply_id,
            "--reply-in-thread",
        ]
        mode_name = "owner_bot_dm_topic_reply"
    else:
        base_cmd = [
            lark_cli,
            "im",
            "+messages-send",
            "--as",
            "bot",
            "--user-id",
            bot_dm["owner_open_id"],
        ]
        mode_name = "owner_bot_dm"

    send_base_cmd = [
        lark_cli,
        "im",
        "+messages-send",
        "--as",
        "bot",
        "--user-id",
        bot_dm["owner_open_id"],
    ]

    if use_card:
        payload = _build_bot_card_json(
            text,
            title,
            card_style=getattr(args, "card_style", "default"),
            card_footer=getattr(args, "card_footer", ""),
            decision_id=getattr(args, "decision_id", None),
            decision_options=_parse_decision_options(getattr(args, "decision_options", None)),
            allow_custom_reply=not (
                bool(getattr(args, "no_custom_reply", False)) or bool(getattr(args, "no_custom_input", False))
            ),
            source_thread=getattr(args, "source_thread", "") or "",
            progress_stage=getattr(args, "progress_stage", "") or "",
            progress_steps=getattr(args, "progress_steps", "") or "",
            actions_raw=effective_actions,
            chat_id=str(getattr(args, "chat_id", "") or ""),
            target_chat_id=str(getattr(args, "target_chat_id", "") or ""),
            target_reply_to=str(getattr(args, "target_reply_to", "") or ""),
            target_identity=str(getattr(args, "target_identity", "") or ""),
            collapsible_body=_read_collapsible_body(args),
            collapsible_title=str(getattr(args, "collapsible_title", "") or "展开查看完整原始内容"),
            topic_root=om_reply_id if reply_in_thread else "",
            topic_key=effective_topic_key,
        )
        fmt_name = "bot_card"
        cmd = [*base_cmd, "--msg-type", "interactive", "--content", "-", "--format", "json"]
    else:
        payload = text if args.format == "plain" else richtext_md.normalize_fenced_code_blocks(text)
        if title and title.strip() and not payload.lstrip().startswith("#"):
            payload = f"### {title.strip()}\n\n{payload}"
        fmt_name = "bot_markdown"
        cmd = [*base_cmd, "--markdown", "-", "--format", "json"]

    if not args.execute:
        dry_out: Dict[str, Any] = {
            "ok": True,
            "dry_run": True,
            "mode": mode_name,
            "format": fmt_name,
            "chat_id": bot_dm["chat_id"],
            "chat_name": bot_dm["bot_name"],
            "owner_open_id": bot_dm["owner_open_id"],
            "topic_reason": topic_reason,
            "cmd": cmd,
            "preview": payload[:400],
        }
        if effective_topic_key:
            dry_out["topic_key"] = effective_topic_key
        if effective_actions:
            dry_out["has_actions"] = True
            if auto_actions_applied:
                dry_out["auto_actions"] = True
                dry_out["auto_actions_reason"] = auto_actions_reason
        if reply_in_thread:
            dry_out["reply_in_thread"] = True
            dry_out["root_id"] = topic_root_display
            dry_out["om_reply_to"] = om_reply_id
            dry_out["topic_root_om_id"] = om_reply_id
            if oc_chat_id:
                dry_out["oc_chat_id"] = oc_chat_id
        print(json.dumps(dry_out, ensure_ascii=False, indent=2))
        return 0

    proc = subprocess.run(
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
    # Fallback 1: if interactive card fails, retry with --markdown (staying inside the topic if applicable)
    if proc.returncode != 0 and use_card:
        fb_md = richtext_md.normalize_fenced_code_blocks(text)
        if title and title.strip() and not fb_md.lstrip().startswith("#"):
            fb_md = f"### {title.strip()}\n\n{fb_md}"
        fb_cmd = [*base_cmd, "--markdown", "-", "--format", "json"]
        proc = subprocess.run(
            fb_cmd,
            input=fb_md,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=platform_compat.utf8_env(),
            timeout=40,
            **platform_compat.subprocess_hidden_kwargs(),
        )
        fmt_name = "bot_markdown_fallback"

    # Fallback 2: if in-thread reply itself failed (e.g. deleted root message), fall back to main DM stream
    broken_root_om = ""
    if proc.returncode != 0 and reply_in_thread:
        broken_root_om = om_reply_id
        print(
            f"WARN feishu_reply: owner_bot_dm in-thread reply to {om_reply_id} failed "
            f"(rc={proc.returncode}); falling back to main DM stream",
            file=sys.stderr,
        )
        if use_card:
            fb_payload = _build_bot_card_json(
                text,
                title,
                card_style=getattr(args, "card_style", "default"),
                card_footer=getattr(args, "card_footer", ""),
                decision_id=getattr(args, "decision_id", None),
                decision_options=_parse_decision_options(getattr(args, "decision_options", None)),
                allow_custom_reply=not (
                    bool(getattr(args, "no_custom_reply", False)) or bool(getattr(args, "no_custom_input", False))
                ),
                source_thread=getattr(args, "source_thread", "") or "",
                progress_stage=getattr(args, "progress_stage", "") or "",
                progress_steps=getattr(args, "progress_steps", "") or "",
                actions_raw=effective_actions,
                chat_id=str(getattr(args, "chat_id", "") or ""),
                target_chat_id=str(getattr(args, "target_chat_id", "") or ""),
                target_reply_to=str(getattr(args, "target_reply_to", "") or ""),
                target_identity=str(getattr(args, "target_identity", "") or ""),
                collapsible_body=_read_collapsible_body(args),
                collapsible_title=str(getattr(args, "collapsible_title", "") or "展开查看完整原始内容"),
                topic_root="",
                topic_key=effective_topic_key,
            )
            fb_send_cmd = [*send_base_cmd, "--msg-type", "interactive", "--content", "-", "--format", "json"]
            proc = subprocess.run(
                fb_send_cmd,
                input=fb_payload,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=platform_compat.utf8_env(),
                timeout=40,
                **platform_compat.subprocess_hidden_kwargs(),
            )
            fmt_name = "bot_card"
            if proc.returncode != 0:
                fb_md = richtext_md.normalize_fenced_code_blocks(text)
                if title and title.strip() and not fb_md.lstrip().startswith("#"):
                    fb_md = f"### {title.strip()}\n\n{fb_md}"
                proc = subprocess.run(
                    [*send_base_cmd, "--markdown", "-", "--format", "json"],
                    input=fb_md,
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    env=platform_compat.utf8_env(),
                    timeout=40,
                    **platform_compat.subprocess_hidden_kwargs(),
                )
                fmt_name = "bot_markdown_fallback"
        else:
            proc = subprocess.run(
                [*send_base_cmd, "--markdown", "-", "--format", "json"],
                input=payload,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=platform_compat.utf8_env(),
                timeout=40,
                **platform_compat.subprocess_hidden_kwargs(),
            )
        mode_name = "owner_bot_dm+topic_fallback"
        reply_in_thread = False

    raw_out = (proc.stdout or "").strip()
    raw_err = (proc.stderr or "").strip()
    if proc.returncode != 0:
        if raw_out:
            print(raw_out)
        if raw_err:
            print(raw_err, file=sys.stderr)
        return proc.returncode

    sent_msg_id = ""
    try:
        parsed = json.loads(raw_out)
        data = parsed.get("data") if isinstance(parsed, dict) else {}
        if isinstance(data, dict):
            sent_msg_id = str(data.get("message_id") or data.get("msg_id") or "")
    except Exception:
        pass

    effective_root_om = om_reply_id if reply_in_thread else sent_msg_id
    should_register_topic = bool(topic_plan.get("should_register")) and not (reply_in_thread and unverified_target)
    if should_register_topic and effective_root_om.startswith("om_"):
        if broken_root_om and sent_msg_id.startswith("om_"):
            owner_dm_topics.replace_broken_root(
                broken_root_om,
                sent_msg_id,
                source_thread=str(getattr(args, "source_thread", "") or ""),
                topic_key=effective_topic_key,
                chat_id=bot_dm["chat_id"],
                title=(title or text.replace("\n", " "))[:100],
                cfg=cfg_data,
                store_path=eff_topics_path,
            )
        else:
            owner_dm_topics.record_topic_message(
                root_om_id=effective_root_om,
                sent_msg_id=sent_msg_id,
                root_numeric_id=topic_root_num if reply_in_thread else "",
                chat_id=bot_dm["chat_id"],
                source_thread=str(getattr(args, "source_thread", "") or ""),
                topic_key=effective_topic_key,
                title=(title or text.replace("\n", " "))[:100],
                cfg=cfg_data,
                store_path=eff_topics_path,
                allow_bind_thread=bool(topic_plan.get("allow_bind_thread")),
            )
        if reply_in_thread and topic_root_num and effective_root_om.startswith("om_"):
            _cache_om_id(om_cache_path, topic_root_num, effective_root_om)

    if sent_msg_id and use_card and has_interactive_prompt and not reply_in_thread and src_thread_dedup:
        review_workbench.record_active_decision_card(
            cfg_data,
            bot_dm["chat_id"],
            src_thread_dedup,
            sent_msg_id,
            decision_id=str(getattr(args, "decision_id", "") or ""),
        )

    live_out: Dict[str, Any] = {
        "ok": True,
        "mode": mode_name,
        "format": fmt_name,
        "chat_id": bot_dm["chat_id"],
        "chat_name": bot_dm["bot_name"],
        "owner_open_id": bot_dm["owner_open_id"],
        "msg_id": sent_msg_id,
        "topic_reason": topic_reason,
    }
    if effective_root_om.startswith("om_") and topic_plan.get("should_register"):
        live_out["topic_root_om_id"] = effective_root_om
    if effective_topic_key:
        live_out["topic_key"] = effective_topic_key
    if effective_actions:
        live_out["has_actions"] = True
        if auto_actions_applied:
            live_out["auto_actions"] = True
            live_out["auto_actions_reason"] = auto_actions_reason
    if reply_in_thread:
        live_out["reply_in_thread"] = True
        live_out["root_id"] = topic_root_display
        live_out["om_reply_to"] = om_reply_id
        if oc_chat_id:
            live_out["oc_chat_id"] = oc_chat_id
    print(json.dumps(live_out, ensure_ascii=False))
    if not args.no_log:
        pmo_cfg = cfg_data.get("pmo_collaboration") or {}
        log_path = Path(str(pmo_cfg.get("dispatch_log_file") or DEFAULT_DISPATCH_LOG)).expanduser()
        summary = (args.summary or args.title or text.replace("\n", " "))[:120]
        log_rec: Dict[str, Any] = {
            "ts": datetime.now().isoformat(timespec="seconds"),
            "action": args.kind,
            "chat_id": bot_dm["chat_id"],
            "chat_name": bot_dm["bot_name"],
            "reply_to": str(args.reply_to or args.quote or ""),
            "root_id": topic_root_display if reply_in_thread else "",
            "sent_msg_id": sent_msg_id,
            "mode": mode_name,
            "format": fmt_name,
            "source_thread": args.source_thread,
            "summary": summary,
            "topic_reason": topic_reason,
            **_extra_dispatch_audit_fields(args),
        }
        if effective_root_om.startswith("om_") and topic_plan.get("should_register"):
            log_rec["topic_root_om_id"] = effective_root_om
        if effective_topic_key:
            log_rec["topic_key"] = effective_topic_key
        if effective_actions or _has_decision(args):
            log_rec["has_actions"] = True
            if title and title.strip():
                log_rec["card_title"] = title.strip()[:100]
            brief = _extract_card_brief_summary(text, title, max_chars=360)
            if brief:
                log_rec["card_brief"] = brief
            full_body = (text or "").strip()
            if full_body:
                log_rec["card_body"] = full_body[:20000]
            if auto_actions_applied:
                log_rec["auto_actions"] = True
                log_rec["auto_actions_reason"] = auto_actions_reason
        if reply_in_thread:
            log_rec["om_reply_to"] = om_reply_id
            if oc_chat_id:
                log_rec["oc_chat_id"] = oc_chat_id
            if unverified_target:
                log_rec["unverified_target"] = True
        _append_dispatch_log(log_path, log_rec)
    return 0


def _load_json_safe(path: Path) -> Dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_json_atomic(path: Path, data: Dict[str, Any]) -> None:
    platform_compat.atomic_write_text(
        path, json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    )


def _resolve_bot_group_oc_chat_id(
    cfg_data: Dict[str, Any],
    chat_id: str,
    chat_name: str,
    cache_path: Path = DEFAULT_BOT_CHATS_CACHE,
) -> str:
    """Resolve numeric group `chat_id` to `oc_xxx` ONLY if the configured bot is a member of that group."""
    cid = str(chat_id or "").strip()
    if cid.startswith("oc_"):
        return cid
    bot_info = decision_gate.get_bot_identity(cfg_data)
    known_map = bot_info["group_oc_chat_ids"]
    if cid in known_map:
        return known_map[cid]

    cname = (chat_name or "").strip()
    if not cname:
        return ""

    now_ts = int(time.time())
    cache = _load_json_safe(cache_path)
    if int(cache.get("updated_ts") or 0) + BOT_CHATS_CACHE_TTL_SECS >= now_ts:
        by_name = cache.get("by_name") if isinstance(cache.get("by_name"), dict) else {}
        if cname in by_name:
            return str(by_name[cname] or "")
        return ""

    # Refresh bot chat membership list via lark-cli
    lark_cli = _find_lark_cli()
    try:
        proc = subprocess.run(
            [lark_cli, "im", "+chat-list", "--as", "bot", "--page-size", "100", "--format", "json"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=platform_compat.utf8_env(),
            timeout=20,
            **platform_compat.subprocess_hidden_kwargs(),
        )
        if proc.returncode != 0:
            return ""
        data = json.loads(proc.stdout)
        chats = ((data.get("data") or {}).get("chats") or []) if isinstance(data, dict) else []
        by_name: Dict[str, str] = {}
        for ch in chats:
            if not isinstance(ch, dict):
                continue
            n = str(ch.get("name") or "").strip()
            oc = str(ch.get("chat_id") or "").strip()
            if n and oc.startswith("oc_"):
                by_name[n] = oc
        try:
            _save_json_atomic(cache_path, {"updated_ts": now_ts, "by_name": by_name})
        except OSError:
            pass  # A cache write failure does not undo the successful membership lookup.
        return str(by_name.get(cname) or "")
    except Exception:
        return ""


def _topic_has_bot_activity(
    db_path: Path,
    chat_id: str,
    topic_root: str,
    bot_info: Dict[str, Any],
) -> Tuple[bool, str]:
    """Return (True, reason) if topic_root mentioned @bot or bot already replied in this topic."""
    if not db_path.is_file() or not chat_id or not topic_root:
        return False, ""
    bot_ids = bot_info["bot_numeric_ids"]
    bot_names = bot_info["bot_names"]
    bot_mentions = bot_info["bot_mention_names"]
    con = sqlite3.connect(platform_compat.sqlite_ro_uri(db_path), uri=True, timeout=3.0)
    con.row_factory = sqlite3.Row
    try:
        rows = con.execute(
            """
            SELECT msg_id, sender_id, sender_name, content
            FROM messages
            WHERE chat_id = ? AND (msg_id = ? OR root_id = ? OR anchor = ?)
            ORDER BY id ASC
            LIMIT 80
            """,
            (str(chat_id), str(topic_root), str(topic_root), str(topic_root)),
        ).fetchall()
        saw_mention = False
        for r in rows:
            sid = str(r["sender_id"] or "").strip()
            sname = str(r["sender_name"] or "").strip()
            if (sid and sid in bot_ids) or (sname and sname in bot_names):
                return True, "bot_active_in_topic"
            txt = str(r["content"] or "")
            if any(nm and f"@{nm}" in txt for nm in bot_mentions):
                saw_mention = True
        if saw_mention:
            return True, "topic_root_bot_mention"
        return False, ""
    except Exception:
        return False, ""
    finally:
        con.close()


def _resolve_group_bot_reply(
    cfg_data: Dict[str, Any],
    db_path: Path,
    chat_id: str,
    reply_to: Optional[str],
    resolved: Dict[str, Any],
    as_mode: str,
    bot_chats_cache: Path = DEFAULT_BOT_CHATS_CACHE,
) -> Optional[Dict[str, Any]]:
    """Decide whether a group reply should be sent as bot via `lark-cli im +messages-reply --as bot`."""
    if as_mode == "user":
        return None

    cid = str(chat_id or "").strip()
    bot_info = decision_gate.get_bot_identity(cfg_data)
    force_topic_ids = _get_force_topic_chat_ids(cfg_data)
    is_group = (
        int(resolved.get("chat_type") or 0) in (2, 3)
        or cid in force_topic_ids
        or cid in bot_info["group_oc_chat_ids"]
    )
    if not is_group:
        return None

    oc_chat_id = _resolve_bot_group_oc_chat_id(
        cfg_data, cid, str(resolved.get("chat_name") or ""), cache_path=bot_chats_cache
    )
    if not oc_chat_id:
        if as_mode == "bot":
            return {
                "error": "BOT_NOT_IN_CHAT",
                "chat_id": cid,
                "chat_name": str(resolved.get("chat_name") or ""),
                "bot_name": bot_info["bot_name"],
            }
        return None

    reason = ""
    owner_priority_override = False
    bi = cfg_data.get("bot_identity") if isinstance(cfg_data.get("bot_identity"), dict) else {}
    bot_mentions = bot_info["bot_mention_names"]
    listener_mentions = [
        str(x) for x in ((cfg_data.get("listener") or {}).get("mention_names") or []) if str(x).strip()
    ]
    ir = identity_policy.get_identity_routing_config(cfg_data)
    rm = _lookup_message(db_path, str(reply_to)) if reply_to else None
    m_info = (
        identity_policy.classify_mentions(str(rm.get("content") or ""), listener_mentions, bot_mentions, cfg=cfg_data)
        if rm
        else None
    )

    if as_mode == "bot":
        reason = "explicit_as_bot"
        if ir["enabled"] and m_info is not None:
            if (m_info["mention_target"] == "both" and m_info["preferred_identity"] == "user") or (
                m_info["mention_target"] == "owner"
            ):
                owner_priority_override = True
    else:
        auto_on_mention = bool(bi.get("auto_reply_as_bot_on_mention", True))
        auto_in_bot_topics = bool(bi.get("auto_reply_as_bot_in_bot_topics", True))

        if m_info is not None:
            if m_info["mention_target"] == "both" and m_info["preferred_identity"] == "user":
                return None
            if ir["enabled"] and m_info["mention_target"] == "owner":
                return None
            if auto_on_mention and m_info["has_bot_mention"]:
                reason = "reply_to_bot_mention"

        if not reason and auto_in_bot_topics:
            topic_root = str(resolved.get("root") or reply_to or resolved.get("quote") or "").strip()
            if topic_root:
                has_bot, trea = _topic_has_bot_activity(db_path, cid, topic_root, bot_info)
                if has_bot:
                    reason = trea

        if not reason:
            return None

    reply_in_thread = bool(resolved.get("root"))
    target_numeric_id = str(resolved.get("root") or reply_to or resolved.get("quote") or "").strip()
    return {
        "oc_chat_id": oc_chat_id,
        "bot_name": bot_info["bot_name"],
        "reason": reason,
        "reply_in_thread": reply_in_thread,
        "target_numeric_id": target_numeric_id,
        "owner_priority_override": owner_priority_override,
    }


def _match_om_id_in_messages(
    messages: List[Dict[str, Any]],
    position: int,
    content_snippet: str,
) -> str:
    if position > 0:
        pos_s = str(position)
        for m in messages:
            if str(m.get("message_position") or "") == pos_s:
                mid = str(m.get("message_id") or "")
                if mid.startswith("om_"):
                    return mid
    needle = (content_snippet or "").replace("[富文本]", "").strip()[:24]
    if needle:
        for m in messages:
            if needle in str(m.get("content") or ""):
                mid = str(m.get("message_id") or "")
                if mid.startswith("om_"):
                    return mid
    return ""


def _bot_message_content(raw: Any) -> str:
    """Flatten text, localized posts and cards, keeping opaque content as-is."""
    if isinstance(raw, str):
        try:
            value = json.loads(raw)
        except ValueError:
            return raw
    else:
        value = raw

    def render(node: Any) -> str:
        if isinstance(node, str):
            return node
        if isinstance(node, list):
            # A post contains rows of inline fragments (including links).
            sep = "\n" if node and isinstance(node[0], list) else ""
            return sep.join(render(part) for part in node)
        if isinstance(node, dict):
            return "".join(
                render(v)
                for k, v in node.items()
                if k in ("text", "title", "content", "elements", "user_name")
                or isinstance(v, (list, dict))
            )
        return ""

    return render(value) or str(raw or "")


def _parse_bot_message_page(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    if payload.get("ok") is False or str(payload.get("code", 0)) != "0":
        raise ValueError("message list request failed")
    data = payload["data"]
    if isinstance(data.get("messages"), list):
        return data["messages"]  # Already normalized by the CLI.
    items = data["items"]
    if not isinstance(items, list):
        raise ValueError("invalid message list")
    messages: List[Dict[str, Any]] = []
    for item in items:
        if not item.get("message_id"):
            raise ValueError("missing message ID")
        raw = (item.get("body") or {}).get("content", item.get("content", ""))
        messages.append({
            "message_id": item["message_id"],
            "message_position": item.get("message_position"),
            "create_time": item.get("create_time"),
            "content": _bot_message_content(raw),
        })
    return messages


def _query_bot_chat_messages(
    oc_chat_id: str,
    page_size: int = 30,
    start_iso: Optional[str] = None,
    end_iso: Optional[str] = None,
) -> List[Dict[str, Any]]:
    lark_cli = _find_lark_cli()
    page_size = max(5, min(page_size, 50))
    # Prefer the lightweight native im/v1/messages endpoint to avoid the shortcut's
    # extra calls for sender details and thread expansion.
    try:
        params: Dict[str, Any] = {
            "container_id_type": "chat",
            "container_id": oc_chat_id,
            "sort_type": "ByCreateTimeDesc",
            "page_size": page_size,
        }
        for key, iso in (("start_time", start_iso), ("end_time", end_iso)):
            if iso:
                params[key] = str(int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()))
        cmd = [
            lark_cli,
            "api",
            "GET",
            "/open-apis/im/v1/messages",
            "--as",
            "bot",
            "--params",
            json.dumps(params),
        ]
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=platform_compat.utf8_env(),
            timeout=8,
            **platform_compat.subprocess_hidden_kwargs(),
        )
        if proc.returncode == 0:
            return _parse_bot_message_page(json.loads(proc.stdout))
    except subprocess.TimeoutExpired:
        return []  # Network stall/outage: fail fast instead of doubling timeout on legacy fallback.
    except Exception:
        pass  # Older CLI, invalid time window or malformed response: use the original shortcut.

    cmd = [
        lark_cli,
        "im",
        "+chat-messages-list",
        "--chat-id",
        oc_chat_id,
        "--as",
        "bot",
        "--no-reactions",
        "--page-size",
        str(page_size),
        "--format",
        "json",
    ]
    if start_iso:
        cmd.extend(["--start", start_iso])
    if end_iso:
        cmd.extend(["--end", end_iso])
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=platform_compat.utf8_env(),
            timeout=15,
            **platform_compat.subprocess_hidden_kwargs(),
        )
        if proc.returncode != 0:
            return []
        data = json.loads(proc.stdout)
        return list(((data.get("data") or {}).get("messages") or [])) if isinstance(data, dict) else []
    except Exception:
        return []


def _cache_om_ids_batch(cache_path: Path, pairs: Dict[str, str]) -> int:
    valid = {str(k): v for k, v in pairs.items() if k and isinstance(v, str) and v.startswith("om_")}
    if not valid:
        return 0
    try:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = cache_path.with_suffix(".lock")
        with open(lock_path, "a+", encoding="utf-8") as lf:
            with platform_compat.file_lock(lf, exclusive=True):
                try:
                    data = json.loads(cache_path.read_text(encoding="utf-8"))
                except FileNotFoundError:
                    data = {"map": {}}
                if not isinstance(data, dict) or not isinstance(data.get("map"), dict):
                    return 0
                mapping = data["map"]
                mapping.update(valid)
                if len(mapping) > 2000:
                    keys = list(mapping.keys())[-1500:]
                    mapping = {k: mapping[k] for k in keys}
                _save_json_atomic(cache_path, {"map": mapping, "updated_ts": int(time.time())})
        return len(valid.keys() & mapping.keys())
    except Exception:
        return 0


def _cache_om_id(cache_path: Path, numeric_id: str, om_id: str) -> None:
    if numeric_id and om_id.startswith("om_"):
        _cache_om_ids_batch(cache_path, {str(numeric_id): om_id})


def _normalize_epoch_secs(raw: Any) -> Optional[int]:
    """Normalize epoch seconds/milliseconds or ISO-8601 string to integer Unix seconds."""
    if raw is None or isinstance(raw, bool):
        return None
    s = str(raw).strip()
    if not s:
        return None
    if s.isdecimal():
        val = int(s)
        return val // 1000 if val > 10_000_000_000 else val
    try:
        return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def _page_om_ids(db_path: Path, chat_id: str, messages: List[Dict[str, Any]]) -> Dict[str, str]:
    """Map only positive, chat-local positions with create_time cross-check to prevent cross-chat poisoning."""
    if not chat_id or not db_path:
        return {}
    try:
        if not db_path.is_file():
            return {}
        by_position: Dict[int, Tuple[str, Optional[int]]] = {}
        for msg in messages:
            pos = str(msg.get("message_position") or "")
            mid = str(msg.get("message_id") or "")
            if pos.isdecimal() and int(pos) > 0 and mid.startswith("om_"):
                by_position[int(pos)] = (mid, _normalize_epoch_secs(msg.get("create_time")))
        if not by_position:
            return {}
        placeholders = ",".join("?" for _ in by_position)
        con = sqlite3.connect(platform_compat.sqlite_ro_uri(db_path), uri=True, timeout=0.25)
        try:
            rows = con.execute(
                f"SELECT msg_id, position, create_time FROM messages WHERE chat_id = ? AND position IN ({placeholders})",
                (chat_id, *by_position),
            )
            matched: Dict[str, str] = {}
            for mid, pos, db_ct in rows:
                if not str(mid).isdecimal():
                    continue
                om_id, api_ts = by_position[int(pos)]
                db_ts = _normalize_epoch_secs(db_ct)
                if api_ts is not None and db_ts is not None and abs(api_ts - db_ts) > 10:
                    continue  # Cross-chat/stale position collision guard
                matched[str(mid)] = om_id
            return matched
        finally:
            con.close()
    except (sqlite3.Error, OSError, ValueError, OverflowError, TypeError):
        return {}


def _resolve_om_message_id(
    db_path: Path,
    oc_chat_id: str,
    target_numeric_id: str,
    cache_path: Path = DEFAULT_OM_ID_CACHE,
) -> str:
    tid = str(target_numeric_id or "").strip()
    if not tid:
        return ""
    if tid.startswith("om_"):
        return tid

    # 1. Fast path: local cache
    cache = _load_json_safe(cache_path)
    mapping = cache.get("map") if isinstance(cache.get("map"), dict) else {}
    cached = str(mapping.get(tid) or "")
    if cached.startswith("om_"):
        return cached

    # 2. Look up position & create_time in messages.db
    try:
        meta = _lookup_message(db_path, tid)
    except (sqlite3.Error, OSError):
        return ""  # No position or snippet available to identify the target.
    pos = int((meta or {}).get("position") or 0)
    ct = int((meta or {}).get("create_time") or 0)
    if ct > 10_000_000_000:
        ct //= 1000
    snippet = str((meta or {}).get("content") or "")
    if pos <= 0 and not snippet.strip():
        return ""  # Nothing to match against; avoid wasted network calls.

    # 3. Try the targeted window first, then the latest page.
    windows: List[Dict[str, str]] = [{}]
    if ct > 0:
        windows.insert(0, {
            "start_iso": datetime.fromtimestamp(ct - 120, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "end_iso": datetime.fromtimestamp(ct + 120, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        })
    chat_id = str((meta or {}).get("chat_id") or "")
    for window in windows:
        msgs = _query_bot_chat_messages(oc_chat_id, page_size=30, **window)
        found = _match_om_id_in_messages(msgs, pos, snippet)
        pairs = _page_om_ids(db_path, chat_id, msgs)
        if pairs:
            if found:
                pairs[tid] = found
            _cache_om_ids_batch(cache_path, pairs)
        elif found:
            _cache_om_id(cache_path, tid, found)
        if found:
            return found

    return ""


def _send_group_bot_reply(
    bot_target: Dict[str, Any],
    text: str,
    title: Optional[str],
    args: argparse.Namespace,
    cfg_data: Dict[str, Any],
    env_cfg: larkx_watch.EnvConfig,
    resolved: Dict[str, Any],
    om_cache_path: Path = DEFAULT_OM_ID_CACHE,
) -> Optional[int]:
    """Deliver a group reply as bot via `lark-cli im +messages-reply --as bot`.

    Returns an integer exit code when handled, or `None` when `--as auto` should gracefully
    fall back to personal-account `larkx_watch.py send` (e.g. if `om_message_id` cannot be resolved).
    """
    if bot_target.get("error"):
        print(json.dumps({"ok": False, **bot_target}, ensure_ascii=False), file=sys.stderr)
        return 1

    bot_info = decision_gate.get_bot_identity(cfg_data)
    lcg_policy = _get_live_guard_policy(cfg_data)
    reply_in_thread = bool(bot_target.get("reply_in_thread"))
    guard_block = None
    if not args.force_after_owner and lcg_policy["enabled"] and int(args.live_guard_secs or 0) > 0:
        guard_block = larkx_watch._check_owner_live_chat_guard(
            env_cfg,
            chat_id=str(args.chat_id),
            quote_id=resolved.get("quote"),
            effective_root_id=resolved.get("root") or args.reply_to,
            reply_in_thread=reply_in_thread,
            live_guard_secs=int(args.live_guard_secs),
            reply_to_msg_id=args.reply_to or resolved.get("quote"),
            bot_sender_ids=bot_info["bot_numeric_ids"],
            bot_sender_names=bot_info["bot_names"],
            gate_cfg=cfg_data,
            only_block_after_message=lcg_policy["only_block_after_message"],
            after_ts=getattr(args, "after_ts", None),
        )

    if args.execute and guard_block is not None:
        print(json.dumps(guard_block, ensure_ascii=False, indent=2))
        return 2

    oc_chat_id = str(bot_target["oc_chat_id"])
    target_num = str(bot_target.get("target_numeric_id") or "")
    om_id = ""
    if target_num:
        om_id = _resolve_om_message_id(env_cfg.db_path, oc_chat_id, target_num, cache_path=om_cache_path)
        if not om_id:
            ir = identity_policy.get_identity_routing_config(cfg_data)
            if getattr(args, "as_identity", "auto") == "bot" or (
                ir["enabled"] and not ir["allow_bot_fallback_to_user"]
            ):
                err_code = (
                    "OM_MESSAGE_ID_UNRESOLVED"
                    if getattr(args, "as_identity", "auto") == "bot"
                    else "OM_MESSAGE_ID_UNRESOLVED_NO_USER_FALLBACK"
                )
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "error": err_code,
                            "chat_id": str(args.chat_id),
                            "oc_chat_id": oc_chat_id,
                            "target_numeric_id": target_num,
                        },
                        ensure_ascii=False,
                    ),
                    file=sys.stderr,
                )
                return 1
            print(
                f"WARN feishu_reply: could not resolve om_message_id for {target_num} in {oc_chat_id}; falling back to user mode",
                file=sys.stderr,
            )
            return None

    if args.execute and om_id:
        # Check the actual routing ID too, including numeric IDs resolved through a cache.
        aliases = set(identity_policy._equivalent_chat_ids(cfg_data, args.chat_id))
        aliases.add(oc_chat_id)
        match = _message_chat_match(cfg_data, om_id, aliases, db_path=env_cfg.db_path, check_queues=True)
        if match is False:
            print(json.dumps({"ok": False, "aborted": "reply_chat_mismatch"}))
            return 3
        if target_num.startswith("om_") and match is None:
            if not getattr(args, "confirmed", False):
                print(json.dumps({"ok": False, "aborted": "confirmation_required",
                                  "reason": "unverified_allowlist_om_target"}))
                return 3
            bot_target["unverified_target"] = True

    bi = cfg_data.get("bot_identity") if isinstance(cfg_data.get("bot_identity"), dict) else {}
    default_group_card = bool(bi.get("default_group_card", True))
    if not _check_card_target(args, cfg_data, str(getattr(args, "actions", "") or "").strip()):
        return 1
    use_card = _should_use_bot_card(
        text, title, args, is_group=True, default_group_card=default_group_card
    )
    lark_cli = _find_lark_cli()

    if om_id:
        base_cmd = [lark_cli, "im", "+messages-reply", "--as", "bot", "--message-id", om_id]
        if reply_in_thread:
            base_cmd.append("--reply-in-thread")
        mode_name = "group_bot_topic_reply" if reply_in_thread else "group_bot_quote_reply"
    else:
        base_cmd = [lark_cli, "im", "+messages-send", "--as", "bot", "--chat-id", oc_chat_id]
        mode_name = "group_bot_direct_message"

    if use_card:
        payload = _build_bot_card_json(
            text,
            title,
            card_style=getattr(args, "card_style", "default"),
            card_footer=getattr(args, "card_footer", ""),
            decision_id=getattr(args, "decision_id", None),
            decision_options=_parse_decision_options(getattr(args, "decision_options", None)),
            allow_custom_reply=not (
                bool(getattr(args, "no_custom_reply", False)) or bool(getattr(args, "no_custom_input", False))
            ),
            source_thread=getattr(args, "source_thread", "") or "",
            progress_stage=getattr(args, "progress_stage", "") or "",
            progress_steps=getattr(args, "progress_steps", "") or "",
            actions_raw=getattr(args, "actions", "") or "",
            chat_id=str(getattr(args, "chat_id", "") or ""),
            collapsible_body=_read_collapsible_body(args),
            collapsible_title=str(getattr(args, "collapsible_title", "") or "展开查看完整原始内容"),
        )
        fmt_name = "bot_card"
        cmd = [*base_cmd, "--msg-type", "interactive", "--content", "-", "--format", "json"]
    elif args.format == "plain":
        payload = text
        fmt_name = "bot_text"
        cmd = [*base_cmd, "--text", "-", "--format", "json"]
    else:
        payload = richtext_md.normalize_fenced_code_blocks(text)
        if title and title.strip() and not payload.lstrip().startswith("#"):
            payload = f"### {title.strip()}\n\n{payload}"
        fmt_name = "bot_markdown"
        cmd = [*base_cmd, "--markdown", "-", "--format", "json"]

    if not args.execute:
        print(
            json.dumps(
                {
                    "ok": True,
                    "dry_run": True,
                    "identity": "bot",
                    "bot_name": bot_target["bot_name"],
                    "bot_reason": bot_target["reason"],
                    "mode": mode_name,
                    "format": fmt_name,
                    "chat_id": str(args.chat_id),
                    "oc_chat_id": oc_chat_id,
                    "chat_name": resolved.get("chat_name") or "",
                    "reply_in_thread": reply_in_thread,
                    "om_reply_to": om_id,
                    "live_chat_guard": guard_block or {"blocked": False},
                    "cmd": cmd,
                    "preview": payload[:400],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    proc = subprocess.run(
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
    if proc.returncode != 0 and use_card:
        fb_md = richtext_md.normalize_fenced_code_blocks(text)
        if title and title.strip() and not fb_md.lstrip().startswith("#"):
            fb_md = f"### {title.strip()}\n\n{fb_md}"
        fb_cmd = [*base_cmd, "--markdown", "-", "--format", "json"]
        proc = subprocess.run(
            fb_cmd,
            input=fb_md,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=platform_compat.utf8_env(),
            timeout=40,
            **platform_compat.subprocess_hidden_kwargs(),
        )
        fmt_name = "bot_markdown_fallback"

    raw_out = (proc.stdout or "").strip()
    raw_err = (proc.stderr or "").strip()
    if proc.returncode != 0:
        if raw_out:
            print(raw_out)
        if raw_err:
            print(raw_err, file=sys.stderr)
        return proc.returncode

    sent_msg_id = ""
    try:
        parsed = json.loads(raw_out)
        data = parsed.get("data") if isinstance(parsed, dict) else {}
        if isinstance(data, dict):
            sent_msg_id = str(data.get("message_id") or data.get("msg_id") or "")
    except Exception:
        pass

    print(
        json.dumps(
            {
                "ok": True,
                "identity": "bot",
                "bot_name": bot_target["bot_name"],
                "bot_reason": bot_target["reason"],
                "mode": mode_name,
                "format": fmt_name,
                "chat_id": str(args.chat_id),
                "oc_chat_id": oc_chat_id,
                "chat_name": resolved.get("chat_name") or "",
                "reply_in_thread": reply_in_thread,
                "om_reply_to": om_id,
                "msg_id": sent_msg_id,
            },
            ensure_ascii=False,
        )
    )
    if not args.no_log:
        pmo_cfg = cfg_data.get("pmo_collaboration") or {}
        log_path = Path(str(pmo_cfg.get("dispatch_log_file") or DEFAULT_DISPATCH_LOG)).expanduser()
        summary = (args.summary or args.title or text.replace("\n", " "))[:120]
        group_log_rec: Dict[str, Any] = {
            "ts": datetime.now().isoformat(timespec="seconds"),
            "action": args.kind,
            "identity": "bot",
            "bot_name": bot_target["bot_name"],
            "bot_reason": bot_target["reason"],
            **({"unverified_target": True} if bot_target.get("unverified_target") else {}),
            "chat_id": str(args.chat_id),
            "oc_chat_id": oc_chat_id,
            "chat_name": resolved.get("chat_name") or "",
            "reply_to": str(args.reply_to or args.quote or ""),
            "om_reply_to": om_id,
            "root_id": str(resolved.get("root") or ""),
            "sent_msg_id": sent_msg_id,
            "mode": mode_name,
            "format": fmt_name,
            "source_thread": args.source_thread,
            "summary": summary,
            **({"human_confirmed": True} if getattr(args, "confirmed", False) else {}),
            **_extra_dispatch_audit_fields(args),
        }
        if str(getattr(args, "actions", "") or "").strip() or _has_decision(args):
            group_log_rec["has_actions"] = True
            if title and title.strip():
                group_log_rec["card_title"] = title.strip()[:100]
            brief = _extract_card_brief_summary(text, title, max_chars=360)
            if brief:
                group_log_rec["card_brief"] = brief
            full_body = (text or "").strip()
            if full_body:
                group_log_rec["card_body"] = full_body[:20000]
        _append_dispatch_log(log_path, group_log_rec)
    return 0


def _send_open_bot_chat_reply(
    oc_chat_id: str,
    text: str,
    title: Optional[str],
    args: argparse.Namespace,
    cfg_data: Dict[str, Any],
) -> int:
    """Deliver a bot reply directly to an Open Platform `oc_*` chat (e.g. colleague P2P DM with the bot).

    Security guarantees:
    - Never uses personal-account `larkx`; strictly sends via `lark-cli --as bot`.
    - Never attaches owner approval buttons (`--actions` and `--decision-id`/`--decision-options`
      are stripped and auto-actions are never inferred) so non-owner colleagues can never receive
      or interact with privileged approval cards.
    - Supports in-thread reply (`--root om_*` without `--no-topic`), quote reply (`--reply-to om_*`),
      or direct send (`--chat-id oc_*`), with automatic card -> markdown and reply -> direct-send fallbacks.
    """
    cid = str(oc_chat_id or "").strip()
    bot_info = decision_gate.get_bot_identity(cfg_data)
    bot_name = str(bot_info.get("bot_name") or DEFAULT_OWNER_BOT_NAME).strip()

    explicit_actions = str(getattr(args, "actions", "") or "").strip()
    explicit_decision = str(getattr(args, "decision_id", "") or getattr(args, "decision_options", "") or "").strip()
    if explicit_actions or explicit_decision:
        print(
            "WARN feishu_reply: interactive approval --actions stripped on non-owner bot chat "
            f"({cid}); approval cards are restricted to owner_bot_dm only",
            file=sys.stderr,
        )

    use_card = (
        getattr(args, "card_style", "default") == "digest"
        or bool(str(getattr(args, "progress_stage", "") or "").strip())
        or (
            args.format != "plain"
            and (
                bool(title and title.strip())
                or len(text or "") >= 180
                or "\n" in (text or "")
            )
        )
    )
    lark_cli = _find_lark_cli()

    no_topic = bool(getattr(args, "no_topic", False))
    explicit_root = str(getattr(args, "root", None) or "").strip()
    target_reply = str(getattr(args, "reply_to", None) or getattr(args, "quote", None) or "").strip()

    reply_in_thread = False
    om_reply_id = ""
    if (not no_topic) and explicit_root.startswith("om_"):
        om_reply_id = explicit_root
        reply_in_thread = True
    elif target_reply.startswith("om_"):
        om_reply_id = target_reply

    # Guard against allowlisted `oc_*` chat paired with an unverified external `om_*` target
    perms_open = cfg_data.get("permissions") if isinstance(cfg_data, dict) and isinstance(cfg_data.get("permissions"), dict) else {}
    ir_open = identity_policy.get_identity_routing_config(cfg_data)
    button_only_open = identity_policy.is_card_button_only_mode(cfg_data, identity="bot", chat_id=cid) or identity_policy.is_any_card_button_only_mode(cfg_data)
    bypass_open_legacy = (not ir_open["enabled"]) and (perms_open.get("auto_reply_feishu") is True)
    unverified_target = False
    unverified_om_claim: Optional[Dict[str, Any]] = None
    if om_reply_id:
        match = _message_chat_match(
            cfg_data, om_reply_id, set(identity_policy._equivalent_chat_ids(cfg_data, cid)),
            db_path=larkx_watch.EnvConfig().db_path, check_queues=True,
        )
        if match is False and getattr(args, "execute", False):
            print(json.dumps({"ok": False, "aborted": "reply_chat_mismatch"}))
            return 3
        unverified_target = match is None
        if unverified_target and getattr(args, "execute", False) and not bypass_open_legacy:
            if not getattr(args, "confirmed", False):
                payload = {
                    "ok": False,
                    "aborted": "confirmation_required",
                    "reason": "unverified_allowlist_om_target",
                    "chat_id": cid,
                    "om_reply_to": om_reply_id,
                    "reply_flow": str(perms_open.get("reply_flow") or "confirm_before_send"),
                    "hint": (
                        "Target om_* message_id could not be verified as belonging to allowlisted chat_id. "
                        "Pass --confirmed after explicit owner approval, or omit --reply-to/--root."
                    ),
                }
                print(json.dumps(payload, ensure_ascii=False))
                print(
                    f"BLOCKED feishu_reply: unverified om_reply_to={om_reply_id} for allowlisted chat_id={cid}.",
                    file=sys.stderr,
                )
                return 3
            if button_only_open and not bool(getattr(args, "_bot_p2p_token_verified", False)):
                tok_ok, tok_reason, tok_rec = identity_policy.verify_approval_token(
                    cfg_data,
                    str(getattr(args, "approval_token", "") or ""),
                    chat_id=cid,
                    identity="bot",
                    source_thread=str(getattr(args, "source_thread", "") or ""),
                    reply_to=om_reply_id,
                    claim=True,
                )
                if not tok_ok:
                    print(
                        json.dumps(
                            {
                                "ok": False,
                                "aborted": "button_approval_required",
                                "reason": tok_reason,
                                "chat_id": cid,
                                "om_reply_to": om_reply_id,
                                "approval_mode": identity_policy.APPROVAL_MODE_BUTTON_ONLY,
                            },
                            ensure_ascii=False,
                        )
                    )
                    return 3
                unverified_om_claim = {
                    "token": str(getattr(args, "approval_token", "") or "").strip(),
                    "claim_id": str((tok_rec or {}).get("_claim_id") or ""),
                }

    send_base_cmd = [lark_cli, "im", "+messages-send", "--as", "bot", "--chat-id", cid]
    if om_reply_id:
        base_cmd = [lark_cli, "im", "+messages-reply", "--as", "bot", "--message-id", om_reply_id]
        if reply_in_thread:
            base_cmd.append("--reply-in-thread")
            mode_name = "colleague_bot_p2p_topic_reply"
        else:
            mode_name = "colleague_bot_p2p_reply"
    else:
        base_cmd = list(send_base_cmd)
        mode_name = "colleague_bot_p2p_send"

    if use_card:
        payload = _build_bot_card_json(
            text,
            title,
            card_style=getattr(args, "card_style", "default"),
            card_footer=getattr(args, "card_footer", ""),
            decision_id=None,
            decision_options=None,
            allow_custom_reply=False,
            progress_stage=getattr(args, "progress_stage", "") or "",
            progress_steps=getattr(args, "progress_steps", "") or "",
            actions_raw="",
            source_thread=getattr(args, "source_thread", "") or "",
            chat_id=cid,
        )
        fmt_name = "bot_card"
        cmd = [*base_cmd, "--msg-type", "interactive", "--content", "-", "--format", "json"]
    elif args.format == "plain":
        payload = text
        fmt_name = "bot_text"
        cmd = [*base_cmd, "--text", "-", "--format", "json"]
    else:
        payload = richtext_md.normalize_fenced_code_blocks(text)
        if title and title.strip() and not payload.lstrip().startswith("#"):
            payload = f"### {title.strip()}\n\n{payload}"
        fmt_name = "bot_markdown"
        cmd = [*base_cmd, "--markdown", "-", "--format", "json"]

    if not args.execute:
        print(
            json.dumps(
                {
                    "ok": True,
                    "dry_run": True,
                    "identity": "bot",
                    "channel": "feishu_bot_p2p",
                    "bot_name": bot_name,
                    "mode": mode_name,
                    "format": fmt_name,
                    "chat_id": cid,
                    "oc_chat_id": cid,
                    "reply_in_thread": reply_in_thread,
                    "om_reply_to": om_reply_id,
                    "cmd": cmd,
                    "preview": payload[:400],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    run_kwargs: Dict[str, Any] = {
        "capture_output": True,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "env": platform_compat.utf8_env(),
        "timeout": 40,
        **platform_compat.subprocess_hidden_kwargs(),
    }
    rc_open_send = 1
    try:
        proc = subprocess.run(cmd, input=payload, **run_kwargs)
        if proc.returncode != 0 and use_card:
            fb_md = richtext_md.normalize_fenced_code_blocks(text)
            if title and title.strip() and not fb_md.lstrip().startswith("#"):
                fb_md = f"### {title.strip()}\n\n{fb_md}"
            proc = subprocess.run([*base_cmd, "--markdown", "-", "--format", "json"], input=fb_md, **run_kwargs)
            fmt_name = "bot_markdown_fallback"

        if proc.returncode != 0 and om_reply_id:
            print(
                f"WARN feishu_reply: bot reply to {om_reply_id} in {cid} failed (rc={proc.returncode}); "
                "falling back to direct bot send",
                file=sys.stderr,
            )
            if use_card:
                proc = subprocess.run(
                    [*send_base_cmd, "--msg-type", "interactive", "--content", "-", "--format", "json"],
                    input=payload,
                    **run_kwargs,
                )
                fmt_name = "bot_card"
                if proc.returncode != 0:
                    fb_md = richtext_md.normalize_fenced_code_blocks(text)
                    if title and title.strip() and not fb_md.lstrip().startswith("#"):
                        fb_md = f"### {title.strip()}\n\n{fb_md}"
                    proc = subprocess.run(
                        [*send_base_cmd, "--markdown", "-", "--format", "json"],
                        input=fb_md,
                        **run_kwargs,
                    )
                    fmt_name = "bot_markdown_fallback"
            elif args.format == "plain":
                proc = subprocess.run([*send_base_cmd, "--text", "-", "--format", "json"], input=payload, **run_kwargs)
            else:
                proc = subprocess.run([*send_base_cmd, "--markdown", "-", "--format", "json"], input=payload, **run_kwargs)
            mode_name = f"{mode_name}+send_fallback"
            reply_in_thread = False
        rc_open_send = proc.returncode
    finally:
        if unverified_om_claim and unverified_om_claim.get("token"):
            identity_policy.finalize_approval_token(
                cfg_data,
                unverified_om_claim["token"],
                claim_id=unverified_om_claim.get("claim_id", ""),
                mark_used=(rc_open_send == 0),
                release=(rc_open_send != 0),
                used_chat_id=cid,
                used_identity="bot",
            )

    raw_out = (proc.stdout or "").strip()
    raw_err = (proc.stderr or "").strip()
    if proc.returncode != 0:
        if raw_out:
            print(raw_out)
        if raw_err:
            print(raw_err, file=sys.stderr)
        return proc.returncode

    sent_msg_id = ""
    try:
        parsed = json.loads(raw_out)
        data = parsed.get("data") if isinstance(parsed, dict) else {}
        if isinstance(data, dict):
            sent_msg_id = str(data.get("message_id") or data.get("msg_id") or "")
    except Exception:
        pass

    print(
        json.dumps(
            {
                "ok": True,
                "identity": "bot",
                "channel": "feishu_bot_p2p",
                "bot_name": bot_name,
                "mode": mode_name,
                "format": fmt_name,
                "chat_id": cid,
                "oc_chat_id": cid,
                "reply_in_thread": reply_in_thread,
                "om_reply_to": om_reply_id,
                "msg_id": sent_msg_id,
            },
            ensure_ascii=False,
        )
    )
    if not args.no_log:
        pmo_cfg = cfg_data.get("pmo_collaboration") or {}
        log_path = Path(str(pmo_cfg.get("dispatch_log_file") or DEFAULT_DISPATCH_LOG)).expanduser()
        summary = (args.summary or args.title or text.replace("\n", " "))[:120]
        _append_dispatch_log(
            log_path,
            {
                "ts": datetime.now().isoformat(timespec="seconds"),
                "action": args.kind,
                "identity": "bot",
                "channel": "feishu_bot_p2p",
                "bot_name": bot_name,
                "chat_id": cid,
                "oc_chat_id": cid,
                "chat_name": "",
                "reply_to": str(args.reply_to or args.quote or ""),
                "om_reply_to": om_reply_id,
                "root_id": om_reply_id if reply_in_thread else "",
                "sent_msg_id": sent_msg_id,
                "mode": mode_name,
                "format": fmt_name,
                "source_thread": args.source_thread,
                "summary": summary,
                **({"human_confirmed": True} if getattr(args, "confirmed", False) else {}),
                **({"unverified_target": True} if (om_reply_id and unverified_target) else {}),
            },
        )
    return 0


def main() -> int:
    platform_compat.ensure_utf8_stdio()
    parser = argparse.ArgumentParser(description="Unified guarded Feishu reply wrapper")
    parser.add_argument("--chat-id", required=True, help="Numeric Feishu chat_id")
    parser.add_argument("--reply-to", default=None, help="Target msg_id being replied to (auto-resolves topic/quote/@)")
    parser.add_argument("--reply-to-extra", default="", help="Comma-separated sibling msg_ids covered by this coalesced reply (audit log only)")
    parser.add_argument("--origin-chat-id", default="", help="Original chat_id when delivering cross-chat (e.g. group summon -> owner DM)")
    parser.add_argument("--root", default=None, help="Explicit topic root msg_id (optional)")
    parser.add_argument(
        "--topic-key",
        "--event-id",
        dest="topic_key",
        default="",
        help="Logical event/task key for automatic Owner DM topic grouping across multiple turns/cards",
    )
    parser.add_argument(
        "--new-topic",
        action="store_true",
        help="Force a fresh main-stream topic root in Owner DM (ignoring prior thread/event-key root)",
    )
    parser.add_argument("--quote", default=None, help="Explicit quote msg_id (optional)")
    parser.add_argument("--at", action="append", default=[], help="Explicit @mention user_id[:DisplayName] (repeatable)")
    parser.add_argument("--no-auto-at", action="store_true", help="Disable auto @mention on quote")
    parser.add_argument("--as", dest="as_identity", choices=["auto", "user", "bot"], default="auto", help="Reply identity: auto (bot on @bot / bot-topic / bot-DM, else user), bot, or user")
    parser.add_argument("--title", default=None, help="Rich-text title for medium/long replies")
    parser.add_argument("--decision-id", default=None, help="Enable interactive decision card with this decision ID (bot card mode)")
    parser.add_argument("--decision-options", default=None, help="Comma-separated quick button labels for decision card (default: 批准,暂缓,驳回)")
    parser.add_argument("--no-custom-reply", action="store_true", help="Disable custom-reply form input on decision cards")
    parser.add_argument("--no-custom-input", action="store_true", help="Alias for --no-custom-reply")
    parser.add_argument("--progress-stage", default="", help="Optional card progress stage pill (e.g. 排查中 / 验证中 / 已交付)")
    parser.add_argument("--progress-steps", default="", help="Optional comma-separated custom progress stages")
    parser.add_argument("--actions", default="", help="Optional interactive action buttons (e.g. '批准=approve|primary,取消=cancel|danger')")
    parser.add_argument("--no-auto-actions", action="store_true", help="Disable automatic approval-button fallback on owner_bot_dm prompts")
    parser.add_argument("--update-message-id", default="", help="In-place patch an existing bot interactive card message_id (om_*)")
    parser.add_argument("--card-style", choices=["default", "digest"], default="default", help="Bot card layout style: default (colored header) or digest (headerless grouped grey panels)")
    parser.add_argument("--card-footer", default="", help="Optional grey footer note for bot cards")
    parser.add_argument("--collapsible-title", default="展开查看完整原始内容", help="Optional header title for a Feishu Card JSON 2.0 collapsible_panel")
    parser.add_argument("--collapsible-text", default="", help="Optional markdown content tucked inside a collapsed Feishu Card JSON 2.0 collapsible_panel")
    parser.add_argument("--collapsible-file", default="", help="Optional UTF-8 file path whose markdown content is tucked inside a collapsed collapsible_panel")
    parser.add_argument("--format", choices=["auto", "rich", "plain"], default="auto")
    parser.add_argument("--text", default=None, help="Inline reply text")
    parser.add_argument("--text-file", default=None, help="Path to UTF-8 file containing reply text")
    parser.add_argument("--text-stdin", action="store_true", help="Read reply text from stdin")
    parser.add_argument("--force-after-owner", action="store_true", help="Bypass live_chat_guard ONLY for owner_ai_summon")
    parser.add_argument("--live-guard-secs", type=int, default=None, help="Override live_chat_guard window_secs (default from config.json or 180)")
    parser.add_argument("--after-ts", type=float, default=None, help="Unix timestamp (seconds or ms) of trigger event for live_chat_guard strict-after check")
    parser.add_argument("--source-thread", default="", help="Caller T3 thread ID for audit and interactive callbacks (active worker required for buttons)")
    parser.add_argument("--summary", default="", help="Short summary for dispatch log")
    parser.add_argument("--kind", default="direct_reply", help="Audit log action kind (e.g. direct_reply, instant_ack)")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--no-topic", action="store_true", help="Opt out of automatic in-topic reply (both group default and P2P topic follow) for this call")
    parser.add_argument("--no-log", action="store_true", help="Skip appending to feishu-dispatch-log.jsonl")
    parser.add_argument("--confirmed", action="store_true", help="Mark that the human owner explicitly approved sending this external reply (required when permissions.auto_reply_feishu is false and chat_id is not allowlisted)")
    parser.add_argument("--approval-token", default="", help="Single-use card-button approval token issued by card_action_handler.py (required alongside --confirmed when permissions.approval_mode='card_button_only')")
    parser.add_argument("--target-chat-id", default="", help="Optional target external chat_id bound into interactive draft approval card buttons")
    parser.add_argument("--target-reply-to", default="", help="Optional target external reply_to msg_id bound into interactive draft approval card buttons")
    parser.add_argument("--target-identity", default="", help="Optional target reply identity (user|bot) bound into interactive draft approval card buttons")
    parser.add_argument("--execute", action="store_true", help="Actually send message (without this, runs dry-run)")
    args = parser.parse_args()

    text = _read_text(args).rstrip("\n")
    if not text.strip():
        print("Error: reply text is empty.", file=sys.stderr)
        return 1

    cfg_path = Path(args.config).expanduser()
    cfg_data = _load_config(cfg_path)
    lcg_policy = _get_live_guard_policy(cfg_data)
    if args.live_guard_secs is None:
        args.live_guard_secs = lcg_policy["window_secs"] if lcg_policy["enabled"] else 0

    # Bind confirmation to the original target, including root-only sends and 502 retries.
    approval_target = str(args.reply_to or args.quote or args.root or "")
    if args.execute and (approval_target or args.update_message_id):
        error = _reply_target_error(cfg_data, args, larkx_watch.EnvConfig().db_path)
        if error:
            # Keep the legacy unconfirmed patch response. A confirmed mismatch is still rejected.
            aborted = "confirmation_required" if args.update_message_id and not args.confirmed else error
            print(json.dumps({"ok": False, "aborted": aborted, "reason": error}))
            return 3

    owner_bot_dm = _resolve_owner_bot_dm(cfg_data, str(args.chat_id))
    is_owner_dm = owner_bot_dm is not None
    is_configured_owner_dm_chat = str(args.chat_id).strip() in _configured_owner_bot_dm_chat_ids(cfg_data)

    if str(getattr(args, "update_message_id", "") or "").strip():
        patch_mid = str(args.update_message_id).strip()
        perms_patch = cfg_data.get("permissions") if isinstance(cfg_data.get("permissions"), dict) else {}
        bot_patch_allowed, _ = _is_auto_reply_allowed(cfg_data, str(args.chat_id), identity="bot")
        patch_claim: Optional[Dict[str, Any]] = None
        if bool(args.execute):
            # Verify the actual om_* message_id belongs to owner_bot_dm or an allowed bot chat_id
            patch_verified = False
            if is_owner_dm and _is_known_owner_dm_message_id(cfg_data, patch_mid):
                patch_verified = True
            elif bot_patch_allowed and _is_known_chat_message_id(
                cfg_data, patch_mid, {str(args.chat_id).strip()}
            ):
                patch_verified = True
            if not patch_verified:
                if not bool(args.confirmed):
                    payload = {
                        "ok": False,
                        "aborted": "confirmation_required",
                        "reason": "unverified_patch_message_id",
                        "chat_id": str(args.chat_id).strip(),
                        "message_id": patch_mid,
                        "reply_flow": str(perms_patch.get("reply_flow") or "confirm_before_send"),
                        "hint": (
                            "Refused to patch an unverified external message_id under confirm_before_send mode. "
                            "Pass --confirmed after explicit owner approval, or enable permissions.auto_reply_feishu=true."
                        ),
                    }
                    print(json.dumps(payload, ensure_ascii=False))
                    print(
                        f"BLOCKED feishu_reply: unverified --update-message-id={patch_mid} requires --confirmed.",
                        file=sys.stderr,
                    )
                    return 3
                if identity_policy.is_card_button_only_mode(cfg_data, identity="bot", chat_id=str(args.chat_id).strip()):
                    tok_ok, tok_reason, tok_rec = identity_policy.verify_approval_token(
                        cfg_data,
                        str(getattr(args, "approval_token", "") or ""),
                        chat_id=str(args.chat_id).strip(),
                        identity="bot",
                        source_thread=str(getattr(args, "source_thread", "") or ""),
                        reply_to=patch_mid,
                        claim=True,
                    )
                    if not tok_ok:
                        print(
                            json.dumps(
                                {
                                    "ok": False,
                                    "aborted": "button_approval_required",
                                    "reason": tok_reason,
                                    "chat_id": str(args.chat_id).strip(),
                                    "message_id": patch_mid,
                                    "approval_mode": identity_policy.APPROVAL_MODE_BUTTON_ONLY,
                                },
                                ensure_ascii=False,
                            )
                        )
                        return 3
                    patch_claim = {
                        "token": str(getattr(args, "approval_token", "") or "").strip(),
                        "claim_id": str((tok_rec or {}).get("_claim_id") or ""),
                    }
        rc_patch = 1
        try:
            rc_patch = _patch_bot_card(args.update_message_id, text, args.title, args, cfg_data)
        finally:
            if patch_claim and patch_claim.get("token"):
                identity_policy.finalize_approval_token(
                    cfg_data,
                    patch_claim["token"],
                    claim_id=patch_claim.get("claim_id", ""),
                    mark_used=(rc_patch == 0),
                    release=(rc_patch != 0),
                    used_chat_id=str(args.chat_id).strip(),
                    used_identity="bot",
                )
        return rc_patch

    # Auto-route owner <-> bot DM through real bot push instead of user-mode self-DM
    if args.as_identity != "user":
        if owner_bot_dm is not None:
            return _send_owner_bot_dm(owner_bot_dm, text, args.title, args, cfg_data)
        if is_configured_owner_dm_chat:
            print(
                json.dumps(
                    {
                        "ok": False,
                        "error": "OWNER_OPEN_ID_MISSING",
                        "chat_id": str(args.chat_id).strip(),
                        "hint": (
                            "chat_id is configured under owner_bot_dm, but owner_bot_dm.owner_open_id (ou_...) is empty. "
                            "Set owner_bot_dm.owner_open_id in config.json (or re-run setup.py with --owner-open-id)."
                        ),
                    },
                    ensure_ascii=False,
                ),
                file=sys.stderr,
            )
            return 1
        if str(args.chat_id).strip().startswith("oc_"):
            confirm_rc, bot_p2p_claim = _enforce_reply_confirmation_gate_ex(
                cfg_data,
                str(args.chat_id),
                execute=bool(args.execute),
                confirmed=bool(args.confirmed),
                is_owner_dm=False,
                identity="bot",
                approval_token=str(getattr(args, "approval_token", "") or ""),
                source_thread=str(getattr(args, "source_thread", "") or ""),
                reply_to=approval_target,
                claim_token=True,
            )
            if confirm_rc is not None:
                return confirm_rc
            setattr(args, "_bot_p2p_token_verified", bool(bot_p2p_claim and bot_p2p_claim.get("token")))
            rc_open = 1
            try:
                rc_open = _send_open_bot_chat_reply(str(args.chat_id).strip(), text, args.title, args, cfg_data)
            finally:
                if bot_p2p_claim and bot_p2p_claim.get("token"):
                    identity_policy.finalize_approval_token(
                        cfg_data,
                        bot_p2p_claim["token"],
                        claim_id=bot_p2p_claim.get("claim_id", ""),
                        mark_used=(rc_open == 0),
                        release=(rc_open != 0),
                        used_chat_id=bot_p2p_claim.get("chat_id", ""),
                        used_identity="bot",
                    )
            return rc_open
    elif str(args.chat_id).strip().startswith("oc_"):
        print(
            json.dumps(
                {
                    "ok": False,
                    "error": "OPEN_CHAT_ID_REQUIRES_BOT_IDENTITY",
                    "chat_id": str(args.chat_id).strip(),
                },
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        return 1

    # Fast-path pre-check: when legacy mode is active, or explicit --as user/bot is known,
    # or both identities require confirmation without --confirmed, block immediately without
    # spawning any subprocess or DB lookup.
    ir_cfg = identity_policy.get_identity_routing_config(cfg_data)
    cid_str = str(args.chat_id).strip()
    if not ir_cfg["enabled"]:
        confirm_rc, _ = _enforce_reply_confirmation_gate_ex(
            cfg_data,
            cid_str,
            execute=bool(args.execute),
            confirmed=bool(args.confirmed),
            is_owner_dm=False,
            identity="bot" if args.as_identity == "bot" else "user",
            approval_token=str(getattr(args, "approval_token", "") or ""),
            source_thread=str(getattr(args, "source_thread", "") or ""),
            reply_to=approval_target,
            claim_token=False,
        )
        if confirm_rc is not None:
            return confirm_rc
    elif args.as_identity in ("user", "bot"):
        confirm_rc, _ = _enforce_reply_confirmation_gate_ex(
            cfg_data,
            cid_str,
            execute=bool(args.execute),
            confirmed=bool(args.confirmed),
            is_owner_dm=False,
            identity=args.as_identity,
            approval_token=str(getattr(args, "approval_token", "") or ""),
            source_thread=str(getattr(args, "source_thread", "") or ""),
            reply_to=approval_target,
            claim_token=False,
        )
        if confirm_rc is not None:
            return confirm_rc
    elif bool(args.execute) and not bool(args.confirmed):
        user_ok, _ = _is_auto_reply_allowed(cfg_data, cid_str, identity="user")
        bot_ok, _ = _is_auto_reply_allowed(cfg_data, cid_str, identity="bot")
        if (not user_ok) and (not bot_ok):
            confirm_rc, _ = _enforce_reply_confirmation_gate_ex(
                cfg_data,
                cid_str,
                execute=True,
                confirmed=False,
                is_owner_dm=False,
                identity="user",
            )
            if confirm_rc is not None:
                return confirm_rc

    env_cfg = larkx_watch.EnvConfig()
    my_uid = env_cfg.my_user_id()

    resolved = _resolve_threading(
        cfg_data=cfg_data,
        db_path=env_cfg.db_path,
        my_uid=my_uid,
        chat_id=cid_str,
        reply_to=args.reply_to,
        explicit_root=args.root,
        explicit_quote=args.quote,
        explicit_at=args.at,
        no_topic=args.no_topic,
    )

    # Auto-route group @BotName & bot-replied topics through bot via lark-cli --as bot
    bot_target = _resolve_group_bot_reply(
        cfg_data=cfg_data,
        db_path=env_cfg.db_path,
        chat_id=cid_str,
        reply_to=args.reply_to,
        resolved=resolved,
        as_mode=args.as_identity,
    )
    if bot_target is not None:
        if bot_target.get("error"):
            return _send_group_bot_reply(
                bot_target=bot_target,
                text=text,
                title=args.title,
                args=args,
                cfg_data=cfg_data,
                env_cfg=env_cfg,
                resolved=resolved,
            ) or 1
        gate_identity = "user" if bot_target.get("owner_priority_override") else "bot"
        om_target = str(bot_target.get("target_numeric_id") or "").strip()
        unverified_target = False
        if args.execute and om_target.startswith("om_"):
            aliases = set(identity_policy._equivalent_chat_ids(cfg_data, cid_str))
            aliases.add(str(bot_target["oc_chat_id"]))
            match = _message_chat_match(cfg_data, om_target, aliases, db_path=env_cfg.db_path, check_queues=True)
            if match is False:
                print(json.dumps({"ok": False, "aborted": "reply_chat_mismatch"}))
                return 3
            unverified_target = match is None
            bot_target["unverified_target"] = unverified_target
        confirm_rc, bot_group_claim = _enforce_reply_confirmation_gate_ex(
            cfg_data,
            cid_str,
            execute=bool(args.execute),
            confirmed=bool(args.confirmed),
            is_owner_dm=False,
            identity=gate_identity,
            unverified_target=unverified_target,
            approval_token=str(getattr(args, "approval_token", "") or ""),
            source_thread=str(getattr(args, "source_thread", "") or ""),
            reply_to=approval_target,
            claim_token=True,
        )
        if confirm_rc is not None:
            return confirm_rc
        bot_rc: Optional[int] = 1
        try:
            bot_rc = _send_group_bot_reply(
                bot_target=bot_target,
                text=text,
                title=args.title,
                args=args,
                cfg_data=cfg_data,
                env_cfg=env_cfg,
                resolved=resolved,
            )
        finally:
            if bot_group_claim and bot_group_claim.get("token"):
                identity_policy.finalize_approval_token(
                    cfg_data,
                    bot_group_claim["token"],
                    claim_id=bot_group_claim.get("claim_id", ""),
                    mark_used=(bot_rc == 0),
                    release=(bot_rc != 0),
                    used_chat_id=bot_group_claim.get("chat_id", ""),
                    used_identity=gate_identity,
                )
        if bot_rc is not None:
            return bot_rc

    # Enforce user-identity confirmation gate before personal-account larkx send
    # (critical both for direct user sends and any allowed bot->user fallback)
    confirm_rc, _ = _enforce_reply_confirmation_gate_ex(
        cfg_data,
        cid_str,
        execute=bool(args.execute),
        confirmed=bool(args.confirmed),
        is_owner_dm=False,
        identity="user",
        approval_token=str(getattr(args, "approval_token", "") or ""),
        source_thread=str(getattr(args, "source_thread", "") or ""),
        reply_to=approval_target,
        claim_token=False,
    )
    if confirm_rc is not None:
        return confirm_rc

    fmt = _choose_format(args.format, text, args.title)

    cmd = _build_send_cmd(
        chat_id=cid_str,
        root=resolved["root"],
        quote=resolved["quote"],
        at_list=resolved["at"],
        fmt=fmt,
        title=args.title,
        force_after_owner=args.force_after_owner,
        live_guard_secs=int(args.live_guard_secs or 0),
        execute=args.execute,
        no_auto_at=args.no_auto_at,
        guard_reply_to=approval_target or resolved["quote"],
        only_block_after_message=lcg_policy["only_block_after_message"],
        guard_after_ts=args.after_ts,
        config_path=str(cfg_path),
        confirmed=bool(args.confirmed),
        approval_token=str(getattr(args, "approval_token", "") or ""),
        source_thread=str(getattr(args, "source_thread", "") or ""),
    )

    proc = subprocess.run(
        cmd,
        input=text,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=platform_compat.utf8_env(),
        timeout=40,
        **platform_compat.subprocess_hidden_kwargs(),
    )
    used_fallback = False

    # Automatic 502 fallback when topic --root send fails on Feishu gateway:
    # First retry in-topic without --quote (prevents leaking to main group chat); only fall back
    # to pure main-stream --quote if in-topic retry also fails.
    combined_err = f"{proc.stdout}\n{proc.stderr}"
    if (
        args.execute
        and proc.returncode != 0
        and proc.returncode != 2
        and resolved["root"]
        and "502" in combined_err
    ):
        retry_at = list(resolved["at"])
        if resolved["quote"] and not retry_at:
            meta_fb = _lookup_message(env_cfg.db_path, str(args.reply_to or resolved["quote"]))
            if meta_fb:
                sid_fb = str(meta_fb.get("sender_id") or "").strip()
                sname_fb = str(meta_fb.get("sender_name") or "").strip()
                if sid_fb and sid_fb != my_uid:
                    retry_at.append(f"{sid_fb}:{sname_fb}" if sname_fb else sid_fb)
        if resolved["quote"]:
            in_topic_cmd = _build_send_cmd(
                chat_id=str(args.chat_id),
                root=resolved["root"],
                quote=None,
                at_list=retry_at,
                fmt=fmt,
                title=args.title,
                force_after_owner=args.force_after_owner,
                live_guard_secs=int(args.live_guard_secs or 0),
                execute=True,
                no_auto_at=args.no_auto_at,
                guard_reply_to=approval_target or resolved["quote"],
                only_block_after_message=lcg_policy["only_block_after_message"],
                guard_after_ts=args.after_ts,
                config_path=str(cfg_path),
                confirmed=bool(args.confirmed),
                approval_token=str(getattr(args, "approval_token", "") or ""),
                source_thread=str(getattr(args, "source_thread", "") or ""),
            )
            proc = subprocess.run(
                in_topic_cmd,
                input=text,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=platform_compat.utf8_env(),
                timeout=40,
                **platform_compat.subprocess_hidden_kwargs(),
            )
            used_fallback = True
        if proc.returncode != 0 and proc.returncode != 2:
            fallback_quote = args.reply_to or args.quote or resolved["root"]
            fb_cmd = _build_send_cmd(
                chat_id=str(args.chat_id),
                root=None,
                quote=fallback_quote,
                at_list=resolved["at"],
                fmt=fmt,
                title=args.title,
                force_after_owner=args.force_after_owner,
                live_guard_secs=int(args.live_guard_secs or 0),
                execute=True,
                no_auto_at=args.no_auto_at,
                guard_reply_to=approval_target or fallback_quote,
                only_block_after_message=lcg_policy["only_block_after_message"],
                guard_after_ts=args.after_ts,
                config_path=str(cfg_path),
                confirmed=bool(args.confirmed),
                approval_token=str(getattr(args, "approval_token", "") or ""),
                source_thread=str(getattr(args, "source_thread", "") or ""),
            )
            proc = subprocess.run(
                fb_cmd,
                input=text,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=platform_compat.utf8_env(),
                timeout=40,
                **platform_compat.subprocess_hidden_kwargs(),
            )
            used_fallback = True

    if proc.stdout.strip():
        print(proc.stdout.strip())
    if proc.stderr.strip():
        print(proc.stderr.strip(), file=sys.stderr)

    if args.execute and proc.returncode == 0 and not args.no_log:
        sent_msg_id = ""
        try:
            last_line = proc.stdout.strip().splitlines()[-1]
            parsed = json.loads(last_line)
            sent_msg_id = str(parsed.get("msg_id") or "")
        except Exception:
            pass
        pmo_cfg = cfg_data.get("pmo_collaboration") or {}
        log_path = Path(str(pmo_cfg.get("dispatch_log_file") or DEFAULT_DISPATCH_LOG)).expanduser()
        summary = (args.summary or args.title or text.replace("\n", " "))[:120]
        _append_dispatch_log(
            log_path,
            {
                "ts": datetime.now().isoformat(timespec="seconds"),
                "action": args.kind,
                "chat_id": str(args.chat_id),
                "chat_name": resolved["chat_name"],
                "reply_to": str(args.reply_to or args.quote or ""),
                "root_id": str(resolved["root"] or ""),
                "sent_msg_id": sent_msg_id,
                "mode": resolved["mode"] + ("+502_fallback" if used_fallback else ""),
                "format": fmt,
                "source_thread": args.source_thread,
                "summary": summary,
                **({"human_confirmed": True} if getattr(args, "confirmed", False) else {}),
                **_extra_dispatch_audit_fields(args),
            },
        )

    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
