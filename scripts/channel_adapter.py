#!/usr/bin/env python3
"""Standard ChannelAdapter specification & external channel plugin loader for Feishu AI Avatar.

Architecture:
  - Feishu (`LarkAgentX` + `lark-cli`) is the built-in first-class channel.
  - External IM channels (e.g., an independent WeChat plugin repo, Telegram, Slack, DingTalk)
    plug into the unified router cleanly via `config.json -> channels.external[]`, without
    coupling any third-party IM protocol or OS-specific code into this core repository.

Supported external adapter kinds:
  1. `jsonl_queue` (zero-code standard bridge):
     Any external daemon writes normalized events to `<state_dir>/inbox-queue.jsonl`,
     tracks sent fingerprints in optional `<state_dir>/ai_sent.jsonl`, and optionally exposes
     a read-only SQLite DB for recent chat context and `live_chat_guard`.
  2. `python_plugin` (custom Python class):
     Dynamically imports `module.path:AdapterClass` subclassing `ChannelAdapter`.
"""

from __future__ import annotations

import abc
import argparse
import hashlib
import importlib
import json
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import platform_compat  # noqa: E402


def _load_json(path: Path, default: Any) -> Any:
    if not path.is_file():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def _save_json_atomic(path: Path, data: Any) -> None:
    platform_compat.atomic_write_text(
        path,
        json.dumps(data, ensure_ascii=False, indent=2) + "\n",
    )


def content_fingerprint(text: str) -> str:
    """Stable SHA-256 prefix fingerprint used to distinguish AI-sent replies from human replies."""
    norm = " ".join(str(text or "").strip().split())
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:24]


class ChannelAdapter(abc.ABC):
    """Standard contract for every built-in or external messaging channel."""

    channel_name: str = "generic"
    merge_into_lane: str = "main_inbox"

    def capabilities(self) -> Dict[str, bool]:
        return {
            "threads": False,
            "reactions": False,
            "cards": False,
            "media": False,
            "live_chat_guard": False,
            "quote_reply": False,
        }

    @abc.abstractmethod
    def read_cursors(self) -> Tuple[int, int]:
        """Return `(last_processed_id, last_pulled_id)` for this channel."""

    @abc.abstractmethod
    def mark_pulled(self, last_processed_id: int, last_pulled_id: int) -> None:
        """Persist `last_pulled_id` atomically after `router_state.py pull`."""

    @abc.abstractmethod
    def ack(self, last_id: int) -> Dict[str, Any]:
        """Atomically advance `last_processed_id` to `max(prev, last_id)` and return remaining info."""

    @abc.abstractmethod
    def pull_events(self, last_processed_id: int) -> List[Dict[str, Any]]:
        """Read normalized unprocessed events (`channel_event_id > last_processed_id`)."""

    def fetch_recent_context(self, ev: Dict[str, Any], limit: int = 8) -> List[Dict[str, Any]]:
        """Optional recent messages in the same chat for routing/reply context."""
        return []

    def check_live_chat_guard(self, ev: Dict[str, Any], live_guard_secs: int = 180) -> Dict[str, Any]:
        """Optional guard returning `{"blocked": True, ...}` if the human owner replied manually."""
        return {"blocked": False}

    def format_reply_hints(self, ev: Dict[str, Any]) -> Dict[str, str]:
        """Return declarative CLI reply hints (e.g. `reply_cmd_hint`, `media_cmd_hint`)."""
        return {}

    def health_check(self) -> Dict[str, Any]:
        return {
            "ok": True,
            "channel": self.channel_name,
            "merge_into_lane": self.merge_into_lane,
            "capabilities": self.capabilities(),
        }


class FeishuChannelAdapter(ChannelAdapter):
    """Built-in descriptor representing the native Feishu (LarkAgentX + lark-cli) engine."""

    channel_name = "feishu"
    merge_into_lane = "main_inbox"

    def capabilities(self) -> Dict[str, bool]:
        return {
            "threads": True,
            "reactions": True,
            "cards": True,
            "media": True,
            "live_chat_guard": True,
            "quote_reply": True,
        }

    def read_cursors(self) -> Tuple[int, int]:
        return 0, 0

    def mark_pulled(self, last_processed_id: int, last_pulled_id: int) -> None:
        return None

    def ack(self, last_id: int) -> Dict[str, Any]:
        return {"ok": True, "channel": self.channel_name, "last_processed_id": int(last_id)}

    def pull_events(self, last_processed_id: int) -> List[Dict[str, Any]]:
        return []


def _safe_template(tpl: str, values: Dict[str, str]) -> str:
    if not tpl:
        return ""
    out = tpl
    for k, v in values.items():
        out = out.replace("{" + k + "}", v)
    return out


class JsonlQueueChannelAdapter(ChannelAdapter):
    """Generic file-based adapter for any decoupled external IM channel daemon.

    External daemons (such as an independent WeChat bridge, Telegram bot, or Slack listener)
    only need to append JSON objects to `<state_dir>/<queue_file>` with fields:
      - `id` (monotonic positive integer)
      - `chat_id`, `chat_name`, `message_type` ("private"|"group")
      - `message_id`, `user_id`, `sender_nickname`, `is_self` (bool)
      - `content`, optional `prompt`, `message_types`, `local_media_path`, `voice_transcript`
      - optional `matched_by`, `auto_reply_allowed` (bool), `queued_at` / `local_time`
    """

    def __init__(self, spec: Dict[str, Any]) -> None:
        self.spec = dict(spec)
        self.channel_name = str(spec.get("name") or "external").strip()
        self.merge_into_lane = str(spec.get("merge_into_lane") or "main_inbox").strip() or "main_inbox"
        self.state_dir = Path(
            str(spec.get("state_dir") or (Path.home() / ".config" / f"{self.channel_name}-inbox-daemon"))
        ).expanduser()
        self.queue_path = self._resolve_file(spec.get("queue_file"), "inbox-queue.jsonl")
        self.cursor_path = self._resolve_file(spec.get("cursor_file"), "processed_cursor.json")
        self.ai_sent_path = self._resolve_file(spec.get("ai_sent_file"), "ai_sent.jsonl")
        raw_db = str(spec.get("context_db_file") or "").strip()
        self.context_db_path: Optional[Path] = Path(raw_db).expanduser() if raw_db else None
        raw_table = str(spec.get("context_table") or "inbox_events").strip()
        # Strict identifier allowlist to prevent SQL injection from untrusted config
        self.context_table = raw_table if raw_table.replace("_", "").isalnum() else "inbox_events"
        self.reply_identity = str(spec.get("reply_identity") or self.channel_name).strip()
        self.default_auto_reply_allowed = bool(spec.get("default_auto_reply_allowed", False))
        self.reply_cmd_template = str(spec.get("reply_cmd_template") or "").strip()
        self.reply_quote_cmd_template = str(spec.get("reply_quote_cmd_template") or "").strip()
        self.send_file_cmd_template = str(spec.get("send_file_cmd_template") or "").strip()
        self.media_cmd_template = str(spec.get("media_cmd_template") or "").strip()
        self.group_id_suffixes = tuple(
            str(s) for s in (spec.get("group_id_suffixes") or ["@chatroom"]) if str(s)
        )

    def _resolve_file(self, raw: Any, default_name: str) -> Path:
        s = str(raw or "").strip()
        if not s:
            return self.state_dir / default_name
        p = Path(s).expanduser()
        return p if p.is_absolute() else (self.state_dir / p)

    def capabilities(self) -> Dict[str, bool]:
        return {
            "threads": False,
            "reactions": False,
            "cards": False,
            "media": bool(self.media_cmd_template),
            "live_chat_guard": bool(self.context_db_path and self.context_db_path.is_file()),
            "quote_reply": bool(self.reply_quote_cmd_template),
        }

    def read_cursors(self) -> Tuple[int, int]:
        data = _load_json(self.cursor_path, {})
        if not isinstance(data, dict):
            return 0, 0

        def _int_from(keys: Tuple[str, ...]) -> int:
            for k in keys:
                v = data.get(k)
                if isinstance(v, int):
                    return v
                if isinstance(v, str) and v.isdigit():
                    return int(v)
            return 0

        proc_id = _int_from(("last_processed_id", "last_id"))
        pulled_id = _int_from(("last_pulled_id",))
        return proc_id, max(proc_id, pulled_id)

    def mark_pulled(self, last_processed_id: int, last_pulled_id: int) -> None:
        with platform_compat.path_lock(self.cursor_path):
            prev = _load_json(self.cursor_path, {})
            if not isinstance(prev, dict):
                prev = {}
            prev_proc, prev_pulled = self.read_cursors()
            new_proc = max(prev_proc, int(last_processed_id))
            new_pulled = max(prev_pulled, new_proc, int(last_pulled_id))
            if new_pulled <= prev_pulled and self.cursor_path.is_file():
                return
            prev["last_processed_id"] = new_proc
            prev["last_pulled_id"] = new_pulled
            prev["lane"] = str(prev.get("lane") or self.merge_into_lane)
            prev["channel"] = self.channel_name
            prev["updated_at"] = datetime.now().isoformat(timespec="seconds")
            _save_json_atomic(self.cursor_path, prev)

    def ack(self, last_id: int) -> Dict[str, Any]:
        with platform_compat.path_lock(self.cursor_path):
            prev_proc, prev_pulled = self.read_cursors()
            new_proc = max(prev_proc, int(last_id))
            remaining = self.pull_events(new_proc)
            rem_ids = [int(e.get("channel_event_id") or 0) for e in remaining]
            next_pulled = max(rem_ids, default=new_proc)
            prev = _load_json(self.cursor_path, {})
            if not isinstance(prev, dict):
                prev = {}
            prev["last_processed_id"] = new_proc
            prev["last_pulled_id"] = max(prev_pulled, new_proc, next_pulled)
            prev["lane"] = str(prev.get("lane") or self.merge_into_lane)
            prev["channel"] = self.channel_name
            prev["updated_at"] = datetime.now().isoformat(timespec="seconds")
            _save_json_atomic(self.cursor_path, prev)
            return {
                "ok": True,
                "channel": self.channel_name,
                "last_processed_id": new_proc,
                "remaining_count": len(remaining),
                "remaining_events": remaining,
            }

    def format_reply_hints(self, ev: Dict[str, Any]) -> Dict[str, str]:
        vals = {
            "chat_id": str(ev.get("chat_id") or ""),
            "msg_id": str(ev.get("msg_id") or ""),
            "channel": self.channel_name,
        }
        hints: Dict[str, str] = {}
        if self.reply_cmd_template:
            hints["reply_cmd_hint"] = _safe_template(self.reply_cmd_template, vals)
        if self.reply_quote_cmd_template:
            hints["reply_quote_cmd_hint"] = _safe_template(self.reply_quote_cmd_template, vals)
        if self.send_file_cmd_template:
            hints["send_file_cmd_hint"] = _safe_template(self.send_file_cmd_template, vals)
        if ev.get("has_media"):
            local_media = str(ev.get("local_media_path") or "")
            voice_tx = str(ev.get("voice_transcript") or "")
            if voice_tx:
                hints["media_cmd_hint"] = f"voice transcribed (file: {local_media})" if local_media else "voice transcribed"
            elif local_media:
                hints["media_cmd_hint"] = f"media downloaded: {local_media}"
            elif self.media_cmd_template:
                hints["media_cmd_hint"] = _safe_template(self.media_cmd_template, vals)
        return hints

    def pull_events(self, last_processed_id: int) -> List[Dict[str, Any]]:
        if not self.queue_path.is_file():
            return []
        out: List[Dict[str, Any]] = []
        seen: set[int] = set()
        for line in self.queue_path.read_bytes().split(b"\n"):
            if not line.strip():
                continue
            try:
                obj = json.loads(line.decode("utf-8"))
            except ValueError:
                # An external producer may still be writing. Never pass an unreadable frame.
                break
            if not isinstance(obj, dict):
                continue
            # Support both flat single-event lines and {"events": [...]} batch envelopes
            raw_items = obj.get("events") if isinstance(obj.get("events"), list) else [obj]
            for item in raw_items:
                if not isinstance(item, dict):
                    continue
                eid = int(item.get("channel_event_id") or item.get("id") or 0)
                if eid <= last_processed_id or eid in seen:
                    continue
                seen.add(eid)
                chat_id = str(item.get("chat_id") or "")
                chat_name = str(item.get("chat_name") or chat_id)
                mtype_raw = str(item.get("message_type") or item.get("chat_type") or "private").lower()
                is_group = mtype_raw in ("group", "topic", "topic_group") or any(
                    chat_id.endswith(suf) for suf in self.group_id_suffixes
                )
                chat_type = "GROUP" if is_group else "P2P"
                is_self = bool(item.get("is_self") or str(item.get("direction") or "").lower() == "out")
                content = str(item.get("content") or "")
                mtypes = item.get("message_types") if isinstance(item.get("message_types"), list) else []
                has_media = bool(item.get("has_media")) or any(
                    t in ("image", "voice", "record", "video", "file") for t in mtypes
                ) or any(tag in content for tag in ("[图片]", "[语音]", "[视频]", "[文件]", "[文件:", "[链接/文件]"))
                default_cat = "owner_ai_summon" if is_self else f"{self.channel_name}_inbound_{'group' if is_group else 'private'}"
                matched_by = str(item.get("matched_by") or (item.get("gate") or {}).get("category") or default_cat)
                auto_reply_allowed = bool(
                    item.get("auto_reply_allowed", True if is_self else self.default_auto_reply_allowed)
                )
                ev_time = str(
                    item.get("queued_at") or item.get("local_time") or item.get("event_time") or item.get("time") or ""
                ).replace("T", " ")
                msg_id_str = str(item.get("message_id") or item.get("msg_id") or "")
                norm: Dict[str, Any] = {
                    "channel": self.channel_name,
                    "event_kind": str(item.get("event_kind") or "message"),
                    "id": 0,
                    "channel_event_id": eid,
                    "source_inbox_id": int(item.get("source_inbox_id") or eid),
                    "msg_id": msg_id_str,
                    "time": ev_time,
                    "chat_id": chat_id,
                    "chat_name": chat_name,
                    "chat_type": chat_type,
                    "sender_id": str(item.get("user_id") or item.get("sender_id") or ""),
                    "sender_name": str(item.get("sender_nickname") or item.get("sender_name") or item.get("user_id") or ""),
                    "direction": "out" if is_self else "in",
                    "msg_type": "MEDIA" if has_media else "TEXT",
                    "has_media": has_media,
                    "local_media_path": str(item.get("local_media_path") or ""),
                    "voice_transcript": str(item.get("voice_transcript") or ""),
                    "root_id": str(item.get("root_id") or ""),
                    "parent_id": str(item.get("parent_id") or ""),
                    "position": int(item.get("position") or 0),
                    "scope": str(item.get("scope") or "chat"),
                    "anchor": str(item.get("anchor") or ""),
                    "content": content,
                    "prompt": str(item.get("prompt") or item.get("instruction") or content),
                    "matched_prefix": str(item.get("matched_prefix") or ""),
                    "auto_reply_allowed": auto_reply_allowed,
                    "reply_identity": self.reply_identity,
                    "gate": {
                        "layer": str(item.get("gate_layer") or (item.get("gate") or {}).get("layer") or "rule"),
                        "category": matched_by,
                        "route_hint": str((item.get("gate") or {}).get("route_hint") or ""),
                        "reason": str(item.get("gate_reason") or item.get("rule_name") or matched_by),
                    },
                }
                norm.update(self.format_reply_hints(norm))
                out.append(norm)
        out.sort(key=lambda e: (str(e.get("time") or ""), int(e.get("channel_event_id") or 0)))
        return out

    def _load_recent_ai_sent(self, window_secs: float = 600.0) -> List[Dict[str, Any]]:
        if not self.ai_sent_path.is_file():
            return []
        now_ts = time.time()
        out: List[Dict[str, Any]] = []
        for raw_line in self.ai_sent_path.read_text(encoding="utf-8", errors="replace").splitlines():
            line = raw_line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if isinstance(obj, dict) and (now_ts - float(obj.get("ts") or 0.0)) <= window_secs:
                out.append(obj)
        return out

    def fetch_recent_context(self, ev: Dict[str, Any], limit: int = 8) -> List[Dict[str, Any]]:
        chat_id = str(ev.get("chat_id") or "").strip()
        if not chat_id or not self.context_db_path or not self.context_db_path.is_file():
            return []
        try:
            con = sqlite3.connect(platform_compat.sqlite_ro_uri(self.context_db_path), uri=True, timeout=3.0)
            con.row_factory = sqlite3.Row
        except Exception:
            return []
        try:
            up_to = int(ev.get("source_inbox_id") or ev.get("channel_event_id") or 10**12)
            rows = con.execute(
                f"""
                SELECT id, message_id, local_time, event_time, is_self, sender_nickname, user_id, content
                FROM {self.context_table}
                WHERE chat_id = ? AND id <= ?
                ORDER BY id DESC
                LIMIT ?
                """,
                (chat_id, up_to, max(1, int(limit))),
            ).fetchall()
            out: List[Dict[str, Any]] = []
            for r in reversed(rows):
                out.append(
                    {
                        "id": int(r["id"]),
                        "msg_id": str(r["message_id"] or ""),
                        "time": str(r["local_time"] or r["event_time"] or ""),
                        "dir": "out" if bool(r["is_self"]) else "in",
                        "sender": str(r["sender_nickname"] or r["user_id"] or ""),
                        "type": "TEXT",
                        "content": str(r["content"] or "").replace("\n", " / ")[:240],
                    }
                )
            return out
        except Exception:
            return []
        finally:
            con.close()

    def check_live_chat_guard(self, ev: Dict[str, Any], live_guard_secs: int = 180) -> Dict[str, Any]:
        direction = str(ev.get("direction") or "").lower()
        cat = str((ev.get("gate") or {}).get("category") or "")
        chat_id = str(ev.get("chat_id") or "").strip()
        if (
            not chat_id
            or direction != "in"
            or cat == "owner_ai_summon"
            or not self.context_db_path
            or not self.context_db_path.is_file()
        ):
            return {"blocked": False}

        ai_sent = self._load_recent_ai_sent(window_secs=600.0)
        sent_mids = {str(x.get("message_id") or "") for x in ai_sent if x.get("message_id")}
        sent_fps = {
            (str(x.get("chat_id") or ""), str(x.get("fingerprint") or ""))
            for x in ai_sent
            if x.get("fingerprint")
        }
        source_inbox_id = int(ev.get("source_inbox_id") or ev.get("channel_event_id") or 0)
        try:
            con = sqlite3.connect(platform_compat.sqlite_ro_uri(self.context_db_path), uri=True, timeout=3.0)
            con.row_factory = sqlite3.Row
        except Exception:
            return {"blocked": False}
        try:
            rows = con.execute(
                f"""
                SELECT id, message_id, observed_at, local_time, content
                FROM {self.context_table}
                WHERE chat_id = ? AND is_self = 1 AND id > ?
                ORDER BY id DESC
                LIMIT 5
                """,
                (chat_id, source_inbox_id),
            ).fetchall()
            manual_msgs: List[Dict[str, Any]] = []
            for r in rows:
                mid = str(r["message_id"] or "")
                txt = str(r["content"] or "")
                fp = content_fingerprint(txt)
                if (mid and mid in sent_mids) or ((chat_id, fp) in sent_fps):
                    continue
                manual_msgs.append(
                    {
                        "id": int(r["id"]),
                        "msg_id": mid,
                        "time": str(r["local_time"] or r["observed_at"] or ""),
                        "content": txt[:120],
                        "reason": f"owner_manual_reply_in_{self.channel_name}",
                    }
                )
            if manual_msgs:
                return {
                    "blocked": True,
                    "reason": f"owner_manual_reply_in_{self.channel_name}",
                    "owner_messages": manual_msgs[:3],
                }
            return {"blocked": False}
        except Exception:
            return {"blocked": False}
        finally:
            con.close()

    def health_check(self) -> Dict[str, Any]:
        return {
            "ok": self.state_dir.is_dir() or self.queue_path.is_file(),
            "channel": self.channel_name,
            "kind": "jsonl_queue",
            "merge_into_lane": self.merge_into_lane,
            "queue_exists": self.queue_path.is_file(),
            "cursor_exists": self.cursor_path.is_file(),
            "context_db_exists": bool(self.context_db_path and self.context_db_path.is_file()),
            "capabilities": self.capabilities(),
        }


def _load_python_plugin_adapter(spec: Dict[str, Any]) -> Optional[ChannelAdapter]:
    ep = str(spec.get("entrypoint") or "").strip()
    if ":" not in ep:
        return None
    mod_name, cls_name = ep.split(":", 1)
    try:
        mod = importlib.import_module(mod_name.strip())
        cls = getattr(mod, cls_name.strip())
        inst = cls(spec)
        if isinstance(inst, ChannelAdapter):
            return inst
    except Exception:
        return None
    return None


def load_external_channel_adapters(
    cfg: Optional[Dict[str, Any]],
    *,
    lane: Optional[str] = None,
) -> List[ChannelAdapter]:
    """Instantiate all enabled external ChannelAdapters from `config.json -> channels.external`."""
    if not isinstance(cfg, dict):
        return []
    ch_cfg = cfg.get("channels")
    if not isinstance(ch_cfg, dict):
        return []
    raw_list = ch_cfg.get("external")
    if not isinstance(raw_list, list):
        return []

    adapters: List[ChannelAdapter] = []
    seen_names: set[str] = set()
    for spec in raw_list:
        if not isinstance(spec, dict) or not bool(spec.get("enabled", False)):
            continue
        name = str(spec.get("name") or "").strip()
        if not name or name in seen_names or name == "feishu":
            continue
        kind = str(spec.get("kind") or "jsonl_queue").strip().lower()
        adapter: Optional[ChannelAdapter] = None
        if kind == "jsonl_queue":
            adapter = JsonlQueueChannelAdapter(spec)
        elif kind == "python_plugin":
            adapter = _load_python_plugin_adapter(spec)
        if adapter is None:
            continue
        if lane and adapter.merge_into_lane != lane:
            continue
        seen_names.add(name)
        adapters.append(adapter)
    return adapters


def list_all_channel_adapters(cfg: Optional[Dict[str, Any]]) -> List[ChannelAdapter]:
    """Return built-in Feishu adapter plus all enabled external adapters."""
    return [FeishuChannelAdapter(), *load_external_channel_adapters(cfg)]


def main() -> int:
    parser = argparse.ArgumentParser(description="ChannelAdapter registry & health CLI")
    parser.add_argument("--config", default=str(avatar_paths.get_config_path()))
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list", help="List built-in and enabled external channel adapters")
    sub.add_parser("health", help="Run health_check() across configured channel adapters")
    args = parser.parse_args()

    cfg_path = Path(args.config).expanduser()
    cfg: Dict[str, Any] = {}
    if cfg_path.is_file():
        try:
            cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        except Exception:
            cfg = {}
    adapters = list_all_channel_adapters(cfg)
    if args.cmd == "list":
        print(
            json.dumps(
                [
                    {
                        "channel": a.channel_name,
                        "merge_into_lane": a.merge_into_lane,
                        "capabilities": a.capabilities(),
                    }
                    for a in adapters
                ],
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    if args.cmd == "health":
        print(json.dumps([a.health_check() for a in adapters], ensure_ascii=False, indent=2))
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
