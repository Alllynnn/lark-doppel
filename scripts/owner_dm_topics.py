#!/usr/bin/env python3
"""Event-level topic registry for Owner Bot DM.

Maps each logical event / task to a single Feishu topic root (`om_*` + optional numeric `msg_id`)
so that all related cards, follow-ups, card-button confirmations, and completion reports stay
grouped inside one clean Feishu topic instead of flooding the main DM stream.

Key separation rules:
- One-off worker threads (`source_thread`) automatically attach all sends within `thread_ttl_secs`
  (default 72h) to the same event topic via `by_thread`.
- Persistent coordinator threads (master / PMO / direct-route & project coordinators) NEVER
  auto-merge unrelated events by `source_thread`; they group per event via:
  1. explicit `--topic-key` / `--event-id`,
  2. replying to a user message / topic (`--reply-to`), or
  3. following a card callback's propagated `--root <event_root_om_id>`.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import platform_compat  # noqa: E402

DEFAULT_STATE_DIR = avatar_paths.get_state_dir()
DEFAULT_STORE_NAME = "owner-dm-event-topics.json"
DEFAULT_STORE_PATH = DEFAULT_STATE_DIR / DEFAULT_STORE_NAME

DEFAULT_THREAD_TTL_SECS = 72 * 3600
DEFAULT_EVENT_KEY_TTL_SECS = 7 * 86400
DEFAULT_LOOKUP_TTL_SECS = 14 * 86400
DEFAULT_MAX_ENTRIES = 500
MAX_MESSAGES_PER_TOPIC = 60

_LEGACY_MASTER_IDS: Set[str] = set()

_NON_WORKER_EXACT: Set[str] = {
    "master",
    "main-router",
    "l0",
    "l0_local",
    "none",
    "unknown",
}

_NON_WORKER_PREFIXES = ("daemon:", "fast_l0:", "moment:", "instant_ack")


def get_event_threading_config(cfg: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Return normalized `owner_bot_dm.event_threading` settings with safe defaults."""
    cfg_d = cfg if isinstance(cfg, dict) else {}
    dm = cfg_d.get("owner_bot_dm") if isinstance(cfg_d.get("owner_bot_dm"), dict) else {}
    raw = dm.get("event_threading") if isinstance(dm.get("event_threading"), dict) else {}

    def _float_val(key: str, default: float, lo: float, hi: float) -> float:
        try:
            v = float(raw.get(key, default))
        except Exception:
            v = default
        return max(lo, min(hi, v))

    def _int_val(key: str, default: int, lo: int, hi: int) -> int:
        try:
            v = int(raw.get(key, default))
        except Exception:
            v = default
        return max(lo, min(hi, v))

    return {
        "enabled": bool(raw.get("enabled", True)),
        "store_file": str(raw.get("store_file") or "").strip(),
        "reply_main_msg_in_thread": bool(raw.get("reply_main_msg_in_thread", True)),
        "follow_quoted_card_topic": bool(raw.get("follow_quoted_card_topic", True)),
        "auto_thread_by_source_thread": bool(raw.get("auto_thread_by_source_thread", True)),
        "thread_ttl_secs": _float_val("thread_ttl_secs", DEFAULT_THREAD_TTL_SECS, 300.0, 30 * 86400.0),
        "event_key_ttl_secs": _float_val("event_key_ttl_secs", DEFAULT_EVENT_KEY_TTL_SECS, 300.0, 60 * 86400.0),
        "lookup_ttl_secs": _float_val("lookup_ttl_secs", DEFAULT_LOOKUP_TTL_SECS, 3600.0, 90 * 86400.0),
        "max_entries": _int_val("max_entries", DEFAULT_MAX_ENTRIES, 50, 2000),
        "persistent_threads": [
            str(x).strip()
            for x in (raw.get("persistent_threads") or [])
            if str(x).strip()
        ],
    }


def resolve_store_path(
    cfg: Optional[Dict[str, Any]] = None,
    *,
    explicit_path: Optional[Path] = None,
    fallback_dir: Optional[Path] = None,
) -> Path:
    """Resolve the event-topic store path while preserving unit-test isolation."""
    if explicit_path is not None:
        return Path(explicit_path).expanduser()
    et_cfg = get_event_threading_config(cfg)
    if et_cfg["store_file"]:
        return Path(et_cfg["store_file"]).expanduser()
    if fallback_dir is not None:
        return Path(fallback_dir).expanduser() / DEFAULT_STORE_NAME
    # If cfg explicitly relocates sibling state files (e.g. inside a test tmpdir), colocate there
    if isinstance(cfg, dict):
        default_dir = avatar_paths.get_state_dir().resolve()
        candidates: List[str] = []
        pmo = cfg.get("pmo_collaboration")
        if isinstance(pmo, dict):
            candidates.append(str(pmo.get("dispatch_log_file") or "").strip())
        ic = cfg.get("interactive_cards")
        if isinstance(ic, dict):
            candidates.append(str(ic.get("active_card_state_file") or "").strip())
            wb = ic.get("review_workbench")
            if isinstance(wb, dict):
                candidates.append(str(wb.get("state_file") or "").strip())
        for raw_p in candidates:
            if not raw_p:
                continue
            try:
                p_dir = Path(raw_p).expanduser().parent.resolve()
                if p_dir != default_dir:
                    return p_dir / DEFAULT_STORE_NAME
            except OSError:
                continue
    return avatar_paths.get_state_dir() / DEFAULT_STORE_NAME


def normalize_topic_key(raw: str) -> str:
    """Normalize an explicit `--topic-key` / `--event-id` into a canonical lookup key."""
    s = str(raw or "").strip()
    if not s:
        return ""
    s = re.sub(r"\s+", "-", s)
    return s[:120].lower()


def _resolve_alias_local(tid: str, cfg: Optional[Dict[str, Any]]) -> str:
    cur = str(tid or "").strip()
    if not cur or not isinstance(cfg, dict):
        return cur
    aliases: Dict[str, str] = {}
    raw_aliases = cfg.get("thread_aliases")
    if isinstance(raw_aliases, dict):
        for k, v in raw_aliases.items():
            ks, vs = str(k or "").strip(), str(v or "").strip()
            if ks and vs and ks != vs:
                aliases[ks] = vs
    visited: Set[str] = {cur}
    for _ in range(10):
        nxt = aliases.get(cur)
        if not nxt or nxt in visited:
            break
        visited.add(nxt)
        cur = nxt
    return cur


def get_persistent_coordinator_threads(cfg: Optional[Dict[str, Any]]) -> Set[str]:
    """Return all persistent multi-event coordinator threads that must NOT auto-merge by source_thread."""
    out: Set[str] = set(_LEGACY_MASTER_IDS)
    if not isinstance(cfg, dict):
        return out

    def _add(val: Any) -> None:
        s = str(val or "").strip()
        if s:
            out.add(s)
            aliased = _resolve_alias_local(s, cfg)
            if aliased:
                out.add(aliased)

    _add(cfg.get("master_thread_id"))
    _add(cfg.get("legacy_master_thread_id"))
    for rtid in (cfg.get("retired_master_thread_ids") or []):
        _add(rtid)

    pmo = cfg.get("pmo_collaboration")
    if isinstance(pmo, dict):
        _add(pmo.get("pmo_thread_id"))

    for route in (cfg.get("direct_webhook_routes") or []):
        if isinstance(route, dict):
            _add(route.get("target_thread_id"))
            _add(route.get("dispatcher_thread_id"))

    for route in (cfg.get("bot_group_routes") or []):
        if isinstance(route, dict):
            _add(route.get("dispatcher_thread_id"))
            _add(route.get("target_thread_id"))

    ctb = cfg.get("chat_thread_bindings")
    if isinstance(ctb, dict):
        for spec in ctb.values():
            if isinstance(spec, dict):
                _add(spec.get("thread_id"))

    lr = cfg.get("lane_rotations")
    if isinstance(lr, dict) and isinstance(lr.get("lanes"), dict):
        for spec in lr["lanes"].values():
            if isinstance(spec, dict):
                _add(spec.get("previous_thread_id"))

    perms = cfg.get("permissions")
    if isinstance(perms, dict):
        ir = perms.get("identity_routing")
        if isinstance(ir, dict) and isinstance(ir.get("identities"), dict):
            for ispec in ir["identities"].values():
                if isinstance(ispec, dict):
                    _add(ispec.get("master_thread_id"))
                    _add(ispec.get("target_thread_id"))

    et_cfg = get_event_threading_config(cfg)
    for pt in et_cfg["persistent_threads"]:
        _add(pt)

    return out


def is_non_worker_thread(source_thread: str, cfg: Optional[Dict[str, Any]] = None) -> bool:
    s = str(source_thread or "").strip()
    if not s:
        return True
    low = s.lower()
    if low in _NON_WORKER_EXACT or low.startswith(_NON_WORKER_PREFIXES):
        return True
    if isinstance(cfg, dict):
        master = str(cfg.get("master_thread_id") or "").strip()
        if master and s == master:
            return True
        legacy = str(cfg.get("legacy_master_thread_id") or "").strip()
        if legacy and s == legacy:
            return True
        if s in _LEGACY_MASTER_IDS:
            return True
        for rtid in (cfg.get("retired_master_thread_ids") or []):
            if str(rtid or "").strip() == s:
                return True
    return False


def is_auto_threadable_worker(source_thread: str, cfg: Optional[Dict[str, Any]] = None) -> bool:
    """Return True iff `source_thread` is a one-off worker eligible for automatic per-thread topic grouping."""
    s = str(source_thread or "").strip()
    if is_non_worker_thread(s, cfg):
        return False
    canonical = _resolve_alias_local(s, cfg)
    persistent = get_persistent_coordinator_threads(cfg)
    return s not in persistent and canonical not in persistent


def _empty_store() -> Dict[str, Any]:
    return {
        "version": 1,
        "updated_at": "",
        "topics": {},
        "by_thread": {},
        "by_event_key": {},
        "by_numeric_root": {},
        "by_message_om": {},
    }


def _is_test_blocked(path: Path) -> bool:
    if os.environ.get("FEISHU_TEST_MODE") != "1":
        return False
    try:
        resolved = path.resolve()
        defaults = {
            DEFAULT_STORE_PATH.resolve(),
            (avatar_paths.get_state_dir() / DEFAULT_STORE_NAME).resolve(),
        }
        return resolved in defaults
    except OSError:
        return False


def _load_store(path: Path) -> Dict[str, Any]:
    if _is_test_blocked(path) or not path.is_file():
        return _empty_store()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return _empty_store()
        out = _empty_store()
        out["updated_at"] = str(data.get("updated_at") or "")
        for key in ("topics", "by_thread", "by_event_key", "by_numeric_root", "by_message_om"):
            val = data.get(key)
            if isinstance(val, dict):
                out[key] = dict(val)
        return out
    except Exception:
        return _empty_store()


def _save_store_atomic(path: Path, data: Dict[str, Any]) -> None:
    platform_compat.atomic_write_text(
        path,
        json.dumps(data, ensure_ascii=False, indent=2) + "\n",
        mode=0o600,
    )


def _prune_store(data: Dict[str, Any], *, now_ts: float, lookup_ttl_secs: float, max_entries: int) -> None:
    topics = data.get("topics") if isinstance(data.get("topics"), dict) else {}
    cutoff = now_ts - float(lookup_ttl_secs)

    alive: Dict[str, Dict[str, Any]] = {}
    for root_om, rec in topics.items():
        if not isinstance(rec, dict) or not str(root_om).startswith("om_"):
            continue
        upd = float(rec.get("updated_ts") or rec.get("created_ts") or 0.0)
        if upd > 0 and upd < cutoff:
            continue
        alive[root_om] = rec

    if len(alive) > max_entries:
        ordered = sorted(
            alive.items(),
            key=lambda kv: float(kv[1].get("updated_ts") or kv[1].get("created_ts") or 0.0),
            reverse=True,
        )[:max_entries]
        alive = dict(ordered)

    valid_roots = set(alive.keys())
    data["topics"] = alive
    for idx_key in ("by_thread", "by_event_key", "by_numeric_root", "by_message_om"):
        idx = data.get(idx_key)
        if isinstance(idx, dict):
            data[idx_key] = {k: v for k, v in idx.items() if str(v) in valid_roots}


def _record_is_fresh(rec: Optional[Dict[str, Any]], *, ttl_secs: float, now_ts: Optional[float] = None) -> bool:
    if not isinstance(rec, dict):
        return False
    now = now_ts if now_ts is not None else time.time()
    upd = float(rec.get("updated_ts") or rec.get("created_ts") or 0.0)
    if upd <= 0:
        return True
    return (now - upd) <= float(ttl_secs)


def resolve_canonical_root(
    om_id: str,
    *,
    store_path: Path = DEFAULT_STORE_PATH,
) -> str:
    """Resolve an `om_*` message ID (root or child inside a topic) to its canonical topic root `om_*`."""
    oid = str(om_id or "").strip()
    if not oid.startswith("om_"):
        return ""
    data = _load_store(store_path)
    if oid in data["topics"]:
        return oid
    mapped = str(data["by_message_om"].get(oid) or "").strip()
    if mapped.startswith("om_") and mapped in data["topics"]:
        return mapped
    return oid


def get_topic_record(
    root_om_id: str,
    *,
    store_path: Path = DEFAULT_STORE_PATH,
) -> Optional[Dict[str, Any]]:
    oid = str(root_om_id or "").strip()
    if not oid:
        return None
    data = _load_store(store_path)
    canon = oid if oid in data["topics"] else str(data["by_message_om"].get(oid) or "").strip()
    rec = data["topics"].get(canon)
    return dict(rec) if isinstance(rec, dict) else None


def find_by_event_key(
    topic_key: str,
    *,
    chat_id: str = "",
    ttl_secs: float = DEFAULT_EVENT_KEY_TTL_SECS,
    store_path: Path = DEFAULT_STORE_PATH,
    now_ts: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    nk = normalize_topic_key(topic_key)
    if not nk:
        return None
    data = _load_store(store_path)
    root_om = str(data["by_event_key"].get(nk) or "").strip()
    if not root_om:
        return None
    rec = data["topics"].get(root_om)
    if not isinstance(rec, dict):
        return None
    if chat_id and rec.get("chat_id") and str(rec["chat_id"]) != str(chat_id):
        return None
    if not _record_is_fresh(rec, ttl_secs=ttl_secs, now_ts=now_ts):
        return None
    return dict(rec)


def find_by_thread(
    source_thread: str,
    *,
    cfg: Optional[Dict[str, Any]] = None,
    chat_id: str = "",
    ttl_secs: float = DEFAULT_THREAD_TTL_SECS,
    store_path: Path = DEFAULT_STORE_PATH,
    now_ts: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    tid = _resolve_alias_local(str(source_thread or "").strip(), cfg)
    if not tid or not is_auto_threadable_worker(tid, cfg):
        return None
    data = _load_store(store_path)
    root_om = str(data["by_thread"].get(tid) or "").strip()
    if not root_om:
        return None
    rec = data["topics"].get(root_om)
    if not isinstance(rec, dict):
        return None
    if chat_id and rec.get("chat_id") and str(rec["chat_id"]) != str(chat_id):
        return None
    if not _record_is_fresh(rec, ttl_secs=ttl_secs, now_ts=now_ts):
        return None
    return dict(rec)


def lookup_by_ref(
    ref_id: str,
    *,
    om_map: Optional[Dict[str, str]] = None,
    chat_id: str = "",
    store_path: Path = DEFAULT_STORE_PATH,
    ttl_secs: float = DEFAULT_LOOKUP_TTL_SECS,
    now_ts: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """O(1) lookup of an event topic by numeric root_id, `om_*` root_id, child `om_*`, or `om_map`."""
    rid = str(ref_id or "").strip()
    if not rid:
        return None
    data = _load_store(store_path)
    candidates: List[Tuple[str, str]] = []
    if rid.startswith("om_"):
        if rid in data["topics"]:
            candidates.append((rid, "event_topic_root_om"))
        mapped = str(data["by_message_om"].get(rid) or "").strip()
        if mapped:
            candidates.append((mapped, "event_topic_child_om"))
    else:
        mapped_num = str(data["by_numeric_root"].get(rid) or "").strip()
        if mapped_num:
            candidates.append((mapped_num, "event_topic_numeric_root"))
        if isinstance(om_map, dict):
            om_from_cache = str(om_map.get(rid) or "").strip()
            if om_from_cache:
                if om_from_cache in data["topics"]:
                    candidates.append((om_from_cache, "event_topic_om_cache_root"))
                mapped_child = str(data["by_message_om"].get(om_from_cache) or "").strip()
                if mapped_child:
                    candidates.append((mapped_child, "event_topic_om_cache_child"))

    for root_om, via in candidates:
        rec = data["topics"].get(root_om)
        if not isinstance(rec, dict):
            continue
        if chat_id and rec.get("chat_id") and str(rec["chat_id"]) != str(chat_id):
            continue
        if not _record_is_fresh(rec, ttl_secs=ttl_secs, now_ts=now_ts):
            continue
        out = dict(rec)
        out["matched_via"] = via
        return out
    return None


def lookup_by_timestamp_and_snippet(
    create_time: int,
    content_snippet: str = "",
    *,
    chat_id: str = "",
    window_secs: float = 25.0,
    store_path: Path = DEFAULT_STORE_PATH,
) -> Optional[Dict[str, Any]]:
    """Fallback lookup for older bot-authored topic roots beyond dispatch-log scan window."""
    ct = int(create_time or 0)
    if ct > 10_000_000_000:
        ct //= 1000
    if ct <= 0:
        return None
    data = _load_store(store_path)
    matches: List[Tuple[float, Dict[str, Any]]] = []
    for rec in data["topics"].values():
        if not isinstance(rec, dict):
            continue
        if chat_id and rec.get("chat_id") and str(rec["chat_id"]) != str(chat_id):
            continue
        cts = float(rec.get("created_ts") or 0.0)
        if cts <= 0:
            continue
        diff = abs(cts - float(ct))
        if diff <= window_secs:
            matches.append((diff, rec))
    if not matches:
        return None
    if len(matches) == 1:
        out = dict(matches[0][1])
        out["matched_via"] = "event_topic_time_unique"
        return out
    snippet = str(content_snippet or "").strip()
    if snippet:
        titled: List[Tuple[float, Dict[str, Any]]] = []
        for diff, rec in matches:
            title = str(rec.get("title") or "").strip()
            probe = title[:24].strip()
            if probe and len(probe) >= 4 and probe in snippet:
                titled.append((diff, rec))
        if titled:
            titled.sort(key=lambda x: x[0])
            out = dict(titled[0][1])
            out["matched_via"] = "event_topic_time_title"
            return out
    return None


def record_topic_message(
    *,
    root_om_id: str,
    sent_msg_id: str = "",
    root_numeric_id: str = "",
    chat_id: str = "",
    source_thread: str = "",
    topic_key: str = "",
    title: str = "",
    cfg: Optional[Dict[str, Any]] = None,
    store_path: Path = DEFAULT_STORE_PATH,
    allow_bind_thread: bool = True,
    now_ts: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """Atomically record a root/child message in the Owner DM event topic registry."""
    root_om = str(root_om_id or "").strip()
    if not root_om.startswith("om_"):
        return None
    sent_om = str(sent_msg_id or "").strip()
    num_root = str(root_numeric_id or "").strip()
    if num_root.startswith("om_"):
        num_root = ""
    norm_key = normalize_topic_key(topic_key)
    raw_tid = _resolve_alias_local(str(source_thread or "").strip(), cfg)
    et_cfg = get_event_threading_config(cfg)
    now = float(now_ts if now_ts is not None else time.time())
    now_iso = datetime.fromtimestamp(now).isoformat(timespec="seconds")

    if _is_test_blocked(store_path):
        return None
    try:
        store_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = store_path.with_suffix(".lock")
        with open(lock_path, "a+", encoding="utf-8") as lf:
            with platform_compat.file_lock(lf, exclusive=True):
                data = _load_store(store_path)
                # Normalize if root_om is actually an already-known child message
                if root_om not in data["topics"]:
                    canon = str(data["by_message_om"].get(root_om) or "").strip()
                    if canon.startswith("om_") and canon in data["topics"]:
                        root_om = canon

                rec = data["topics"].get(root_om)
                if not isinstance(rec, dict):
                    rec = {
                        "root_om_id": root_om,
                        "root_numeric_id": num_root,
                        "chat_id": str(chat_id or ""),
                        "source_thread": "",
                        "topic_key": norm_key,
                        "title": str(title or "").strip()[:100],
                        "message_om_ids": [root_om],
                        "created_ts": now,
                        "updated_ts": now,
                        "updated_at": now_iso,
                    }
                else:
                    rec = dict(rec)
                    if num_root and not rec.get("root_numeric_id"):
                        rec["root_numeric_id"] = num_root
                    if chat_id and not rec.get("chat_id"):
                        rec["chat_id"] = str(chat_id)
                    if norm_key and not rec.get("topic_key"):
                        rec["topic_key"] = norm_key
                    if title and not rec.get("title"):
                        rec["title"] = str(title).strip()[:100]
                    rec["updated_ts"] = now
                    rec["updated_at"] = now_iso

                if raw_tid and not is_non_worker_thread(raw_tid, cfg):
                    rec["source_thread"] = raw_tid

                mids = list(rec.get("message_om_ids") or [])
                if root_om not in mids:
                    mids.insert(0, root_om)
                if sent_om.startswith("om_") and sent_om not in mids:
                    mids.append(sent_om)
                if len(mids) > MAX_MESSAGES_PER_TOPIC:
                    mids = [mids[0], *mids[-(MAX_MESSAGES_PER_TOPIC - 1) :]]
                rec["message_om_ids"] = mids

                data["topics"][root_om] = rec
                data["by_message_om"][root_om] = root_om
                if sent_om.startswith("om_"):
                    data["by_message_om"][sent_om] = root_om
                if num_root:
                    data["by_numeric_root"][num_root] = root_om
                if norm_key:
                    data["by_event_key"][norm_key] = root_om
                if allow_bind_thread and raw_tid and is_auto_threadable_worker(raw_tid, cfg):
                    data["by_thread"][raw_tid] = root_om

                _prune_store(
                    data,
                    now_ts=now,
                    lookup_ttl_secs=et_cfg["lookup_ttl_secs"],
                    max_entries=et_cfg["max_entries"],
                )
                data["updated_at"] = now_iso
                _save_store_atomic(store_path, data)
                return dict(rec)
    except Exception:
        return None


def bind_numeric_root(
    root_om_id: str,
    numeric_id: str,
    *,
    source_thread: str = "",
    chat_id: str = "",
    title: str = "",
    cfg: Optional[Dict[str, Any]] = None,
    store_path: Path = DEFAULT_STORE_PATH,
) -> bool:
    """Backfill `numeric_id -> root_om_id` when inbound DB lookup resolves a bot-authored card root."""
    oid = str(root_om_id or "").strip()
    nid = str(numeric_id or "").strip()
    if not oid.startswith("om_") or not nid or nid.startswith("om_"):
        return False
    res = record_topic_message(
        root_om_id=oid,
        root_numeric_id=nid,
        chat_id=chat_id,
        source_thread=source_thread,
        title=title,
        cfg=cfg,
        store_path=store_path,
        allow_bind_thread=False,
    )
    return res is not None


def touch_topic_root(
    root_om_id: str,
    *,
    child_om_id: str = "",
    source_thread: str = "",
    topic_key: str = "",
    chat_id: str = "",
    title: str = "",
    cfg: Optional[Dict[str, Any]] = None,
    store_path: Path = DEFAULT_STORE_PATH,
) -> Optional[Dict[str, Any]]:
    """Touch or lazily register an event topic root (e.g. on interactive card click)."""
    return record_topic_message(
        root_om_id=root_om_id,
        sent_msg_id=child_om_id,
        chat_id=chat_id,
        source_thread=source_thread,
        topic_key=topic_key,
        title=title,
        cfg=cfg,
        store_path=store_path,
        allow_bind_thread=True,
    )


def replace_broken_root(
    old_root_om_id: str,
    new_root_om_id: str,
    *,
    source_thread: str = "",
    topic_key: str = "",
    chat_id: str = "",
    title: str = "",
    cfg: Optional[Dict[str, Any]] = None,
    store_path: Path = DEFAULT_STORE_PATH,
) -> Optional[Dict[str, Any]]:
    """Replace an unusable/deleted topic root after fallback to a fresh main-stream root."""
    return record_topic_message(
        root_om_id=new_root_om_id,
        sent_msg_id=new_root_om_id,
        chat_id=chat_id,
        source_thread=source_thread,
        topic_key=topic_key,
        title=title,
        cfg=cfg,
        store_path=store_path,
        allow_bind_thread=True,
    )
