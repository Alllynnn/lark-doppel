#!/usr/bin/env python3
"""Unified SQLite WAL state ledger for the Feishu AI Avatar control plane.

Provides transactional, crash-safe, concurrent-safe persistence (dual-write alongside
legacy JSON/JSONL files) for:
  - `events`: every queued inbound event across all lanes
  - `deliveries`: per-target thread dispatch attempts & durable deduplication
  - `decisions`: persistent interactive card approval state machine
  - `bindings`: active topic-to-thread bindings with atomic TTL touch & prune
  - `receipts`: structured outbound Feishu dispatch ledger (separating instant_ack vs business reply)

All public functions are fail-safe (never crash callers on transient IO issues) and accept
an optional `db_path` so unit tests stay 100% isolated in temporary directories.
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import inbox_queue  # noqa: E402
import platform_compat  # noqa: E402

STATE_DIR = avatar_paths.get_state_dir()
DEFAULT_DB_PATH = STATE_DIR / "feishu-state.db"

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS events (
    event_key TEXT PRIMARY KEY,
    lane TEXT NOT NULL,
    event_kind TEXT NOT NULL DEFAULT 'message',
    msg_id TEXT NOT NULL DEFAULT '',
    db_id INTEGER NOT NULL DEFAULT 0,
    reaction_id INTEGER NOT NULL DEFAULT 0,
    bot_p2p_id INTEGER NOT NULL DEFAULT 0,
    chat_id TEXT NOT NULL DEFAULT '',
    chat_name TEXT NOT NULL DEFAULT '',
    root_id TEXT NOT NULL DEFAULT '',
    sender_name TEXT NOT NULL DEFAULT '',
    is_owner INTEGER NOT NULL DEFAULT 0,
    gate_category TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'queued',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_events_lane_status ON events(lane, status);
CREATE INDEX IF NOT EXISTS idx_events_msg_id ON events(msg_id);
CREATE INDEX IF NOT EXISTS idx_events_created_at ON events(created_at);

CREATE TABLE IF NOT EXISTS deliveries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    lane TEXT NOT NULL,
    target_thread TEXT NOT NULL,
    msg_id TEXT NOT NULL DEFAULT '',
    event_key TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    run_id TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    created_ts REAL NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_deliveries_dedupe ON deliveries(target_thread, msg_id, status, created_ts);
CREATE INDEX IF NOT EXISTS idx_deliveries_event ON deliveries(target_thread, event_key, status, created_ts);
CREATE INDEX IF NOT EXISTS idx_deliveries_lane_ts ON deliveries(lane, created_ts);

CREATE TABLE IF NOT EXISTS decisions (
    message_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL DEFAULT '',
    decision_id TEXT NOT NULL DEFAULT '',
    action_code TEXT NOT NULL DEFAULT '',
    label TEXT NOT NULL DEFAULT '',
    target_thread TEXT NOT NULL DEFAULT '',
    operator_open_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'dispatched',
    error TEXT NOT NULL DEFAULT '',
    created_ts REAL NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_decisions_event_id ON decisions(event_id);

CREATE TABLE IF NOT EXISTS bindings (
    binding_key TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    project_id TEXT NOT NULL DEFAULT '',
    chat_id TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    updated_ts INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_bindings_updated_ts ON bindings(updated_ts);
CREATE INDEX IF NOT EXISTS idx_bindings_thread_id ON bindings(thread_id);

CREATE TABLE IF NOT EXISTS direct_reviews (
    decision_id TEXT PRIMARY KEY,
    card_id TEXT UNIQUE,
    source_thread TEXT NOT NULL,
    chat_id TEXT NOT NULL,
    reply_to TEXT NOT NULL,
    created REAL NOT NULL,
    snapshot TEXT NOT NULL,
    status TEXT NOT NULL,
    sent_msg_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_direct_reviews_target ON direct_reviews(chat_id, reply_to, status);

CREATE TABLE IF NOT EXISTS personal_delivery_events (
    id INTEGER PRIMARY KEY,
    decision_id TEXT NOT NULL,
    ts REAL NOT NULL,
    status TEXT NOT NULL,
    operator TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    msg_id TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_delivery_decision ON personal_delivery_events(decision_id, ts);

CREATE TABLE IF NOT EXISTS receipts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    chat_id TEXT NOT NULL DEFAULT '',
    chat_name TEXT NOT NULL DEFAULT '',
    msg_id TEXT NOT NULL DEFAULT '',
    reply_to TEXT NOT NULL DEFAULT '',
    root_id TEXT NOT NULL DEFAULT '',
    source_thread TEXT NOT NULL DEFAULT '',
    mode TEXT NOT NULL DEFAULT '',
    is_instant_ack INTEGER NOT NULL DEFAULT 0,
    has_actions INTEGER NOT NULL DEFAULT 0,
    summary TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_receipts_ts ON receipts(ts);
CREATE INDEX IF NOT EXISTS idx_receipts_reply_to ON receipts(reply_to);
CREATE INDEX IF NOT EXISTS idx_receipts_chat_ts ON receipts(chat_id, ts);
"""


def _now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _default_db_path() -> Path:
    return avatar_paths.get_state_dir() / "feishu-state.db"


def _connect(db_path: Optional[Path] = None) -> sqlite3.Connection:
    path = Path(db_path if db_path is not None else _default_db_path()).expanduser()
    path.parent.mkdir(parents=True, exist_ok=True)
    is_new = not path.exists()
    conn = sqlite3.connect(str(path), timeout=5.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.executescript(SCHEMA_SQL)
    if is_new:
        platform_compat.safe_chmod(path, 0o600)
    return conn


def record_queued_events(
    lane: str,
    events: List[Dict[str, Any]],
    *,
    db_path: Optional[Path] = None,
) -> int:
    if not events:
        return 0
    if db_path is None and os.environ.get("FEISHU_TEST_MODE") == "1":
        return 0
    now_iso = _now_iso()
    written = 0
    try:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            for ev in events:
                if not isinstance(ev, dict):
                    continue
                ek = inbox_queue.event_key(lane, ev)
                gate = ev.get("gate") if isinstance(ev.get("gate"), dict) else {}
                conn.execute(
                    """
                    INSERT INTO events (
                        event_key, lane, event_kind, msg_id, db_id, reaction_id, bot_p2p_id,
                        chat_id, chat_name, root_id, sender_name, is_owner, gate_category,
                        status, created_at, updated_at, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?)
                    ON CONFLICT(event_key) DO UPDATE SET
                        updated_at=excluded.updated_at,
                        payload_json=excluded.payload_json
                    """,
                    (
                        ek,
                        lane,
                        str(ev.get("event_kind") or "message"),
                        str(ev.get("msg_id") or ""),
                        int(ev.get("id") or 0),
                        int(ev.get("reaction_id") or 0),
                        int(ev.get("bot_p2p_id") or 0),
                        str(ev.get("chat_id") or ""),
                        str(ev.get("chat_name") or ""),
                        str(ev.get("root_id") or ""),
                        str(ev.get("sender_name") or ""),
                        1 if ev.get("is_owner") or ev.get("owner_ai_summon") else 0,
                        str(gate.get("category") or ""),
                        now_iso,
                        now_iso,
                        json.dumps(ev, ensure_ascii=False)[:16000],
                    ),
                )
                written += 1
            conn.execute("COMMIT;")
        finally:
            conn.close()
    except Exception:
        return 0
    return written


def record_delivery(
    lane: str,
    target_thread: str,
    msg_ids: Iterable[str],
    *,
    events: Optional[List[Dict[str, Any]]] = None,
    status: str = "dispatched",
    run_id: str = "",
    error: str = "",
    db_path: Optional[Path] = None,
) -> int:
    if db_path is None and os.environ.get("FEISHU_TEST_MODE") == "1":
        return 0
    mids = [str(m or "").strip() for m in msg_ids if str(m or "").strip()]
    if events is not None:
        entries = [(str(ev.get("msg_id") or "").strip(), inbox_queue.event_key(lane, ev)) for ev in events]
    else:
        # Legacy callers provide only message IDs, never authorize a reaction/P2P update.
        entries = [(mid, f"{lane}:{mid}" if mid else "") for mid in mids or [""]]
    now_ts = time.time()
    now_iso = _now_iso()
    written = 0
    try:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            for mid, key in entries:
                conn.execute(
                    """
                    INSERT INTO deliveries (lane, target_thread, msg_id, event_key, status, run_id, error, created_ts, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        lane,
                        target_thread,
                        mid,
                        key,
                        status,
                        str(run_id or ""),
                        str(error or "")[:500],
                        now_ts,
                        now_iso,
                    ),
                )
                if events is not None and status == "dispatched":
                    conn.execute(
                        "UPDATE events SET status='dispatched', updated_at=? WHERE event_key=? AND status='queued'",
                        (now_iso, key),
                    )
                elif mid and status == "dispatched":
                    conn.execute(
                        "UPDATE events SET status='dispatched', updated_at=? "
                        "WHERE lane=? AND msg_id=? AND event_kind='message' AND status='queued'",
                        (now_iso, lane, mid),
                    )
                written += 1
            conn.execute("COMMIT;")
        finally:
            conn.close()
    except Exception:
        return 0
    return written


def was_delivered_recently(
    target_thread: str,
    msg_id: str,
    *,
    event_key: str = "",
    window_secs: float = 300.0,
    db_path: Optional[Path] = None,
) -> bool:
    if not target_thread or not (event_key or msg_id):
        return False
    if db_path is None and os.environ.get("FEISHU_TEST_MODE") == "1":
        return False
    cutoff = time.time() - float(window_secs)
    try:
        conn = _connect(db_path)
        try:
            column = "event_key" if event_key else "msg_id"
            row = conn.execute(
                f"SELECT 1 FROM deliveries WHERE target_thread=? AND {column}=? "
                "AND status='dispatched' AND created_ts>=? LIMIT 1",
                (target_thread, event_key or msg_id, cutoff),
            ).fetchone()
            return row is not None
        finally:
            conn.close()
    except Exception:
        return False


def is_decision_completed(
    event_id: str,
    message_id: str,
    *,
    ttl_secs: float = 7 * 86400,
    db_path: Optional[Path] = None,
) -> Optional[str]:
    if not event_id and not message_id:
        return None
    if db_path is None and os.environ.get("FEISHU_TEST_MODE") == "1":
        return None
    cutoff = time.time() - float(ttl_secs)
    try:
        conn = _connect(db_path)
        try:
            if event_id:
                row = conn.execute(
                    "SELECT 1 FROM decisions WHERE event_id=? AND status='dispatched' AND created_ts>=? LIMIT 1",
                    (event_id, cutoff),
                ).fetchone()
                if row is not None:
                    return "duplicate_event"
            if message_id:
                row = conn.execute(
                    "SELECT 1 FROM decisions WHERE message_id=? AND status='dispatched' AND created_ts>=? LIMIT 1",
                    (message_id, cutoff),
                ).fetchone()
                if row is not None:
                    return "card_already_decided"
        finally:
            conn.close()
    except Exception:
        return None
    return None


def record_decision(
    message_id: str,
    event_id: str,
    action_code: str,
    target_thread: str,
    *,
    decision_id: str = "",
    label: str = "",
    operator_open_id: str = "",
    status: str = "dispatched",
    error: str = "",
    db_path: Optional[Path] = None,
) -> bool:
    if not message_id:
        return False
    if db_path is None and os.environ.get("FEISHU_TEST_MODE") == "1":
        return False
    now_ts = time.time()
    now_iso = _now_iso()
    try:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO decisions (
                    message_id, event_id, decision_id, action_code, label,
                    target_thread, operator_open_id, status, error, created_ts, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(message_id) DO UPDATE SET
                    event_id=excluded.event_id,
                    action_code=excluded.action_code,
                    label=excluded.label,
                    target_thread=excluded.target_thread,
                    status=excluded.status,
                    error=excluded.error,
                    created_ts=excluded.created_ts,
                    updated_at=excluded.updated_at
                """,
                (
                    message_id,
                    event_id,
                    decision_id,
                    action_code,
                    label,
                    target_thread,
                    operator_open_id,
                    status,
                    error[:500],
                    now_ts,
                    now_iso,
                ),
            )
            conn.execute("COMMIT;")
        finally:
            conn.close()
        return True
    except Exception:
        return False


def upsert_binding(
    binding_key: str,
    thread_id: str,
    *,
    project_id: str = "",
    chat_id: str = "",
    title: str = "",
    updated_ts: Optional[int] = None,
    updated_at: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> bool:
    if not binding_key or not thread_id:
        return False
    if db_path is None and os.environ.get("FEISHU_TEST_MODE") == "1":
        return False
    ts = int(updated_ts if updated_ts is not None else time.time())
    iso = updated_at or _now_iso()
    try:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO bindings (binding_key, thread_id, project_id, chat_id, title, updated_ts, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(binding_key) DO UPDATE SET
                    thread_id=excluded.thread_id,
                    project_id=CASE WHEN excluded.project_id != '' THEN excluded.project_id ELSE bindings.project_id END,
                    chat_id=CASE WHEN excluded.chat_id != '' THEN excluded.chat_id ELSE bindings.chat_id END,
                    title=CASE WHEN excluded.title != '' THEN excluded.title ELSE bindings.title END,
                    updated_ts=excluded.updated_ts,
                    updated_at=excluded.updated_at
                """,
                (binding_key, thread_id, project_id, chat_id, title, ts, iso),
            )
            conn.execute("COMMIT;")
        finally:
            conn.close()
        return True
    except Exception:
        return False


def touch_bindings(keys: Iterable[str], *, db_path: Optional[Path] = None) -> int:
    if db_path is None and os.environ.get("FEISHU_TEST_MODE") == "1":
        return 0
    unique = [k for k in dict.fromkeys(keys) if k]
    if not unique:
        return 0
    ts = int(time.time())
    iso = _now_iso()
    try:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.executemany(
                "UPDATE bindings SET updated_ts=?, updated_at=? WHERE binding_key=?",
                [(ts, iso, k) for k in unique],
            )
            conn.execute("COMMIT;")
            return int(cur.rowcount or 0)
        finally:
            conn.close()
    except Exception:
        return 0


def record_receipt(record: Dict[str, Any], *, db_path: Optional[Path] = None) -> bool:
    if not isinstance(record, dict):
        return False
    if db_path is None and os.environ.get("FEISHU_TEST_MODE") == "1":
        return False
    st = str(record.get("source_thread") or "").strip()
    is_ack = 1 if (st.startswith("daemon:instant_ack") or bool(record.get("is_instant_ack"))) else 0
    try:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO receipts (
                    ts, chat_id, chat_name, msg_id, reply_to, root_id,
                    source_thread, mode, is_instant_ack, has_actions, summary
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(record.get("ts") or _now_iso()),
                    str(record.get("chat_id") or ""),
                    str(record.get("chat_name") or ""),
                    str(record.get("msg_id") or record.get("sent_msg_id") or ""),
                    str(record.get("reply_to") or ""),
                    str(record.get("root_id") or ""),
                    st,
                    str(record.get("mode") or ""),
                    is_ack,
                    1 if record.get("has_actions") else 0,
                    str(record.get("summary") or "")[:300],
                ),
            )
            conn.execute("COMMIT;")
        finally:
            conn.close()
        return True
    except Exception:
        return False


def get_ledger_stats(*, db_path: Optional[Path] = None) -> Dict[str, Any]:
    path = Path(db_path if db_path is not None else _default_db_path()).expanduser()
    if not path.is_file():
        return {"exists": False, "db_path": str(path)}
    try:
        conn = _connect(path)
        try:
            counts: Dict[str, int] = {}
            for tbl in ("events", "deliveries", "decisions", "bindings", "receipts"):
                row = conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()
                counts[tbl] = int(row[0]) if row else 0
            pending_ev = conn.execute("SELECT COUNT(*) FROM events WHERE status='queued'").fetchone()
            ack_cnt = conn.execute("SELECT COUNT(*) FROM receipts WHERE is_instant_ack=1").fetchone()
            return {
                "exists": True,
                "db_path": str(path),
                "size_kb": round(path.stat().st_size / 1024.0, 1),
                "counts": counts,
                "queued_events": int(pending_ev[0]) if pending_ev else 0,
                "instant_ack_receipts": int(ack_cnt[0]) if ack_cnt else 0,
            }
        finally:
            conn.close()
    except Exception as exc:
        return {"exists": True, "db_path": str(path), "error": str(exc)}


def backfill_from_legacy_files(
    *,
    bindings_file: Optional[Path] = None,
    dispatch_log_file: Optional[Path] = None,
    dispatch_tail_lines: int = 500,
    db_path: Optional[Path] = None,
) -> Dict[str, int]:
    """One-time safe backfill of legacy bindings and recent receipts into SQLite WAL ledger."""
    bfile = Path(bindings_file) if bindings_file is not None else (avatar_paths.get_state_dir() / "auto-bindings.json")
    dfile = Path(dispatch_log_file) if dispatch_log_file is not None else avatar_paths.get_dispatch_log_path()
    bindings_loaded = 0
    receipts_loaded = 0
    if bfile.is_file():
        try:
            raw = json.loads(bfile.read_text(encoding="utf-8"))
            bmap = raw.get("bindings") if isinstance(raw, dict) else {}
            if isinstance(bmap, dict):
                for k, v in bmap.items():
                    if not isinstance(v, dict):
                        continue
                    tid = str(v.get("thread_id") or "").strip()
                    if not tid:
                        continue
                    if upsert_binding(
                        k,
                        tid,
                        project_id=str(v.get("project_id") or ""),
                        chat_id=str(v.get("chat_id") or ""),
                        title=str(v.get("title") or ""),
                        updated_ts=int(v.get("updated_ts") or time.time()),
                        updated_at=str(v.get("updated_at") or _now_iso()),
                        db_path=db_path,
                    ):
                        bindings_loaded += 1
        except Exception:
            pass

    if dfile.is_file():
        try:
            conn = _connect(db_path)
            try:
                existing = conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0]
            finally:
                conn.close()
            if existing == 0:
                lines = dfile.read_text(encoding="utf-8", errors="ignore").splitlines()[-dispatch_tail_lines:]
                for ln in lines:
                    ln = ln.strip()
                    if not ln:
                        continue
                    try:
                        rec = json.loads(ln)
                    except Exception:
                        continue
                    if record_receipt(rec, db_path=db_path):
                        receipts_loaded += 1
        except Exception:
            pass

    return {"bindings_loaded": bindings_loaded, "receipts_loaded": receipts_loaded}


if __name__ == "__main__":
    platform_compat.ensure_utf8_stdio()
    res = backfill_from_legacy_files()
    stats = get_ledger_stats()
    print(json.dumps({"backfill": res, "stats": stats}, ensure_ascii=False, indent=2))
