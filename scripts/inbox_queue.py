"""Shared LF-framed inbox. All writers lock the sidecar, including across replace."""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import platform_compat


def _lines(path: Path) -> List[str]:
    # U+0085, U+2028 and U+2029 are legal *inside* unescaped JSON strings.
    return [line for line in path.read_bytes().decode("utf-8").split("\n") if line.strip()]


def _parse(line: str) -> Dict[str, Any]:
    obj = json.loads(line)
    if not isinstance(obj, dict) or not isinstance(obj.get("events"), list) or not all(
        isinstance(e, dict) for e in obj["events"]
    ):
        raise ValueError("Invalid inbox batch")
    return obj


def read_batches(path: Path) -> List[Dict[str, Any]]:
    if not path.is_file():
        return []
    with platform_compat.path_lock(path, exclusive=False):
        lines = _lines(path)
    # Never return a higher watermark across a damaged frame.
    return [_parse(line) for line in lines]


def _pending(batch: Dict[str, Any], state: Dict[str, Any]) -> bool:
    for ev in batch["events"]:
        kind = str(ev.get("event_kind") or "message").strip().lower()
        if kind == "reaction":
            field = "reaction_id"
        elif kind == "bot_p2p_message":
            field = "bot_p2p_id"
        elif batch.get("system_alert") or (ev.get("gate") or {}).get("category") == "system_alert":
            stamp = str(batch.get("daemon_ts") or ev.get("time") or "").strip().replace(" ", "T")
            if not stamp or stamp > str(state.get("last_processed_alert_ts") or "").replace(" ", "T"):
                return True
            continue
        else:
            field = "id"
        if int(ev.get(field) or 0) > int(state.get("last_processed_" + field) or 0):
            return True
    return False


def append(
    path: Path,
    payload: Dict[str, Any],
    cursor: Optional[Path] = None,
    *,
    log: Optional[Callable[[str], None]] = None,
) -> None:
    frame = json.dumps(payload, ensure_ascii=False).encode("utf-8") + b"\n"
    with platform_compat.path_lock(path):
        with path.open("a+b") as stream:
            if stream.tell():
                stream.seek(-1, os.SEEK_END)
                if stream.read(1) != b"\n":
                    # Accept a valid legacy last line without LF, but never splice onto a torn write.
                    _parse(_lines(path)[-1])
                    frame = b"\n" + frame
            stream.write(frame)
            stream.flush()
            os.fsync(stream.fileno())

        if cursor is None:
            return
        try:
            lines = _lines(path)
            if len(lines) > 500:
                state = json.loads(cursor.read_bytes()) if cursor.is_file() else {}
                kept = [line for line in lines[:-200] if _pending(_parse(line), state)]
                platform_compat.atomic_write_text(path, "\n".join(kept + lines[-200:]) + "\n")
        except (OSError, ValueError, TypeError, AttributeError) as exc:
            # The append already committed. Retrying it would duplicate a batch.
            if log:
                log(f"WARN inbox compaction deferred for {path}: {type(exc).__name__}")


def event_key(lane: str, ev: Dict[str, Any]) -> str:
    kind = str(ev.get("event_kind") or "message").strip().lower()
    if kind == "reaction" and int(ev.get("reaction_id") or 0) > 0:
        return f"{lane}:r:{int(ev['reaction_id'])}"
    if kind == "bot_p2p_message" and int(ev.get("bot_p2p_id") or 0) > 0:
        return f"{lane}:bp:{int(ev['bot_p2p_id'])}"
    if int(ev.get("id") or 0) > 0:
        return f"{lane}:m:{int(ev['id'])}"
    mid = str(ev.get("msg_id") or "").strip()
    if mid:
        return f"{lane}:mid:{mid}"
    return f"{lane}:alert:{ev.get('_alert_ts') or ev.get('time') or ''}"
