#!/usr/bin/env python3
"""Daily health & latency inspection report for the tiered Feishu router architecture.

Reads local logs (read-only) for the last N hours and outputs structured JSON:
- End-to-end latency breakdown (min / p50 / p90 / max) across main_inbox, topic_direct, and direct lanes
- Tier breakdown: L0 deterministic/LLM fast replies & fallbacks, L1 master direct answers, L2 worker dispatches
- Reliability signals: unpulled_retry (25s), cooldown_fallback (90s), WAKE_FAILED, daemon warnings/restarts
- Slowest Top-5 requests for qualitative root-cause inspection
- 7-day observation window progress (2026-12-16 -> 2026-12-23)
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

STATE_DIR = Path.home() / ".config" / "feishu-inbox-daemon"
DAEMON_LOG = Path.home() / ".local" / "log" / "feishu-inbox-daemon.log"
import avatar_paths  # noqa: E402

DISPATCH_LOG = avatar_paths.get_dispatch_log_path()
CONFIG_PATH = avatar_paths.get_config_path()
OBSERVATION_START_DATE = "2026-12-16"
OBSERVATION_DAYS = 7


def _parse_dt(raw: str) -> Optional[datetime]:
    s = str(raw or "").strip()
    if not s:
        return None
    s = s.replace("T", " ")[:19]
    try:
        return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def _percentile(sorted_vals: List[float], p: float) -> Optional[float]:
    if not sorted_vals:
        return None
    idx = int(round((len(sorted_vals) - 1) * p))
    idx = max(0, min(len(sorted_vals) - 1, idx))
    return round(sorted_vals[idx], 1)


def _load_queue_events(since: datetime) -> Dict[str, Dict[str, Any]]:
    events: Dict[str, Dict[str, Any]] = {}
    queue_files = [
        ("main_inbox", STATE_DIR / "inbox-queue.jsonl"),
        ("topic_direct", STATE_DIR / "topic-direct-queue.jsonl"),
        ("mcwork_direct", STATE_DIR / "mcwork-direct-queue.jsonl"),
        ("zhangde_direct", STATE_DIR / "zhangde-queue.jsonl"),
        ("mes_direct", STATE_DIR / "mes-direct-queue.jsonl"),
    ]
    for lane, path in queue_files:
        if not path.is_file():
            continue
        try:
            lines = path.read_text(encoding="utf-8", errors="ignore").splitlines()
        except Exception:
            continue
        for line in lines[-1000:]:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            daemon_ts = _parse_dt(str(obj.get("daemon_ts") or ""))
            evs = obj.get("events") if isinstance(obj.get("events"), list) else [obj]
            for ev in evs:
                if not isinstance(ev, dict):
                    continue
                mid = str(ev.get("msg_id") or "").strip()
                if not mid:
                    continue
                msg_dt = _parse_dt(str(ev.get("time") or "")) or daemon_ts
                if msg_dt and msg_dt < (since - timedelta(hours=2)):
                    continue
                item = dict(ev)
                item["_lane"] = str(obj.get("lane") or lane)
                item["_daemon_ts"] = daemon_ts
                item["_msg_dt"] = msg_dt
                events[mid] = item
    return events


def _scan_daemon_log(since: datetime) -> Dict[str, Any]:
    stats: Dict[str, Any] = {
        "wake_ready": 0,
        "wake_unpulled_retry": 0,
        "wake_cooldown_fallback": 0,
        "wake_failed": 0,
        "wake_coalesced": 0,
        "bound_topic_fasttrack": 0,
        "fast_l0_replied": 0,
        "fast_l0_fallback": 0,
        "fast_l0_errors": 0,
        "daemon_restarts": 0,
        "listener_restarts": 0,
        "warn_error_samples": [],
    }
    if not DAEMON_LOG.is_file():
        return stats
    try:
        lines = DAEMON_LOG.read_text(encoding="utf-8", errors="ignore").splitlines()
    except Exception:
        return stats

    ts_re = re.compile(r"^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\]\s*(.*)$")
    for line in lines[-5000:]:
        m = ts_re.match(line)
        if not m:
            continue
        dt = _parse_dt(m.group(1))
        if not dt or dt < since:
            continue
        body = m.group(2)
        if "WAKE_DELIVERED" in body:
            if "reason=ready" in body:
                stats["wake_ready"] += 1
            elif "reason=unpulled_retry" in body:
                stats["wake_unpulled_retry"] += 1
            elif "reason=cooldown_fallback" in body:
                stats["wake_cooldown_fallback"] += 1
        elif "WAKE_FAILED" in body:
            stats["wake_failed"] += 1
            if len(stats["warn_error_samples"]) < 12:
                stats["warn_error_samples"].append(line[:200])
        elif "WAKE_COALESCED" in body:
            stats["wake_coalesced"] += 1
        elif "BOUND_TOPIC_FASTTRACK" in body:
            stats["bound_topic_fasttrack"] += 1
        elif "FAST_L0_REPLIED" in body:
            stats["fast_l0_replied"] += 1
        elif "FAST_L0_FALLBACK" in body:
            stats["fast_l0_fallback"] += 1
        elif "FAST_L0_ERR" in body:
            stats["fast_l0_errors"] += 1
            if len(stats["warn_error_samples"]) < 12:
                stats["warn_error_samples"].append(line[:200])
        elif "Starting feishu_inbox_daemon" in body:
            stats["daemon_restarts"] += 1
        elif "ensure-listener" in body and "STARTED" in body:
            stats["listener_restarts"] += 1
        elif body.startswith(("ERROR", "WARN ")) and "BACKFILL" not in body:
            if len(stats["warn_error_samples"]) < 12:
                stats["warn_error_samples"].append(line[:200])
    return stats


def build_report(hours: float = 24.0) -> Dict[str, Any]:
    now = datetime.now()
    since = now - timedelta(hours=hours)
    cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8")) if CONFIG_PATH.is_file() else {}
    master_tid = str(cfg.get("master_thread_id") or "").strip()

    q_events = _load_queue_events(since)
    daemon_stats = _scan_daemon_log(since)

    samples: List[Dict[str, Any]] = []
    tier_counts = {"l0_fast": 0, "l1_master_direct": 0, "l2_worker_or_lane": 0, "unmatched_proactive": 0}
    lane_latencies: Dict[str, List[float]] = {}

    if DISPATCH_LOG.is_file():
        for raw in DISPATCH_LOG.read_text(encoding="utf-8", errors="ignore").splitlines()[-1000:]:
            raw = raw.strip()
            if not raw:
                continue
            try:
                d = json.loads(raw)
            except Exception:
                continue
            rep_dt = _parse_dt(str(d.get("ts") or ""))
            if not rep_dt or rep_dt < since:
                continue
            src = str(d.get("source_thread") or "").strip()
            rto = str(d.get("reply_to") or "").strip()

            if src.startswith("fast_l0:"):
                tier = "l0_fast"
            elif master_tid and src == master_tid:
                tier = "l1_master_direct"
            elif rto and rto in q_events:
                tier = "l2_worker_or_lane"
            else:
                tier = "unmatched_proactive"
            tier_counts[tier] += 1

            if rto and rto in q_events:
                ev = q_events[rto]
                msg_dt = ev.get("_msg_dt")
                if isinstance(msg_dt, datetime):
                    total_s = (rep_dt - msg_dt).total_seconds()
                    if 0 <= total_s <= 3600:
                        lane = str(ev.get("_lane") or "unknown")
                        lane_latencies.setdefault(lane, []).append(total_s)
                        samples.append(
                            {
                                "time": str(ev.get("time") or ""),
                                "reply_ts": str(d.get("ts") or ""),
                                "lane": lane,
                                "tier": tier,
                                "chat_name": str(d.get("chat_name") or ev.get("chat_name") or ""),
                                "total_secs": round(total_s, 1),
                                "text": str(ev.get("content") or "")[:50],
                                "summary": str(d.get("summary") or "")[:50],
                            }
                        )

    all_totals = sorted(s["total_secs"] for s in samples)
    by_lane_summary: Dict[str, Dict[str, Any]] = {}
    for lane, vals in sorted(lane_latencies.items()):
        sv = sorted(vals)
        by_lane_summary[lane] = {
            "count": len(sv),
            "min_s": round(sv[0], 1),
            "p50_s": _percentile(sv, 0.50),
            "p90_s": _percentile(sv, 0.90),
            "max_s": round(sv[-1], 1),
        }

    slowest = sorted(samples, key=lambda x: x["total_secs"], reverse=True)[:5]

    obs_start = datetime.strptime(OBSERVATION_START_DATE, "%Y-%m-%d").date()
    day_index = max(1, (now.date() - obs_start).days + 1)

    return {
        "generated_at": now.isoformat(timespec="seconds"),
        "window_hours": hours,
        "observation": {
            "start_date": OBSERVATION_START_DATE,
            "day_index": day_index,
            "total_days": OBSERVATION_DAYS,
            "is_final_day_or_past": day_index >= OBSERVATION_DAYS,
        },
        "master_thread_id": master_tid,
        "overall_latency": {
            "matched_samples": len(all_totals),
            "min_s": round(all_totals[0], 1) if all_totals else None,
            "p50_s": _percentile(all_totals, 0.50),
            "p90_s": _percentile(all_totals, 0.90),
            "max_s": round(all_totals[-1], 1) if all_totals else None,
        },
        "by_lane_latency": by_lane_summary,
        "tier_counts": tier_counts,
        "daemon_signals": daemon_stats,
        "slowest_top5": slowest,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Daily tiered Feishu router health report")
    parser.add_argument("--hours", type=float, default=24.0)
    args = parser.parse_args()
    print(json.dumps(build_report(hours=args.hours), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
