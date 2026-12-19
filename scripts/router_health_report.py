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

import avatar_paths  # noqa: E402

STATE_DIR = avatar_paths.get_state_dir()
DAEMON_LOG = STATE_DIR / "daemon.log"
SPAN_TRACE_LOG = STATE_DIR / "span-trace.jsonl"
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


def _load_queue_events(since: datetime, cfg: Optional[Dict[str, Any]] = None) -> Dict[str, Dict[str, Any]]:
    events: Dict[str, Dict[str, Any]] = {}
    queue_files: List[tuple[str, Path]] = [
        ("main_inbox", STATE_DIR / "inbox-queue.jsonl"),
        ("topic_direct", STATE_DIR / "topic-direct-queue.jsonl"),
    ]
    seen_lanes = {"main_inbox", "topic_direct"}
    if isinstance(cfg, dict):
        for r in (cfg.get("direct_webhook_routes") or []):
            if not isinstance(r, dict):
                continue
            lane_name = str(r.get("name") or "").strip()
            q_raw = str(r.get("queue_file") or "").strip()
            if lane_name and q_raw and lane_name not in seen_lanes:
                seen_lanes.add(lane_name)
                queue_files.append((lane_name, Path(q_raw).expanduser()))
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
        "zero_hop_dispatched": 0,
        "zero_hop_fallback": 0,
        "auto_rotation_triggered": 0,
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
        elif "ZERO_HOP_DISPATCHED" in body:
            stats["zero_hop_dispatched"] += 1
        elif "ZERO_HOP_FALLBACK" in body:
            stats["zero_hop_fallback"] += 1
            if len(stats["warn_error_samples"]) < 12:
                stats["warn_error_samples"].append(line[:200])
        elif "AUTO_ROTATION_TRIGGERED" in body:
            stats["auto_rotation_triggered"] += 1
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


def _load_span_traces(since: datetime, span_path: Path = SPAN_TRACE_LOG) -> Dict[str, Dict[str, float]]:
    """Load per-msg_id stage timestamps (`queued`, `wake_delivered`, `pulled`, `dispatched`, `zero_hop_dispatched`)."""
    out: Dict[str, Dict[str, float]] = {}
    if not span_path.is_file():
        return out
    since_epoch = (since - timedelta(hours=2)).timestamp()
    try:
        lines = span_path.read_text(encoding="utf-8", errors="ignore").splitlines()[-5000:]
    except Exception:
        return out
    for raw in lines:
        raw = raw.strip()
        if not raw:
            continue
        try:
            obj = json.loads(raw)
        except Exception:
            continue
        mid = str(obj.get("msg_id") or "").strip()
        stage = str(obj.get("stage") or "").strip()
        if not mid or not stage:
            continue
        ep = obj.get("epoch")
        if ep is None:
            dt = _parse_dt(str(obj.get("ts") or ""))
            ep = dt.timestamp() if dt else None
        if ep is None or float(ep) < since_epoch:
            continue
        bucket = out.setdefault(mid, {})
        if stage in ("dispatched", "zero_hop_dispatched"):
            bucket[stage] = max(float(ep), bucket.get(stage, 0.0))
        elif stage not in bucket or float(ep) < bucket[stage]:
            bucket[stage] = float(ep)
    return out


def _summarize_stage_values(vals: List[float]) -> Dict[str, Any]:
    if not vals:
        return {"samples": 0, "p50_s": None, "p90_s": None, "max_s": None}
    sv = sorted(vals)
    return {
        "samples": len(sv),
        "p50_s": _percentile(sv, 0.50),
        "p90_s": _percentile(sv, 0.90),
        "max_s": round(sv[-1], 1),
    }


def build_report(hours: float = 24.0) -> Dict[str, Any]:
    now = datetime.now()
    since = now - timedelta(hours=hours)
    cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8")) if CONFIG_PATH.is_file() else {}
    master_tid = str(cfg.get("master_thread_id") or "").strip()

    q_events = _load_queue_events(since, cfg=cfg)
    daemon_stats = _scan_daemon_log(since)
    span_traces = _load_span_traces(since)

    samples: List[Dict[str, Any]] = []
    tier_counts = {"l0_fast": 0, "l1_master_direct": 0, "l2_worker_or_lane": 0, "unmatched_proactive": 0}
    lane_latencies: Dict[str, List[float]] = {}
    stage_buckets: Dict[str, List[float]] = {
        "ingest_s": [],
        "wake_s": [],
        "startup_s": [],
        "routing_s": [],
        "execution_s": [],
    }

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
                        sp = span_traces.get(rto) or {}
                        msg_ep = msg_dt.timestamp()
                        rep_ep = rep_dt.timestamp()
                        q_ep = sp.get("queued")
                        if q_ep is None and isinstance(ev.get("_daemon_ts"), datetime):
                            q_ep = ev["_daemon_ts"].timestamp()
                        if q_ep is not None and 0 <= (q_ep - msg_ep) <= 600:
                            stage_buckets["ingest_s"].append(q_ep - msg_ep)
                        zh_ep = sp.get("zero_hop_dispatched")
                        wk_ep = sp.get("wake_delivered")
                        pl_ep = sp.get("pulled")
                        dp_ep = sp.get("dispatched")
                        if zh_ep is not None and q_ep is not None and 0 <= (zh_ep - q_ep) <= 600:
                            stage_buckets["wake_s"].append(zh_ep - q_ep)
                            if 0 <= (rep_ep - zh_ep) <= 3600:
                                stage_buckets["execution_s"].append(rep_ep - zh_ep)
                        else:
                            if wk_ep is not None and q_ep is not None and 0 <= (wk_ep - q_ep) <= 600:
                                stage_buckets["wake_s"].append(wk_ep - q_ep)
                            if pl_ep is not None and wk_ep is not None and 0 <= (pl_ep - wk_ep) <= 600:
                                stage_buckets["startup_s"].append(pl_ep - wk_ep)
                            if dp_ep is not None and pl_ep is not None and 0 <= (dp_ep - pl_ep) <= 600:
                                stage_buckets["routing_s"].append(dp_ep - pl_ep)
                            exec_start = dp_ep or pl_ep or wk_ep or q_ep
                            if exec_start is not None and 0 <= (rep_ep - exec_start) <= 3600:
                                stage_buckets["execution_s"].append(rep_ep - exec_start)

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
        "stage_latency_breakdown": {k: _summarize_stage_values(v) for k, v in stage_buckets.items()},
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
