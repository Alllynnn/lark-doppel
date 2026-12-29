#!/usr/bin/env python3
"""Health, latency & deep weekly inspection report for the tiered Feishu router architecture.

Reads local logs & state files (strictly read-only) for the last N hours and outputs structured JSON:
- Standard mode (`--hours 24`): fast 24h latency breakdown, tier counts, daemon reliability signals, slowest Top-5
- Deep weekly mode (`--hours 168 --deep`): full-window scan (no tail truncation) plus:
  1. Per-day latency & dispatch trend across the window
  2. Unreplied / stalled queue event cross-check
  3. Multi-channel coverage, decision-gate metrics, live_chat_guard & bot-P2P permission boundary audit
  4. Interactive decision card click closure rate, decision latency & callback rejection audit
  5. Optional configured systemd services health/restarts, persistent thread directory & auto-bindings staleness
  6. Task-cards staleness & workspace knowledge doc telemetry
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import platform_compat  # noqa: E402

STATE_DIR = avatar_paths.get_state_dir()
DAEMON_LOG = STATE_DIR / "daemon.log"
CARD_ACTION_LOG = STATE_DIR / "card-action.log"
GATE_DECISIONS_LOG = STATE_DIR / "gate-decisions.log"
SPAN_TRACE_LOG = STATE_DIR / "span-trace.jsonl"
BOT_P2P_STATE = STATE_DIR / "bot-p2p-state.json"
AUTO_BINDINGS_PATH = STATE_DIR / "auto-bindings.json"
DISPATCH_LOG = avatar_paths.get_dispatch_log_path()
CONFIG_PATH = avatar_paths.get_config_path()
WORKSPACE_DIR = Path(os.environ.get("FEISHU_AVATAR_WORKSPACE_DIR", str(STATE_DIR))).expanduser()
TASK_CARDS_PATH = Path(os.environ.get("FEISHU_AVATAR_TASK_CARDS", str(STATE_DIR / "task-cards.json"))).expanduser()
OBSERVATION_START_DATE = "2026-12-16"
OBSERVATION_DAYS = 7

REAL_OM_ID_RE = re.compile(r"^om_[a-zA-Z0-9]{16,}$")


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


def _load_queue_events(
    since: datetime,
    cfg: Optional[Dict[str, Any]] = None,
    full_scan: bool = False,
) -> Dict[str, Dict[str, Any]]:
    events: Dict[str, Dict[str, Any]] = {}
    queue_files: List[Tuple[str, Path]] = [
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
            lines = path.read_text(encoding="utf-8", errors="ignore").split("\n")
        except Exception:
            continue
        scan_lines = lines if full_scan else lines[-1000:]
        for line in scan_lines:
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


def _scan_daemon_log(
    since: datetime,
    full_scan: bool = False,
    log_path: Optional[Path] = None,
) -> Tuple[Dict[str, Any], Dict[str, Dict[str, int]]]:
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
        "live_chat_guard_skipped": 0,
        "daemon_restarts": 0,
        "listener_restarts": 0,
        "warn_error_samples": [],
    }
    daily: Dict[str, Dict[str, int]] = {}
    target_log = log_path or DAEMON_LOG
    if not target_log.is_file():
        return stats, daily
    try:
        lines = target_log.read_text(encoding="utf-8", errors="ignore").splitlines()
    except Exception:
        return stats, daily

    ts_re = re.compile(r"^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\]\s*(.*)$")
    scan_lines = lines if full_scan else lines[-5000:]
    max_warn_samples = 20 if full_scan else 12
    for line in scan_lines:
        m = ts_re.match(line)
        if not m:
            continue
        dt = _parse_dt(m.group(1))
        if not dt or dt < since:
            continue
        day_key = dt.strftime("%Y-%m-%d")
        d_bucket = daily.setdefault(day_key, {"wake_retries": 0, "wake_failed": 0, "restarts": 0})
        body = m.group(2)
        if "WAKE_DELIVERED" in body:
            if "reason=ready" in body:
                stats["wake_ready"] += 1
            elif "reason=unpulled_retry" in body:
                stats["wake_unpulled_retry"] += 1
                d_bucket["wake_retries"] += 1
            elif "reason=cooldown_fallback" in body:
                stats["wake_cooldown_fallback"] += 1
                d_bucket["wake_retries"] += 1
        elif "WAKE_FAILED" in body:
            stats["wake_failed"] += 1
            d_bucket["wake_failed"] += 1
            if len(stats["warn_error_samples"]) < max_warn_samples:
                stats["warn_error_samples"].append(line[:200])
        elif "WAKE_COALESCED" in body:
            stats["wake_coalesced"] += 1
        elif "BOUND_TOPIC_FASTTRACK" in body:
            stats["bound_topic_fasttrack"] += 1
        elif "ZERO_HOP_DISPATCHED" in body:
            stats["zero_hop_dispatched"] += 1
        elif "ZERO_HOP_FALLBACK" in body:
            stats["zero_hop_fallback"] += 1
            if len(stats["warn_error_samples"]) < max_warn_samples:
                stats["warn_error_samples"].append(line[:200])
        elif "AUTO_ROTATION_TRIGGERED" in body:
            stats["auto_rotation_triggered"] += 1
        elif "FAST_L0_REPLIED" in body:
            stats["fast_l0_replied"] += 1
        elif "FAST_L0_FALLBACK" in body:
            stats["fast_l0_fallback"] += 1
        elif "FAST_L0_ERR" in body:
            stats["fast_l0_errors"] += 1
            if len(stats["warn_error_samples"]) < max_warn_samples:
                stats["warn_error_samples"].append(line[:200])
        elif "LIVE_CHAT_GUARD" in body or "live_chat_guard" in body:
            stats["live_chat_guard_skipped"] += 1
        elif "Starting feishu_inbox_daemon" in body:
            stats["daemon_restarts"] += 1
            d_bucket["restarts"] += 1
        elif "ensure-listener" in body and "STARTED" in body:
            stats["listener_restarts"] += 1
            d_bucket["restarts"] += 1
        elif body.startswith(("ERROR", "WARN ")) and "BACKFILL" not in body:
            if len(stats["warn_error_samples"]) < max_warn_samples:
                stats["warn_error_samples"].append(line[:200])
    return stats, daily


def _load_span_traces(
    since: datetime,
    span_path: Path = SPAN_TRACE_LOG,
    full_scan: bool = False,
) -> Dict[str, Dict[str, float]]:
    """Load per-msg_id stage timestamps (`queued`, `wake_delivered`, `pulled`, `dispatched`, `zero_hop_dispatched`)."""
    out: Dict[str, Dict[str, float]] = {}
    if not span_path.is_file():
        return out
    since_epoch = (since - timedelta(hours=2)).timestamp()
    try:
        all_lines = span_path.read_text(encoding="utf-8", errors="ignore").split("\n")
        lines = all_lines if full_scan else all_lines[-5000:]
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


def _audit_decision_gate(since: datetime, log_path: Optional[Path] = None) -> Dict[str, Any]:
    res: Dict[str, Any] = {
        "total_decisions": 0,
        "by_action": {},
        "by_layer": {},
        "top_categories": {},
        "llm_latency_ms": {"samples": 0, "p50_ms": None, "p90_ms": None, "max_ms": None},
        "fail_open_or_error_count": 0,
    }
    target_log = log_path or GATE_DECISIONS_LOG
    if not target_log.is_file():
        return res
    actions: Counter[str] = Counter()
    layers: Counter[str] = Counter()
    cats: Counter[str] = Counter()
    lat_ms: List[float] = []
    fail_open = 0
    try:
        lines = target_log.read_text(encoding="utf-8", errors="ignore").splitlines()
    except Exception:
        return res
    for raw in lines:
        raw = raw.strip()
        if not raw or not raw.startswith("{"):
            continue
        try:
            obj = json.loads(raw)
        except Exception:
            continue
        dt = _parse_dt(str(obj.get("ts") or ""))
        if not dt or dt < since:
            continue
        res["total_decisions"] += 1
        act = str(obj.get("action") or "UNKNOWN")
        layer = str(obj.get("layer") or "unknown")
        cat = str(obj.get("category") or "unknown")
        actions[act] += 1
        layers[layer] += 1
        cats[cat] += 1
        reason = str(obj.get("reason") or "").lower()
        if layer == "fail_open" or "fail_open" in reason or "error" in reason or "timeout" in reason or "fail_open" in cat.lower():
            fail_open += 1
        em = obj.get("elapsed_ms")
        if isinstance(em, (int, float)) and em >= 0:
            lat_ms.append(float(em))
    res["by_action"] = dict(actions)
    res["by_layer"] = dict(layers)
    res["top_categories"] = dict(cats.most_common(12))
    res["fail_open_or_error_count"] = fail_open
    if lat_ms:
        sv = sorted(lat_ms)
        res["llm_latency_ms"] = {
            "samples": len(sv),
            "p50_ms": _percentile(sv, 0.50),
            "p90_ms": _percentile(sv, 0.90),
            "max_ms": round(sv[-1], 1),
        }
    return res


def _audit_decision_cards(
    since: datetime,
    dispatch_records: List[Dict[str, Any]],
    span_path: Path = SPAN_TRACE_LOG,
    card_log_path: Optional[Path] = None,
) -> Dict[str, Any]:
    sent_cards: Dict[str, Dict[str, Any]] = {}
    missing_source_thread_cards: List[Dict[str, Any]] = []
    for d in dispatch_records:
        if not d.get("has_actions"):
            continue
        mid = str(d.get("sent_msg_id") or "").strip()
        src = str(d.get("source_thread") or "").strip()
        rec = {
            "ts": str(d.get("ts") or ""),
            "sent_msg_id": mid,
            "source_thread": src,
            "chat_id": str(d.get("chat_id") or ""),
            "title": str(d.get("card_title") or d.get("summary") or "")[:60],
        }
        if mid:
            sent_cards[mid] = rec
        if not src:
            missing_source_thread_cards.append(rec)

    clicked_by_msg: Dict[str, List[Dict[str, Any]]] = {}
    all_real_clicks = 0
    custom_opinions = 0
    since_epoch = since.timestamp()
    if span_path.is_file():
        try:
            for raw in span_path.read_text(encoding="utf-8", errors="ignore").split("\n"):
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    obj = json.loads(raw)
                except Exception:
                    continue
                if obj.get("stage") != "card_action_dispatched":
                    continue
                mid = str(obj.get("msg_id") or "").strip()
                if not REAL_OM_ID_RE.match(mid):
                    continue
                ep = obj.get("epoch")
                if ep is None:
                    dt = _parse_dt(str(obj.get("ts") or ""))
                    ep = dt.timestamp() if dt else None
                if ep is None or float(ep) < since_epoch:
                    continue
                all_real_clicks += 1
                if str(obj.get("card_action") or "") == "custom_opinion":
                    custom_opinions += 1
                clicked_by_msg.setdefault(mid, []).append(
                    {
                        "epoch": float(ep),
                        "ts": str(obj.get("ts") or ""),
                        "card_action": str(obj.get("card_action") or ""),
                        "target_thread": str(obj.get("target_thread") or ""),
                    }
                )
        except Exception:
            pass

    matched_unique_clicked = 0
    click_delays_s: List[float] = []
    unclicked_samples: List[Dict[str, Any]] = []
    for mid, card in sent_cards.items():
        clicks = clicked_by_msg.get(mid)
        if clicks:
            matched_unique_clicked += 1
            sent_dt = _parse_dt(card["ts"])
            if sent_dt:
                first_click_ep = min(c["epoch"] for c in clicks)
                delta = first_click_ep - sent_dt.timestamp()
                if 0 <= delta <= 7 * 86400:
                    click_delays_s.append(delta)
        elif len(unclicked_samples) < 8:
            unclicked_samples.append(card)

    rejected_reasons: Counter[str] = Counter()
    callback_dispatched_log_count = 0
    callback_rejected_log_count = 0
    target_card_log = card_log_path or CARD_ACTION_LOG
    if target_card_log.is_file():
        try:
            for raw in target_card_log.read_text(encoding="utf-8", errors="ignore").splitlines():
                raw = raw.strip()
                if not raw.startswith("{"):
                    continue
                try:
                    obj = json.loads(raw)
                except Exception:
                    continue
                act = str(obj.get("action") or "")
                if act == "dispatched" and obj.get("ok") is True:
                    callback_dispatched_log_count += 1
                elif act == "rejected" or obj.get("ok") is False:
                    callback_rejected_log_count += 1
                    rejected_reasons[str(obj.get("reason") or act or "unknown")] += 1
        except Exception:
            pass

    sent_total = len(sent_cards)
    closure_rate = round((matched_unique_clicked / sent_total) * 100.0, 1) if sent_total else None
    return {
        "sent_action_cards": sent_total,
        "missing_source_thread_count": len(missing_source_thread_cards),
        "missing_source_thread_samples": missing_source_thread_cards[:5],
        "clicked_unique_cards_in_window": matched_unique_clicked,
        "closure_rate_pct": closure_rate,
        "total_real_clicks_in_window": all_real_clicks,
        "custom_opinion_clicks": custom_opinions,
        "decision_delay_s": _summarize_stage_values(click_delays_s),
        "callback_log_lifetime_dispatched": callback_dispatched_log_count,
        "callback_log_lifetime_rejected": callback_rejected_log_count,
        "callback_rejected_reasons": dict(rejected_reasons),
        "unclicked_samples": unclicked_samples,
    }


def _audit_channels_and_security(
    dispatch_records: List[Dict[str, Any]],
    daemon_stats: Dict[str, Any],
    bot_p2p_state_path: Optional[Path] = None,
) -> Dict[str, Any]:
    by_mode: Counter[str] = Counter()
    by_channel: Counter[str] = Counter()
    by_identity: Counter[str] = Counter()
    missing_source_thread = 0
    bot_p2p_total = 0
    bot_p2p_action_card_leaks = 0

    for d in dispatch_records:
        mode = str(d.get("mode") or "unknown")
        channel = str(d.get("channel") or ("feishu_bot_p2p" if mode == "colleague_bot_p2p_reply" else "feishu"))
        identity = str(d.get("identity") or ("bot" if "bot" in mode else "user"))
        by_mode[mode] += 1
        by_channel[channel] += 1
        by_identity[identity] += 1
        if not str(d.get("source_thread") or "").strip():
            missing_source_thread += 1
        if channel == "feishu_bot_p2p" or mode.startswith("colleague_bot_p2p"):
            bot_p2p_total += 1
            if d.get("has_actions"):
                bot_p2p_action_card_leaks += 1

    bot_p2p_state_info: Dict[str, Any] = {"present": False}
    bp_state = bot_p2p_state_path or BOT_P2P_STATE
    if bp_state.is_file():
        try:
            st = json.loads(bp_state.read_text(encoding="utf-8"))
            bot_p2p_state_info = {
                "present": True,
                "last_seq": st.get("last_seq"),
                "known_colleagues": len(st.get("user_cache") or {}),
                "updated_at": st.get("updated_at"),
            }
        except Exception:
            pass

    return {
        "total_dispatches": len(dispatch_records),
        "by_mode": dict(by_mode.most_common()),
        "by_channel": dict(by_channel.most_common()),
        "by_identity": dict(by_identity.most_common()),
        "missing_source_thread_dispatches": missing_source_thread,
        "live_chat_guard_skipped": daemon_stats.get("live_chat_guard_skipped", 0),
        "bot_p2p_isolation": {
            "colleague_bot_p2p_dispatches": bot_p2p_total,
            "action_card_leaks_to_colleagues": bot_p2p_action_card_leaks,
            "state": bot_p2p_state_info,
        },
    }


def _audit_unreplied_events(
    since: datetime,
    now: datetime,
    q_events: Dict[str, Dict[str, Any]],
    dispatch_records: List[Dict[str, Any]],
    owner_dm_chat_ids: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    replied_ids: Set[str] = set()
    replied_roots: Set[str] = set()
    dispatches_by_chat: Dict[str, List[float]] = defaultdict(list)
    owner_dm_dispatch_ts: List[float] = []
    owner_chats = {str(x).strip() for x in (owner_dm_chat_ids or set()) if str(x).strip()}
    for d in dispatch_records:
        for k in ("reply_to", "om_reply_to"):
            v = str(d.get(k) or "").strip()
            if v:
                replied_ids.add(v)
        for extra_k in ("related_msg_ids", "reply_to_extra"):
            extra_v = d.get(extra_k)
            if isinstance(extra_v, list):
                for item in extra_v:
                    s = str(item or "").strip()
                    if s:
                        replied_ids.add(s)
        rt = str(d.get("root_id") or "").strip()
        if rt:
            replied_roots.add(rt)
        dts = d.get("_ts_dt")
        if not isinstance(dts, datetime):
            ts_raw = str(d.get("ts") or "")
            if ts_raw:
                dts = _parse_dt(ts_raw)
        if isinstance(dts, datetime):
            ep = dts.timestamp()
            for ck in ("chat_id", "oc_chat_id", "origin_chat_id"):
                cv = str(d.get(ck) or "").strip()
                if cv:
                    dispatches_by_chat[cv].append(ep)
            if (owner_chats and str(d.get("chat_id") or "").strip() in owner_chats) or str(
                d.get("mode") or ""
            ).startswith("owner_bot_dm"):
                owner_dm_dispatch_ts.append(ep)

    sys_noise_names = {
        "Pin了",
        "多维表格助手",
        "日历助手",
        "假勤",
        "账号安全中心",
        "飞书团队",
        "云文档助手",
        "飞书日历",
        "审批",
        "考勤打卡",
        "飞书问卷",
        "投票助手",
    }

    cutoff = now - timedelta(minutes=15)
    queued_in_window = 0
    matched_exact = 0
    matched_coalesced_or_cross_chat = 0
    suppressed_system_noise = 0
    by_lane_unreplied: Counter[str] = Counter()
    unreplied_samples: List[Dict[str, Any]] = []

    for mid, ev in sorted(q_events.items(), key=lambda kv: str(kv[1].get("time") or ""), reverse=True):
        dt = ev.get("_msg_dt")
        if not isinstance(dt, datetime) or dt < since or dt > cutoff:
            continue
        if str(ev.get("event_kind") or "") == "reaction" or str(ev.get("content") or "").startswith("[REACTION:"):
            continue
        queued_in_window += 1
        chat_name = str(ev.get("chat_name") or "").strip()
        sender = str(ev.get("sender") or ev.get("sender_name") or "").strip()
        if chat_name in sys_noise_names or sender in sys_noise_names:
            suppressed_system_noise += 1
            continue

        root_id = str(ev.get("root_id") or "").strip()
        if mid in replied_ids or (root_id and root_id in replied_roots):
            matched_exact += 1
            continue

        ev_ep = dt.timestamp()
        cid = str(ev.get("chat_id") or "").strip()
        coalesced_hit = any(0.0 <= (dep - ev_ep) <= 900.0 for dep in dispatches_by_chat.get(cid, []))
        gate_cat = str((ev.get("gate") or {}).get("category") or "") if isinstance(ev.get("gate"), dict) else ""
        cross_chat_hit = (
            not coalesced_hit
            and gate_cat == "owner_ai_summon"
            and any(0.0 <= (dep - ev_ep) <= 3600.0 for dep in owner_dm_dispatch_ts)
        )
        if coalesced_hit or cross_chat_hit:
            matched_coalesced_or_cross_chat += 1
        else:
            lane = str(ev.get("_lane") or "unknown")
            by_lane_unreplied[lane] += 1
            if len(unreplied_samples) < 10:
                unreplied_samples.append(
                    {
                        "time": str(ev.get("time") or ""),
                        "lane": lane,
                        "chat_name": chat_name,
                        "sender": sender,
                        "msg_id": mid,
                        "snippet": str(ev.get("content") or "")[:60],
                    }
                )

    matched_total = matched_exact + matched_coalesced_or_cross_chat
    potentially_unreplied = max(0, queued_in_window - matched_total - suppressed_system_noise)
    return {
        "queued_non_reaction_events": queued_in_window,
        "matched_replied": matched_total,
        "matched_exact": matched_exact,
        "matched_coalesced_or_cross_chat": matched_coalesced_or_cross_chat,
        "suppressed_system_noise": suppressed_system_noise,
        "potentially_unreplied_count": potentially_unreplied,
        "by_lane_unreplied": dict(by_lane_unreplied),
        "samples": unreplied_samples,
        "note": "已自动扣除连发合并回复(15m内同会话)、跨会话私发交付与系统通知号噪声；残余样本含主人主动接管(live_chat_guard)与正常静默项。",
    }


def _audit_services_and_lanes(
    cfg: Dict[str, Any],
    auto_bindings_path: Optional[Path] = None,
) -> Dict[str, Any]:
    services: Dict[str, Any] = {}
    hr_cfg = cfg.get("health_report") if isinstance(cfg.get("health_report"), dict) else {}
    configured_svcs = [str(s).strip() for s in (hr_cfg.get("systemd_services") or []) if str(s).strip()]
    systemctl_bin = shutil.which("systemctl") if configured_svcs else None
    if systemctl_bin:
        for svc in configured_svcs:
            try:
                proc = subprocess.run(
                    [
                        systemctl_bin,
                        "show",
                        svc,
                        "--property=ActiveState,SubState,NRestarts,ActiveEnterTimestamp",
                    ],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=3,
                    check=False,
                    **platform_compat.subprocess_hidden_kwargs(),
                )
                kv: Dict[str, str] = {}
                for line in proc.stdout.splitlines():
                    if "=" in line:
                        k, v = line.split("=", 1)
                        kv[k.strip()] = v.strip()
                services[svc] = {
                    "active": kv.get("ActiveState", "unknown"),
                    "sub": kv.get("SubState", "unknown"),
                    "n_restarts": int(kv["NRestarts"]) if kv.get("NRestarts", "").isdigit() else kv.get("NRestarts"),
                    "since": kv.get("ActiveEnterTimestamp", ""),
                }
            except Exception as exc:
                services[svc] = {"active": "check_error", "error": str(exc)[:80]}

    persistent_threads: List[Dict[str, str]] = []
    master_tid = str(cfg.get("master_thread_id") or "").strip()
    if master_tid:
        persistent_threads.append({"role": "main_master", "thread_id": master_tid})
    pmo_tid = str((cfg.get("pmo_collaboration") or {}).get("pmo_thread_id") or "").strip()
    if pmo_tid:
        persistent_threads.append({"role": "pmo", "thread_id": pmo_tid})
    seen_tids = {t["thread_id"] for t in persistent_threads}
    for route in cfg.get("direct_webhook_routes") or []:
        if not isinstance(route, dict) or not route.get("enabled", True):
            continue
        tid = str(route.get("target_thread_id") or route.get("dispatcher_thread_id") or "").strip()
        if tid and tid not in seen_tids:
            persistent_threads.append(
                {
                    "role": str(route.get("name") or "direct_lane"),
                    "chat_name": str(route.get("chat_name") or ""),
                    "thread_id": tid,
                }
            )
            seen_tids.add(tid)

    bindings_total = 0
    bindings_stale_7d = 0
    bp_path = auto_bindings_path or AUTO_BINDINGS_PATH
    if bp_path.is_file():
        try:
            bd = json.loads(bp_path.read_text(encoding="utf-8"))
            bmap = bd.get("bindings") if isinstance(bd.get("bindings"), dict) else {}
            bindings_total = len(bmap)
            stale_cutoff = (datetime.now() - timedelta(days=7)).timestamp()
            for item in bmap.values():
                if isinstance(item, dict):
                    uts = item.get("updated_ts")
                    if isinstance(uts, (int, float)) and uts < stale_cutoff:
                        bindings_stale_7d += 1
        except Exception:
            pass

    ar_cfg = cfg.get("auto_rotation") if isinstance(cfg.get("auto_rotation"), dict) else {}
    return {
        "systemd_services": services,
        "persistent_threads": persistent_threads,
        "auto_rotation_threshold": ar_cfg.get("threshold", 90),
        "auto_rotation_hard_threshold": ar_cfg.get("hard_threshold", 0),
        "auto_bindings": {"total": bindings_total, "stale_over_7d": bindings_stale_7d},
    }


def _audit_knowledge_and_tasks(
    now: datetime,
    task_cards_path: Optional[Path] = None,
    workspace_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    task_stats: Dict[str, Any] = {
        "total": 0,
        "by_status": {},
        "stale_open_over_7d_count": 0,
        "stale_open_samples": [],
    }
    tc_path = task_cards_path or TASK_CARDS_PATH
    if tc_path.is_file() and tc_path.suffix.lower() == ".json":
        try:
            tc = json.loads(tc_path.read_text(encoding="utf-8"))
            cards = tc.get("cards") if isinstance(tc.get("cards"), list) else []
            task_stats["total"] = len(cards)
            statuses: Counter[str] = Counter()
            stale_cutoff = now - timedelta(days=7)
            for c in cards:
                if not isinstance(c, dict):
                    continue
                st = str(c.get("status") or "unknown")
                statuses[st] += 1
                if st in ("active", "open", "waiting", "in_progress", "pending"):
                    udt = _parse_dt(str(c.get("updated_at") or c.get("created_at") or ""))
                    if udt and udt < stale_cutoff:
                        task_stats["stale_open_over_7d_count"] += 1
                        if len(task_stats["stale_open_samples"]) < 8:
                            task_stats["stale_open_samples"].append(
                                {
                                    "card_id": c.get("card_id"),
                                    "title": str(c.get("title") or "")[:50],
                                    "status": st,
                                    "updated_at": str(c.get("updated_at") or "")[:19],
                                }
                            )
            task_stats["by_status"] = dict(statuses)
        except Exception:
            pass

    docs_meta: Dict[str, Any] = {}
    ws_dir = workspace_dir or WORKSPACE_DIR
    for fname in ("MEMORY.md", "AGENTS.md"):
        p = ws_dir / fname
        if p.is_file():
            st = p.stat()
            docs_meta[fname] = {
                "bytes": st.st_size,
                "mtime": datetime.fromtimestamp(st.st_mtime).isoformat(timespec="seconds"),
            }
    return {"task_cards": task_stats, "workspace_docs": docs_meta}


def _build_daily_trend(
    samples: List[Dict[str, Any]],
    dispatch_records: List[Dict[str, Any]],
    daemon_daily: Dict[str, Dict[str, int]],
) -> List[Dict[str, Any]]:
    sample_by_day: Dict[str, List[float]] = {}
    for s in samples:
        day = str(s.get("reply_ts") or s.get("time") or "")[:10]
        if len(day) == 10:
            sample_by_day.setdefault(day, []).append(float(s["total_secs"]))

    dispatch_by_day: Counter[str] = Counter()
    for d in dispatch_records:
        day = str(d.get("ts") or "")[:10]
        if len(day) == 10:
            dispatch_by_day[day] += 1

    all_days = sorted(set(sample_by_day.keys()) | set(dispatch_by_day.keys()) | set(daemon_daily.keys()))
    rows: List[Dict[str, Any]] = []
    for day in all_days:
        sv = sorted(sample_by_day.get(day) or [])
        dd = daemon_daily.get(day) or {}
        rows.append(
            {
                "date": day,
                "dispatches": dispatch_by_day.get(day, 0),
                "matched_samples": len(sv),
                "p50_s": _percentile(sv, 0.50),
                "p90_s": _percentile(sv, 0.90),
                "max_s": round(sv[-1], 1) if sv else None,
                "wake_retries": dd.get("wake_retries", 0),
                "wake_failed": dd.get("wake_failed", 0),
                "restarts": dd.get("restarts", 0),
            }
        )
    return rows


def build_report(hours: float = 24.0, deep: bool = False) -> Dict[str, Any]:
    now = datetime.now()
    since = now - timedelta(hours=hours)
    full_scan = bool(deep or hours > 24.0)
    cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8")) if CONFIG_PATH.is_file() else {}
    master_tid = str(cfg.get("master_thread_id") or "").strip()

    listener_cfg = cfg.get("listener") if isinstance(cfg.get("listener"), dict) else {}
    daemon_log_path = (
        Path(str(listener_cfg.get("log_file"))).expanduser()
        if str(listener_cfg.get("log_file") or "").strip()
        else DAEMON_LOG
    )
    gate_cfg = cfg.get("decision_gate") if isinstance(cfg.get("decision_gate"), dict) else {}
    gate_log_path = (
        Path(str(gate_cfg.get("log_file"))).expanduser()
        if str(gate_cfg.get("log_file") or "").strip()
        else GATE_DECISIONS_LOG
    )

    q_events = _load_queue_events(since, cfg=cfg, full_scan=full_scan)
    daemon_stats, daemon_daily = _scan_daemon_log(since, full_scan=full_scan, log_path=daemon_log_path)
    span_traces = _load_span_traces(since, full_scan=full_scan)

    samples: List[Dict[str, Any]] = []
    dispatch_records: List[Dict[str, Any]] = []
    tier_counts = {"l0_fast": 0, "l1_master_direct": 0, "l2_worker_or_lane": 0, "unmatched_proactive": 0}
    lane_latencies: Dict[str, List[float]] = {}
    stage_buckets: Dict[str, List[float]] = {
        "ingest_s": [],
        "wake_s": [],
        "startup_s": [],
        "routing_s": [],
        "execution_s": [],
    }

    instant_ack_latencies: List[float] = []
    if DISPATCH_LOG.is_file():
        all_dispatch_lines = DISPATCH_LOG.read_text(encoding="utf-8", errors="ignore").splitlines()
        scan_dispatch_lines = all_dispatch_lines if full_scan else all_dispatch_lines[-1000:]
        for raw in scan_dispatch_lines:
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
            dispatch_records.append(d)
            src = str(d.get("source_thread") or "").strip()
            rto = str(d.get("reply_to") or "").strip()
            is_instant_ack = src.startswith("daemon:instant_ack") or bool(d.get("is_instant_ack"))

            if is_instant_ack:
                tier = "instant_ack"
            elif src.startswith("fast_l0:"):
                tier = "l0_fast"
            elif master_tid and src == master_tid:
                tier = "l1_master_direct"
            elif rto and rto in q_events:
                tier = "l2_worker_or_lane"
            else:
                tier = "unmatched_proactive"
            tier_counts[tier] = tier_counts.get(tier, 0) + 1

            if rto and rto in q_events:
                ev = q_events[rto]
                msg_dt = ev.get("_msg_dt")
                if isinstance(msg_dt, datetime):
                    total_s = (rep_dt - msg_dt).total_seconds()
                    if 0 <= total_s <= 3600:
                        if is_instant_ack:
                            instant_ack_latencies.append(total_s)
                            continue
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
                        if zh_ep is not None and q_ep is not None:
                            if 0 <= (zh_ep - q_ep) <= 300:
                                stage_buckets["wake_s"].append(zh_ep - q_ep)
                            if 0 <= (rep_ep - zh_ep) <= 3600:
                                stage_buckets["execution_s"].append(rep_ep - zh_ep)
                        else:
                            if wk_ep is not None and q_ep is not None and 0 <= (wk_ep - q_ep) <= 300:
                                stage_buckets["wake_s"].append(wk_ep - q_ep)
                            if pl_ep is not None and wk_ep is not None and 0 <= (pl_ep - wk_ep) <= 600:
                                stage_buckets["startup_s"].append(pl_ep - wk_ep)
                            if dp_ep is not None and pl_ep is not None and 0 <= (dp_ep - pl_ep) <= 600:
                                stage_buckets["routing_s"].append(dp_ep - pl_ep)
                            if dp_ep is not None and 0 <= (rep_ep - dp_ep) <= 3600:
                                stage_buckets["execution_s"].append(rep_ep - dp_ep)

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

    slowest_limit = 10 if deep else 5
    slowest = sorted(samples, key=lambda x: x["total_secs"], reverse=True)[:slowest_limit]

    obs_start = datetime.strptime(OBSERVATION_START_DATE, "%Y-%m-%d").date()
    day_index = max(1, (now.date() - obs_start).days + 1)

    stage_summary = {k: _summarize_stage_values(v) for k, v in stage_buckets.items()}
    ack_sorted = sorted(instant_ack_latencies)
    ledger_stats: Dict[str, Any] = {}
    try:
        import state_ledger  # noqa: WPS433

        ledger_stats = state_ledger.get_ledger_stats()
    except Exception:
        ledger_stats = {}

    dm_cfg = cfg.get("owner_bot_dm") if isinstance(cfg.get("owner_bot_dm"), dict) else {}
    owner_dm_chats: Set[str] = {str(x).strip() for x in (dm_cfg.get("chat_ids") or []) if str(x).strip()}
    if str(dm_cfg.get("chat_id") or "").strip():
        owner_dm_chats.add(str(dm_cfg["chat_id"]).strip())
    if str(dm_cfg.get("oc_chat_id") or "").strip():
        owner_dm_chats.add(str(dm_cfg["oc_chat_id"]).strip())

    report: Dict[str, Any] = {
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
            "excludes_instant_ack": True,
            "min_s": round(all_totals[0], 1) if all_totals else None,
            "p50_s": _percentile(all_totals, 0.50),
            "p90_s": _percentile(all_totals, 0.90),
            "max_s": round(all_totals[-1], 1) if all_totals else None,
        },
        "instant_ack_latency": {
            "matched_samples": len(ack_sorted),
            "min_s": round(ack_sorted[0], 1) if ack_sorted else None,
            "p50_s": _percentile(ack_sorted, 0.50),
            "p90_s": _percentile(ack_sorted, 0.90),
        },
        "ledger_health": ledger_stats,
        "by_lane_latency": by_lane_summary,
        "stage_latency_breakdown": stage_summary,
        "tier_counts": tier_counts,
        "daemon_signals": daemon_stats,
        "slowest_top5": slowest[:5],
    }

    if deep:
        report["slowest_top10"] = slowest
        report["deep_audit"] = {
            "daily_trend": _build_daily_trend(samples, dispatch_records, daemon_daily),
            "unreplied_audit": _audit_unreplied_events(
                since, now, q_events, dispatch_records, owner_dm_chat_ids=owner_dm_chats
            ),
            "decision_gate_audit": _audit_decision_gate(since, log_path=gate_log_path),
            "channel_and_security_audit": _audit_channels_and_security(dispatch_records, daemon_stats),
            "decision_card_audit": _audit_decision_cards(since, dispatch_records),
            "lanes_and_services_health": _audit_services_and_lanes(cfg),
            "knowledge_and_tasks_health": _audit_knowledge_and_tasks(now),
        }

    return report


def main() -> int:
    platform_compat.ensure_utf8_stdio()
    parser = argparse.ArgumentParser(description="Tiered Feishu router health & weekly deep inspection report")
    parser.add_argument("--hours", type=float, default=24.0)
    parser.add_argument("--deep", action="store_true", help="Enable full-window deep weekly audit blocks")
    args = parser.parse_args()
    print(json.dumps(build_report(hours=args.hours, deep=args.deep), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
