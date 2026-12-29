#!/usr/bin/env python3
"""Daemon-side L0 Fast Responder (Deterministic Instant Commands + Pluggable Fast-LLM Memory Q&A).

Design goals:
1. Sub-2s deterministic L0 commands for owner DM (`在途任务`/`活跃线程`/`查记忆 <关键词>`),
   requiring zero LLM calls and zero T3 thread cold-start.
2. Pluggable 3-8s Fast-LLM Memory Q&A (`fast_l0.llm_qa`) backed by local `ai-memory` FTS5 (~85ms),
   `MEMORY.md`, and `task-cards.json`, with strict read-only safety gates and confidence threshold.
3. Strict fail-open guarantee: on any miss, low confidence, heavy/write intent, media, or error,
   returns `{"handled": False, ...}` so the event seamlessly falls back to `main_inbox`.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import memory_provider  # noqa: E402
import router_state  # noqa: E402

FEISHU_REPLY_PY = SCRIPT_DIR / "feishu_reply.py"
DEFAULT_FAST_QA_ENV = Path.home() / ".config" / "feishu-inbox-daemon" / "fast-qa.env"

_CMD_TASK_CARDS_RE = re.compile(
    r"^(?:查一下|看下|看一下|查下|帮我查下|帮我看下)?\s*"
    r"(?:在途任务|任务卡|待拍板|有什么待拍板|阻塞任务|任务列表|卡点清单|当前卡点|查进度|看进度|项目进度|在途进度|进展汇总|待办|待办清单)[？?！!。.\s]*$"
)
_CMD_ACTIVE_THREADS_RE = re.compile(
    r"^(?:查一下|看下|看一下|查下)?\s*(?:活跃线程|最近对话|正在跑什么|活跃任务|活跃雷达|最近都在忙什么|现在在跑什么)[？?！!。.\s]*$"
)
_CMD_SEARCH_MEMORY_RE = re.compile(
    r"^(?:查记忆|搜记忆|检索记忆|知识库搜索|搜知识库|查知识库)\s*[:：]?\s*(.+?)\s*$"
)
_CMD_ROUTER_HEALTH_RE = re.compile(
    r"^(?:查一下|看下|看一下|查下)?\s*"
    r"(?:总控状态|路由状态|总控健康|总控健康度|巡检状态|巡检数据|巡检报告|通道状态|专线状态|今天响应怎么样|系统状态|服务正常吗|飞书总控状态)[？?！!。.\s]*$"
)
_CMD_TODAY_DIGEST_RE = re.compile(
    r"^(?:查一下|看下|看一下|查下)?\s*(?:今天干了啥|今天做了什么|今日进展|今日动态|今天完成了什么|最近完成了什么|今日交付)[？?！!。.\s]*$"
)
_CMD_RECENT_DECISIONS_RE = re.compile(
    r"^(?:查一下|看下|看一下|查下)?\s*(?:近期拍板|最近拍板|历史拍板|拍板记录|最近放行|近期放行|近期决策)[？?！!。.\s]*$"
)
_CMD_PING_PROBE_RE = re.compile(
    r"^(?:"
    r"(?:(?:你|你们|系统|后台|助手|机器人)[,，、\s]*)?"
    r"(?:还在不在|在不在|还在[吗嘛么呢]?|在[吗嘛么]|活着[吗嘛么]?|醒着[吗嘛么]?|在线[吗嘛么]?|正常[吗嘛么]?|恢复了[吗嘛么]?|能收到[吗嘛么]?|能看到[吗嘛么]?|好着[呢吗嘛么]?)"
    r"|(?:ping|are\s+you\s+there)"
    r")[？?！!。.~～\s]*$",
    re.IGNORECASE,
)
_LLM_DISALLOWED_RE = re.compile(
    r"(?:改代码|修\s*bug|修复|合版|合并|发版|上线|部署|重启|关机|清理|删除|删库|防火墙|ssh|服务器|"
    r"打包|构建|建单|提单|plane|写脚本|跑测试|跑一下|查日志|看日志|源码|代码仓|看下截图|看图|"
    r"下载|安装|卸载|执行|开工|开始做|批准|同意|通过|驳回|取消|转给|交给|换个线程|新开)",
    re.IGNORECASE,
)


def _load_env_file(path: Path) -> Dict[str, str]:
    out: Dict[str, str] = {}
    if not path.is_file():
        return out
    try:
        for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    except Exception:
        return {}
    return out


def _get_fast_l0_cfg(cfg: Dict[str, Any]) -> Dict[str, Any]:
    raw = cfg.get("fast_l0")
    return raw if isinstance(raw, dict) else {}


def _is_owner_dm_event(ev: Dict[str, Any], cfg: Dict[str, Any]) -> bool:
    chat_id = str(ev.get("chat_id") or "").strip()
    return bool(chat_id and chat_id in router_state._owner_command_chat_ids(cfg))


def _match_deterministic_command(content: str) -> Tuple[str, str]:
    txt = str(content or "").strip()
    if not txt or len(txt) > 80:
        return "", ""
    if _CMD_TASK_CARDS_RE.match(txt):
        return "task_cards", ""
    if _CMD_ACTIVE_THREADS_RE.match(txt):
        return "active_threads", ""
    if _CMD_ROUTER_HEALTH_RE.match(txt):
        return "router_health", ""
    if _CMD_TODAY_DIGEST_RE.match(txt):
        return "today_digest", ""
    if _CMD_RECENT_DECISIONS_RE.match(txt):
        return "recent_decisions", ""
    if _CMD_PING_PROBE_RE.match(txt):
        return "ping_probe", ""
    m = _CMD_SEARCH_MEMORY_RE.match(txt)
    if m:
        q = m.group(1).strip()
        if len(q) >= 2:
            return "search_memory", q
    return "", ""


def is_l0_candidate(ev: Dict[str, Any], cfg: Dict[str, Any], db_path: Optional[Path] = None) -> bool:
    """Fast synchronous check (0ms) before spawning a background L0 worker."""
    l0 = _get_fast_l0_cfg(cfg)
    if not bool(l0.get("enabled", False)):
        return False
    if ev.get("_skip_l0") or (ev.get("gate") or {}).get("layer") == "fail_open":
        return False
    if str(ev.get("event_kind") or "message") == "reaction":
        return False
    if bool(ev.get("has_media")):
        return False
    content = str(ev.get("content") or "").strip()
    if not content:
        return False

    # Mode 1: Deterministic commands in Owner DM (never intercept quote-replies to specific threads)
    if bool(l0.get("deterministic_commands", True)) and _is_owner_dm_event(ev, cfg):
        if not str(ev.get("parent_id") or "").strip():
            cmd_kind, _ = _match_deterministic_command(content)
            if cmd_kind:
                return True

    # Mode 2: Pluggable Fast-LLM Memory Q&A
    llm_cfg = l0.get("llm_qa") if isinstance(l0.get("llm_qa"), dict) else {}
    if not bool(llm_cfg.get("enabled", False)):
        return False
    if str(ev.get("parent_id") or "").strip() and _is_owner_dm_event(ev, cfg):
        return False
    if len(content) < 4 or len(content) > 260:
        return False
    if _LLM_DISALLOWED_RE.search(content):
        return False

    allowed = llm_cfg.get("allowed_chat_ids")
    chat_id = str(ev.get("chat_id") or "").strip()
    if isinstance(allowed, list) and allowed and "*" not in allowed:
        if chat_id not in {str(x) for x in allowed}:
            return False
    # Never burn a Fast-LLM call for an external chat blocked by confirm-before-send / identity policy
    ev_identity = str(ev.get("reply_identity") or "").strip().lower()
    if ev_identity not in ("user", "bot"):
        ev_identity, _ = router_state._resolve_event_identity(ev, cfg, db_path=db_path)
    if not router_state._is_chat_auto_reply_allowed(chat_id, cfg, identity=ev_identity):
        return False
    return True


def _format_task_cards_reply(
    task_cards_path: Path = router_state.TASK_CARDS_FILE,
) -> Optional[Tuple[str, str]]:
    summary = router_state._load_open_task_cards_summary(task_cards_path, limit=12)
    open_count = int(summary.get("open_count") or 0)
    waiting = summary.get("waiting_owner") or []
    blocked = summary.get("blocked") or []
    in_prog = summary.get("in_progress_sample") or []

    lines = [f"当前共有 **{open_count}** 张在途任务卡（秒级本地直出）：", ""]
    if waiting:
        lines.append("### 待您拍板")
        for c in waiting:
            wf = f"（待定：{c['waiting_for']}）" if c.get("waiting_for") else ""
            lines.append(f"- **{c['id']}** {c['title']}{wf}")
        lines.append("")
    if blocked:
        lines.append("### 阻塞卡点")
        for c in blocked:
            wf = f"（卡点：{c['waiting_for']}）" if c.get("waiting_for") else ""
            lines.append(f"- **{c['id']}** {c['title']}{wf}")
        lines.append("")
    if not waiting and not blocked:
        lines.append("- 当前**无待拍板或阻塞任务卡**。")
        lines.append("")
    if in_prog:
        lines.append(f"### 进行中（展示前 {len(in_prog)} 项）")
        for c in in_prog:
            owner = f"｜负责：{c['owner']}" if c.get("owner") else ""
            lines.append(f"- **{c['id']}** {c['title']}{owner}")
    lines.append("")
    lines.append("如需深入查看某张卡或转派，直接回复卡号即可。")
    return "在途任务卡速览", "\n".join(lines)


def _format_active_threads_reply(cfg: Dict[str, Any]) -> Optional[Tuple[str, str]]:
    radar = router_state.build_recent_active_threads(cfg, hours=48, limit=10)
    threads = radar.get("threads") or []
    if not threads:
        return "近 48 小时活跃任务", "过去 48 小时内暂无在途活跃执行记录。"
    lines = [f"近 48 小时活跃执行动态共 **{len(threads)}** 条（秒级本地直出）：", ""]
    for idx, t in enumerate(threads, 1):
        ago = t.get("ago") or t.get("last_ts") or ""
        chat = t.get("chat_name") or t.get("title_or_chat") or t.get("chat_id") or ""
        title = t.get("title") or t.get("title_or_chat") or t.get("last_summary") or t.get("summary") or "未命名任务"
        summ = t.get("last_summary") or t.get("summary") or ""
        extra = f" — {summ[:60]}" if summ and summ != title else ""
        chat_part = f"{chat}，" if chat and chat != title else ""
        lines.append(f"{idx}. **{title}**（{chat_part}{ago}）{extra}")
    return "近 48 小时活跃任务速览", "\n".join(lines)


def _format_memory_search_reply(
    query: str,
    memory_md_path: Path = router_state.MEMORY_MD_FILE,
    ai_memory_data_dir: Path = router_state.AI_MEMORY_DATA_DIR,
    cfg: Optional[Dict[str, Any]] = None,
) -> Optional[Tuple[str, str]]:
    provider = memory_provider.build_memory_provider(
        cfg or {},
        data_dir_override=ai_memory_data_dir if not ((cfg or {}).get("memory") or {}).get("local_wiki", {}).get("data_dir") else None,
        memory_md_override=memory_md_path,
    )
    hits = provider.search(query, limit=5, timeout=2.5)
    md_matches: List[str] = []
    if memory_md_path.is_file():
        try:
            q_low = query.lower()
            for raw_line in memory_md_path.read_text(encoding="utf-8", errors="ignore").splitlines():
                s = raw_line.strip()
                if s and not s.startswith("#") and q_low in s.lower():
                    md_matches.append(s[:140])
                    if len(md_matches) >= 5:
                        break
        except Exception:
            pass
    if not hits and not md_matches:
        return None
    mode_label = provider.mode
    lines = [f"记忆库（模式：`{mode_label}`）关于「**{query}**」的快速检索结果：", ""]
    if md_matches:
        lines.append("### 长期记忆命中")
        for m in md_matches:
            lines.append(f"- {m}")
        lines.append("")
    if hits:
        lines.append("### 知识库 / 语义记忆命中")
        source_labels = {
            "local-wiki": "本地文档",
            "semantic": "语义记忆",
            "hybrid": "双引擎融合",
        }
        for idx, h in enumerate(hits, 1):
            title = h.get("title") or h.get("path") or "记忆条目"
            snippet = h.get("snippet") or ""
            src_tag = source_labels.get(str(h.get("source") or ""), "")
            prefix = f"[{src_tag}] " if src_tag else ""
            lines.append(f"{idx}. **{prefix}{title}**")
            if snippet:
                lines.append(f"   > {snippet[:180]}")
    lines.append("")
    lines.append("如需进一步结合代码或历史完整对话深挖，直接追问即可。")
    return f"记忆速查 · {query[:20]}", "\n".join(lines)


def _format_router_health_reply(cfg: Dict[str, Any]) -> Optional[Tuple[str, str]]:
    try:
        import router_health_report  # noqa: WPS433

        rep = router_health_report.build_report(hours=24.0)
    except Exception:
        return None
    ov = rep.get("overall_latency") or {}
    ds = rep.get("daemon_signals") or {}
    master_tid = str(rep.get("master_thread_id") or cfg.get("master_thread_id") or "").strip()
    run_count_note = ""
    if master_tid and hasattr(router_state, "t3_cli_thread_show"):
        ok, data, _ = router_state.t3_cli_thread_show(master_tid, t3_bin=router_state._resolve_t3_bin(cfg), timeout=6)
        if ok and isinstance(data.get("thread"), dict):
            rc = int(data["thread"].get("runCount") or 0)
            run_count_note = f"当前累计 **{rc}** 轮（建议轮换阈值 90 轮）"

    p50 = ov.get("p50_s")
    p90 = ov.get("p90_s")
    min_s = ov.get("min_s")
    samples = int(ov.get("matched_samples") or 0)
    zh_cnt = int(ds.get("zero_hop_dispatched") or 0)
    fails = int(ds.get("wake_failed") or 0)
    restarts = int(ds.get("daemon_restarts") or 0)

    lines = [
        "过去 24 小时飞书总控实时健康速览（本地秒出）：",
        "",
        f"- **响应速度（{samples} 条闭环）**：最快 **{min_s} 秒**，中位数 **{p50} 秒**，P90 **{p90} 秒**",
        f"- **通道直投**：零中转直投 **{zh_cnt}** 次，引用/话题快车道 **{int(ds.get('bound_topic_fasttrack') or 0)}** 次",
        f"- **稳定性**：推送失败 **{fails}** 次，丢唤醒补推 **{int(ds.get('wake_unpulled_retry') or 0)}** 次，后台重启 **{restarts}** 次",
    ]
    if run_count_note:
        lines.append(f"- **总控负载**：{run_count_note}")
    return "飞书总控实时状态", "\n".join(lines)


def _probe_listener_live_status() -> Dict[str, Any]:
    """Quick local check (<100ms) of receive-only Feishu listener process & heartbeat."""
    try:
        import larkx_watch  # noqa: WPS433

        env_cfg = larkx_watch.load_env() if hasattr(larkx_watch, "load_env") else larkx_watch.EnvConfig()
        pid_path = getattr(env_cfg, "pid_path", None)
        procs = larkx_watch.find_listener_procs(pid_path=pid_path)
        if not procs:
            return {"ok": False, "label": "离线/拉起中"}
        running_pids = {int(p["pid"]) for p in procs if p.get("pid")}
        hpath = getattr(env_cfg, "health_path", None)
        if hpath is not None and Path(hpath).is_file():
            try:
                hdata = json.loads(Path(hpath).read_text(encoding="utf-8", errors="ignore"))
            except Exception:
                hdata = None
            if isinstance(hdata, dict) and int(hdata.get("pid") or 0) in running_pids:
                now = time.time()
                state = str(hdata.get("state") or "")
                updated_at = float(hdata.get("updated_at") or 0.0)
                last_alive = max(
                    float(hdata.get("last_heartbeat_ok_ts") or 0.0),
                    float(hdata.get("last_frame_ts") or 0.0),
                    float(hdata.get("connected_at") or 0.0),
                    updated_at,
                )
                if state in ("disconnected", "heartbeat_failed", "connecting") and updated_at > 0 and (now - updated_at) >= 180.0:
                    return {"ok": False, "label": "连接波动中"}
                if last_alive > 0 and (now - last_alive) >= 180.0:
                    return {"ok": False, "label": "心跳超时"}
                return {"ok": True, "label": "在线正常"}
        return {"ok": True, "label": "运行中"}
    except Exception:
        return {"ok": False, "label": "探活异常(状态未知)"}


def _probe_master_session_status(cfg: Dict[str, Any], timeout: float = 4.0) -> Dict[str, Any]:
    """Short-timeout probe of whether the master control session is reachable."""
    master_tid = str(cfg.get("master_thread_id") or "").strip()
    auto_rot = cfg.get("auto_rotation") if isinstance(cfg.get("auto_rotation"), dict) else {}
    threshold = int(auto_rot.get("threshold") or 90)
    if not master_tid or not hasattr(router_state, "t3_cli_thread_show"):
        return {"ok": False, "run_count": 0, "threshold": threshold}
    try:
        ok, data, _ = router_state.t3_cli_thread_show(
            master_tid,
            t3_bin=router_state._resolve_t3_bin(cfg),
            timeout=timeout,
        )
        if ok and isinstance(data.get("thread"), dict):
            rc = int(data["thread"].get("runCount") or 0)
            return {"ok": True, "run_count": rc, "threshold": threshold}
        return {"ok": False, "run_count": 0, "threshold": threshold}
    except Exception:
        return {"ok": False, "run_count": 0, "threshold": threshold}


def _format_ping_probe_reply(
    cfg: Dict[str, Any],
    *,
    listener_status_fn: Optional[Callable[[], Dict[str, Any]]] = None,
    master_probe_fn: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None,
) -> Tuple[str, str]:
    """Sub-second/low-latency liveness probe reply for owner DM ('还在吗'/'在不在'/'正常吗'/'ping')."""
    l_st = (listener_status_fn or _probe_listener_live_status)()
    m_st = (master_probe_fn or _probe_master_session_status)(cfg)

    l_ok = bool(l_st.get("ok", True))
    m_ok = bool(m_st.get("ok", False))
    rc = int(m_st.get("run_count") or 0)
    threshold = int(m_st.get("threshold") or 90)

    if l_ok and m_ok:
        load_note = f"（当前累计 {rc}/{threshold} 轮）" if rc > 0 else ""
        body = f"在的！当前消息接收监听和后台总控均运行正常{load_note}，直接发指令即可～"
    elif l_ok and not m_ok:
        body = (
            "在的！本地消息接收正常，但检测到**后台总控会话当前正在恢复或短暂波动中**"
            "（系统会自动重试恢复，无需手动处理），复杂指令可能需要稍等片刻。"
        )
    elif not l_ok and m_ok:
        load_note = f"（当前累计 {rc}/{threshold} 轮）" if rc > 0 else ""
        body = (
            f"在的！后台总控在线{load_note}，但检测到**消息接收监听正在重连/拉起中**"
            "（状态：" + str(l_st.get("label") or "恢复中") + "），守护进程会自动恢复。"
        )
    else:
        body = (
            "在的！本地守护进程在线，但检测到**消息接收监听与后台总控会话均在恢复中**，"
            "系统正在自动重连与补推，稍候片刻即可恢复正常。"
        )
    # Empty title -> sends lightweight markdown message in owner DM instead of heavy card
    return "", body


def _format_today_digest_reply(
    cfg: Dict[str, Any],
    dispatch_log_path: Optional[Path] = None,
) -> Optional[Tuple[str, str]]:
    pmo_cfg = cfg.get("pmo_collaboration") or {}
    dlog = dispatch_log_path or Path(str(pmo_cfg.get("dispatch_log_file") or router_state.DISPATCH_LOG_FILE)).expanduser()
    if not dlog.is_file():
        return None
    today_prefix = time.strftime("%Y-%m-%d")
    items: List[str] = []
    seen: set[str] = set()
    try:
        raw_lines = dlog.read_text(encoding="utf-8", errors="ignore").splitlines()[-500:]
    except Exception:
        return None
    for raw in reversed(raw_lines):
        raw = raw.strip()
        if not raw:
            continue
        try:
            d = json.loads(raw)
        except Exception:
            continue
        ts = str(d.get("ts") or "")
        if not ts.startswith(today_prefix):
            continue
        title = str(d.get("title") or "").strip()
        summ = str(d.get("summary") or "").strip().replace("\n", " ")
        label = title or summ[:48]
        if not label or label in seen:
            continue
        seen.add(label)
        hhmm = ts[11:16] if len(ts) >= 16 else ts
        chat = str(d.get("chat_name") or "").strip()
        chat_tag = f"（{chat}）" if chat else ""
        items.append(f"- **{hhmm}** {label}{chat_tag}")
        if len(items) >= 12:
            break
    if not items:
        return "今日动态速览", "今天暂未记录到已完成的飞书外发进展。"
    lines = [f"今天（{today_prefix}）最新 **{len(items)}** 项动态（秒级本地直出）：", ""] + items
    return f"今日进展速览 · {today_prefix}", "\n".join(lines)


def _format_recent_decisions_reply(
    memory_md_path: Path = router_state.MEMORY_MD_FILE,
) -> Optional[Tuple[str, str]]:
    if not memory_md_path.is_file():
        return None
    lines_out: List[str] = []
    in_section = False
    try:
        for raw in memory_md_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            s = raw.strip()
            if s.startswith("### 近期关键拍板"):
                in_section = True
                continue
            if in_section:
                if s.startswith("### ") or s.startswith("<!--"):
                    break
                if s.startswith("- "):
                    lines_out.append(s)
    except Exception:
        return None
    if not lines_out:
        return "近期拍板记录", "近期自动整理的记忆中暂无新增拍板记录。"
    body = "\n".join([f"最近 **{len(lines_out)}** 条关键拍板与放行记录（本地秒出）：", ""] + lines_out[:10])
    return "近期拍板与放行速览", body


def _call_fast_llm_qa(
    ev: Dict[str, Any],
    cfg: Dict[str, Any],
    db_path: Optional[Path] = None,
    llm_caller: Optional[Callable[[str, str, str, float, List[Dict[str, str]]], str]] = None,
) -> Optional[Tuple[str, str, float]]:
    l0 = _get_fast_l0_cfg(cfg)
    llm_cfg = l0.get("llm_qa") if isinstance(l0.get("llm_qa"), dict) else {}
    env_path = Path(str(llm_cfg.get("env_file") or DEFAULT_FAST_QA_ENV)).expanduser()
    env = _load_env_file(env_path)
    base_url = str(llm_cfg.get("base_url") or env.get("FAST_QA_BASE_URL") or "").strip().rstrip("/")
    api_key = str(env.get("FAST_QA_API_KEY") or os.environ.get("FAST_QA_API_KEY") or "").strip()
    model = str(llm_cfg.get("model") or env.get("FAST_QA_MODEL") or "").strip()
    timeout_secs = float(llm_cfg.get("timeout_secs") or 8.0)
    min_conf = float(llm_cfg.get("min_confidence") or 0.85)

    if llm_caller is None and (not base_url or not api_key or not model):
        return None

    content = str(ev.get("content") or "").strip()
    query = router_state._extract_memory_search_query(content)
    provider = memory_provider.build_memory_provider(cfg)
    fts_hits = provider.search(query, limit=4, timeout=1.8) if len(query) >= 2 else []
    mem_md = router_state._load_memory_md_summary(router_state.MEMORY_MD_FILE, max_chars=1200)
    cards = router_state._load_open_task_cards_summary(router_state.TASK_CARDS_FILE, limit=8)

    recent_ctx: List[Dict[str, Any]] = []
    if db_path and db_path.is_file():
        recent_ctx = router_state._fetch_recent_chat_context(
            db_path,
            str(ev.get("chat_id") or ""),
            str(ev.get("root_id") or ""),
            int(ev.get("id") or 0),
            limit=5,
        )

    is_owner = _is_owner_dm_event(ev, cfg)
    sender_name = str(ev.get("sender_name") or "")
    addr_rule = (
        "面向主人做简洁、直接的中文回复"
        if is_owner
        else f"对象是同事「{sender_name}」，称呼「姓+老师」，严禁暴露内部系统名、表名、字段名或AI模型名"
    )

    system_prompt = (
        "你是飞书消息网关的 L0 极速记忆快答器。你的职责非常克制：仅当你根据提供的【长期记忆】【本地知识库命中】【在途任务卡】"
        "或通用确定性常识能够**直接、准确、无幻觉**回答当前问题时，才输出回答；"
        "凡是需要查看代码仓库、查服务器日志、看图片附件、执行任何操作、或记忆中信息不足/可能过时的问题，必须返回 can_answer=false 让主总控接手。\n"
        f"称呼与口径：{addr_rule}。\n"
        "严格输出单个 JSON 对象，不要 Markdown 代码块包裹：\n"
        '{"can_answer": true|false, "confidence": 0.0-1.0, "title": "16字内精炼标题(短答留空)", "reply": "清晰自然的中文回答", "reason": "简短判定原因"}'
    )
    user_payload = {
        "current_message": content,
        "sender": sender_name,
        "chat_name": str(ev.get("chat_name") or ""),
        "recent_context": recent_ctx[-5:],
        "memory_md": mem_md,
        "knowledge_hits": fts_hits,
        "open_task_cards": cards,
        "recent_active_threads": (router_state.build_recent_active_threads(cfg, hours=24, limit=6).get("threads") or []),
    }
    messages = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False)},
    ]

    try:
        if llm_caller is not None:
            raw_text = llm_caller(base_url, api_key, model, timeout_secs, messages)
        else:
            body = json.dumps(
                {
                    "model": model,
                    "temperature": 0.1,
                    "max_tokens": 500,
                    "messages": messages,
                },
                ensure_ascii=False,
            ).encode("utf-8")
            req = urllib.request.Request(
                f"{base_url}/chat/completions",
                data=body,
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                },
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=timeout_secs) as resp:
                resp_obj = json.loads(resp.read().decode("utf-8", errors="ignore"))
                raw_text = str(resp_obj["choices"][0]["message"]["content"] or "")
    except Exception:
        return None

    cleaned = raw_text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```[a-zA-Z]*\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    try:
        parsed = json.loads(cleaned)
    except Exception:
        m = re.search(r"\{.*\}", cleaned, re.DOTALL)
        if not m:
            return None
        try:
            parsed = json.loads(m.group(0))
        except Exception:
            return None

    if not isinstance(parsed, dict) or not bool(parsed.get("can_answer")):
        return None
    try:
        conf = float(parsed.get("confidence") or 0.0)
    except Exception:
        conf = 0.0
    reply = str(parsed.get("reply") or "").strip()
    title = str(parsed.get("title") or "").strip()[:40]
    if conf < min_conf or not reply:
        return None
    return title, reply, conf


def _send_feishu_reply(
    ev: Dict[str, Any],
    cfg: Dict[str, Any],
    title: str,
    reply_text: str,
    source_tag: str,
) -> Tuple[bool, str]:
    chat_id = str(ev.get("chat_id") or "").strip()
    msg_id = str(ev.get("msg_id") or "").strip()
    if not chat_id or not reply_text:
        return False, "missing_chat_or_text"

    ev_identity = str(ev.get("reply_identity") or "").strip().lower()
    if ev_identity not in ("user", "bot"):
        ev_identity, _ = router_state._resolve_event_identity(ev, cfg)
    cmd = [
        sys.executable,
        str(FEISHU_REPLY_PY),
        "--chat-id",
        chat_id,
        "--as",
        ev_identity,
        "--source-thread",
        source_tag,
        "--text-stdin",
        "--execute",
    ]
    if msg_id:
        cmd.extend(["--reply-to", msg_id])
    if title:
        cmd.extend(["--title", title])
    cat = str((ev.get("gate") or {}).get("category") or "")
    if _is_owner_dm_event(ev, cfg) or cat in ("owner_ai_summon", "owner_ai_topic_followup"):
        cmd.append("--force-after-owner")

    try:
        proc = subprocess.run(cmd, input=reply_text, capture_output=True, text=True, timeout=20)
    except Exception as e:
        return False, f"reply_exec_err:{type(e).__name__}"
    if proc.returncode == 0:
        return True, (proc.stdout or "").strip()[:200]
    return False, f"reply_rc={proc.returncode}:{(proc.stderr or proc.stdout or '').strip()[:160]}"


def try_handle_event(
    ev: Dict[str, Any],
    cfg: Dict[str, Any],
    db_path: Optional[Path] = None,
    send_fn: Optional[Callable[[Dict[str, Any], Dict[str, Any], str, str, str], Tuple[bool, str]]] = None,
    llm_caller: Optional[Callable[[str, str, str, float, List[Dict[str, str]]], str]] = None,
    task_cards_path: Path = router_state.TASK_CARDS_FILE,
    memory_md_path: Path = router_state.MEMORY_MD_FILE,
    ai_memory_data_dir: Path = router_state.AI_MEMORY_DATA_DIR,
) -> Dict[str, Any]:
    """Attempt to answer `ev` at L0. Always fail-open (`handled=False`) on miss or error."""
    t0 = time.time()
    if not is_l0_candidate(ev, cfg, db_path=db_path):
        return {"handled": False, "reason": "not_candidate", "elapsed_ms": int((time.time() - t0) * 1000)}

    l0 = _get_fast_l0_cfg(cfg)
    sender = send_fn or _send_feishu_reply
    content = str(ev.get("content") or "").strip()
    ev_out = dict(ev)
    if str(ev_out.get("reply_identity") or "").strip().lower() not in ("user", "bot"):
        resolved_ident, _ = router_state._resolve_event_identity(ev_out, cfg, db_path=db_path)
        ev_out["reply_identity"] = resolved_ident

    # Mode 1: Deterministic L0 instant commands (Owner DM)
    if bool(l0.get("deterministic_commands", True)) and _is_owner_dm_event(ev, cfg):
        if not str(ev.get("parent_id") or "").strip():
            cmd_kind, arg = _match_deterministic_command(content)
            rendered: Optional[Tuple[str, str]] = None
            if cmd_kind == "task_cards":
                rendered = _format_task_cards_reply(task_cards_path=task_cards_path)
            elif cmd_kind == "active_threads":
                rendered = _format_active_threads_reply(cfg)
            elif cmd_kind == "router_health":
                rendered = _format_router_health_reply(cfg)
            elif cmd_kind == "today_digest":
                rendered = _format_today_digest_reply(cfg)
            elif cmd_kind == "recent_decisions":
                rendered = _format_recent_decisions_reply(memory_md_path=memory_md_path)
            elif cmd_kind == "ping_probe":
                rendered = _format_ping_probe_reply(cfg)
            elif cmd_kind == "search_memory":
                rendered = _format_memory_search_reply(
                    arg,
                    memory_md_path=memory_md_path,
                    ai_memory_data_dir=ai_memory_data_dir,
                    cfg=cfg,
                )
            if rendered is not None:
                title, body = rendered
                ok, detail = sender(ev_out, cfg, title, body, f"fast_l0:{cmd_kind}")
                if ok:
                    return {
                        "handled": True,
                        "mode": f"deterministic:{cmd_kind}",
                        "elapsed_ms": int((time.time() - t0) * 1000),
                        "detail": detail,
                    }
                return {
                    "handled": False,
                    "reason": f"send_failed:{detail}",
                    "elapsed_ms": int((time.time() - t0) * 1000),
                }
            if cmd_kind == "search_memory":
                return {
                    "handled": False,
                    "reason": "memory_search_no_hit",
                    "elapsed_ms": int((time.time() - t0) * 1000),
                }

    # Mode 2: Pluggable Fast-LLM Memory Q&A
    llm_cfg = l0.get("llm_qa") if isinstance(l0.get("llm_qa"), dict) else {}
    if bool(llm_cfg.get("enabled", False)):
        qa_res = _call_fast_llm_qa(ev, cfg, db_path=db_path, llm_caller=llm_caller)
        if qa_res is not None:
            title, body, conf = qa_res
            ok, detail = sender(ev_out, cfg, title, body, "fast_l0:llm_qa")
            if ok:
                return {
                    "handled": True,
                    "mode": "llm_qa",
                    "confidence": conf,
                    "elapsed_ms": int((time.time() - t0) * 1000),
                    "detail": detail,
                }
            return {
                "handled": False,
                "reason": f"llm_send_failed:{detail}",
                "elapsed_ms": int((time.time() - t0) * 1000),
            }
        return {
            "handled": False,
            "reason": "llm_declined_or_low_conf",
            "elapsed_ms": int((time.time() - t0) * 1000),
        }

    return {"handled": False, "reason": "no_l0_match", "elapsed_ms": int((time.time() - t0) * 1000)}
