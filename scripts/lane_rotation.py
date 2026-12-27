#!/usr/bin/env python3
"""Lossless periodic session rotation for persistent Feishu business lane coordinators.

Supports rotating high-runCount persistent business threads configured under
`lane_rotations.lanes` (such as dedicated `direct_webhook_routes` lanes or `pmo`)
cleanly during idle windows:
1. Verifies the thread is genuinely idle (`activeRunId is None`, `status != 'waiting'`,
   no `pendingBackgroundTasks`, idle >= `min_idle_secs`, and no pending one-shot scheduled task
   bound to the old thread unless `--force`).
2. Captures a rich lossless handoff snapshot (recent messages, open PRs, recent Feishu dispatches,
   and lane SOP references) and archives it to `<handoff_dir>/<lane>-<YYYY-MM-DD-HHMM>.md`.
3. Launches a fresh coordinator thread in the exact target `projectId` with the same title and model.
4. Rebinds any recurring/webhook scheduled tasks bound to the old thread and strictly verifies
   `boundThreadId == new_thread_id` before committing (rolls back partial rebinds on failure).
5. Atomically updates `config.json` (`direct_webhook_routes`, `chat_thread_bindings`,
   `pmo_collaboration`, `thread_aliases`), migrates matching `auto-bindings.json` entries,
   and migrates active `task-cards.json` owners to the new thread ID.
6. Renames & settles the retired coordinator thread cleanly.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import platform_compat  # noqa: E402
import router_state  # noqa: E402

DEFAULT_HANDOFF_DIR = avatar_paths.get_state_dir() / "lane-handoffs"
DEFAULT_THRESHOLD = 250
DEFAULT_MIN_IDLE_SECS = 300.0
DEFAULT_PROVIDER = "auto"
DEFAULT_MODEL = "gemini-4-neon"
DEFAULT_THOUGHT_LEVEL = "high"


def _resolve_lane_spec(cfg: Dict[str, Any], lane_name: str) -> Optional[Dict[str, Any]]:
    lr_cfg = cfg.get("lane_rotations") if isinstance(cfg.get("lane_rotations"), dict) else {}
    lanes_map = lr_cfg.get("lanes") if isinstance(lr_cfg.get("lanes"), dict) else {}
    raw = lanes_map.get(lane_name)
    if not isinstance(raw, dict):
        return None
    spec = dict(raw)
    spec["name"] = lane_name

    # Resolve live thread_id & project_id from authoritative config sections
    thread_id = str(spec.get("thread_id") or "").strip()
    project_id = str(spec.get("project_id") or "").strip()
    chat_id = str(spec.get("chat_id") or "").strip()
    if lane_name == "pmo":
        pmo_cfg = cfg.get("pmo_collaboration") if isinstance(cfg.get("pmo_collaboration"), dict) else {}
        thread_id = str(pmo_cfg.get("pmo_thread_id") or thread_id).strip()
        project_id = str(
            project_id
            or pmo_cfg.get("pmo_project_id")
            or lr_cfg.get("root_project_id")
            or os.environ.get("FEISHU_AVATAR_MASTER_PROJECT_ID", "")
        ).strip()
    else:
        for r in (cfg.get("direct_webhook_routes") or []):
            if isinstance(r, dict) and str(r.get("name") or "") == lane_name:
                thread_id = str(r.get("target_thread_id") or thread_id).strip()
                project_id = str(r.get("target_project_id") or project_id).strip()
                cids = r.get("chat_ids") or []
                if cids and not chat_id:
                    chat_id = str(cids[0])
                break
    spec["thread_id"] = thread_id
    spec["project_id"] = project_id
    spec["chat_id"] = chat_id
    return spec


def _recent_lane_dispatches(
    dispatch_log: Path,
    old_thread_id: str,
    chat_id: str,
    limit: int = 12,
) -> List[str]:
    if not dispatch_log.is_file():
        return []
    hits: List[str] = []
    try:
        lines = dispatch_log.read_text(encoding="utf-8", errors="ignore").splitlines()[-500:]
    except Exception:
        return []
    for raw in reversed(lines):
        raw = raw.strip()
        if not raw:
            continue
        try:
            obj = json.loads(raw)
        except Exception:
            continue
        st = str(obj.get("source_thread") or "").strip()
        cid = str(obj.get("chat_id") or "").strip()
        if (old_thread_id and st == old_thread_id) or (chat_id and cid == chat_id):
            ts = str(obj.get("ts") or "")[:16]
            cname = str(obj.get("chat_name") or cid or "")
            summ = str(obj.get("summary") or "").replace("\n", " ").strip()[:100]
            if summ:
                hits.append(f"- `{ts}` [{cname}] {summ}")
            if len(hits) >= limit:
                break
    hits.reverse()
    return hits


def _build_snapshot_markdown(
    lane_name: str,
    title: str,
    old_thread_id: str,
    old_run_count: int,
    thread_info: Dict[str, Any],
    items: List[Dict[str, Any]],
    recent_dispatches: List[str],
) -> str:
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    lines = [
        f"# 常驻专线瘦身轮换交接快照：{title}（`{lane_name}`）",
        "",
        f"- **轮换时间**：`{now_str}`",
        f"- **原常驻线程**：`{old_thread_id}`（累计 `{old_run_count}` 轮 / `{thread_info.get('itemCount', 0)}` 条目）",
        f"- **目标项目 ID**：`{thread_info.get('projectId', '')}`",
        "",
    ]

    prs = thread_info.get("pullRequests") or []
    open_prs = [p for p in prs if isinstance(p, dict) and str(p.get("state") or "").lower() == "open"]
    if open_prs:
        lines.append("## 1. 当前未合入 Pull Requests")
        for p in open_prs[:15]:
            lines.append(f"- PR #{p.get('number')}: {p.get('url')} (`{p.get('state')}`)")
        lines.append("")

    lines.append("## 2. 原线程最近对话摘要（按时间正序）")
    if items:
        for it in items:
            role = "用户/入站" if it.get("type") == "user_message" else "总控回复"
            ts = str(it.get("updatedAt") or "")[:19]
            txt = str(it.get("text") or "").strip()
            if len(txt) > 900:
                txt = txt[:900].rstrip() + "\n...(截断)"
            lines.append(f"### [{ts}] {role}")
            lines.append(txt or "(空)")
            lines.append("")
    else:
        lines.append("- （无近期对话片段）")
        lines.append("")

    lines.append("## 3. 近期飞书对外回执流水（最新 12 条）")
    if recent_dispatches:
        lines.extend(recent_dispatches)
    else:
        lines.append("- （暂无近期回执记录）")
    lines.append("")
    return "\n".join(lines)


def _build_handoff_prompt(
    spec: Dict[str, Any],
    title: str,
    old_thread_id: str,
    old_run_count: int,
    snapshot_path: Path,
    snapshot_md: str,
    tasks_to_rebind: List[Dict[str, Any]],
) -> str:
    lane_name = spec["name"]
    sop_file = str(spec.get("sop_file") or "").strip()
    sop_line = f"- 对应协作规范请遵循：`{sop_file}` 与工作区 `AGENTS.md`\n" if sop_file else "- 对应协作规范请遵循工作区 `AGENTS.md`\n"
    if tasks_to_rebind:
        cmds: List[str] = []
        for t in tasks_to_rebind:
            payload: Dict[str, Any] = {
                "scheduledTaskId": t["scheduledTaskId"],
                "bindToCurrentThread": True,
            }
            if isinstance(t.get("schedule"), dict):
                payload["schedule"] = t["schedule"]
            payload_json = json.dumps(payload, ensure_ascii=False)
            cmds.append(
                'ELECTRON_RUN_AS_NODE=1 "$T3_ACP_MCP_NODE" ${T3_ACP_MCP_ENTRYPOINT:+"$T3_ACP_MCP_ENTRYPOINT"} '
                f"acp-mcp-call schedule_task '{payload_json}'"
            )
        rebind_block = (
            "\n【初始化一次性任务（现在立刻执行）】\n"
            "请直接通过终端依次执行以下 `acp-mcp-call` 命令，把原常驻线程绑定的定时/Webhook 任务无缝迁移到当前新线程：\n"
            "```bash\n" + "\n".join(cmds) + "\n```\n"
            "原样输出每次 `schedule_task` 返回的 JSON 后即可完成初始化。\n"
        )
    else:
        rebind_block = (
            "\n【初始化一次性任务】\n"
            "本专线由飞书守护进程零跳直投路由自动切换，无需手动重绑定时任务。请通读以下交接快照并简短确认「已就绪接棒」，"
            "**不要**调用 `feishu_reply.py` 发飞书消息，也**不要** `settle`（你是新的常驻业务总控）。\n"
        )

    return (
        f"你是定期无感瘦身轮换后的全新常驻业务总控「{title}」（专线 `{lane_name}`，"
        f"接替已累计运行 {old_run_count} 轮的旧总控 `{old_thread_id}`）。\n"
        f"- 完整交接快照已归档至：`{snapshot_path}`\n"
        f"{sop_line}"
        f"{rebind_block}\n"
        "---\n\n"
        f"{snapshot_md[:9000]}"
    )


def _update_config_and_bindings(
    config_path: Path,
    lane_name: str,
    old_thread_id: str,
    new_thread_id: str,
    bindings_file: Path = router_state.BINDINGS_FILE,
    task_cards_file: Optional[Path] = None,
) -> Dict[str, Any]:
    cfg = router_state._load_json(config_path, {})
    updated_fields: List[str] = []
    if isinstance(cfg, dict):
        if lane_name == "pmo":
            pmo_cfg = cfg.get("pmo_collaboration")
            if isinstance(pmo_cfg, dict) and str(pmo_cfg.get("pmo_thread_id") or "") == old_thread_id:
                pmo_cfg["pmo_thread_id"] = new_thread_id
                updated_fields.append("pmo_collaboration.pmo_thread_id")

        for r in (cfg.get("direct_webhook_routes") or []):
            if not isinstance(r, dict):
                continue
            if str(r.get("name") or "") == lane_name:
                if str(r.get("target_thread_id") or "") == old_thread_id:
                    r["target_thread_id"] = new_thread_id
                    updated_fields.append(f"direct_webhook_routes[{lane_name}].target_thread_id")
                if str(r.get("dispatcher_thread_id") or "") == old_thread_id:
                    r["dispatcher_thread_id"] = new_thread_id
                    updated_fields.append(f"direct_webhook_routes[{lane_name}].dispatcher_thread_id")

        ctb = cfg.get("chat_thread_bindings")
        if isinstance(ctb, dict):
            for cid, entry in ctb.items():
                if isinstance(entry, dict) and str(entry.get("thread_id") or "") == old_thread_id:
                    entry["thread_id"] = new_thread_id
                    updated_fields.append(f"chat_thread_bindings[{cid}].thread_id")

        lr_cfg = cfg.get("lane_rotations")
        if isinstance(lr_cfg, dict) and isinstance(lr_cfg.get("lanes"), dict):
            lspec = lr_cfg["lanes"].get(lane_name)
            if isinstance(lspec, dict):
                lspec["last_rotated_at"] = datetime.now().isoformat(timespec="seconds")
                lspec["previous_thread_id"] = old_thread_id
                updated_fields.append(f"lane_rotations.lanes.{lane_name}.last_rotated_at")

        aliases = cfg.get("thread_aliases")
        if not isinstance(aliases, dict):
            aliases = {}
            cfg["thread_aliases"] = aliases
        if old_thread_id and new_thread_id and old_thread_id != new_thread_id:
            aliases[old_thread_id] = new_thread_id
            updated_fields.append(f"thread_aliases[{old_thread_id}]")

        router_state._save_json_atomic(config_path, cfg)

    migrated_bindings = 0
    if bindings_file.is_file():
        lock_path = bindings_file.with_suffix(".lock")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with open(lock_path, "a+", encoding="utf-8") as lf:
            with platform_compat.file_lock(lf, exclusive=True):
                ab = router_state._load_json(bindings_file, {})
                bmap = ab.get("bindings") if isinstance(ab, dict) and isinstance(ab.get("bindings"), dict) else None
                if isinstance(bmap, dict):
                    for _k, val in bmap.items():
                        if isinstance(val, dict) and str(val.get("thread_id") or "") == old_thread_id:
                            val["thread_id"] = new_thread_id
                            migrated_bindings += 1
                    if migrated_bindings > 0:
                        router_state._save_json_atomic(bindings_file, ab)

    migrated_cards = 0
    cards_file = task_cards_file if task_cards_file is not None else router_state.TASK_CARDS_FILE
    if cards_file.is_file() and cards_file.suffix.lower() == ".json" and old_thread_id and new_thread_id:
        cards_lock = cards_file.with_suffix(".lock")
        cards_lock.parent.mkdir(parents=True, exist_ok=True)
        with open(cards_lock, "a+", encoding="utf-8") as clf:
            with platform_compat.file_lock(clf, exclusive=True):
                cdata = router_state._load_json(cards_file, {})
                cards_list = cdata.get("cards") if isinstance(cdata, dict) else None
                if isinstance(cards_list, list):
                    now_iso = datetime.now().isoformat(timespec="seconds")
                    for c in cards_list:
                        if (
                            isinstance(c, dict)
                            and str(c.get("owner_thread_id") or "") == old_thread_id
                            and str(c.get("status") or "").lower() != "done"
                        ):
                            c["owner_thread_id"] = new_thread_id
                            c.setdefault("history", []).append(
                                {
                                    "ts": now_iso,
                                    "action": "lane_rotation_migrate",
                                    "from_thread_id": old_thread_id,
                                    "to_thread_id": new_thread_id,
                                    "lane": lane_name,
                                }
                            )
                            migrated_cards += 1
                    if migrated_cards > 0:
                        router_state._save_json_atomic(cards_file, cdata)

    return {
        "updated_fields": updated_fields,
        "migrated_bindings": migrated_bindings,
        "migrated_cards": migrated_cards,
    }


def rotate_lane_if_needed(
    config_path: Path,
    lane_name: str,
    *,
    threshold: Optional[int] = None,
    min_idle_secs: Optional[float] = None,
    check_only: bool = False,
    dry_run: bool = False,
    force: bool = False,
    provider: str = DEFAULT_PROVIDER,
    model: Optional[str] = None,
    thought_level: Optional[str] = None,
    acp_call=router_state._acp_mcp_call,
    handoff_dir: Optional[Path] = None,
    bindings_file: Path = router_state.BINDINGS_FILE,
    task_cards_file: Optional[Path] = None,
) -> Dict[str, Any]:
    cfg = router_state._load_json(config_path, {})
    if not isinstance(cfg, dict):
        return {"ok": False, "lane": lane_name, "error": "invalid config"}

    spec = _resolve_lane_spec(cfg, lane_name)
    if not spec:
        return {"ok": False, "lane": lane_name, "error": f"lane not configured in lane_rotations: {lane_name}"}
    if not force and not bool(spec.get("enabled", True)):
        return {"ok": True, "lane": lane_name, "action": "skip", "reason": "disabled"}

    old_thread_id = spec["thread_id"]
    project_id = spec["project_id"]
    if not old_thread_id or not project_id:
        return {"ok": False, "lane": lane_name, "error": "missing thread_id or project_id"}

    eff_threshold = max(50, int(threshold if threshold is not None else (spec.get("threshold") or DEFAULT_THRESHOLD)))
    eff_min_idle = float(min_idle_secs if min_idle_secs is not None else (spec.get("min_idle_secs") or DEFAULT_MIN_IDLE_SECS))
    eff_model = str(model or spec.get("model") or DEFAULT_MODEL)
    eff_thought = str(thought_level or spec.get("thought_level") or DEFAULT_THOUGHT_LEVEL)

    ok, thread_data, err = acp_call(
        "t3_thread_read",
        {"threadId": old_thread_id, "limit": 8, "view": "messages", "maxCharsPerItem": 1200},
        timeout=30,
    )
    if not ok or not isinstance(thread_data, dict):
        return {"ok": False, "lane": lane_name, "error": f"t3_thread_read failed: {err}"}

    tinfo = thread_data.get("thread")
    if not isinstance(tinfo, dict):
        return {"ok": False, "lane": lane_name, "error": "missing thread info"}

    run_count = int(tinfo.get("runCount") or 0)
    active_run = tinfo.get("activeRunId")
    status = str(tinfo.get("status") or "")
    pending_bg = tinfo.get("pendingBackgroundTasks") or []
    title = str(spec.get("title") or tinfo.get("title") or lane_name).strip()

    if active_run:
        return {"ok": True, "lane": lane_name, "action": "skip", "reason": "active_run", "thread_id": old_thread_id, "run_count": run_count}
    if pending_bg or status == "waiting":
        return {
            "ok": True,
            "lane": lane_name,
            "action": "skip",
            "reason": "waiting_background_tasks",
            "thread_id": old_thread_id,
            "run_count": run_count,
            "pending_background_tasks": len(pending_bg),
        }

    if not force and run_count < eff_threshold:
        return {
            "ok": True,
            "lane": lane_name,
            "action": "skip",
            "reason": "below_threshold",
            "thread_id": old_thread_id,
            "run_count": run_count,
            "threshold": eff_threshold,
        }

    idle_secs = eff_min_idle
    updated_raw = str(tinfo.get("updatedAt") or "").strip()
    if updated_raw:
        try:
            upd_dt = datetime.fromisoformat(updated_raw.replace("Z", "+00:00"))
            idle_secs = max(0.0, datetime.now(upd_dt.tzinfo).timestamp() - upd_dt.timestamp())
        except Exception:
            pass
    if not force and eff_min_idle > 0 and idle_secs < eff_min_idle:
        return {
            "ok": True,
            "lane": lane_name,
            "action": "skip",
            "reason": "not_idle_enough",
            "thread_id": old_thread_id,
            "run_count": run_count,
            "idle_secs": round(idle_secs, 1),
            "min_idle_secs": eff_min_idle,
        }

    # Inspect scheduled tasks bound to old_thread_id in target project (& optional root project).
    # Fail closed: if listing scheduled tasks fails, abort rotation to avoid stranding cron/once jobs.
    lr_cfg = cfg.get("lane_rotations") if isinstance(cfg.get("lane_rotations"), dict) else {}
    root_pid = str(lr_cfg.get("root_project_id") or os.environ.get("FEISHU_AVATAR_MASTER_PROJECT_ID", "")).strip()
    check_pids = [p for p in dict.fromkeys([project_id, root_pid]) if p]
    bound_tasks: List[Dict[str, Any]] = []
    seen_tids = set()
    for pid in check_pids:
        ok_st, st_res, err_st = acp_call("list_scheduled_tasks", {"projectId": pid}, timeout=25)
        if not ok_st or not isinstance(st_res, dict):
            return {
                "ok": False,
                "lane": lane_name,
                "error": f"list_scheduled_tasks failed for project {pid}: {err_st or 'invalid response'}",
                "thread_id": old_thread_id,
            }
        for t in (st_res.get("tasks") or []):
            if not isinstance(t, dict) or not t.get("enabled"):
                continue
            if str(t.get("boundThreadId") or "") == old_thread_id:
                sid = str(t.get("scheduledTaskId") or "")
                if sid and sid not in seen_tids:
                    seen_tids.add(sid)
                    bound_tasks.append(t)

    once_tasks = [t for t in bound_tasks if str((t.get("schedule") or {}).get("type") or "") == "once"]
    if once_tasks and not force:
        return {
            "ok": True,
            "lane": lane_name,
            "action": "skip",
            "reason": "has_pending_once_scheduled_task",
            "thread_id": old_thread_id,
            "run_count": run_count,
            "once_tasks": [t.get("scheduledTaskId") for t in once_tasks],
        }

    old_provider = str(tinfo.get("providerInstanceId") or "").strip()
    resolved_provider = router_state.resolve_active_provider(
        requested_provider=provider,
        model=eff_model,
        preferred_provider=old_provider,
        acp_call=acp_call,
    )

    if check_only or dry_run:
        return {
            "ok": True,
            "lane": lane_name,
            "action": "would_rotate",
            "thread_id": old_thread_id,
            "title": title,
            "project_id": project_id,
            "run_count": run_count,
            "threshold": eff_threshold,
            "idle_secs": round(idle_secs, 1),
            "resolved_provider": resolved_provider,
            "bound_scheduled_tasks": [t.get("scheduledTaskId") for t in bound_tasks],
        }

    pmo_cfg = cfg.get("pmo_collaboration") if isinstance(cfg.get("pmo_collaboration"), dict) else {}
    dispatch_log = Path(str(pmo_cfg.get("dispatch_log_file") or router_state.DISPATCH_LOG_FILE)).expanduser()
    recent_dispatches = _recent_lane_dispatches(dispatch_log, old_thread_id, spec.get("chat_id", ""), limit=12)
    items = list(reversed(thread_data.get("items") or []))

    snapshot_md = _build_snapshot_markdown(
        lane_name=lane_name,
        title=title,
        old_thread_id=old_thread_id,
        old_run_count=run_count,
        thread_info=tinfo,
        items=items,
        recent_dispatches=recent_dispatches,
    )
    eff_handoff_dir = (
        Path(handoff_dir).expanduser()
        if handoff_dir is not None
        else Path(str(lr_cfg.get("handoff_dir") or DEFAULT_HANDOFF_DIR)).expanduser()
    )
    eff_handoff_dir.mkdir(parents=True, exist_ok=True)
    snap_name = f"{lane_name}-{datetime.now().strftime('%Y-%m-%d-%H%M')}.md"
    snapshot_path = eff_handoff_dir / snap_name
    platform_compat.atomic_write_text(snapshot_path, snapshot_md)

    prompt = _build_handoff_prompt(
        spec=spec,
        title=title,
        old_thread_id=old_thread_id,
        old_run_count=run_count,
        snapshot_path=snapshot_path,
        snapshot_md=snapshot_md,
        tasks_to_rebind=bound_tasks,
    )

    model_selection: Dict[str, Any] = {"instanceId": resolved_provider, "model": eff_model}
    if eff_thought:
        model_selection["options"] = {"thought_level": eff_thought}
    launch_payload: Dict[str, Any] = {
        "projectId": project_id,
        "title": title,
        "runtimeMode": "full-access",
        "interactionMode": "default",
        "modelSelection": model_selection,
        "message": prompt,
    }
    ok_l, launch_res, err_l = acp_call("t3_thread_launch", launch_payload, timeout=45)
    if not ok_l or not isinstance(launch_res, dict):
        return {"ok": False, "lane": lane_name, "error": f"t3_thread_launch failed: {err_l}", "snapshot_path": str(snapshot_path)}

    new_thread_id = str(launch_res.get("threadId") or "").strip()
    run_id = str(launch_res.get("runId") or "").strip()
    if not new_thread_id:
        return {"ok": False, "lane": lane_name, "error": "t3_thread_launch returned no threadId"}

    ok_w = False
    wait_res: Dict[str, Any] = {}
    err_w = ""
    for _ in range(3):
        wait_payload: Dict[str, Any] = {"threadId": new_thread_id, "timeoutMs": 45000}
        if run_id:
            wait_payload["runId"] = run_id
        ok_w, wait_res, err_w = acp_call("t3_thread_wait", wait_payload, timeout=55)
        if not ok_w or not wait_res.get("timedOut"):
            break
    if not ok_w or wait_res.get("timedOut"):
        return {
            "ok": False,
            "lane": lane_name,
            "error": f"new lane init wait failed/timed out: {err_w}",
            "new_thread_id": new_thread_id,
            "snapshot_path": str(snapshot_path),
        }

    # Strictly verify all bound scheduled tasks were migrated; rollback any partial rebind on failure
    verified_migrated: List[Dict[str, Any]] = []
    failed_verify: List[str] = []
    for t in bound_tasks:
        sid = str(t.get("scheduledTaskId") or "")
        ok_v, v_res, err_v = acp_call("list_scheduled_tasks", {"scheduledTaskId": sid}, timeout=25)
        v_tasks = v_res.get("tasks") if isinstance(v_res, dict) else []
        vt = v_tasks[0] if isinstance(v_tasks, list) and v_tasks else None
        if ok_v and isinstance(vt, dict) and str(vt.get("boundThreadId") or "") == new_thread_id:
            verified_migrated.append(t)
        else:
            failed_verify.append(f"{sid}:{err_v or 'boundThreadId mismatch'}")

    if failed_verify:
        rollback_attempted = False
        if verified_migrated:
            rollback_cmds: List[str] = []
            for rt in verified_migrated:
                rb_payload: Dict[str, Any] = {
                    "scheduledTaskId": rt["scheduledTaskId"],
                    "bindToCurrentThread": True,
                }
                if isinstance(rt.get("schedule"), dict):
                    rb_payload["schedule"] = rt["schedule"]
                rollback_cmds.append(
                    'ELECTRON_RUN_AS_NODE=1 "$T3_ACP_MCP_NODE" ${T3_ACP_MCP_ENTRYPOINT:+"$T3_ACP_MCP_ENTRYPOINT"} '
                    f"acp-mcp-call schedule_task '{json.dumps(rb_payload, ensure_ascii=False)}'"
                )
            rb_msg = (
                "【自动轮换回滚】新线程定时任务迁移未全部通过校验，请立即在当前原线程执行以下命令将已迁移任务回滚绑定回原线程：\n"
                "```bash\n" + "\n".join(rollback_cmds) + "\n```"
            )
            acp_call("t3_thread_send", {"threadId": old_thread_id, "mode": "auto", "message": rb_msg}, timeout=30)
            rollback_attempted = True
        return {
            "ok": False,
            "lane": lane_name,
            "error": f"scheduled task rebind verification failed: {', '.join(failed_verify)}",
            "new_thread_id": new_thread_id,
            "rollback_attempted": rollback_attempted,
            "snapshot_path": str(snapshot_path),
        }

    meta_res = _update_config_and_bindings(
        config_path=config_path,
        lane_name=lane_name,
        old_thread_id=old_thread_id,
        new_thread_id=new_thread_id,
        bindings_file=bindings_file,
        task_cards_file=task_cards_file,
    )

    archive_title = f"{title}（自动瘦身归档 · {datetime.now().strftime('%Y-%m-%d')}）"
    acp_call("t3_thread_update", {"threadId": old_thread_id, "action": "rename", "title": archive_title}, timeout=30)
    acp_call("t3_thread_organize", {"threadId": old_thread_id, "action": "settle"}, timeout=30)

    return {
        "ok": True,
        "lane": lane_name,
        "action": "rotated",
        "old_thread_id": old_thread_id,
        "old_run_count": run_count,
        "new_thread_id": new_thread_id,
        "new_link": launch_res.get("link"),
        "provider": resolved_provider,
        "snapshot_path": str(snapshot_path),
        "rebound_scheduled_tasks": [t.get("scheduledTaskId") for t in bound_tasks],
        "config_updates": meta_res,
        "archived_old_title": archive_title,
    }


def main() -> int:
    platform_compat.ensure_utf8_stdio()
    parser = argparse.ArgumentParser(description="Periodic lossless session rotation for persistent business lanes")
    parser.add_argument("--config", default=str(router_state.CONFIG_PATH))
    parser.add_argument("--lane", default="all", help="Configured lane name in lane_rotations.lanes, or 'all'")
    parser.add_argument("--threshold", type=int, default=None)
    parser.add_argument("--min-idle-secs", type=float, default=None)
    parser.add_argument("--provider", default=DEFAULT_PROVIDER)
    parser.add_argument("--model", default=None)
    parser.add_argument("--thought-level", default=None)
    parser.add_argument("--check-only", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    cfg_path = Path(args.config).expanduser()
    cfg = router_state._load_json(cfg_path, {})
    lr_cfg = cfg.get("lane_rotations") if isinstance(cfg, dict) and isinstance(cfg.get("lane_rotations"), dict) else {}
    lanes_map = lr_cfg.get("lanes") if isinstance(lr_cfg.get("lanes"), dict) else {}

    if args.lane == "all":
        target_lanes = list(lanes_map.keys())
    else:
        target_lanes = [x.strip() for x in args.lane.split(",") if x.strip()]

    results = [
        rotate_lane_if_needed(
            cfg_path,
            ln,
            threshold=args.threshold,
            min_idle_secs=args.min_idle_secs,
            check_only=args.check_only,
            dry_run=args.dry_run,
            force=args.force,
            provider=args.provider,
            model=args.model,
            thought_level=args.thought_level,
        )
        for ln in target_lanes
    ]
    all_ok = all(r.get("ok") for r in results)
    print(json.dumps({"ok": all_ok, "results": results}, ensure_ascii=False, indent=2))
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
