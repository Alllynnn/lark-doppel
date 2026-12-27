#!/usr/bin/env python3
"""Orca-inspired lossless automatic session rotation for the Feishu master router thread.

Inspects the current `master_thread_id` run count; when idle and >= threshold (default 150):
1. Captures the 48h active execution thread radar (Orca `bot-recent-chats` style) so zero context is lost.
2. Launches a fresh `飞书消息总控` thread with the radar and instructs it to atomically rebind the
   existing `main_inbox` Webhook scheduled task (`bindToCurrentThread=true`, `dedupe={}`).
3. Waits for completion and strictly verifies `boundThreadId == new_thread_id` and `webhookSignature == 'set'`.
4. Atomically updates `feishu-inbox-config.json` and `webhook.json` / `webhook-v2.json` metadata.
5. Renames & settles the retired master thread cleanly.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import router_state  # noqa: E402

DEFAULT_PROJECT_ID = os.environ.get("FEISHU_AVATAR_MASTER_PROJECT_ID", "")
DEFAULT_WEBHOOK_TASK_ID = os.environ.get("FEISHU_AVATAR_MASTER_WEBHOOK_TASK_ID", "")
DEFAULT_PROVIDER = "auto"
DEFAULT_MODEL = "gemini-4-neon"
DEFAULT_THOUGHT_LEVEL = "low"
DEFAULT_THRESHOLD = 90


def _build_handoff_prompt(
    old_thread_id: str,
    old_run_count: int,
    webhook_task_id: str,
    radar_md: str,
) -> str:
    rebind_payload = json.dumps(
        {
            "scheduledTaskId": webhook_task_id,
            "bindToCurrentThread": True,
            "schedule": {
                "type": "webhook",
                "signature": {
                    "header": "x-feishu-inbox-sig",
                    "encoding": "hex",
                    "prefix": "sha256=",
                },
                "dedupe": {},
                "filters": [
                    {"path": "body.kind", "op": "equals", "value": "feishu_inbox_events"},
                    {"path": "body.lane", "op": "equals", "value": "main_inbox"},
                ],
            },
        },
        ensure_ascii=False,
    )
    return (
        f"你是自动无感轮换后的全新「飞书消息总控」（有状态单主总控，`lane: main_inbox`，"
        f"接替已运行 {old_run_count} 轮的旧总控 `{old_thread_id}`）。\n\n"
        "【初始化一次性任务（现在立刻执行）】\n"
        f"请直接通过终端执行以下 `acp-mcp-call` 命令，把现有 LaunchAgent Webhook 任务 `{webhook_task_id}` "
        "无缝绑定到当前新总控线程，并保持 `dedupe: {}`（0 秒合并窗口、保留原有 URL 与签名密钥不变）：\n\n"
        "```bash\n"
        'ELECTRON_RUN_AS_NODE=1 "$T3_ACP_MCP_NODE" ${T3_ACP_MCP_ENTRYPOINT:+"$T3_ACP_MCP_ENTRYPOINT"} '
        f"acp-mcp-call schedule_task '{rebind_payload}'\n"
        "```\n\n"
        "【48 小时活跃执行线程交接雷达（Orca 跨会话摘要，防断片）】\n"
        f"{radar_md}\n\n"
        "【后续常驻约束】\n"
        "1. 原样输出 `schedule_task` 返回的 JSON，不要调用 `feishu_reply.py` 发飞书消息，也不要 `settle`（你是常驻主总控）。\n"
        "2. 后续每次收到 `飞书唤醒` 严格按工作区 `AGENTS.md` 中的三级响应 SOP 执行：\n"
        "   - **L1 总控记忆直答**：仅当目标为主人私密机器人通道（`owner_bot_dm`）或 `auto_reply_allowed: true` 且 `intent_tier == 'l1_master_direct'` / `fast_answer_candidate: true` 时，优先利用 `pull` 预注入的 `memory_summary` / `memory_hints` / `open_task_cards`（至多再做 1 次只读记忆或 `t3_thread_read`），直接调 `feishu_reply.py --execute` 秒回，不再冷启动新线程；若来源为外部会话且 `auto_reply_allowed: false`（默认收紧模式），`pull` 已自动将其划为 `l2_readonly_light`，请派发轻量工作线程（`--thought-level low`）起草并发送交互草稿确认卡（总控线程不可作为交互卡片的 `--source-thread`）；\n"
        "   - **L2 轻重分流派发**：纯只读外部查询（`intent_tier == 'l2_readonly_light'`，如查文档/知识库/日历或需确认草稿的简单问答）使用 `--thought-level low` 快速工作线程查证并按回复策略交付（默认收紧模式先发草稿确认卡给主人、确认后再带 `--confirmed --execute` 外发）；涉及查/改代码仓、SSH/服务器部署、下载查看图片/视频、写工单（`l2_heavy_exec`）用 `--thought-level high`，严禁在总控内做源码排障或下载媒体；\n"
        "   - 主人机器人私聊已关闭固定模板秒回；已绑定群话题追问、私聊引用回复与短确认词均由控制面零中转直投快车道绕过总控秒级直达。\n"
    )


def _update_local_metadata(config_path: Path, new_thread_id: str) -> None:
    cfg = router_state._load_json(config_path, {})
    if isinstance(cfg, dict):
        cfg["master_thread_id"] = new_thread_id
        router_state._save_json_atomic(config_path, cfg)
    for name in ("webhook.json", "webhook-v2.json"):
        p = router_state.STATE_DIR / name
        if p.is_file():
            data = router_state._load_json(p, None)
            if isinstance(data, dict):
                data["bound_thread_id"] = new_thread_id
                tmp = p.with_suffix(p.suffix + ".rot.tmp")
                tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                tmp.chmod(0o600)
                tmp.replace(p)


def rotate_if_needed(
    config_path: Path,
    threshold: Optional[int] = None,
    hard_threshold: Optional[int] = None,
    check_only: bool = False,
    force: bool = False,
    dry_run: bool = False,
    min_idle_secs: Optional[float] = None,
    project_id: str = DEFAULT_PROJECT_ID,
    webhook_task_id: str = DEFAULT_WEBHOOK_TASK_ID,
    provider: str = DEFAULT_PROVIDER,
    model: str = DEFAULT_MODEL,
    thought_level: str = DEFAULT_THOUGHT_LEVEL,
    acp_call=router_state._acp_mcp_call,
) -> Dict[str, Any]:
    cfg = router_state._load_json(config_path, {})
    ar_cfg = cfg.get("auto_rotation") if isinstance(cfg, dict) and isinstance(cfg.get("auto_rotation"), dict) else {}
    eff_threshold = max(20, int(threshold if threshold is not None else (ar_cfg.get("threshold") or DEFAULT_THRESHOLD)))
    raw_hard = hard_threshold if hard_threshold is not None else ar_cfg.get("hard_threshold")
    eff_hard_threshold = max(eff_threshold, int(raw_hard)) if raw_hard is not None and int(raw_hard) > 0 else 0
    eff_min_idle = float(min_idle_secs if min_idle_secs is not None else (ar_cfg.get("min_idle_secs") or 0.0))
    old_thread_id = str(cfg.get("master_thread_id") or "").strip()
    if not old_thread_id:
        return {"ok": False, "error": "master_thread_id missing in feishu-inbox-config.json"}

    ok, thread_data, err = acp_call(
        "t3_thread_read",
        {"threadId": old_thread_id, "limit": 1, "view": "messages"},
        timeout=30,
    )
    if not ok:
        return {"ok": False, "error": f"t3_thread_read failed: {err}", "raw": thread_data}

    thread_info = thread_data.get("thread") if isinstance(thread_data, dict) else None
    if not isinstance(thread_info, dict):
        return {"ok": False, "error": "unexpected t3_thread_read payload", "raw": thread_data}

    run_count = int(thread_info.get("runCount") or 0)
    active_run_id = thread_info.get("activeRunId")
    status = str(thread_info.get("status") or "")

    if active_run_id:
        return {
            "ok": True,
            "action": "skip",
            "reason": "master_busy",
            "master_thread_id": old_thread_id,
            "run_count": run_count,
            "threshold": eff_threshold,
            "hard_threshold": eff_hard_threshold,
            "active_run_id": active_run_id,
        }

    if not force and run_count < eff_threshold:
        return {
            "ok": True,
            "action": "skip",
            "reason": "below_threshold",
            "master_thread_id": old_thread_id,
            "run_count": run_count,
            "threshold": eff_threshold,
            "hard_threshold": eff_hard_threshold,
            "min_idle_secs": eff_min_idle,
            "status": status,
        }

    force_hard = eff_hard_threshold > 0 and run_count >= eff_hard_threshold
    raw_hard_idle = ar_cfg.get("hard_min_idle_secs")
    eff_hard_min_idle = max(0.0, float(raw_hard_idle)) if raw_hard_idle is not None else 0.0
    req_idle = eff_hard_min_idle if force_hard else eff_min_idle
    if not force and req_idle > 0:
        updated_raw = str(thread_info.get("updatedAt") or "").strip()
        if updated_raw:
            try:
                upd_dt = datetime.fromisoformat(updated_raw.replace("Z", "+00:00"))
                idle_s = max(0.0, datetime.now(upd_dt.tzinfo).timestamp() - upd_dt.timestamp())
                if idle_s < req_idle:
                    return {
                        "ok": True,
                        "action": "skip",
                        "reason": "not_idle_enough",
                        "master_thread_id": old_thread_id,
                        "run_count": run_count,
                        "threshold": eff_threshold,
                        "hard_threshold": eff_hard_threshold,
                        "force_hard": force_hard,
                        "idle_secs": round(idle_s, 1),
                        "min_idle_secs": req_idle,
                    }
            except Exception:
                pass

    radar = router_state.build_recent_active_threads(cfg, hours=48, limit=10)
    radar_md = router_state.format_recent_active_threads_markdown(radar)
    old_provider = str(thread_info.get("providerInstanceId") or "").strip()
    resolved_provider = router_state.resolve_active_provider(
        requested_provider=provider,
        model=model,
        preferred_provider=old_provider,
        acp_call=acp_call,
    )

    if check_only or dry_run:
        return {
            "ok": True,
            "action": "would_rotate",
            "master_thread_id": old_thread_id,
            "run_count": run_count,
            "threshold": eff_threshold,
            "hard_threshold": eff_hard_threshold,
            "min_idle_secs": eff_min_idle,
            "force_hard": force_hard,
            "resolved_provider": resolved_provider,
            "radar_count": radar.get("count", 0),
            "radar_fingerprint": radar.get("fingerprint", ""),
        }

    prompt = _build_handoff_prompt(old_thread_id, run_count, webhook_task_id, radar_md)
    model_selection: Dict[str, Any] = {
        "instanceId": resolved_provider,
        "model": model,
    }
    if thought_level:
        model_selection["options"] = {"thought_level": thought_level}
    launch_payload: Dict[str, Any] = {
        "projectId": project_id,
        "title": "飞书消息总控",
        "runtimeMode": "full-access",
        "interactionMode": "default",
        "modelSelection": model_selection,
        "message": prompt,
    }
    ok_l, launch_res, err_l = acp_call("t3_thread_launch", launch_payload, timeout=45)
    if not ok_l:
        return {"ok": False, "error": f"t3_thread_launch failed: {err_l}", "raw": launch_res}

    new_thread_id = str(launch_res.get("threadId") or "").strip()
    run_id = str(launch_res.get("runId") or "").strip()
    if not new_thread_id:
        return {"ok": False, "error": "t3_thread_launch returned no threadId", "raw": launch_res}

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
            "error": f"new master init wait failed/timed out: {err_w}",
            "new_thread_id": new_thread_id,
            "wait_res": wait_res,
        }

    # Strictly verify webhook rebind succeeded before retiring the old master
    ok_s, sched_res, err_s = acp_call(
        "list_scheduled_tasks",
        {"scheduledTaskId": webhook_task_id},
        timeout=30,
    )
    tasks = sched_res.get("tasks") if isinstance(sched_res, dict) else []
    task = tasks[0] if isinstance(tasks, list) and tasks else None
    if (
        not ok_s
        or not isinstance(task, dict)
        or str(task.get("boundThreadId") or "") != new_thread_id
        or str(task.get("webhookSignature") or "") != "set"
    ):
        return {
            "ok": False,
            "error": f"webhook rebind verification failed: {err_s or 'boundThreadId mismatch'}",
            "new_thread_id": new_thread_id,
            "task": task,
        }

    _update_local_metadata(config_path, new_thread_id)

    archive_title = f"飞书消息总控（自动归档 · {datetime.now().strftime('%Y-%m-%d')}）"
    acp_call(
        "t3_thread_update",
        {"threadId": old_thread_id, "action": "rename", "title": archive_title},
        timeout=30,
    )
    acp_call(
        "t3_thread_organize",
        {"threadId": old_thread_id, "action": "settle"},
        timeout=30,
    )

    return {
        "ok": True,
        "action": "rotated",
        "old_thread_id": old_thread_id,
        "old_run_count": run_count,
        "new_thread_id": new_thread_id,
        "provider": resolved_provider,
        "new_link": launch_res.get("link"),
        "radar_count": radar.get("count", 0),
        "webhook_task_id": webhook_task_id,
        "archived_old_title": archive_title,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Auto-rotate Feishu master router thread when runCount >= threshold")
    parser.add_argument("--config", default=str(router_state.CONFIG_PATH))
    parser.add_argument("--threshold", type=int, default=None, help="Override auto_rotation.threshold from config")
    parser.add_argument("--hard-threshold", type=int, default=None, help="Override auto_rotation.hard_threshold from config")
    parser.add_argument("--project-id", default=DEFAULT_PROJECT_ID)
    parser.add_argument("--webhook-task-id", default=DEFAULT_WEBHOOK_TASK_ID)
    parser.add_argument("--provider", default=DEFAULT_PROVIDER)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--thought-level", default=DEFAULT_THOUGHT_LEVEL)
    parser.add_argument("--min-idle-secs", type=float, default=None, help="Override auto_rotation.min_idle_secs from config")
    parser.add_argument("--check-only", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    res = rotate_if_needed(
        config_path=Path(args.config).expanduser(),
        threshold=args.threshold,
        hard_threshold=args.hard_threshold,
        check_only=args.check_only,
        force=args.force,
        dry_run=args.dry_run,
        min_idle_secs=args.min_idle_secs,
        project_id=args.project_id,
        webhook_task_id=args.webhook_task_id,
        provider=args.provider,
        model=args.model,
        thought_level=args.thought_level,
    )
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if res.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
