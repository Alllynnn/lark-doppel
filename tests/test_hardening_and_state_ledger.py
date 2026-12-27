#!/usr/bin/env python3
"""Isolated unit tests for Phase 1 & Phase 2 hardening:
- SQLite WAL state ledger (`state_ledger.py`)
- Lossless persistent lane rotation (`lane_rotation.py`)
- Decision gate dual-active failover, circuit breaker, degraded group noise filter & 0600 log perms
- Daemon durable queue trim (preserving unconsumed events) & owner-priority timeout-isolated batch eval
- Persistent card action idempotency, alias resolution & failure retry UX
- Thread alias resolution, stale binding pruning, task-card summary sorting, L0 expanded commands
- Health report instant-ack separation, ledger health & coalesced/cross-chat unreplied audit

Strictly uses temporary directories and sanitized placeholder IDs.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import stat
import sys
import tempfile
import time
import unittest
import urllib.error
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import card_action_handler  # noqa: E402
import decision_gate  # noqa: E402
import fast_l0_responder  # noqa: E402
import feishu_inbox_daemon  # noqa: E402
import feishu_reply  # noqa: E402
import lane_rotation  # noqa: E402
import master_rotation  # noqa: E402
import platform_compat  # noqa: E402
import router_health_report  # noqa: E402
import router_state  # noqa: E402
import state_ledger  # noqa: E402


def _make_minimal_db(path: Path) -> None:
    conn = sqlite3.connect(str(path))
    conn.execute(
        """
        CREATE TABLE messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            msg_id TEXT,
            chat_id TEXT,
            chat_name TEXT,
            chat_type INTEGER,
            sender_id TEXT,
            sender_name TEXT,
            content TEXT,
            msg_type_name TEXT,
            direction TEXT,
            create_time INTEGER,
            root_id TEXT
        )
        """
    )
    conn.commit()
    conn.close()


class TestHardeningAndStateLedger(unittest.TestCase):
    def setUp(self) -> None:
        self._prev_test_mode = os.environ.get("FEISHU_TEST_MODE")
        os.environ["FEISHU_TEST_MODE"] = "1"
        decision_gate._clear_model_circuits()

    def tearDown(self) -> None:
        decision_gate._clear_model_circuits()
        if self._prev_test_mode is None:
            os.environ.pop("FEISHU_TEST_MODE", None)
        else:
            os.environ["FEISHU_TEST_MODE"] = self._prev_test_mode

    def test_gate_failover_circuit_breaker_and_log_perms(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            db_path = tdp / "messages.db"
            _make_minimal_db(db_path)
            log_path = tdp / "gate.log"
            env_path = tdp / ".env"
            env_path.write_text("GATE_API_KEY=demo-key\nGATE_BASE_URL=https://example.invalid/v1\n", encoding="utf-8")

            cfg_path = tdp / "config.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "decision_gate": {
                            "enabled": True,
                            "model": "gate-primary-model",
                            "fallback_models": ["gate-backup-model"],
                            "circuit_breaker_secs": 180,
                            "log_file": str(log_path),
                        }
                    }
                ),
                encoding="utf-8",
            )
            row = {
                "id": 101,
                "msg_id": "om_test_msg_101",
                "chat_id": "1000000000000000001",
                "chat_name": "Test Colleague",
                "chat_type": 1,
                "sender_id": "1000000000000000099",
                "sender_name": "Test Colleague",
                "content": "请问今天接口报错500怎么排查",
                "msg_type_name": "TEXT",
                "create_time": int(datetime.now().timestamp()),
            }

            called_models = []

            def fake_call(**kwargs):
                m = kwargs["model"]
                called_models.append(m)
                if m == "gate-primary-model":
                    raise urllib.error.HTTPError("https://example.invalid", 429, "Too Many Requests", {}, None)
                return {"action": "WAKE", "category": "work_issue", "route_hint": "", "reason": "ok"}

            with mock.patch.object(decision_gate, "_call_decision_model", side_effect=fake_call):
                dec1 = decision_gate.evaluate_row(row, db_path, cfg_path, env_path=env_path)
                self.assertEqual(dec1["action"], "WAKE")
                self.assertEqual(dec1["model"], "gate-backup-model")
                self.assertEqual(dec1["failover_from"], "gate-primary-model")
                self.assertEqual(called_models, ["gate-primary-model", "gate-backup-model"])

                # Second call skips tripped primary directly
                called_models.clear()
                dec2 = decision_gate.evaluate_row(row, db_path, cfg_path, env_path=env_path)
                self.assertEqual(dec2["model"], "gate-backup-model")
                self.assertEqual(called_models, ["gate-backup-model"])

            # True short-circuit when all models are tripped
            decision_gate._trip_model_circuit("gate-backup-model", cooldown_secs=120)
            cands = decision_gate._get_candidate_models(
                "gate-primary-model",
                {"fallback_models": ["gate-backup-model"]},
            )
            self.assertEqual(cands, [])

            if not platform_compat.IS_WINDOWS:
                self.assertEqual(stat.S_IMODE(log_path.stat().st_mode), 0o600)

    def test_system_ignore_pin_and_degraded_group_noise(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            db_path = tdp / "messages.db"
            _make_minimal_db(db_path)
            log_path = tdp / "gate.log"
            env_path = tdp / ".env"
            env_path.write_text("GATE_API_KEY=demo-key\n", encoding="utf-8")
            cfg_path = tdp / "config.json"
            cfg_path.write_text(json.dumps({"decision_gate": {"enabled": True, "log_file": str(log_path)}}), encoding="utf-8")

            pin_row = {
                "id": 102,
                "msg_id": "om_test_msg_102",
                "chat_id": "1000000000000000002",
                "chat_name": "Pin了",
                "chat_type": 1,
                "sender_id": "1000000000000000098",
                "sender_name": "Pin了",
                "content": "[卡片] Pin了又有新鲜事了！",
                "msg_type_name": "CARD",
                "create_time": int(datetime.now().timestamp()),
            }
            dec_pin = decision_gate.evaluate_row(pin_row, db_path, cfg_path, env_path=env_path)
            self.assertEqual(dec_pin["action"], "IGNORE")
            self.assertEqual(dec_pin["layer"], "rule")
            self.assertEqual(dec_pin["category"], "system_noise")

            banter_row = {
                "id": 103,
                "msg_id": "om_test_msg_103",
                "chat_id": "1000000000000000003",
                "chat_name": "General Work Group",
                "chat_type": 2,
                "sender_id": "1000000000000000097",
                "sender_name": "Colleague A",
                "content": "中午吃啥去呀大家",
                "msg_type_name": "TEXT",
                "create_time": int(datetime.now().timestamp()),
            }
            with mock.patch.object(
                decision_gate,
                "_call_decision_model",
                side_effect=urllib.error.HTTPError("https://example.invalid", 429, "Too Many Requests", {}, None),
            ):
                dec_b = decision_gate.evaluate_row(banter_row, db_path, cfg_path, env_path=env_path)
                self.assertEqual(dec_b["action"], "IGNORE")
                self.assertEqual(dec_b["category"], "fail_open_group_noise_suppressed")

    def test_fast_l0_expanded_commands_radar_and_probe_fail_closed(self) -> None:
        self.assertEqual(fast_l0_responder._match_deterministic_command("查进度"), ("task_cards", ""))
        self.assertEqual(fast_l0_responder._match_deterministic_command("有什么待拍板"), ("task_cards", ""))
        self.assertEqual(fast_l0_responder._match_deterministic_command("近期拍板"), ("recent_decisions", ""))
        self.assertEqual(fast_l0_responder._match_deterministic_command("专线状态"), ("router_health", ""))

        with tempfile.TemporaryDirectory() as td:
            mfile = Path(td) / "MEMORY.md"
            mfile.write_text(
                "# Memory\n\n### 近期关键拍板\n- 2026-12-27 批准发布 v2.1\n- 2026-12-26 暂缓重构任务\n\n### 其他\n- ignore\n",
                encoding="utf-8",
            )
            title, body = fast_l0_responder._format_recent_decisions_reply(memory_md_path=mfile) or ("", "")
            self.assertIn("近期拍板", title)
            self.assertIn("批准发布 v2.1", body)
            self.assertNotIn("ignore", body)

        fake_radar = {
            "threads": [
                {
                    "title_or_chat": "Backend Service Group",
                    "last_summary": "Fix callback idempotency",
                    "ago": "5分钟前",
                    "chat_id": "1000000000000000004",
                }
            ]
        }
        with mock.patch.object(router_state, "build_recent_active_threads", return_value=fake_radar):
            _title, body = fast_l0_responder._format_active_threads_reply({}) or ("", "")
            self.assertIn("Backend Service Group", body)
            self.assertIn("Fix callback idempotency", body)
            self.assertNotIn("未命名任务", body)

        with mock.patch("larkx_watch.find_listener_procs", side_effect=RuntimeError("boom")):
            st = fast_l0_responder._probe_listener_live_status()
            self.assertFalse(st["ok"])
            self.assertIn("未知", st["label"])

    def test_thread_alias_chained_and_cycle_safe(self) -> None:
        cfg = {
            "thread_aliases": {
                "old-1": "old-2",
                "old-2": "new-live",
                "cyc-a": "cyc-b",
                "cyc-b": "cyc-a",
            },
            "direct_webhook_routes": [
                {"name": "vip_project_direct", "target_thread_id": "vip-live"},
            ],
            "lane_rotations": {
                "lanes": {
                    "vip_project_direct": {"previous_thread_id": "vip-old"},
                }
            },
        }
        self.assertEqual(router_state.resolve_thread_alias("old-1", cfg), "new-live")
        self.assertEqual(router_state.resolve_thread_alias("vip-old", cfg), "vip-live")
        self.assertIn(router_state.resolve_thread_alias("cyc-a", cfg), ("cyc-a", "cyc-b"))

    def test_lane_rotation_waiting_fail_closed_and_full_migration(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            cfg_path = tdp / "config.json"
            bfile = tdp / "auto-bindings.json"
            cfile = tdp / "task-cards.json"
            hdir = tdp / "handoffs"

            cfg_path.write_text(
                json.dumps(
                    {
                        "direct_webhook_routes": [
                            {
                                "name": "vip_project_direct",
                                "target_thread_id": "old-lane-tid",
                                "target_project_id": "proj-vip",
                                "chat_ids": ["1000000000000000005"],
                            }
                        ],
                        "chat_thread_bindings": {
                            "1000000000000000005": {"thread_id": "old-lane-tid", "project_id": "proj-vip"}
                        },
                        "lane_rotations": {
                            "enabled": True,
                            "lanes": {
                                "vip_project_direct": {
                                    "enabled": True,
                                    "title": "VIP Project Master",
                                    "threshold": 50,
                                    "min_idle_secs": 0,
                                }
                            },
                        },
                    }
                ),
                encoding="utf-8",
            )
            bfile.write_text(
                json.dumps({"bindings": {"topic:1000000000000000005:r1": {"thread_id": "old-lane-tid"}}}),
                encoding="utf-8",
            )
            cfile.write_text(
                json.dumps(
                    {
                        "cards": [
                            {"card_id": "TC-001", "status": "active", "owner_thread_id": "old-lane-tid", "history": []}
                        ]
                    }
                ),
                encoding="utf-8",
            )

            # 1) Waiting background task -> skip
            def fake_waiting(tool, _args, timeout=30):
                if tool == "t3_thread_read":
                    return True, {
                        "thread": {
                            "threadId": "old-lane-tid",
                            "projectId": "proj-vip",
                            "runCount": 300,
                            "status": "waiting",
                            "activeRunId": None,
                            "pendingBackgroundTasks": [{"taskId": "bg-1"}],
                        }
                    }, ""
                return True, {"tasks": []}, ""

            res_wait = lane_rotation.rotate_lane_if_needed(
                cfg_path, "vip_project_direct", acp_call=fake_waiting, handoff_dir=hdir, bindings_file=bfile, task_cards_file=cfile
            )
            self.assertTrue(res_wait["ok"])
            self.assertEqual(res_wait["reason"], "waiting_background_tasks")

            # 2) list_scheduled_tasks failure -> fail closed
            def fake_list_fail(tool, _args, timeout=30):
                if tool == "t3_thread_read":
                    return True, {
                        "thread": {
                            "runCount": 120,
                            "activeRunId": None,
                            "status": "idle",
                            "pendingBackgroundTasks": [],
                            "updatedAt": "2026-12-20T00:00:00Z",
                            "projectId": "proj-vip",
                        },
                        "items": [],
                    }, ""
                if tool == "list_scheduled_tasks":
                    return False, {}, "network timeout"
                return False, {}, "unexpected"

            res_fc = lane_rotation.rotate_lane_if_needed(
                cfg_path, "vip_project_direct", acp_call=fake_list_fail, handoff_dir=hdir, bindings_file=bfile, task_cards_file=cfile
            )
            self.assertFalse(res_fc["ok"])
            self.assertIn("list_scheduled_tasks failed", res_fc["error"])

            # 3) Clean rotation migrates config, thread_aliases, bindings & task cards
            def fake_rotate_ok(tool, _args, timeout=30):
                if tool == "t3_thread_read":
                    return True, {
                        "thread": {
                            "runCount": 260,
                            "activeRunId": None,
                            "status": "idle",
                            "pendingBackgroundTasks": [],
                            "updatedAt": "2026-12-20T00:00:00Z",
                            "projectId": "proj-vip",
                        },
                        "items": [],
                    }, ""
                if tool == "list_scheduled_tasks":
                    return True, {"tasks": []}, ""
                if tool == "t3_thread_launch":
                    return True, {"threadId": "new-lane-tid", "runId": "run-1", "link": "t3://new"}, ""
                if tool == "t3_thread_wait":
                    return True, {"timedOut": False}, ""
                return True, {"ok": True}, ""

            res_rot = lane_rotation.rotate_lane_if_needed(
                cfg_path,
                "vip_project_direct",
                provider="mock-provider",
                acp_call=fake_rotate_ok,
                handoff_dir=hdir,
                bindings_file=bfile,
                task_cards_file=cfile,
            )
            self.assertTrue(res_rot["ok"])
            self.assertEqual(res_rot["action"], "rotated")
            self.assertEqual(res_rot["new_thread_id"], "new-lane-tid")
            updated_cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
            self.assertEqual(updated_cfg["thread_aliases"]["old-lane-tid"], "new-lane-tid")
            self.assertEqual(updated_cfg["direct_webhook_routes"][0]["target_thread_id"], "new-lane-tid")
            updated_bindings = json.loads(bfile.read_text(encoding="utf-8"))
            self.assertEqual(updated_bindings["bindings"]["topic:1000000000000000005:r1"]["thread_id"], "new-lane-tid")
            updated_cards = json.loads(cfile.read_text(encoding="utf-8"))
            self.assertEqual(updated_cards["cards"][0]["owner_thread_id"], "new-lane-tid")

    def test_prune_stale_bindings_and_task_card_id_sorting(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            bfile = tdp / "auto-bindings.json"
            old_ts = (datetime.now() - timedelta(days=20)).isoformat(timespec="seconds")
            fresh_ts = (datetime.now() - timedelta(days=2)).isoformat(timespec="seconds")
            bfile.write_text(
                json.dumps(
                    {
                        "bindings": {
                            "topic:old": {"thread_id": "t1", "updated_at": old_ts},
                            "topic:fresh": {"thread_id": "t2", "updated_at": fresh_ts},
                        }
                    }
                ),
                encoding="utf-8",
            )
            res = router_state.prune_stale_bindings(stale_days=14, bindings_file=bfile)
            self.assertEqual(res["pruned_count"], 1)
            self.assertEqual(res["remaining_count"], 1)
            self.assertEqual(router_state._touch_topic_bindings(["topic:fresh"], bindings_file=bfile), 1)

            cfile = tdp / "task-cards.json"
            cfile.write_text(
                json.dumps(
                    {
                        "cards": [
                            {"card_id": "TC-001", "title": "Older Card", "status": "active", "updated_at": "2026-12-11T10:00:00"},
                            {"card_id": "TC-099", "title": "Newer Card", "status": "active", "updated_at": "2026-12-27T10:00:00"},
                            {"card_id": "TC-050", "title": "Stale Card", "status": "stale", "updated_at": "2026-12-27T11:00:00"},
                        ]
                    }
                ),
                encoding="utf-8",
            )
            summ = router_state._load_open_task_cards_summary(cfile, limit=5)
            self.assertEqual(summ["open_count"], 2)
            self.assertEqual(summ["in_progress_sample"][0]["id"], "TC-099")

    def test_auto_action_done_title_extra_audit_and_unreplied_coalesced(self) -> None:
        self.assertIsNotNone(feishu_reply._AUTO_ACTION_DONE_TITLE_RE.search("09:40 定时任务已启用"))
        self.assertIsNotNone(feishu_reply._AUTO_ACTION_DONE_TITLE_RE.search("决策卡片手机端排版已优化"))
        self.assertIsNotNone(feishu_reply._AUTO_ACTION_DONE_TITLE_RE.search("ISSUE-175 已按拍板结单"))

        ns = argparse.Namespace(reply_to_extra="om_extra_1, om_extra_2", origin_chat_id="1000000000000000010")
        extra = feishu_reply._extra_dispatch_audit_fields(ns)
        self.assertEqual(extra["related_msg_ids"], ["om_extra_1", "om_extra_2"])
        self.assertEqual(extra["origin_chat_id"], "1000000000000000010")

        now = datetime(2026, 12, 27, 20, 30, 0)
        since = now - timedelta(hours=24)
        q_events = {
            "m1": {
                "_msg_dt": datetime(2026, 12, 27, 19, 0, 0),
                "_lane": "main_inbox",
                "chat_id": "1000000000000000001",
                "chat_name": "AvatarBot",
                "sender": "Owner",
                "content": "连发第一句",
            },
            "m2": {
                "_msg_dt": datetime(2026, 12, 27, 19, 0, 10),
                "_lane": "main_inbox",
                "chat_id": "1000000000000000001",
                "chat_name": "AvatarBot",
                "sender": "Owner",
                "content": "连发第二句",
            },
            "m_pin": {
                "_msg_dt": datetime(2026, 12, 27, 19, 5, 0),
                "_lane": "main_inbox",
                "chat_id": "1000000000000000009",
                "chat_name": "Pin了",
                "sender": "Pin了",
                "content": "[卡片] Pin了又有新鲜事",
            },
        }
        dispatches = [
            {
                "ts": "2026-12-27T19:02:00",
                "chat_id": "1000000000000000001",
                "reply_to": "m2",
            }
        ]
        audit = router_health_report._audit_unreplied_events(
            since, now, q_events, dispatches, owner_dm_chat_ids={"1000000000000000001"}
        )
        self.assertEqual(audit["matched_exact"], 1)
        self.assertEqual(audit["matched_coalesced_or_cross_chat"], 1)
        self.assertEqual(audit["suppressed_system_noise"], 1)
        self.assertEqual(audit["potentially_unreplied_count"], 0)

    def test_queue_append_preserves_unconsumed_on_trim_and_returns_bool(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            qpath = Path(td) / "q.jsonl"
            cpath = Path(td) / "cursor.json"
            cpath.write_text(json.dumps({"last_processed_id": 10}), encoding="utf-8")
            with open(qpath, "w", encoding="utf-8") as f:
                for i in range(1, 506):
                    f.write(json.dumps({"events": [{"id": i, "event_kind": "message"}]}) + "\n")
            ok = feishu_inbox_daemon._append_queue(
                qpath,
                {"events": [{"id": 506, "event_kind": "message"}]},
                processed_cursor_file=cpath,
            )
            self.assertTrue(ok)
            kept_ids = [json.loads(ln)["events"][0]["id"] for ln in qpath.read_text(encoding="utf-8").splitlines()]
            self.assertIn(11, kept_ids)
            self.assertNotIn(10, kept_ids)

            bad_path = Path(td) / "nonexistent" / "\0bad" / "q.jsonl"
            self.assertFalse(feishu_inbox_daemon._append_queue(bad_path, {"events": []}))

    def test_card_action_persistent_idempotency_alias_and_failure_retry(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sfile = Path(td) / "card-state.json"
            cfg = {
                "interactive_cards": {"authorized_open_ids": ["ou_owner_ok"]},
                "thread_aliases": {"old-lane-1": "new-lane-1"},
            }
            ev = {
                "event_id": "ev-persist-1",
                "operator": {"open_id": "ou_owner_ok"},
                "message_id": "om_test_card_persist_1",
                "action_value": {
                    "source_thread": "old-lane-1",
                    "action": "approve",
                    "label": "同意",
                },
            }
            card_updates = []

            def fake_upd(tok, mid, body, title, **kw):
                card_updates.append((mid, title, body))
                return True, "mock"

            # 1) Dispatch failure -> visible retry warning, NOT committed
            with mock.patch.object(router_state, "record_span_events"):
                res_fail = card_action_handler.handle_card_action_event(
                    ev,
                    cfg,
                    send_fn=lambda tid, msg: (False, {}, "timeout"),
                    update_card_fn=fake_upd,
                    state_file=sfile,
                )
            self.assertFalse(res_fail["ok"])
            self.assertEqual(res_fail["target_thread"], "new-lane-1")
            self.assertEqual(len(card_updates), 1)
            self.assertIn("投递失败", card_updates[0][1])

            # 2) Retry succeeds -> dispatched to resolved alias and persisted
            sent_targets = []
            with mock.patch.object(router_state, "record_span_events"):
                res_ok = card_action_handler.handle_card_action_event(
                    ev,
                    cfg,
                    send_fn=lambda tid, msg: (sent_targets.append(tid) or True, {"runId": "r1"}, ""),
                    update_card_fn=fake_upd,
                    state_file=sfile,
                )
            self.assertTrue(res_ok["ok"])
            self.assertEqual(sent_targets, ["new-lane-1"])

            # 3) Second click with different event_id on same message_id -> blocked
            ev2 = dict(ev, event_id="ev-persist-2")
            with mock.patch.object(router_state, "record_span_events"):
                res_dup = card_action_handler.handle_card_action_event(
                    ev2,
                    cfg,
                    send_fn=lambda tid, msg: (sent_targets.append(tid) or True, {"runId": "r2"}, ""),
                    update_card_fn=fake_upd,
                    state_file=sfile,
                )
            self.assertTrue(res_dup["ok"])
            self.assertEqual(res_dup["reason"], "card_already_decided")
            self.assertEqual(len(sent_targets), 1)

    def test_state_ledger_wal_full_lifecycle_and_backfill(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            db = tdp / "feishu-state.db"
            n_ev = state_ledger.record_queued_events(
                "main_inbox",
                [{"id": 101, "msg_id": "om_test_101", "chat_id": "1000000000000000001", "sender_name": "Owner", "is_owner": True}],
                db_path=db,
            )
            self.assertEqual(n_ev, 1)
            self.assertFalse(state_ledger.was_delivered_recently("tid-1", "om_test_101", db_path=db))
            state_ledger.record_delivery("main_inbox", "tid-1", ["om_test_101"], status="dispatched", run_id="r1", db_path=db)
            self.assertTrue(state_ledger.was_delivered_recently("tid-1", "om_test_101", db_path=db))

            self.assertIsNone(state_ledger.is_decision_completed("ev-9", "om_card_test_9", db_path=db))
            state_ledger.record_decision("om_card_test_9", "ev-9", "approve", "tid-1", db_path=db)
            self.assertEqual(state_ledger.is_decision_completed("ev-9", "om_card_test_9", db_path=db), "duplicate_event")
            self.assertEqual(state_ledger.is_decision_completed("ev-10", "om_card_test_9", db_path=db), "card_already_decided")

            state_ledger.upsert_binding("topic:1000000000000000001:r1", "tid-1", chat_id="1000000000000000001", title="Test", db_path=db)
            self.assertEqual(state_ledger.touch_bindings(["topic:1000000000000000001:r1"], db_path=db), 1)
            state_ledger.record_receipt(
                {"ts": "2026-12-27T21:55:00", "chat_id": "1000000000000000001", "msg_id": "om_test_out", "source_thread": "daemon:instant_ack"},
                db_path=db,
            )
            stats = state_ledger.get_ledger_stats(db_path=db)
            self.assertTrue(stats["exists"])
            self.assertEqual(stats["counts"]["events"], 1)
            self.assertEqual(stats["counts"]["deliveries"], 1)
            self.assertEqual(stats["counts"]["decisions"], 1)
            self.assertEqual(stats["counts"]["bindings"], 1)
            self.assertEqual(stats["counts"]["receipts"], 1)
            self.assertEqual(stats["instant_ack_receipts"], 1)

            # Backfill from legacy files into a fresh ledger DB
            db2 = tdp / "backfill.db"
            bfile = tdp / "auto-bindings.json"
            dfile = tdp / "dispatch-log.jsonl"
            bfile.write_text(json.dumps({"bindings": {"topic:c1:r1": {"thread_id": "tid-b1"}}}), encoding="utf-8")
            dfile.write_text(json.dumps({"ts": "2026-12-27T20:00:00", "chat_id": "1000000000000000001", "sent_msg_id": "om_test_bf"}) + "\n", encoding="utf-8")
            bf = state_ledger.backfill_from_legacy_files(bindings_file=bfile, dispatch_log_file=dfile, db_path=db2)
            self.assertEqual(bf["bindings_loaded"], 1)
            self.assertEqual(bf["receipts_loaded"], 1)

    def test_daemon_batch_eval_owner_priority_and_timeout_isolation(self) -> None:
        eval_order = []

        def fake_eval(row, db_path, **kw):
            cid = row["chat_id"]
            eval_order.append(cid)
            if cid == "1000000000000000011":
                time.sleep(0.35)
            return {"action": "WAKE", "layer": "rule", "category": "test", "reason": "ok"}

        rows = [
            {"id": 1, "chat_id": "1000000000000000011", "content": "slow media"},
            {"id": 2, "chat_id": "1000000000000000012", "content": "normal msg"},
            {"id": 3, "chat_id": "1000000000000000001", "content": "owner dm"},
        ]
        with mock.patch.object(feishu_inbox_daemon, "_maybe_refetch_placeholder_row", side_effect=lambda c, r: (r, None)), \
             mock.patch.object(decision_gate, "evaluate_row", side_effect=fake_eval):
            res = feishu_inbox_daemon._evaluate_inbound_rows_batch(
                rows,
                cfg=mock.Mock(db_path=Path("/nonexistent/messages.db")),
                gate_cfg_path=Path("/nonexistent/config.json"),
                gate_env_path=None,
                max_workers=2,
                per_item_timeout_secs=0.1,
                priority_chat_ids={"1000000000000000001"},
            )
        self.assertEqual(eval_order[0], "1000000000000000001")
        self.assertEqual(len(res), 3)
        self.assertEqual(res[0][2]["category"], "gate_pool_timeout")
        self.assertEqual(res[2][2]["category"], "test")

    def test_master_rotation_respects_explicit_hard_min_idle_secs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "config.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "master_thread_id": "mcp:master-old-001",
                        "auto_rotation": {
                            "enabled": True,
                            "threshold": 90,
                            "hard_threshold": 120,
                            "min_idle_secs": 300,
                            "hard_min_idle_secs": 15,
                        },
                    }
                ),
                encoding="utf-8",
            )
            recent_iso = datetime.now().astimezone().isoformat()

            def fake_acp(tool: str, _payload: dict, timeout: int = 30):
                if tool == "t3_thread_read":
                    return True, {"thread": {"runCount": 130, "activeRunId": None, "updatedAt": recent_iso}}, ""
                return True, {"providers": []}, ""

            res = master_rotation.rotate_if_needed(config_path=cfg_path, check_only=True, acp_call=fake_acp)
            self.assertTrue(res["ok"])
            self.assertEqual(res["action"], "skip")
            self.assertEqual(res["reason"], "not_idle_enough")
            self.assertTrue(res["force_hard"])
            self.assertEqual(res["min_idle_secs"], 15.0)


if __name__ == "__main__":
    unittest.main()
