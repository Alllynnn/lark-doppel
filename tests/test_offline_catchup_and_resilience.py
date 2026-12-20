#!/usr/bin/env python3
"""Unit tests for L0 ping_probe, offline direct-lane catch-up, PDF multimodal gating,
and adaptive daemon wakeup backoff / instant ACK throttling."""

from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import decision_gate  # noqa: E402
import fast_l0_responder  # noqa: E402
import feishu_inbox_daemon  # noqa: E402
import larkx_watch  # noqa: E402


def _create_messages_db(db_path: Path) -> None:
    con = sqlite3.connect(str(db_path))
    try:
        con.execute(
            """
            CREATE TABLE messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                msg_id TEXT,
                chat_id TEXT,
                chat_name TEXT,
                chat_type INTEGER,
                scope TEXT,
                anchor TEXT,
                root_id TEXT,
                parent_id TEXT,
                sender_id TEXT,
                sender_name TEXT,
                msg_type INTEGER,
                msg_type_name TEXT,
                content TEXT,
                content_data TEXT,
                position INTEGER,
                create_time INTEGER,
                direction TEXT,
                stored_at TEXT
            )
            """
        )
        con.commit()
    finally:
        con.close()


class OfflineCatchupAndResilienceTests(unittest.TestCase):
    def test_l0_ping_probe_matching_and_matrix(self) -> None:
        for sample in ("还在吗", "在不在？", "系统正常吗", "后台在线吗", "ping", "Are you there?"):
            self.assertEqual(fast_l0_responder._match_deterministic_command(sample), ("ping_probe", ""), sample)
        self.assertEqual(fast_l0_responder._match_deterministic_command("帮我修一下登录报错"), ("", ""))

        cfg = {"master_thread_id": "thread-master-demo", "auto_rotation": {"threshold": 90}}

        t_ok, b_ok = fast_l0_responder._format_ping_probe_reply(
            cfg,
            listener_status_fn=lambda: {"ok": True, "label": "在线正常"},
            master_probe_fn=lambda _c: {"ok": True, "run_count": 24, "threshold": 90},
        )
        self.assertEqual(t_ok, "")
        self.assertIn("24/90", b_ok)
        self.assertIn("运行正常", b_ok)

        _, b_master_down = fast_l0_responder._format_ping_probe_reply(
            cfg,
            listener_status_fn=lambda: {"ok": True, "label": "在线正常"},
            master_probe_fn=lambda _c: {"ok": False, "run_count": 0, "threshold": 90},
        )
        self.assertIn("后台总控会话当前正在恢复", b_master_down)

        _, b_listener_down = fast_l0_responder._format_ping_probe_reply(
            cfg,
            listener_status_fn=lambda: {"ok": False, "label": "心跳超时"},
            master_probe_fn=lambda _c: {"ok": True, "run_count": 10, "threshold": 90},
        )
        self.assertIn("心跳超时", b_listener_down)

        _, b_both_down = fast_l0_responder._format_ping_probe_reply(
            cfg,
            listener_status_fn=lambda: {"ok": False, "label": "离线/拉起中"},
            master_probe_fn=lambda _c: {"ok": False, "run_count": 0, "threshold": 90},
        )
        self.assertIn("均在恢复中", b_both_down)

        sent_calls = []
        ev = {
            "id": 10,
            "msg_id": "1000000000000000101",
            "chat_id": "1000000000000000001",
            "chat_name": "AvatarBot",
            "content": "还在吗",
            "direction": "out",
        }
        full_cfg = {
            "fast_l0": {"enabled": True, "deterministic_commands": True},
            "owner_bot_dm": {"chat_ids": ["1000000000000000001"]},
            "master_thread_id": "thread-master-demo",
        }
        with mock.patch.object(
            fast_l0_responder,
            "_format_ping_probe_reply",
            return_value=("", "在的！当前消息接收监听和后台总控均运行正常，直接发指令即可～"),
        ):
            res = fast_l0_responder.try_handle_event(
                ev,
                full_cfg,
                send_fn=lambda e, c, title, body, src: (sent_calls.append((title, body, src)), (True, "ok"))[1],
            )
        self.assertTrue(res["handled"])
        self.assertEqual(res["mode"], "deterministic:ping_probe")
        self.assertEqual(sent_calls[0][0], "")
        self.assertEqual(sent_calls[0][2], "fast_l0:ping_probe")

    def test_offline_direct_catchup_decision_gate_and_coalescing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "messages.db"
            cfg_path = Path(td) / "config.json"
            _create_messages_db(db_path)

            now = int(time.time())
            three_hours_ago = now - 3 * 3600
            thirty_hours_ago = now - 30 * 3600

            cfg = {
                "listener": {
                    "offline_direct_catchup": {
                        "enabled": True,
                        "min_age_secs": 3600,
                        "max_age_secs": 86400,
                        "skip_if_already_replied": True,
                    }
                },
                "bot_identity": {"bot_name": "AvatarBot", "bot_numeric_id": "1000000000000000099"},
                "chat_thread_bindings": {
                    "1000000000000000010": {"thread_id": "worker-vip-1", "chat_name": "VIP Contact"}
                },
                "direct_webhook_routes": [
                    {
                        "name": "vip_route",
                        "enabled": True,
                        "chat_ids": ["1000000000000000011"],
                        "chat_name": "VIP Group",
                    }
                ],
                "decision_gate": {"enabled": False, "log_file": str(Path(td) / "gate.log")},
            }
            cfg_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")

            # 1) Bound direct-lane chat, 3h old, no subsequent reply -> WAKE offline_direct_catchup
            row_unread = {
                "id": 1,
                "msg_id": "1000000000000000201",
                "chat_id": "1000000000000000010",
                "chat_name": "VIP Contact",
                "chat_type": 1,
                "sender_id": "1000000000000000020",
                "sender_name": "Alice",
                "msg_type": 4,
                "msg_type_name": "TEXT",
                "content": "离线期间漏收的紧急问题",
                "create_time": three_hours_ago,
                "direction": "in",
            }
            dec1 = decision_gate.evaluate_row(row_unread, db_path, config_path=cfg_path)
            self.assertEqual(dec1["action"], "WAKE")
            self.assertEqual(dec1["category"], "offline_direct_catchup")
            self.assertTrue(dec1.get("offline_catchup"))

            # 2) Same chat after we sent a newer outgoing reply -> IGNORE history_backfill
            con = sqlite3.connect(str(db_path))
            try:
                con.execute(
                    "INSERT INTO messages (msg_id, chat_id, chat_name, chat_type, sender_id, sender_name, "
                    "msg_type, msg_type_name, content, create_time, direction) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "1000000000000000202",
                        "1000000000000000010",
                        "VIP Contact",
                        1,
                        "me",
                        "Me",
                        4,
                        "TEXT",
                        "已回复处理",
                        three_hours_ago + 300,
                        "out",
                    ),
                )
                con.commit()
            finally:
                con.close()

            dec2 = decision_gate.evaluate_row(row_unread, db_path, config_path=cfg_path)
            self.assertEqual(dec2["action"], "IGNORE")
            self.assertEqual(dec2["category"], "history_backfill")

            # 3) Unbound chat 3h old -> IGNORE history_backfill
            row_unbound = dict(row_unread, chat_id="1000000000000000099", chat_name="Normal Chat")
            dec3 = decision_gate.evaluate_row(row_unbound, db_path, config_path=cfg_path)
            self.assertEqual(dec3["action"], "IGNORE")
            self.assertEqual(dec3["category"], "history_backfill")

            # 4) Bound direct-lane chat older than 24h -> IGNORE history_backfill
            row_too_old = dict(row_unread, chat_id="1000000000000000011", create_time=thirty_hours_ago)
            dec4 = decision_gate.evaluate_row(row_too_old, db_path, config_path=cfg_path)
            self.assertEqual(dec4["action"], "IGNORE")
            self.assertEqual(dec4["category"], "history_backfill")

            # 5) Coalescing multiple offline catch-up events per chat while keeping normal events
            raw_evs = [
                {
                    "id": 10,
                    "msg_id": "1000000000000000301",
                    "chat_id": "1000000000000000011",
                    "chat_name": "VIP Group",
                    "sender_name": "Alice",
                    "time": "2026-12-20 10:00:00",
                    "content": "第一条离线消息",
                    "gate": {"category": "offline_direct_catchup"},
                },
                {
                    "id": 11,
                    "msg_id": "1000000000000000302",
                    "chat_id": "1000000000000000012",
                    "chat_name": "Live Chat",
                    "sender_name": "Bob",
                    "time": "2026-12-20 12:00:00",
                    "content": "实时消息",
                    "gate": {"category": "work_request"},
                },
                {
                    "id": 12,
                    "msg_id": "1000000000000000303",
                    "chat_id": "1000000000000000011",
                    "chat_name": "VIP Group",
                    "sender_name": "Alice",
                    "time": "2026-12-20 10:05:00",
                    "content": "第二条离线消息",
                    "gate": {"category": "offline_direct_catchup"},
                },
            ]
            coalesced = feishu_inbox_daemon._coalesce_offline_catchup_events(raw_evs)
            self.assertEqual(len(coalesced), 2)
            self.assertTrue(coalesced[0]["offline_catchup_summary"])
            self.assertEqual(coalesced[0]["offline_catchup_count"], 2)
            self.assertEqual(
                coalesced[0]["offline_catchup_msg_ids"],
                ["1000000000000000301", "1000000000000000303"],
            )
            self.assertIn("第一条离线消息", coalesced[0]["content"])
            self.assertIn("第二条离线消息", coalesced[0]["content"])
            self.assertEqual(coalesced[1]["content"], "实时消息")

    def test_pdf_multimodal_classification_and_non_pdf_no_nameerror(self) -> None:
        mm_cfg = decision_gate._get_multimodal_cfg({"multimodal": {"enabled": True}})
        self.assertIn("pdf", mm_cfg["modalities"])

        row_pdf_ext = {"msg_type_name": "FILE", "content": "[文件] report.pdf (120KB)"}
        self.assertEqual(decision_gate._classify_multimodal_target(row_pdf_ext, mm_cfg), "pdf")

        row_pdf_mime = {
            "msg_type_name": "FILE",
            "content": "[文件] attachment",
            "content_data": json.dumps({"name": "doc_no_ext", "mime": "application/pdf; charset=binary"}),
        }
        self.assertEqual(decision_gate._classify_multimodal_target(row_pdf_mime, mm_cfg), "pdf")

        row_txt = {"msg_type_name": "FILE", "content": "[文件] notes.txt (10KB)"}
        self.assertEqual(decision_gate._classify_multimodal_target(row_txt, mm_cfg), "")

    def test_adaptive_unpulled_backoff_and_hook_disabled_409(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            wh_file = td_path / "webhook.json"
            wh_file.write_text(json.dumps({"url": "http://127.0.0.1:9/hook", "secret": "demo"}), encoding="utf-8")
            proc_file = td_path / "processed.json"
            proc_file.write_text(json.dumps({"last_processed_id": 100, "last_pulled_id": 100}), encoding="utf-8")
            push_state_file = td_path / "push_state.json"

            lanes = {
                "main_inbox": {
                    "name": "main_inbox",
                    "webhook_kind": "feishu_inbox_events",
                    "webhook_config_file": wh_file,
                    "queue_file": td_path / "q.jsonl",
                    "processed_cursor_file": proc_file,
                    "fallback_cooldown_secs": 90.0,
                    "unpulled_retry_secs": 25.0,
                    "unpulled_fast_retries": 2,
                    "unpulled_max_backoff_secs": 300.0,
                }
            }
            push_state = {
                "main_inbox": {
                    "latest_queued_id": 105,
                    "last_pushed_id": 105,
                    "last_push_ts": 1000.0,
                    "unpulled_retry_count": 0,
                }
            }

            calls = []
            with mock.patch.object(
                feishu_inbox_daemon,
                "_post_webhook",
                side_effect=lambda *a, **k: (calls.append(a[1]), (True, 202, "ok"))[1],
            ):
                # Fast retry #1 at +26s
                feishu_inbox_daemon._flush_lane_wakeups(lanes, push_state, push_state_file, 1026.0)
                self.assertEqual(len(calls), 1)
                self.assertEqual(push_state["main_inbox"]["unpulled_retry_count"], 1)

                # Fast retry #2 at +52s (+26s after 1026)
                feishu_inbox_daemon._flush_lane_wakeups(lanes, push_state, push_state_file, 1052.0)
                self.assertEqual(len(calls), 2)
                self.assertEqual(push_state["main_inbox"]["unpulled_retry_count"], 2)

                # Now retry_count == unpulled_fast_retries(2) -> base_slow = max(60, 50) = 60s
                # At +30s (1082.0), must NOT fire yet
                feishu_inbox_daemon._flush_lane_wakeups(lanes, push_state, push_state_file, 1082.0)
                self.assertEqual(len(calls), 2)

                # At +61s (1113.0), fires slow retry #3
                feishu_inbox_daemon._flush_lane_wakeups(lanes, push_state, push_state_file, 1113.0)
                self.assertEqual(len(calls), 3)
                self.assertEqual(push_state["main_inbox"]["unpulled_retry_count"], 3)

            # 409 hook_disabled triggers >= 15s backoff
            push_state["main_inbox"]["last_push_ts"] = 1000.0
            push_state["main_inbox"]["unpulled_retry_count"] = 0
            push_state["main_inbox"]["fail_count"] = 0
            push_state["main_inbox"]["next_retry_ts"] = 0.0
            with mock.patch.object(
                feishu_inbox_daemon,
                "_post_webhook",
                return_value=(False, 409, "hook_disabled"),
            ):
                feishu_inbox_daemon._flush_lane_wakeups(lanes, push_state, push_state_file, 1200.0)
            self.assertEqual(push_state["main_inbox"]["fail_count"], 1)
            self.assertGreaterEqual(push_state["main_inbox"]["next_retry_ts"], 1215.0)

    def test_sync_active_chats_forwards_priority_max_age_secs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "messages.db"
            _create_messages_db(db_path)
            cfg = mock.MagicMock()
            cfg.db_path = db_path
            captured = {}

            def _fake_run(_cfg, _code, payload=None, timeout=45):
                captured.update(payload or {})
                return 0, json.dumps({"ok": True, "total_inserted": 0, "total_updated": 0}), ""

            with mock.patch.object(larkx_watch, "run_larkx_py", side_effect=_fake_run):
                res = larkx_watch.sync_active_chats(
                    cfg,
                    max_age_secs=3600,
                    priority_max_age_secs=86400,
                    priority_chat_ids=["1000000000000000010"],
                )
            self.assertTrue(res["ok"])
            self.assertEqual(captured["max_age_secs"], 3600)
            self.assertEqual(captured["priority_max_age_secs"], 86400)


if __name__ == "__main__":
    unittest.main()
