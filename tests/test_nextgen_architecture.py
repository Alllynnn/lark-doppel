#!/usr/bin/env python3
"""Unit & integration tests for the 4 next-gen Feishu router architecture upgrades:
1. Control-plane zero-hop direct dispatch (with transient-error webhook fallback)
2. Interactive approval cards + in-place progress card patching + callback authorization
3. Semantic intent router (l1 / l2_readonly_light / l2_heavy_exec) + extended L0 instant commands
4. Event-driven zero-LLM auto-rotation monitor + 5-stage span telemetry radar
"""

from __future__ import annotations

import json
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import card_action_handler  # noqa: E402
import fast_l0_responder  # noqa: E402
import feishu_inbox_daemon  # noqa: E402
import feishu_reply  # noqa: E402
import master_rotation  # noqa: E402
import router_health_report  # noqa: E402
import router_state  # noqa: E402


class TestNextGenArchitecture(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_zero_hop_direct_dispatch_and_webhook_fallback(self) -> None:
        wh = self.root / "wh.json"
        wh.write_text(json.dumps({"webhook_url": "https://example.invalid", "secret": "s"}), encoding="utf-8")
        proc_file = self.root / "vip-processed.json"
        proc_file.write_text(json.dumps({"last_processed_id": 100}), encoding="utf-8")
        push_state_file = self.root / "push-state.json"

        lanes = {
            "vip_direct": {
                "name": "vip_direct",
                "webhook_kind": "vip_direct_events",
                "webhook_config_file": wh,
                "queue_file": self.root / "vip-queue.jsonl",
                "processed_cursor_file": proc_file,
                "fallback_cooldown_secs": 90.0,
                "unpulled_retry_secs": 25.0,
            }
        }
        gate_cfg = {
            "fast_path": {
                "zero_hop_direct_dispatch": {
                    "enabled": True,
                    "lanes": ["topic_direct", "vip_direct"],
                }
            }
        }
        push_state = {
            "vip_direct": {
                "latest_queued_id": 105,
                "last_pushed_id": 100,
                "last_push_ts": 0.0,
                "fail_count": 0,
                "next_retry_ts": 0.0,
            }
        }
        wh_calls: list = []

        # 1) Zero-hop succeeds -> skips webhook completely
        with (
            mock.patch.object(
                router_state,
                "dispatch_bound_lane",
                return_value={
                    "ok": True,
                    "lane": "vip_direct",
                    "count": 1,
                    "dispatched": [{"thread_id": "worker-vip-1", "count": 1}],
                    "fallback_to_main_inbox_count": 0,
                    "last_processed_id": 105,
                    "last_processed_reaction_id": 0,
                },
            ),
            mock.patch.object(
                feishu_inbox_daemon,
                "_post_webhook",
                side_effect=lambda *a, **k: (wh_calls.append(a), (True, 202, "ok"))[1],
            ),
        ):
            feishu_inbox_daemon._flush_lane_wakeups(lanes, push_state, push_state_file, 1_700_000_000.0, gate_cfg=gate_cfg)
            self.assertEqual(len(wh_calls), 0)
            self.assertEqual(push_state["vip_direct"]["last_pushed_id"], 105)

        # 2) Zero-hop transient failure -> seamlessly falls back to webhook
        push_state["vip_direct"]["latest_queued_id"] = 108
        proc_file.write_text(json.dumps({"last_processed_id": 105}), encoding="utf-8")
        with (
            mock.patch.object(
                router_state,
                "dispatch_bound_lane",
                return_value={"ok": False, "transient_error": True, "error": "server restarting"},
            ),
            mock.patch.object(
                feishu_inbox_daemon,
                "_post_webhook",
                side_effect=lambda *a, **k: (wh_calls.append(a), (True, 202, "ok"))[1],
            ),
        ):
            feishu_inbox_daemon._flush_lane_wakeups(lanes, push_state, push_state_file, 1_700_000_050.0, gate_cfg=gate_cfg)
            self.assertEqual(len(wh_calls), 1)
            self.assertEqual(push_state["vip_direct"]["last_pushed_id"], 108)

    def test_interactive_card_rendering_and_callback_authorization(self) -> None:
        card_json = feishu_reply._build_bot_card_json(
            "已完成发布草稿，请审阅。",
            "版本发布审批",
            progress_stage="验证中",
            actions_raw="批准发布=approve|primary,精简改稿=revise|default,取消=cancel|danger",
            source_thread="mcp:worker-release",
            chat_id="1000000000000000001",
        )
        card = json.loads(card_json)
        elems = card["body"]["elements"]
        self.assertIn("✅ 接单 → ✅ 排查中 → 🔄 **验证中** → ⬜ 已交付", elems[0]["content"])
        action_row = [e for e in elems if e.get("tag") == "column_set"][0]
        self.assertEqual(len(action_row["columns"]), 3)
        btn0 = action_row["columns"][0]["elements"][0]
        self.assertEqual(btn0["type"], "primary")
        self.assertEqual(btn0["behaviors"][0]["value"]["source_thread"], "mcp:worker-release")
        self.assertEqual(btn0["behaviors"][0]["value"]["action"], "approve")

        cfg = {
            "master_thread_id": "mcp:master",
            "owner_bot_dm": {"owner_open_id": "ou_owner_ok", "chat_id": "1000000000000000001"},
        }
        sent: list = []
        updated: list = []

        def _fake_send(tid: str, body: str):
            sent.append((tid, body))
            return True, {"runId": "run:1"}, ""

        def _fake_upd(tok: str, mid: str, txt: str, title: str):
            updated.append((tok, mid, txt, title))
            return True, "mock_patch"

        seen: set[str] = set()
        ev_ok = {
            "event_id": "ev-001",
            "operator_open_id": "ou_owner_ok",
            "message_id": "om_card_1",
            "token": "tok_123",
            "action_value": json.dumps(
                {
                    "action": "approve",
                    "label": "批准发布",
                    "source_thread": "mcp:worker-release",
                    "chat_id": "1000000000000000001",
                }
            ),
        }
        res_ok = card_action_handler.handle_card_action_event(
            ev_ok, cfg, send_fn=_fake_send, update_card_fn=_fake_upd, seen_event_ids=seen
        )
        self.assertTrue(res_ok["ok"])
        self.assertEqual(res_ok["action"], "dispatched")
        self.assertEqual(sent[0][0], "mcp:worker-release")
        self.assertEqual(len(updated), 1)

        # Duplicate event is idempotently skipped
        res_dup = card_action_handler.handle_card_action_event(
            ev_ok, cfg, send_fn=_fake_send, update_card_fn=_fake_upd, seen_event_ids=seen
        )
        self.assertEqual(res_dup["reason"], "duplicate_event")
        self.assertEqual(len(sent), 1)

        # Unauthorized operator MUST be rejected
        ev_unauth = dict(ev_ok, event_id="ev-002", operator_open_id="ou_stranger")
        res_unauth = card_action_handler.handle_card_action_event(
            ev_unauth, cfg, send_fn=_fake_send, update_card_fn=_fake_upd, seen_event_ids=seen
        )
        self.assertFalse(res_unauth["ok"])
        self.assertEqual(res_unauth["reason"], "unauthorized_operator")

        # Non-worker master thread target MUST be rejected
        ev_master = dict(
            ev_ok,
            event_id="ev-003",
            action_value=json.dumps({"action": "approve", "label": "确认", "source_thread": "mcp:master"}),
        )
        res_master = card_action_handler.handle_card_action_event(
            ev_master, cfg, send_fn=_fake_send, update_card_fn=_fake_upd, seen_event_ids=seen
        )
        self.assertFalse(res_master["ok"])
        self.assertEqual(res_master["reason"], "invalid_or_non_worker_target_thread")

    def test_semantic_intent_router_and_extended_l0_commands(self) -> None:
        self.assertEqual(router_state.classify_intent_tier({"content": "查一下飞书文档里的发版规范"}, None), ("l2_readonly_light", "low"))
        self.assertEqual(router_state.classify_intent_tier({"content": "帮我在知识库查一下会议纪要"}, None), ("l2_readonly_light", "low"))
        self.assertEqual(router_state.classify_intent_tier({"content": "帮我改代码修这个报错"}, None), ("l2_heavy_exec", "high"))
        self.assertEqual(router_state.classify_intent_tier({"content": "看下这张图", "has_media": True}, None), ("l2_heavy_exec", "high"))
        self.assertEqual(router_state.classify_intent_tier({"content": "上次我们讨论的架构结论是什么？"}, None), ("l1_master_direct", "low"))
        self.assertEqual(router_state.classify_intent_tier({"content": "继续"}, {"thread_id": "mcp:x"}), ("bound_direct", "auto"))

        # Extended L0 commands
        self.assertEqual(fast_l0_responder._match_deterministic_command("总控状态"), ("router_health", ""))
        self.assertEqual(fast_l0_responder._match_deterministic_command("今天干了啥？"), ("today_digest", ""))

        dlog = self.root / "dispatch.jsonl"
        today = time.strftime("%Y-%m-%d")
        dlog.write_text(
            json.dumps({"ts": f"{today}T10:20:00", "chat_name": "AvatarBot", "summary": "完成飞书总控升级"}, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        rendered = fast_l0_responder._format_today_digest_reply({}, dispatch_log_path=dlog)
        self.assertIsNotNone(rendered)
        self.assertIn("完成飞书总控升级", rendered[1])

    def test_event_driven_auto_rotation_and_span_telemetry(self) -> None:
        wh = self.root / "wh-rot.json"
        wh.write_text(json.dumps({"webhook_url": "https://example.invalid/rot", "secret": "s"}), encoding="utf-8")
        cfg = {
            "master_thread_id": "mcp:master-1",
            "auto_rotation": {
                "enabled": True,
                "threshold": 90,
                "min_idle_secs": 180,
                "check_interval_secs": 60,
                "cooldown_secs": 1800,
                "webhook_config_file": str(wh),
            },
        }
        triggered: list = []

        # 1) Master >=90 runs and idle >=300s -> triggers rotation webhook once
        old_updated = (datetime.now(timezone.utc) - timedelta(seconds=300)).isoformat()
        fake_show_ready = (True, {"thread": {"runCount": 95, "activeRunId": None, "updatedAt": old_updated}}, "")
        rot_state: dict = {}
        with (
            mock.patch.object(router_state, "t3_cli_thread_show", return_value=fake_show_ready),
            mock.patch.object(
                feishu_inbox_daemon,
                "_post_webhook",
                side_effect=lambda _c, p: (triggered.append(p), (True, 202, "ok"))[1],
            ),
        ):
            feishu_inbox_daemon._check_and_trigger_auto_rotation(cfg, time.time(), rot_state)
            deadline = time.time() + 2.0
            while rot_state.get("in_flight") and time.time() < deadline:
                time.sleep(0.02)
            self.assertEqual(len(triggered), 1)
            self.assertEqual(triggered[0]["run_count"], 95)

        # 2) Master rotation min_idle_secs guard skips recently active thread
        fresh_updated = (datetime.now(timezone.utc) - timedelta(seconds=15)).isoformat()
        cfg_file = self.root / "cfg.json"
        cfg_file.write_text(json.dumps({"master_thread_id": "mcp:master-1"}), encoding="utf-8")
        res_skip = master_rotation.rotate_if_needed(
            config_path=cfg_file,
            threshold=90,
            min_idle_secs=180,
            acp_call=lambda *_a, **_k: (True, {"thread": {"runCount": 95, "activeRunId": None, "updatedAt": fresh_updated}}, ""),
        )
        self.assertEqual(res_skip["action"], "skip")
        self.assertEqual(res_skip["reason"], "not_idle_enough")

        # 3) Span telemetry recording & aggregation
        span_file = self.root / "span-trace.jsonl"
        now_ep = time.time()
        router_state.record_span_events("queued", "main_inbox", ["m100"], trace_path=span_file, ts=now_ep - 40)
        router_state.record_span_events("wake_delivered", "main_inbox", ["m100"], trace_path=span_file, ts=now_ep - 38)
        router_state.record_span_events("pulled", "main_inbox", ["m100"], trace_path=span_file, ts=now_ep - 32)
        router_state.record_span_events("dispatched", "main_inbox", ["m100"], trace_path=span_file, ts=now_ep - 18)
        loaded = router_health_report._load_span_traces(datetime.now() - timedelta(hours=1), span_path=span_file)
        self.assertIn("m100", loaded)
        self.assertAlmostEqual(loaded["m100"]["dispatched"] - loaded["m100"]["pulled"], 14.0, places=1)


if __name__ == "__main__":
    unittest.main()
