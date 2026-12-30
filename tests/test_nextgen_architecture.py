#!/usr/bin/env python3
"""Unit & integration tests for the 4 next-gen Feishu router architecture upgrades:
1. Control-plane zero-hop direct dispatch (with transient-error webhook fallback)
2. Interactive approval cards + in-place progress card patching + callback authorization
3. Semantic intent router (l1 / l2_readonly_light / l2_heavy_exec) + extended L0 instant commands
4. Event-driven zero-LLM auto-rotation monitor + 5-stage span telemetry radar
"""

from __future__ import annotations

import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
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

    def test_failover_pool_health_aware_provider_resolution_and_pi_launch(self) -> None:
        pool_file = self.root / "active-pool.json"
        cache_file = self.root / "provider-cache.json"
        now_ts = time.time()

        # 1) Fresh active-pool.json selects healthy failover provider for gemini & claude_3p families
        pool_file.write_text(
            json.dumps(
                {
                    "updated_ts": now_ts,
                    "families": {
                        "gemini": {
                            "active": "antigravity_3",
                            "exhausted": [{"instance_id": "antigravity_1"}],
                        },
                        "claude_3p": {
                            "active": "claude_backup",
                            "exhausted": [{"instance_id": "claude_primary"}],
                        },
                    },
                }
            ),
            encoding="utf-8",
        )
        active_g, exh_g = router_state._load_failover_pool_health("gemini-4-neon", pool_file=pool_file)
        self.assertEqual(active_g, "antigravity_3")
        self.assertEqual(exh_g, {"antigravity_1"})
        active_c, exh_c = router_state._load_failover_pool_health("claude-sonnet-4-5", pool_file=pool_file)
        self.assertEqual(active_c, "claude_backup")
        self.assertEqual(exh_c, {"claude_primary"})

        # Exhausted preferred provider automatically yields to healthy failover active provider
        self.assertEqual(
            router_state.resolve_active_provider(
                "auto",
                model="gemini-4-neon",
                preferred_provider="antigravity_1",
                acp_call=lambda *_a, **_k: (False, {}, "should not be called"),
                pool_file=pool_file,
            ),
            "antigravity_3",
        )
        # Explicit non-auto provider is respected verbatim
        self.assertEqual(
            router_state.resolve_active_provider("custom_provider", model="gemini-4-neon", pool_file=pool_file),
            "custom_provider",
        )

        # 2) Stale pool snapshot (>10 min) is ignored and falls back to orchestrator_capabilities
        pool_file.write_text(
            json.dumps(
                {
                    "updated_ts": now_ts - 900,
                    "families": {"gemini": {"active": "stale_provider", "exhausted": []}},
                }
            ),
            encoding="utf-8",
        )
        fake_caps = (
            True,
            {
                "inheritedProviderInstanceId": "antigravity_2",
                "providers": [
                    {"providerInstanceId": "antigravity_2", "canRunChildTask": True, "models": [{"id": "gemini-4-neon"}]}
                ],
            },
            "",
        )
        self.assertEqual(
            router_state.resolve_active_provider(
                "auto",
                model="gemini-4-neon",
                acp_call=lambda *_a, **_k: fake_caps,
                pool_file=pool_file,
            ),
            "antigravity_2",
        )

        # 3) Exhausted cached provider is skipped in favor of fresh capabilities lookup
        pool_file.write_text(
            json.dumps(
                {
                    "updated_ts": now_ts,
                    "families": {"gemini": {"active": "", "exhausted": [{"instance_id": "antigravity_1"}]}},
                }
            ),
            encoding="utf-8",
        )
        cache_file.write_text(
            json.dumps({"gemini-4-neon|": {"provider": "antigravity_1", "ts": now_ts}}),
            encoding="utf-8",
        )
        with (
            mock.patch.object(router_state, "FAILOVER_ACTIVE_POOL_FILE", pool_file),
            mock.patch.object(router_state, "PROVIDER_CACHE_FILE", cache_file),
            mock.patch.object(router_state, "_acp_mcp_call", return_value=fake_caps),
        ):
            self.assertEqual(
                router_state.resolve_active_provider("auto", model="gemini-4-neon", acp_call=router_state._acp_mcp_call),
                "antigravity_2",
            )

        # 4) cmd_launch normalizes `pi` provider model & thinking option and outputs resolved provider
        captured_cmds: list = []

        def _fake_subproc(cmd, **_kwargs):
            captured_cmds.append(cmd)
            res = mock.MagicMock()
            res.returncode = 0
            res.stdout = json.dumps(
                {"structuredContent": {"thread": {"threadId": "mcp:worker-pi", "projectId": "proj-1", "link": "t3://t"}}}
            )
            res.stderr = ""
            return res

        args = mock.MagicMock(
            project_id="proj-1",
            title="Pi Launch Test",
            prompt="hello",
            prompt_file=None,
            prompt_stdin=False,
            provider="auto",
            model="gemini-4-neon",
            thought_level="low",
            runtime_mode="full-access",
            interaction_mode="default",
            bind_key="",
            chat_id="",
            client_request_id="",
        )
        with (
            mock.patch.dict("os.environ", {"T3_ACP_MCP_NODE": "/usr/bin/node", "T3_ACP_MCP_ENTRYPOINT": ""}),
            mock.patch.object(router_state, "resolve_active_provider", return_value="pi"),
            mock.patch.object(router_state.subprocess, "run", side_effect=_fake_subproc),
        ):
            rc = router_state.cmd_launch(args)
            self.assertEqual(rc, 0)
            payload = json.loads(captured_cmds[0][-1])
            self.assertEqual(payload["modelSelection"]["instanceId"], "pi")
            self.assertEqual(payload["modelSelection"]["model"], "google-ai-ultra/gemini-4-neon")
            self.assertEqual(payload["modelSelection"]["options"], {"thinking": "low"})

    def test_owner_dm_reply_chain_and_short_confirm_and_alert_cursor(self) -> None:
        import sqlite3

        chat_id = "1000000000000000001"
        cfg = {
            "master_thread_id": "mcp:master",
            "owner_bot_dm": {"chat_ids": [chat_id]},
            "bot_identity": {"mention_names": ["AvatarBot"]},
            "fast_path": {
                "owner_dm_reply_direct": True,
                "owner_dm_short_confirm_direct": True,
                "owner_dm_short_confirm_window_secs": 300,
            },
        }
        now_dt = datetime.now().replace(microsecond=0)
        dlog = self.root / "dispatch.jsonl"
        om_cache = self.root / "om-id-cache.json"
        db_path = self.root / "messages.db"

        con = sqlite3.connect(db_path)
        con.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY, msg_id TEXT, chat_id TEXT, sender_id TEXT, sender_name TEXT, direction TEXT, create_time INTEGER, content TEXT)"
        )
        con.execute(
            "INSERT INTO messages VALUES (1, '70001', ?, 'bot', 'AvatarBot', 'in', ?, '[卡片] 发布草稿已就绪 {\"body\":{}}')",
            (chat_id, int((now_dt - timedelta(seconds=30)).timestamp())),
        )
        con.commit()
        con.close()

        dlog.write_text(
            "\n".join(
                [
                    json.dumps(
                        {
                            "ts": (now_dt - timedelta(seconds=28)).isoformat(),
                            "chat_id": chat_id,
                            "sent_msg_id": "om_card_100",
                            "source_thread": "mcp:worker-release",
                            "summary": "发布草稿已就绪",
                        },
                        ensure_ascii=False,
                    )
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        om_cache.write_text(json.dumps({"map": {"70002": "om_card_100"}}), encoding="utf-8")

        # Layer 1: Direct sent_msg_id match
        hit1 = router_state.resolve_reply_chain_target(
            {"chat_id": chat_id, "msg_id": "70010", "parent_id": "om_card_100", "content": "可以发"},
            cfg,
            db_path=db_path,
            dispatch_log_path=dlog,
            om_cache_path=om_cache,
        )
        self.assertIsNotNone(hit1)
        self.assertEqual(hit1["thread_id"], "mcp:worker-release")
        self.assertEqual(hit1["matched_via"], "direct_id")

        # Layer 2: om-id-cache match
        hit2 = router_state.resolve_reply_chain_target(
            {"chat_id": chat_id, "msg_id": "70011", "parent_id": "70002", "content": "发吧"},
            cfg,
            db_path=db_path,
            dispatch_log_path=dlog,
            om_cache_path=om_cache,
        )
        self.assertIsNotNone(hit2)
        self.assertEqual(hit2["matched_via"], "om_cache")

        # Layer 3: messages.db ±20s time window match
        hit3 = router_state.resolve_reply_chain_target(
            {"chat_id": chat_id, "msg_id": "70012", "parent_id": "70001", "content": "确认发布"},
            cfg,
            db_path=db_path,
            dispatch_log_path=dlog,
            om_cache_path=om_cache,
        )
        self.assertIsNotNone(hit3)
        self.assertEqual(hit3["matched_via"], "db_time_unique")

        # Reroute intent bypasses reply-chain fast-track
        self.assertIsNone(
            router_state.resolve_reply_chain_target(
                {"chat_id": chat_id, "msg_id": "70013", "parent_id": "om_card_100", "content": "换个线程处理"},
                cfg,
                db_path=db_path,
                dispatch_log_path=dlog,
                om_cache_path=om_cache,
            )
        )

        # Short confirmation matches latest unique worker thread; negation is rejected
        hit_sc = router_state.resolve_short_confirm_target(
            {"chat_id": chat_id, "msg_id": "70014", "content": "@AvatarBot 发吧！", "time": now_dt.isoformat()},
            cfg,
            db_path=db_path,
            dispatch_log_path=dlog,
        )
        self.assertIsNotNone(hit_sc)
        self.assertEqual(hit_sc["thread_id"], "mcp:worker-release")

        self.assertIsNone(
            router_state.resolve_short_confirm_target(
                {"chat_id": chat_id, "msg_id": "70015", "content": "先别发", "time": now_dt.isoformat()},
                cfg,
                db_path=db_path,
                dispatch_log_path=dlog,
            )
        )

        # Conflict window guard: second distinct thread card fails-open to None
        with open(dlog, "a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "ts": (now_dt - timedelta(seconds=10)).isoformat(),
                        "chat_id": chat_id,
                        "sent_msg_id": "om_card_101",
                        "source_thread": "mcp:worker-other",
                        "summary": "另一条卡片",
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )
        self.assertIsNone(
            router_state.resolve_short_confirm_target(
                {"chat_id": chat_id, "msg_id": "70016", "content": "好的", "time": now_dt.isoformat()},
                cfg,
                db_path=db_path,
                dispatch_log_path=dlog,
            )
        )

        # System alert cursor deduplication & stale alert pruning
        q_file = self.root / "inbox-queue.jsonl"
        stale_ts = (now_dt - timedelta(hours=2)).isoformat()
        fresh_ts = now_dt.isoformat()
        q_file.write_text(
            "\n".join(
                [
                    json.dumps({"system_alert": True, "daemon_ts": stale_ts, "events": [{"id": 0, "content": "old alert"}]}),
                    json.dumps({"system_alert": True, "daemon_ts": fresh_ts, "events": [{"id": 0, "content": "new alert"}]}),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        unprocessed = router_state._read_unprocessed_events(q_file, last_processed_id=0, last_processed_alert_ts="")
        self.assertEqual(len(unprocessed), 1)
        self.assertEqual(unprocessed[0]["content"], "new alert")
        self.assertEqual(unprocessed[0]["_alert_ts"], fresh_ts)
        # Once acknowledged up to fresh_ts, alert is no longer re-emitted
        self.assertEqual(
            router_state._read_unprocessed_events(q_file, last_processed_id=0, last_processed_alert_ts=fresh_ts),
            [],
        )

        # _remove_auto_topic_binding uses cross-platform file_lock cleanly on an open file descriptor
        bp = self.root / "auto-bindings.json"
        lock_file = self.root / "auto-bindings.lock"
        bp.write_text(json.dumps({"bindings": {"topic:c1:r1": {"thread_id": "mcp:w1"}}}), encoding="utf-8")
        with (
            mock.patch.object(router_state, "STATE_DIR", self.root),
            mock.patch.object(router_state, "BINDINGS_LOCK", lock_file),
        ):
            self.assertTrue(router_state._remove_auto_topic_binding("topic:c1:r1", bindings_path=bp))
            self.assertEqual(json.loads(bp.read_text(encoding="utf-8"))["bindings"], {})

    def test_card_action_operator_id_schema_and_fail_closed(self) -> None:
        cfg = {
            "master_thread_id": "mcp:master",
            "owner_bot_dm": {"owner_open_id": "ou_owner_ok"},
        }
        sent: list = []
        updated: list = []

        def _fake_send(tid: str, body: str):
            sent.append((tid, body))
            return True, {"runId": "run:schema-1"}, ""

        def _fake_upd(tok: str, mid: str, txt: str, title: str):
            updated.append((tok, mid, txt, title))
            return True, "mock_patch"

        # 1) Real `lark-cli event schema card.action.trigger` payload with top-level `operator_id`
        ev_real_ok = {
            "type": "card.action.trigger",
            "event_id": "ev-schema-ok-1",
            "operator_id": "ou_owner_ok",
            "message_id": "om_card_schema_1",
            "chat_id": "1000000000000000001",
            "token": "tok_schema_1",
            "action_tag": "button",
            "action_name": "approve",
            "action_value": json.dumps(
                {
                    "action": "approve",
                    "label": "批准执行",
                    "source_thread": "mcp:worker-pin",
                    "chat_id": "1000000000000000001",
                }
            ),
            "timestamp": "1766376000000",
        }
        res_ok = card_action_handler.handle_card_action_event(
            ev_real_ok, cfg, send_fn=_fake_send, update_card_fn=_fake_upd
        )
        self.assertTrue(res_ok["ok"])
        self.assertEqual(res_ok["action"], "dispatched")
        self.assertEqual(len(sent), 1)

        # 2) Unauthorized top-level `operator_id` MUST be rejected
        ev_real_unauth = dict(ev_real_ok, event_id="ev-schema-unauth-1", operator_id="ou_user_intruder")
        res_unauth = card_action_handler.handle_card_action_event(
            ev_real_unauth, cfg, send_fn=_fake_send, update_card_fn=_fake_upd
        )
        self.assertFalse(res_unauth["ok"])
        self.assertEqual(res_unauth["action"], "rejected")
        self.assertEqual(res_unauth["reason"], "unauthorized_operator")
        self.assertEqual(res_unauth["operator_open_id"], "ou_user_intruder")
        self.assertEqual(len(sent), 1)

        # 3) Nested `operator.operator_id` and `operator.open_id` remain compatible
        self.assertEqual(
            card_action_handler._extract_operator_open_id({"operator": {"operator_id": "ou_user_nested_1"}}),
            "ou_user_nested_1",
        )
        self.assertEqual(
            card_action_handler._extract_operator_open_id({"operator": {"open_id": "ou_user_nested_2"}}),
            "ou_user_nested_2",
        )

        # 4) Empty allowlist / missing config MUST fail-closed (never bypass auth)
        for bad_cfg in (
            {},
            {"owner_bot_dm": {}, "interactive_cards": {"authorized_open_ids": []}},
            {"owner_bot_dm": {"owner_open_id": "   "}, "interactive_cards": {"authorized_open_ids": [""]}},
        ):
            res_fc = card_action_handler.handle_card_action_event(
                dict(ev_real_ok, event_id="ev-fail-closed"),
                bad_cfg,
                send_fn=_fake_send,
                update_card_fn=_fake_upd,
            )
            self.assertFalse(res_fc["ok"], f"expected fail-closed for cfg={bad_cfg}")
            self.assertEqual(res_fc["action"], "rejected")
            self.assertEqual(res_fc["reason"], "unauthorized_operator")
        self.assertEqual(len(sent), 1)

    def test_default_update_card_strict_json_validation_and_fallback(self) -> None:
        calls: list = []

        # 1) token update rc=0 but JSON code != 0 -> MUST fall back to `im messages patch`
        def _fake_run_code_err(cmd, **kwargs):
            calls.append(cmd)
            if "card/update" in " ".join(cmd):
                return subprocess.CompletedProcess(cmd, 0, stdout='{"code": 200340, "msg": "token expired"}', stderr="")
            return subprocess.CompletedProcess(cmd, 0, stdout='{"code": 0, "msg": "success"}', stderr="")

        with (
            mock.patch.object(feishu_reply, "_find_lark_cli", return_value="/usr/local/bin/lark-cli"),
            mock.patch.object(card_action_handler.subprocess, "run", side_effect=_fake_run_code_err),
        ):
            ok, via = card_action_handler._default_update_card("tok_expired", "om_msg_1", "已确认")
            self.assertTrue(ok)
            self.assertEqual(via, "messages_patch")
            self.assertEqual(len(calls), 2)
            self.assertIn("/open-apis/interactive/v1/card/update", calls[0])
            self.assertEqual(calls[1][1:4], ["im", "messages", "patch"])

        # 2) token update rc=0 but JSON ok=false -> MUST fall back to `im messages patch`
        calls.clear()

        def _fake_run_ok_false(cmd, **kwargs):
            calls.append(cmd)
            if "card/update" in " ".join(cmd):
                return subprocess.CompletedProcess(cmd, 0, stdout='{"ok": false, "error": "invalid token"}', stderr="")
            return subprocess.CompletedProcess(cmd, 0, stdout='{"ok": true}', stderr="")

        with (
            mock.patch.object(feishu_reply, "_find_lark_cli", return_value="/usr/local/bin/lark-cli"),
            mock.patch.object(card_action_handler.subprocess, "run", side_effect=_fake_run_ok_false),
        ):
            ok, via = card_action_handler._default_update_card("tok_bad", "om_msg_2", "已确认")
            self.assertTrue(ok)
            self.assertEqual(via, "messages_patch")
            self.assertEqual(len(calls), 2)

        # 3) token update rc=0 with non-JSON / empty / boolean code=false -> MUST fall back
        for bad_stdout in ("not-json", "", '{"code": false}'):
            calls.clear()

            def _fake_run_bad_payload(cmd, _out=bad_stdout, **kwargs):
                calls.append(cmd)
                if "card/update" in " ".join(cmd):
                    return subprocess.CompletedProcess(cmd, 0, stdout=_out, stderr="")
                return subprocess.CompletedProcess(cmd, 0, stdout='{"code": 0}', stderr="")

            with (
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="/usr/local/bin/lark-cli"),
                mock.patch.object(card_action_handler.subprocess, "run", side_effect=_fake_run_bad_payload),
            ):
                ok, via = card_action_handler._default_update_card("tok_bad", "om_msg_3", "已确认")
                self.assertTrue(ok, bad_stdout)
                self.assertEqual(via, "messages_patch", bad_stdout)
                self.assertEqual(len(calls), 2, bad_stdout)

        # 4) token update rc=0 and valid JSON code=0 -> succeeds without calling patch
        calls.clear()
        with (
            mock.patch.object(feishu_reply, "_find_lark_cli", return_value="/usr/local/bin/lark-cli"),
            mock.patch.object(
                card_action_handler.subprocess,
                "run",
                side_effect=lambda cmd, **kw: (
                    calls.append(cmd),
                    subprocess.CompletedProcess(cmd, 0, stdout='{"code": 0, "msg": "ok"}', stderr=""),
                )[1],
            ),
        ):
            ok, via = card_action_handler._default_update_card("tok_good", "om_msg_4", "已确认")
            self.assertTrue(ok)
            self.assertEqual(via, "card_update_token")
            self.assertEqual(len(calls), 1)

        # 5) Both token update and patch return rc=0 with error JSON -> returns False
        with (
            mock.patch.object(feishu_reply, "_find_lark_cli", return_value="/usr/local/bin/lark-cli"),
            mock.patch.object(
                card_action_handler.subprocess,
                "run",
                return_value=subprocess.CompletedProcess([], 0, stdout='{"ok": false, "code": 230001}', stderr=""),
            ),
        ):
            ok, note = card_action_handler._default_update_card("tok_bad", "om_msg_5", "已确认")
            self.assertFalse(ok)
            self.assertIn("230001", note)

    def test_consume_loop_stdin_pipe_stderr_drain_and_graceful_shutdown(self) -> None:
        cfg_file = self.root / "cfg.json"
        cfg_file.write_text(
            json.dumps({"master_thread_id": "mcp:master", "owner_bot_dm": {"owner_open_id": "ou_owner_ok"}}),
            encoding="utf-8",
        )

        # 1) Mock Popen: verifies stdin=PIPE, stderr drained by daemon thread, stdin closed before wait
        popen_kwargs_seen: dict = {}
        events_order: list = []
        stdin_open_during_event: list = []
        logs: list = []

        class _TrackableStdin:
            def __init__(self) -> None:
                self.closed = False

            def close(self) -> None:
                self.closed = True
                events_order.append("stdin.close")

        class _FakeProc:
            def __init__(self, stdout_lines: list, stderr_lines: list, wait_side_effect=None) -> None:
                self.pid = 42424
                self.stdin = _TrackableStdin()
                self.stdout = io.StringIO("".join(stdout_lines))
                self.stderr = io.StringIO("".join(stderr_lines))
                self._wait_side_effect = wait_side_effect
                self.terminated = False
                self.killed = False
                self._rc = None

            def wait(self, timeout=None):
                events_order.append(f"wait({timeout})")
                if self._wait_side_effect is not None:
                    res = self._wait_side_effect(timeout)
                    self._rc = res
                    return res
                self._rc = 0
                return 0

            def terminate(self) -> None:
                self.terminated = True
                events_order.append("terminate")

            def kill(self) -> None:
                self.killed = True
                events_order.append("kill")

            def poll(self):
                return self._rc

        ev_line = json.dumps(
            {
                "event_id": "ev-loop-1",
                "operator_id": "ou_owner_ok",
                "message_id": "om_msg_loop_1",
                "token": "tok_loop_1",
                "action_value": json.dumps({"action": "approve", "label": "确认", "source_thread": "mcp:worker-1"}),
            }
        ) + "\n"
        fake_proc = _FakeProc(
            stdout_lines=[ev_line],
            stderr_lines=["[event] ready\n", "[event] reconnected\n"],
        )

        def _fake_popen(cmd, **kwargs):
            popen_kwargs_seen.update(kwargs)
            popen_kwargs_seen["cmd"] = cmd
            return fake_proc

        def _fake_handle(ev, cfg, seen_event_ids=None, config_path=None, submit_direct=None, submit_progress=None):
            stdin_open_during_event.append(not fake_proc.stdin.closed)
            return {"ok": True, "action": "dispatched", "event_id": ev.get("event_id")}

        with (
            mock.patch.object(feishu_reply, "_find_lark_cli", return_value="/usr/local/bin/lark-cli"),
            mock.patch.object(card_action_handler, "handle_card_action_event", side_effect=_fake_handle),
        ):
            rc = card_action_handler.consume_loop(cfg_file, popen_fn=_fake_popen, log_fn=logs.append)

        self.assertEqual(rc, 0)
        self.assertEqual(popen_kwargs_seen.get("stdin"), subprocess.PIPE)
        self.assertEqual(popen_kwargs_seen.get("stdout"), subprocess.PIPE)
        self.assertEqual(popen_kwargs_seen.get("stderr"), subprocess.PIPE)
        self.assertEqual(stdin_open_during_event, [True])
        self.assertTrue(fake_proc.stdin.closed)
        self.assertFalse(fake_proc.terminated)
        self.assertFalse(fake_proc.killed)
        self.assertEqual(events_order[0], "stdin.close")
        self.assertTrue(any("[event] ready" in m for m in logs))
        self.assertTrue(any("[event] reconnected" in m for m in logs))

        # 2) Graceful shutdown timeout -> closes stdin first, waits, then terminate() (never kill -9)
        events_order.clear()
        logs.clear()
        wait_calls = {"n": 0}

        def _timeout_then_term(timeout):
            wait_calls["n"] += 1
            if wait_calls["n"] == 1:
                raise subprocess.TimeoutExpired(cmd="lark-cli", timeout=timeout)
            return -15

        class _InterruptingStdout:
            def __iter__(self):
                return self

            def __next__(self):
                raise KeyboardInterrupt()

            def close(self):
                pass

        fake_proc_hang = _FakeProc(
            stdout_lines=[],
            stderr_lines=["[event] shutting down\n"],
            wait_side_effect=_timeout_then_term,
        )
        fake_proc_hang.stdout = _InterruptingStdout()

        with mock.patch.object(feishu_reply, "_find_lark_cli", return_value="/usr/local/bin/lark-cli"):
            rc2 = card_action_handler.consume_loop(
                cfg_file,
                popen_fn=lambda *a, **kw: fake_proc_hang,
                log_fn=logs.append,
                graceful_timeout=0.05,
                terminate_timeout=0.05,
            )

        self.assertEqual(rc2, 0)
        self.assertTrue(fake_proc_hang.stdin.closed)
        self.assertTrue(fake_proc_hang.terminated)
        self.assertFalse(fake_proc_hang.killed)
        self.assertEqual(events_order[:3], ["stdin.close", "wait(0.05)", "terminate"])

        # 3) Real OS pipe integration: >80KB stderr never deadlocks (& POSIX SIGTERM closes stdin cleanly)
        if os.name != "nt":
            child_code = (
                "import json, sys\n"
                "sys.stderr.write('[event] ready\\n')\n"
                "for i in range(900):\n"
                "    sys.stderr.write(f'stderr-line-{i:04d} ' + 'x' * 90 + '\\n')\n"
                "sys.stderr.flush()\n"
                "sys.stdout.write(json.dumps({'event_id': 'ev-real-pipe', 'operator_id': 'ou_owner_ok', "
                "'action_value': json.dumps({'action': 'ok', 'source_thread': 'mcp:worker-1'})}) + '\\n')\n"
                "sys.stdout.flush()\n"
                "sys.stdin.read()\n"
                "sys.stderr.write('[event] stdin_eof_clean_exit\\n')\n"
                "sys.stderr.flush()\n"
            )
            real_logs: list = []
            handled_real: list = []

            def _handle_and_sigterm(ev, cfg, seen_event_ids=None, config_path=None, submit_direct=None, submit_progress=None):
                handled_real.append(str(ev.get("event_id") or ""))
                threading.Timer(0.05, lambda: os.kill(os.getpid(), signal.SIGTERM)).start()
                return {"ok": True, "action": "dispatched", "event_id": ev.get("event_id")}

            def _spawn_real_child(_cmd, **kwargs):
                return subprocess.Popen([sys.executable, "-c", child_code], **kwargs)

            with (
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="/usr/local/bin/lark-cli"),
                mock.patch.object(card_action_handler, "handle_card_action_event", side_effect=_handle_and_sigterm),
            ):
                rc3 = card_action_handler.consume_loop(
                    cfg_file,
                    popen_fn=_spawn_real_child,
                    log_fn=real_logs.append,
                    graceful_timeout=3.0,
                    terminate_timeout=1.0,
                )

            self.assertEqual(rc3, 0)
            self.assertEqual(handled_real, ["ev-real-pipe"])
            self.assertTrue(any("[event] ready" in m for m in real_logs))
            self.assertTrue(any("stderr-line-0899" in m for m in real_logs))
            self.assertTrue(any("[event] stdin_eof_clean_exit" in m for m in real_logs))


if __name__ == "__main__":
    unittest.main()
