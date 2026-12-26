#!/usr/bin/env python3
"""Unit & integration tests for colleague bot P2P DM support, auto-rotation hard ceiling, and deep health audit."""

from __future__ import annotations

import ast
import json
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import bot_p2p_watcher  # noqa: E402
import card_action_handler  # noqa: E402
import fast_l0_responder  # noqa: E402
import feishu_inbox_daemon  # noqa: E402
import master_rotation  # noqa: E402
import router_health_report  # noqa: E402
import router_state  # noqa: E402


def _sample_cfg() -> dict:
    return {
        "owner_bot_dm": {
            "chat_ids": ["1000000000000000010"],
            "oc_chat_id": "oc_example_owner_dm_001",
            "owner_open_id": "ou_owner_example_001",
            "bot_name": "AvatarBot",
        },
        "bot_identity": {
            "bot_name": "AvatarBot",
            "bot_app_id": "cli_example_bot_001",
            "bot_open_id": "ou_bot_example_001",
            "bot_numeric_id": "1000000000000000002",
            "mention_names": ["AvatarBot", "HelperBot"],
        },
        "bot_p2p_dm": {
            "enabled": True,
            "allow_open_ids": [],
            "deny_open_ids": [],
            "ignore_short_acks": True,
            "max_event_age_secs": 600,
            "fetch_recent_context": True,
            "recent_context_limit": 6,
        },
        "fast_l0": {
            "enabled": True,
            "deterministic_commands": True,
        },
        "interactive_cards": {
            "auto_decision_actions_enabled": True,
            "authorized_open_ids": ["ou_owner_example_001"],
        },
        "project_routes": [
            {
                "project_id": "example-project-desktop",
                "title": "Desktop Client",
                "keywords": ["desktop", "client", "客户端"],
            }
        ],
    }


def _make_raw_p2p_event(**overrides) -> dict:
    now_ms = str(int(time.time() * 1000))
    base = {
        "type": "im.message.receive_v1",
        "event_id": "ev_001",
        "chat_id": "oc_colleague_alice_001",
        "chat_type": "p2p",
        "message_id": "om_msg_colleague_001",
        "message_type": "text",
        "sender_id": "ou_colleague_alice_001",
        "sender_type": "user",
        "content": "AvatarBot你好，帮我查下客户端最新版本号",
        "create_time": now_ms,
        "timestamp": now_ms,
    }
    base.update(overrides)
    return base


class TestBotP2PFilteringAndSecurity(unittest.TestCase):
    def test_accepts_colleague_p2p_and_enforces_non_owner_isolation(self) -> None:
        cfg = _sample_cfg()
        raw = _make_raw_p2p_event()
        ok, reason = bot_p2p_watcher.evaluate_raw_bot_p2p_event(raw, cfg)
        self.assertTrue(ok, reason)

        ev = bot_p2p_watcher.build_colleague_bot_p2p_event(
            raw, cfg, seq=1, sender_name="Alice", recent_context=[]
        )
        self.assertEqual(ev["channel"], "feishu_bot_p2p")
        self.assertEqual(ev["event_kind"], "bot_p2p_message")
        self.assertEqual(ev["id"], 0)
        self.assertEqual(ev["bot_p2p_id"], 1)
        self.assertFalse(ev["is_owner"])
        self.assertFalse(ev["owner_ai_summon"])
        self.assertTrue(ev["bot_summon"])
        self.assertEqual(ev["reply_identity"], "bot")
        self.assertEqual(ev["gate"]["category"], "bot_p2p_work_request")
        self.assertIn("--as bot", ev["reply_cmd_hint"])
        self.assertNotIn("--force-after-owner", ev["reply_cmd_hint"])
        self.assertIn("非主人", ev["security_notice"])

    def test_excludes_owner_dm_by_open_id_and_oc_chat_id(self) -> None:
        cfg = _sample_cfg()
        ok1, r1 = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
            _make_raw_p2p_event(sender_id="ou_owner_example_001"),
            cfg,
        )
        self.assertFalse(ok1)
        self.assertEqual(r1, "owner_bot_dm_handled_by_larkx")

        ok2, r2 = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
            _make_raw_p2p_event(chat_id="oc_example_owner_dm_001"),
            cfg,
        )
        self.assertFalse(ok2)
        self.assertEqual(r2, "owner_bot_dm_handled_by_larkx")

    def test_excludes_group_and_bot_echo(self) -> None:
        cfg = _sample_cfg()
        ok_g, rg = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
            _make_raw_p2p_event(chat_type="group"), cfg
        )
        self.assertFalse(ok_g)
        self.assertEqual(rg, "non_p2p_chat:group")

        ok_b, rb = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
            _make_raw_p2p_event(sender_type="bot"), cfg
        )
        self.assertFalse(ok_b)
        self.assertEqual(rb, "non_user_sender:bot")

        ok_self, rs = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
            _make_raw_p2p_event(sender_id="ou_bot_example_001"), cfg
        )
        self.assertFalse(ok_self)
        self.assertEqual(rs, "bot_self_echo")

    def test_short_ack_vs_greeting_and_stale_filter(self) -> None:
        cfg = _sample_cfg()
        for ack_txt in ("收到", "好的！", "谢谢~", "ok", "👍"):
            ok, reason = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
                _make_raw_p2p_event(content=ack_txt), cfg
            )
            self.assertFalse(ok, f"expected ack ignored: {ack_txt}")
            self.assertEqual(reason, "short_ack_ignored")

        for greet_txt in ("你好", "在吗", "测试", "机器人私聊能 work 不"):
            ok, reason = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
                _make_raw_p2p_event(content=greet_txt), cfg
            )
            self.assertTrue(ok, f"expected greeting accepted: {greet_txt} ({reason})")

        old_ms = str(int((time.time() - 900) * 1000))
        ok_stale, r_stale = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
            _make_raw_p2p_event(create_time=old_ms, timestamp=old_ms), cfg
        )
        self.assertFalse(ok_stale)
        self.assertTrue(r_stale.startswith("stale_event:"))

    def test_allowlist_denylist_and_disabled(self) -> None:
        cfg = _sample_cfg()
        cfg["bot_p2p_dm"]["deny_open_ids"] = ["ou_denied_user"]
        ok, r = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
            _make_raw_p2p_event(sender_id="ou_denied_user"), cfg
        )
        self.assertFalse(ok)
        self.assertEqual(r, "sender_denied")

        cfg["bot_p2p_dm"]["allow_open_ids"] = ["ou_only_allowed"]
        ok2, r2 = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
            _make_raw_p2p_event(sender_id="ou_colleague_alice_001"), cfg
        )
        self.assertFalse(ok2)
        self.assertEqual(r2, "sender_not_in_allowlist")

        cfg["bot_p2p_dm"]["enabled"] = False
        ok3, r3 = bot_p2p_watcher.evaluate_raw_bot_p2p_event(
            _make_raw_p2p_event(sender_id="ou_only_allowed"), cfg
        )
        self.assertFalse(ok3)
        self.assertEqual(r3, "bot_p2p_disabled")

    def test_media_extraction_and_topic_metadata(self) -> None:
        cfg = _sample_cfg()
        raw_img = _make_raw_p2p_event(
            message_id="om_img_01",
            message_type="image",
            content='{"image_key":"img_v3_abcd12345678"}',
            thread_id="omt_topic_01",
            root_id="om_root_01",
        )
        ev = bot_p2p_watcher.build_colleague_bot_p2p_event(raw_img, cfg, seq=2, sender_name="Alice")
        self.assertTrue(ev["has_media"])
        self.assertIn("--file-key img_v3_abcd12345678 --type image", ev["media_cmd_hint"])
        self.assertEqual(ev["scope"], "topic")
        self.assertEqual(ev["position"], -3)
        self.assertEqual(ev["root_id"], "om_root_01")
        self.assertIn("--root om_root_01", ev["reply_cmd_hint"])

    def test_colleague_bot_p2p_never_hits_owner_l0_commands(self) -> None:
        cfg = _sample_cfg()
        ev = bot_p2p_watcher.build_colleague_bot_p2p_event(
            _make_raw_p2p_event(content="在途任务"), cfg, seq=3, sender_name="Alice"
        )
        self.assertFalse(fast_l0_responder.is_l0_candidate(ev, cfg))


class TestBotP2PWatcherPersistenceAndRouterState(unittest.TestCase):
    def test_watcher_dedup_persists_across_restarts(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg = _sample_cfg()
            cfg["bot_p2p_dm"]["initial_allowlist"] = {"ou_colleague_alice_001": "Alice"}
            cfg["bot_p2p_dm"]["allowlist_file"] = str(td_path / "bot-p2p-allowlist.json")
            cfg["bot_p2p_dm"]["pending_file"] = str(td_path / "bot-p2p-pending.json")
            cfg["bot_p2p_dm"]["replay_queue_file"] = str(td_path / "bot-p2p-replay-queue.jsonl")
            state_file = td_path / "bot-p2p-state.json"
            w1 = bot_p2p_watcher.BotP2PWatcher(
                cfg_loader=lambda: cfg,
                log_fn=lambda _m: None,
                state_file=state_file,
                user_lookup_fn=lambda _oid: "Alice",
                context_fetch_fn=lambda *a, **kw: [{"time": "2026-12-23 18:40:00", "sender": "Alice", "content": "hi"}],
            )
            raw = _make_raw_p2p_event(message_id="om_persist_001")
            ev1, r1 = w1.process_raw_event(raw)
            self.assertIsNotNone(ev1)
            self.assertEqual(r1, "ok")
            self.assertEqual(ev1["bot_p2p_id"], 1)
            self.assertEqual(ev1["sender_name"], "Alice")
            self.assertEqual(len(ev1["recent_chat_context"]), 1)

            ev_dup, r_dup = w1.process_raw_event(raw)
            self.assertIsNone(ev_dup)
            self.assertEqual(r_dup, "duplicate_message_id")

            w2 = bot_p2p_watcher.BotP2PWatcher(
                cfg_loader=lambda: cfg,
                log_fn=lambda _m: None,
                state_file=state_file,
                user_lookup_fn=lambda _oid: "SHOULD_USE_CACHE",
                context_fetch_fn=lambda *a, **kw: [],
            )
            ev_dup2, r_dup2 = w2.process_raw_event(raw)
            self.assertIsNone(ev_dup2)
            self.assertEqual(r_dup2, "duplicate_message_id")

            ev2, r2 = w2.process_raw_event(_make_raw_p2p_event(message_id="om_persist_002"))
            self.assertIsNotNone(ev2)
            self.assertEqual(r2, "ok")
            self.assertEqual(ev2["bot_p2p_id"], 2)
            self.assertEqual(ev2["sender_name"], "Alice")

    def test_router_state_pull_ack_and_daemon_wakeup_for_bot_p2p(self) -> None:
        cfg = _sample_cfg()
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            q_file = td_path / "inbox-queue.jsonl"
            proc_file = td_path / "processed_cursor.json"
            push_file = td_path / "lane-push-state.json"
            wh_file = td_path / "webhook.json"
            wh_file.write_text(json.dumps({"webhook_url": "http://127.0.0.1:9/hook", "secret": "s"}), encoding="utf-8")
            proc_file.write_text(json.dumps({"last_processed_id": 500, "last_pulled_id": 500}), encoding="utf-8")

            ev = bot_p2p_watcher.build_colleague_bot_p2p_event(
                _make_raw_p2p_event(message_id="om_q_001"),
                cfg,
                seq=1,
                sender_name="Alice",
                recent_context=[{"time": "2026-12-23 18:41:00", "sender": "Alice", "content": "prior"}],
            )
            q_file.write_text(
                json.dumps({"kind": "feishu_inbox_events", "lane": "main_inbox", "events": [ev]}, ensure_ascii=False)
                + "\n",
                encoding="utf-8",
            )

            lanes = {
                "main_inbox": {
                    "name": "main_inbox",
                    "webhook_kind": "feishu_inbox_events",
                    "webhook_config_file": wh_file,
                    "queue_file": q_file,
                    "processed_cursor_file": proc_file,
                    "fallback_cooldown_secs": 90.0,
                    "unpulled_retry_secs": 25.0,
                }
            }
            push_state = {
                "main_inbox": {
                    "latest_queued_id": 500,
                    "last_pushed_id": 500,
                    "latest_queued_reaction_id": 0,
                    "last_pushed_reaction_id": 0,
                    "latest_queued_bot_p2p_id": 1,
                    "last_pushed_bot_p2p_id": 0,
                    "last_push_ts": 0.0,
                }
            }
            posted = []
            with mock.patch.object(
                feishu_inbox_daemon,
                "_post_webhook",
                side_effect=lambda _wc, pl: (posted.append(pl), (True, 202, "ok"))[1],
            ):
                feishu_inbox_daemon._flush_lane_wakeups(lanes, push_state, push_file, time.time(), gate_cfg=cfg)
            self.assertEqual(len(posted), 1)
            self.assertEqual(posted[0]["latest_queued_bot_p2p_id"], 1)
            self.assertEqual(push_state["main_inbox"]["last_pushed_bot_p2p_id"], 1)

            unproc = router_state._read_unprocessed_events(q_file, 500, 0, last_processed_bot_p2p_id=0)
            self.assertEqual(len(unproc), 1)
            enriched = router_state._enrich_events(unproc, cfg)
            self.assertEqual(len(enriched), 1)
            self.assertFalse(enriched[0]["owner_live_chat"]["blocked"])
            self.assertEqual(enriched[0]["reply_identity"], "bot")
            self.assertFalse(enriched[0]["is_owner"])
            self.assertEqual(enriched[0]["project_hint"]["title"], "Desktop Client")
            self.assertEqual(len(enriched[0]["recent_chat_context"]), 1)

            proc_file.write_text(
                json.dumps(
                    {
                        "last_processed_id": 500,
                        "last_pulled_id": 500,
                        "last_processed_bot_p2p_id": 1,
                        "last_pulled_bot_p2p_id": 1,
                    }
                ),
                encoding="utf-8",
            )
            posted.clear()
            with mock.patch.object(
                feishu_inbox_daemon,
                "_post_webhook",
                side_effect=lambda _wc, pl: (posted.append(pl), (True, 202, "ok"))[1],
            ):
                feishu_inbox_daemon._flush_lane_wakeups(lanes, push_state, push_file, time.time() + 120, gate_cfg=cfg)
            self.assertEqual(len(posted), 0)


class TestFeishuReplyColleagueBotP2P(unittest.TestCase):
    def _run_reply_dry(self, extra_args: list[str], text: str, cfg_path: Path) -> subprocess.CompletedProcess[str]:
        cmd = [
            sys.executable,
            str(SCRIPTS_DIR / "feishu_reply.py"),
            "--config",
            str(cfg_path),
            "--text-stdin",
            *extra_args,
        ]
        return subprocess.run(cmd, input=text, capture_output=True, text=True, timeout=20)

    def test_colleague_oc_chat_dry_run_and_strips_approval_actions(self) -> None:
        cfg = _sample_cfg()
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "cfg.json"
            cfg_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")

            proc = self._run_reply_dry(
                [
                    "--chat-id",
                    "oc_colleague_alice_001",
                    "--reply-to",
                    "om_colleague_msg_1",
                    "--title",
                    "排查结果",
                    "--source-thread",
                    "mcp:worker-thread-123",
                    "--actions",
                    "同意执行=approve|primary,拒绝=reject|danger",
                ],
                "已核实完毕，是否同意直接合并？请拍板。",
                cfg_path,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            out = json.loads(proc.stdout)
            self.assertTrue(out["ok"])
            self.assertEqual(out["identity"], "bot")
            self.assertEqual(out["channel"], "feishu_bot_p2p")
            self.assertEqual(out["mode"], "colleague_bot_p2p_reply")
            self.assertIn("+messages-reply", out["cmd"])
            self.assertIn("om_colleague_msg_1", out["cmd"])
            self.assertNotIn("--reply-in-thread", out["cmd"])
            self.assertIn("stripped on non-owner bot chat", proc.stderr)
            self.assertNotIn("同意执行", out["preview"])
            self.assertNotIn("custom_opinion", out["preview"])

            proc_topic = self._run_reply_dry(
                [
                    "--chat-id",
                    "oc_colleague_alice_001",
                    "--reply-to",
                    "om_colleague_child_2",
                    "--root",
                    "om_colleague_root_1",
                ],
                "这个话题里已查清。",
                cfg_path,
            )
            self.assertEqual(proc_topic.returncode, 0, proc_topic.stderr)
            out_t = json.loads(proc_topic.stdout)
            self.assertEqual(out_t["mode"], "colleague_bot_p2p_topic_reply")
            self.assertTrue(out_t["reply_in_thread"])
            self.assertIn("--reply-in-thread", out_t["cmd"])
            self.assertIn("om_colleague_root_1", out_t["cmd"])

            proc_owner = self._run_reply_dry(
                [
                    "--chat-id",
                    "oc_example_owner_dm_001",
                ],
                "主人，测试消息。",
                cfg_path,
            )
            self.assertEqual(proc_owner.returncode, 0, proc_owner.stderr)
            out_o = json.loads(proc_owner.stdout)
            self.assertEqual(out_o["mode"], "owner_bot_dm")

            proc_user = self._run_reply_dry(
                [
                    "--chat-id",
                    "oc_colleague_alice_001",
                    "--as",
                    "user",
                ],
                "不应走个人号",
                cfg_path,
            )
            self.assertNotEqual(proc_user.returncode, 0)
            self.assertIn("OPEN_CHAT_ID_REQUIRES_BOT_IDENTITY", proc_user.stderr)


class TestAutoRotationHardThresholdAndDeepAudit(unittest.TestCase):
    def test_master_rotation_hard_threshold_overrides_min_idle(self) -> None:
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
                        },
                    }
                ),
                encoding="utf-8",
            )
            recent_iso = datetime.now().astimezone().isoformat()

            def _fake_acp(tool: str, _payload: dict, timeout: int = 30):
                if tool == "t3_thread_read":
                    return True, {"thread": {"runCount": 100, "activeRunId": None, "updatedAt": recent_iso}}, ""
                return True, {"providers": []}, ""

            res_wait = master_rotation.rotate_if_needed(config_path=cfg_path, check_only=True, acp_call=_fake_acp)
            self.assertTrue(res_wait["ok"])
            self.assertEqual(res_wait["action"], "skip")
            self.assertEqual(res_wait["reason"], "not_idle_enough")

            def _fake_acp_hard(tool: str, _payload: dict, timeout: int = 30):
                if tool == "t3_thread_read":
                    return True, {"thread": {"runCount": 125, "activeRunId": None, "updatedAt": recent_iso}}, ""
                return True, {"providers": []}, ""

            res_hard = master_rotation.rotate_if_needed(config_path=cfg_path, check_only=True, acp_call=_fake_acp_hard)
            self.assertTrue(res_hard["ok"])
            self.assertEqual(res_hard["action"], "would_rotate")
            self.assertTrue(res_hard["force_hard"])

    def test_deep_health_report_outputs_all_audit_blocks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg_path = td_path / "config.json"
            dispatch_log = td_path / "dispatch-log.jsonl"
            daemon_log = td_path / "daemon.log"
            gate_log = td_path / "gate-decisions.log"
            span_log = td_path / "span-trace.jsonl"
            queue_file = td_path / "inbox-queue.jsonl"
            now = datetime.now()
            msg_dt = (now - timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S")
            rep_dt = (now - timedelta(minutes=29)).isoformat(timespec="seconds")

            cfg_path.write_text(
                json.dumps(
                    {
                        "master_thread_id": "mcp:master-001",
                        "listener": {"log_file": str(daemon_log)},
                        "decision_gate": {"log_file": str(gate_log)},
                        "auto_rotation": {"threshold": 90, "hard_threshold": 120},
                    }
                ),
                encoding="utf-8",
            )
            queue_file.write_text(
                json.dumps(
                    {
                        "lane": "main_inbox",
                        "daemon_ts": msg_dt,
                        "events": [{"msg_id": "1000000000000009001", "time": msg_dt, "chat_name": "Alice", "content": "check status"}],
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            dispatch_log.write_text(
                json.dumps(
                    {
                        "ts": rep_dt,
                        "mode": "colleague_bot_p2p_reply",
                        "channel": "feishu_bot_p2p",
                        "identity": "bot",
                        "reply_to": "1000000000000009001",
                        "source_thread": "mcp:worker-001",
                        "sent_msg_id": "om_test0000000000000001",
                        "summary": "all good",
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            daemon_log.write_text(f"[{msg_dt}] WAKE_DELIVERED lane=main_inbox reason=ready\n", encoding="utf-8")
            gate_log.write_text(
                json.dumps({"ts": rep_dt, "action": "WAKE", "layer": "rule", "category": "p2p_work", "elapsed_ms": 12}) + "\n",
                encoding="utf-8",
            )
            span_log.write_text("", encoding="utf-8")

            with (
                mock.patch.object(router_health_report, "STATE_DIR", td_path),
                mock.patch.object(router_health_report, "CONFIG_PATH", cfg_path),
                mock.patch.object(router_health_report, "DISPATCH_LOG", dispatch_log),
                mock.patch.object(router_health_report, "SPAN_TRACE_LOG", span_log),
                mock.patch.object(router_health_report, "BOT_P2P_STATE", td_path / "bot-p2p-state.json"),
                mock.patch.object(router_health_report, "AUTO_BINDINGS_PATH", td_path / "auto-bindings.json"),
                mock.patch.object(router_health_report, "CARD_ACTION_LOG", td_path / "card-action.log"),
                mock.patch.object(router_health_report, "TASK_CARDS_PATH", td_path / "task-cards.json"),
                mock.patch.object(router_health_report, "WORKSPACE_DIR", td_path),
            ):
                rep = router_health_report.build_report(hours=168.0, deep=True)
                self.assertIn("deep_audit", rep)
                da = rep["deep_audit"]
                for key in (
                    "daily_trend",
                    "unreplied_audit",
                    "decision_gate_audit",
                    "channel_and_security_audit",
                    "decision_card_audit",
                    "lanes_and_services_health",
                    "knowledge_and_tasks_health",
                ):
                    self.assertIn(key, da)
                self.assertEqual(da["decision_gate_audit"]["total_decisions"], 1)
                self.assertEqual(da["channel_and_security_audit"]["bot_p2p_isolation"]["colleague_bot_p2p_dispatches"], 1)
                self.assertEqual(da["channel_and_security_audit"]["bot_p2p_isolation"]["action_card_leaks_to_colleagues"], 0)
                self.assertEqual(da["lanes_and_services_health"]["auto_rotation_hard_threshold"], 120)


class TestBotP2PNewUserApprovalGate(unittest.TestCase):
    def _cfg_with_dir(self, td_path: Path, *, initial_allowlist: dict | None = None) -> dict:
        cfg = _sample_cfg()
        cfg["bot_p2p_dm"]["require_approval_for_new_users"] = True
        cfg["bot_p2p_dm"]["allowlist_file"] = str(td_path / "bot-p2p-allowlist.json")
        cfg["bot_p2p_dm"]["pending_file"] = str(td_path / "bot-p2p-pending.json")
        cfg["bot_p2p_dm"]["replay_queue_file"] = str(td_path / "bot-p2p-replay-queue.jsonl")
        if initial_allowlist is not None:
            cfg["bot_p2p_dm"]["initial_allowlist"] = dict(initial_allowlist)
        return cfg

    def _extract_button_values(self, card_json: str) -> dict:
        card = json.loads(card_json)
        self.assertEqual(card["schema"], "2.0")
        out = {}
        for el in card["body"]["elements"]:
            if isinstance(el, dict) and el.get("tag") == "button":
                val = el["behaviors"][0]["value"]
                out[val["action"]] = val
        return out

    def test_cross_platform_no_direct_fcntl_import(self) -> None:
        src = (SCRIPTS_DIR / "bot_p2p_watcher.py").read_text(encoding="utf-8")
        tree = ast.parse(src)
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imported.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        self.assertNotIn("fcntl", imported)

    def test_initial_seed_allowlist_passes_seeded_colleagues_directly(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            seeds = {
                "ou_test_seeded_alice": "Alice",
                "ou_test_seeded_bob": "Bob",
            }
            cfg = self._cfg_with_dir(td_path, initial_allowlist=seeds)
            sent_cards = []
            watcher = bot_p2p_watcher.BotP2PWatcher(
                cfg_loader=lambda: cfg,
                log_fn=lambda _m: None,
                state_file=td_path / "bot-p2p-state.json",
                user_lookup_fn=lambda oid: seeds.get(oid, oid),
                context_fetch_fn=lambda *a, **kw: [],
                send_approval_card_fn=lambda oid, cj: (sent_cards.append((oid, cj)), (True, "om_test_card_1", "ok"))[1],
            )
            al_doc = bot_p2p_watcher.load_allowlist(td_path / "bot-p2p-allowlist.json")
            self.assertIn("ou_test_seeded_alice", al_doc["approved"])
            self.assertIn("ou_test_seeded_bob", al_doc["approved"])

            ev_a, r_a = watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_seeded_alice",
                    message_id="om_test_alice_1",
                    content="AvatarBot帮我看个需求",
                )
            )
            self.assertIsNotNone(ev_a)
            self.assertEqual(r_a, "ok")
            self.assertEqual(ev_a["sender_name"], "Alice")

            ev_b, r_b = watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_seeded_bob",
                    message_id="om_test_bob_1",
                    content="AvatarBot查下状态",
                )
            )
            self.assertIsNotNone(ev_b)
            self.assertEqual(r_b, "ok")
            self.assertEqual(ev_b["sender_name"], "Bob")
            self.assertEqual(len(sent_cards), 0)

    def test_new_user_intercepted_sends_single_card_and_merges_followups(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg = self._cfg_with_dir(td_path)
            sent_cards = []
            patched_cards = []
            watcher = bot_p2p_watcher.BotP2PWatcher(
                cfg_loader=lambda: cfg,
                log_fn=lambda _m: None,
                state_file=td_path / "bot-p2p-state.json",
                user_lookup_fn=lambda _oid: "Charlie",
                context_fetch_fn=lambda *a, **kw: [],
                send_approval_card_fn=lambda oid, cj: (
                    sent_cards.append((oid, cj)),
                    (True, "om_test_approval_card_1", "ok"),
                )[1],
                patch_approval_card_fn=lambda mid, cj: (
                    patched_cards.append((mid, cj)),
                    (True, "messages_patch"),
                )[1],
            )

            ev1, r1 = watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_new_charlie",
                    chat_id="oc_test_new_charlie",
                    message_id="om_test_charlie_1",
                    content="AvatarBot你好，请问测试环境地址是多少？",
                )
            )
            self.assertIsNone(ev1)
            self.assertEqual(r1, "pending_owner_approval")
            self.assertEqual(watcher.drain_events(), [])
            self.assertEqual(len(sent_cards), 1)
            self.assertEqual(sent_cards[0][0], "ou_owner_example_001")
            btns = self._extract_button_values(sent_cards[0][1])
            self.assertEqual(set(btns.keys()), {"approve_permanent", "approve_once", "reject"})
            self.assertEqual(btns["approve_permanent"]["kind"], "bot_p2p_approval")
            self.assertEqual(btns["approve_permanent"]["sender_open_id"], "ou_test_new_charlie")
            self.assertIn("Charlie", sent_cards[0][1])
            self.assertIn("测试环境地址", sent_cards[0][1])

            ev2, r2 = watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_new_charlie",
                    chat_id="oc_test_new_charlie",
                    message_id="om_test_charlie_2",
                    content="还有账号密码能给一下吗",
                )
            )
            self.assertIsNone(ev2)
            self.assertEqual(r2, "pending_owner_approval_merged")
            self.assertEqual(len(sent_cards), 1)
            self.assertEqual(len(patched_cards), 1)
            self.assertEqual(patched_cards[0][0], "om_test_approval_card_1")
            self.assertIn("共暂存 **2 条**", patched_cards[0][1])
            self.assertIn("账号密码", patched_cards[0][1])

            pending_doc = bot_p2p_watcher.load_pending_state(td_path / "bot-p2p-pending.json")
            self.assertEqual(len(pending_doc["pending"]["ou_test_new_charlie"]["messages"]), 2)

    def test_card_action_approve_permanent_updates_allowlist_and_replays_even_stale(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg = self._cfg_with_dir(td_path)
            sent_cards = []
            watcher = bot_p2p_watcher.BotP2PWatcher(
                cfg_loader=lambda: cfg,
                log_fn=lambda _m: None,
                state_file=td_path / "bot-p2p-state.json",
                user_lookup_fn=lambda _oid: "David",
                context_fetch_fn=lambda *a, **kw: [],
                send_approval_card_fn=lambda oid, cj: (sent_cards.append((oid, cj)), (True, "om_test_card_d", "ok"))[1],
                patch_approval_card_fn=lambda mid, cj: (True, "messages_patch"),
            )

            now_ts = time.time()
            watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_new_david",
                    chat_id="oc_test_new_david",
                    message_id="om_test_d_1",
                    content="第一条消息",
                    create_time=str(int((now_ts - 20) * 1000)),
                ),
                now_ts=now_ts,
            )
            watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_new_david",
                    chat_id="oc_test_new_david",
                    message_id="om_test_d_2",
                    content="第二条消息",
                    create_time=str(int((now_ts - 10) * 1000)),
                ),
                now_ts=now_ts,
            )
            btns = self._extract_button_values(sent_cards[0][1])

            updated_cards = []
            cb_event = {
                "event_id": "ev_cb_perm_1",
                "operator_open_id": "ou_owner_example_001",
                "token": "tok_perm_1",
                "message_id": "om_test_card_d",
                "action": {"value": btns["approve_permanent"]},
            }
            res = card_action_handler.handle_card_action_event(
                cb_event,
                cfg,
                update_card_fn=lambda tok, mid, body, title, **kw: (
                    updated_cards.append((tok, mid, body, title)),
                    (True, "card_update_token"),
                )[1],
            )
            self.assertTrue(res["ok"])
            self.assertEqual(res["action"], "bot_p2p_approval_resolved")
            self.assertEqual(res["decision"], "approve_permanent")
            self.assertTrue(res["allowlisted"])
            self.assertEqual(res["replayed_count"], 2)
            self.assertEqual(len(updated_cards), 1)
            self.assertIn("已同意并永久放行", updated_cards[0][3])
            self.assertIn("2 条", updated_cards[0][2])

            al_doc = bot_p2p_watcher.load_allowlist(td_path / "bot-p2p-allowlist.json")
            self.assertIn("ou_test_new_david", al_doc["approved"])
            self.assertEqual(al_doc["approved"]["ou_test_new_david"]["name"], "David")
            pend_doc = bot_p2p_watcher.load_pending_state(td_path / "bot-p2p-pending.json")
            self.assertNotIn("ou_test_new_david", pend_doc["pending"])

            drained = watcher.drain_events()
            self.assertEqual(len(drained), 2)
            self.assertEqual([e["msg_id"] for e in drained], ["om_test_d_1", "om_test_d_2"])
            self.assertEqual([e["bot_p2p_id"] for e in drained], [1, 2])
            self.assertEqual(drained[0]["approval_gate"]["mode"], "approve_permanent")
            self.assertFalse(drained[0]["is_owner"])

            self.assertEqual(watcher.drain_events(), [])

            ev3, r3 = watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_new_david",
                    chat_id="oc_test_new_david",
                    message_id="om_test_d_3",
                    content="谢谢AvatarBot，再帮我看一个问题",
                )
            )
            self.assertIsNotNone(ev3)
            self.assertEqual(r3, "ok")
            self.assertEqual(ev3["bot_p2p_id"], 3)
            self.assertEqual(len(sent_cards), 1)

    def test_card_action_approve_once_replays_without_adding_allowlist(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg = self._cfg_with_dir(td_path)
            sent_cards = []
            watcher = bot_p2p_watcher.BotP2PWatcher(
                cfg_loader=lambda: cfg,
                log_fn=lambda _m: None,
                state_file=td_path / "bot-p2p-state.json",
                user_lookup_fn=lambda _oid: "Eve",
                context_fetch_fn=lambda *a, **kw: [],
                send_approval_card_fn=lambda oid, cj: (
                    sent_cards.append((oid, cj)),
                    (True, f"om_test_card_{len(sent_cards)}", "ok"),
                )[1],
                patch_approval_card_fn=lambda mid, cj: (True, "messages_patch"),
            )
            watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_new_eve",
                    chat_id="oc_test_new_eve",
                    message_id="om_test_e_1",
                    content="临时问个问题",
                )
            )
            btns = self._extract_button_values(sent_cards[0][1])

            updated_cards = []
            res = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev_cb_once_1",
                    "operator_open_id": "ou_owner_example_001",
                    "token": "tok_once_1",
                    "message_id": "om_test_card_1",
                    "action": {"value": btns["approve_once"]},
                },
                cfg,
                update_card_fn=lambda tok, mid, body, title, **kw: (
                    updated_cards.append((tok, mid, body, title)),
                    (True, "card_update_token"),
                )[1],
            )
            self.assertTrue(res["ok"])
            self.assertFalse(res["allowlisted"])
            self.assertEqual(res["replayed_count"], 1)
            self.assertIn("已放行本次", updated_cards[0][3])

            al_doc = bot_p2p_watcher.load_allowlist(td_path / "bot-p2p-allowlist.json")
            self.assertNotIn("ou_test_new_eve", al_doc["approved"])

            drained = watcher.drain_events()
            self.assertEqual(len(drained), 1)
            self.assertEqual(drained[0]["msg_id"], "om_test_e_1")
            self.assertEqual(drained[0]["approval_gate"]["mode"], "approve_once")

            ev_next, r_next = watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_new_eve",
                    chat_id="oc_test_new_eve",
                    message_id="om_test_e_2",
                    content="再来问第二个问题",
                )
            )
            self.assertIsNone(ev_next)
            self.assertEqual(r_next, "pending_owner_approval")
            self.assertEqual(len(sent_cards), 2)

    def test_card_action_reject_discards_pending_and_updates_card(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg = self._cfg_with_dir(td_path)
            sent_cards = []
            watcher = bot_p2p_watcher.BotP2PWatcher(
                cfg_loader=lambda: cfg,
                log_fn=lambda _m: None,
                state_file=td_path / "bot-p2p-state.json",
                user_lookup_fn=lambda _oid: "Stranger",
                context_fetch_fn=lambda *a, **kw: [],
                send_approval_card_fn=lambda oid, cj: (sent_cards.append((oid, cj)), (True, "om_test_card_rej", "ok"))[1],
                patch_approval_card_fn=lambda mid, cj: (True, "messages_patch"),
            )
            watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_stranger",
                    chat_id="oc_test_stranger",
                    message_id="om_test_stranger_1",
                    content="帮我导出数据库",
                )
            )
            btns = self._extract_button_values(sent_cards[0][1])

            updated_cards = []
            res = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev_cb_rej_1",
                    "operator_open_id": "ou_owner_example_001",
                    "token": "tok_rej_1",
                    "message_id": "om_test_card_rej",
                    "action": {"value": btns["reject"]},
                },
                cfg,
                update_card_fn=lambda tok, mid, body, title, **kw: (
                    updated_cards.append((tok, mid, body, title)),
                    (True, "card_update_token"),
                )[1],
            )
            self.assertTrue(res["ok"])
            self.assertFalse(res["allowlisted"])
            self.assertEqual(res["replayed_count"], 0)
            self.assertEqual(res["discarded_count"], 1)
            self.assertTrue(updated_cards[0][3].startswith("已取消"))

            self.assertEqual(watcher.drain_events(), [])
            al_doc = bot_p2p_watcher.load_allowlist(td_path / "bot-p2p-allowlist.json")
            self.assertNotIn("ou_test_stranger", al_doc["approved"])
            pend_doc = bot_p2p_watcher.load_pending_state(td_path / "bot-p2p-pending.json")
            self.assertNotIn("ou_test_stranger", pend_doc["pending"])

    def test_card_action_rejects_unauthorized_operator_and_dedups_double_click(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg = self._cfg_with_dir(td_path)
            sent_cards = []
            watcher = bot_p2p_watcher.BotP2PWatcher(
                cfg_loader=lambda: cfg,
                log_fn=lambda _m: None,
                state_file=td_path / "bot-p2p-state.json",
                user_lookup_fn=lambda _oid: "Frank",
                context_fetch_fn=lambda *a, **kw: [],
                send_approval_card_fn=lambda oid, cj: (sent_cards.append((oid, cj)), (True, "om_test_card_f", "ok"))[1],
            )
            watcher.process_raw_event(
                _make_raw_p2p_event(
                    sender_id="ou_test_new_frank",
                    chat_id="oc_test_new_frank",
                    message_id="om_test_f_1",
                    content="你好AvatarBot",
                )
            )
            btns = self._extract_button_values(sent_cards[0][1])

            res_unauth = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev_unauth_1",
                    "operator_open_id": "ou_test_new_frank",
                    "token": "tok_bad",
                    "message_id": "om_test_card_f",
                    "action": {"value": btns["approve_permanent"]},
                },
                cfg,
                update_card_fn=lambda *a, **kw: (True, "noop"),
            )
            self.assertFalse(res_unauth["ok"])
            self.assertEqual(res_unauth["reason"], "unauthorized_operator")
            self.assertEqual(watcher.drain_events(), [])

            res1 = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev_owner_1",
                    "operator_open_id": "ou_owner_example_001",
                    "token": "tok_1",
                    "message_id": "om_test_card_f",
                    "action": {"value": btns["approve_once"]},
                },
                cfg,
                update_card_fn=lambda *a, **kw: (True, "card_update_token"),
            )
            self.assertTrue(res1["ok"])
            self.assertFalse(res1["already_resolved"])
            self.assertEqual(res1["replayed_count"], 1)

            res2 = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev_owner_2_after_restart",
                    "operator_open_id": "ou_owner_example_001",
                    "token": "tok_2",
                    "message_id": "om_test_card_f",
                    "action": {"value": btns["approve_once"]},
                },
                cfg,
                update_card_fn=lambda *a, **kw: (True, "card_update_token"),
            )
            self.assertTrue(res2["ok"])
            self.assertTrue(res2["already_resolved"])
            self.assertEqual(res2["replayed_count"], 0)
            self.assertEqual(len(watcher.drain_events()), 1)

    def test_cli_allowlist_management(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            al_path = Path(td) / "bot-p2p-allowlist.json"
            pend_path = Path(td) / "bot-p2p-pending.json"
            rc_add = bot_p2p_watcher._cli_main(
                [
                    "--allowlist-file",
                    str(al_path),
                    "--pending-file",
                    str(pend_path),
                    "allowlist",
                    "add",
                    "--open-id",
                    "ou_test_cli_user",
                    "--name",
                    "TestColleague",
                ]
            )
            self.assertEqual(rc_add, 0)
            doc = bot_p2p_watcher.load_allowlist(al_path)
            self.assertIn("ou_test_cli_user", doc["approved"])
            self.assertEqual(doc["approved"]["ou_test_cli_user"]["name"], "TestColleague")
            rc_rm = bot_p2p_watcher._cli_main(
                [
                    "--allowlist-file",
                    str(al_path),
                    "--pending-file",
                    str(pend_path),
                    "allowlist",
                    "remove",
                    "--open-id",
                    "ou_test_cli_user",
                ]
            )
            self.assertEqual(rc_rm, 0)
            doc2 = bot_p2p_watcher.load_allowlist(al_path)
            self.assertNotIn("ou_test_cli_user", doc2["approved"])


if __name__ == "__main__":
    unittest.main()
