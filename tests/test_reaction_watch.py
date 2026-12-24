#!/usr/bin/env python3
"""Unit tests for end-to-end Feishu Reaction (emoji reply) capture, gating, dual-cursor routing, and backfill."""

from __future__ import annotations

import json
import sqlite3
import subprocess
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
import feishu_inbox_daemon  # noqa: E402
import larkx_watch  # noqa: E402
import router_state  # noqa: E402


def _create_test_db(db_path: Path) -> None:
    con = sqlite3.connect(str(db_path))
    try:
        con.executescript(
            """
            CREATE TABLE messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                msg_id VARCHAR(32) NOT NULL,
                chat_id VARCHAR(32) NOT NULL,
                chat_name VARCHAR(256),
                chat_type INTEGER,
                scope VARCHAR(8),
                anchor VARCHAR(32),
                root_id VARCHAR(32),
                parent_id VARCHAR(32),
                sender_id VARCHAR(32),
                sender_name VARCHAR(256),
                msg_type INTEGER,
                msg_type_name VARCHAR(32),
                content TEXT,
                content_data TEXT,
                position INTEGER,
                create_time BIGINT,
                direction VARCHAR(4),
                stored_at DATETIME,
                CONSTRAINT uq_msg_chat UNIQUE (msg_id, chat_id)
            );
            CREATE TABLE chats (
                chat_id VARCHAR(32) PRIMARY KEY,
                name VARCHAR(256),
                chat_type INTEGER,
                last_position INTEGER,
                updated_at DATETIME
            );
            CREATE TABLE message_reactions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                msg_id VARCHAR(32) NOT NULL,
                chat_id VARCHAR(32) DEFAULT '',
                chat_name VARCHAR(256) DEFAULT '',
                chat_type INTEGER DEFAULT 0,
                emoji_type VARCHAR(64) NOT NULL,
                operator_id VARCHAR(32) NOT NULL,
                operator_name VARCHAR(256) DEFAULT '',
                action VARCHAR(16) DEFAULT 'add',
                action_time BIGINT DEFAULT 0,
                nano_time BIGINT DEFAULT 0,
                source VARCHAR(24) DEFAULT 'ws',
                stored_at DATETIME,
                CONSTRAINT uq_reaction_event UNIQUE (msg_id, emoji_type, operator_id, action, nano_time)
            );
            """
        )
        con.commit()
    finally:
        con.close()


class TestReactionWatch(unittest.TestCase):
    def setUp(self) -> None:
        self.my_uid = "1000000000000000001"
        self.bot_uid = "1000000000000000002"
        self.colleague_uid = "1000000000000000003"
        self.owner_dm_chat = "1000000000000000010"
        self.p2p_chat = "1000000000000000011"
        self.product_group_chat = "1000000000000000020"
        self.dev_group_chat = "1000000000000000021"
        self.dedicated_bot_group = "1000000000000000022"
        self.sample_msg_id = "1000000000000009001"

        self.base_cfg = {
            "owner_bot_dm": {"chat_ids": [self.owner_dm_chat]},
            "bot_identity": {
                "bot_name": "AvatarBot",
                "bot_numeric_id": self.bot_uid,
                "mention_names": ["AvatarBot", "AssistantBot"],
                "group_oc_chat_ids": {self.product_group_chat: "oc_test_group_001"},
            },
            "decision_gate": {
                "log_file": str(Path(tempfile.gettempdir()) / "test-reaction-gate.log"),
                "system_ignore_chat_ids": ["9990001"],
                "system_ignore_names": ["飞书团队"],
            },
            "bot_group_routes": [
                {"name": "dedicated_bot_lane", "enabled": True, "chat_id": self.dedicated_bot_group}
            ],
            "reaction_watch": {
                "enabled": True,
                "notify_on_remove": False,
                "owner_bot_dm_approvals_enabled": True,
                "group_only_on_our_messages_or_active_topics": True,
                "max_event_age_secs": 3600,
            },
        }

    def test_gate_p2p_group_owner_approval_and_noise_filters(self) -> None:
        now = 1_800_000_000.0
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "messages.db"
            _create_test_db(db_path)
            con = sqlite3.connect(str(db_path))
            # Insert a group topic where bot previously replied
            con.execute(
                """
                INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                    sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                VALUES (10, 'root_1', ?, 'Product Feedback Group', 2, 'topic', 'root_1', 'root_1',
                    '111', 'Alice', 4, 'TEXT', '这个按钮有问题', 10, ?, 'in'),
                       (11, 'bot_rep_1', ?, 'Product Feedback Group', 2, 'topic', 'root_1', 'root_1',
                    ?, 'AvatarBot', 14, 'CARD', '已排查修复', -3, ?, 'in')
                """,
                (self.product_group_chat, int(now) - 100, self.product_group_chat, self.bot_uid, int(now) - 80),
            )
            con.commit()
            con.close()

            def eval_r(**overrides):
                row = {
                    "id": 1,
                    "msg_id": self.sample_msg_id,
                    "chat_id": self.p2p_chat,
                    "chat_name": "Bob",
                    "chat_type": 1,
                    "emoji_type": "DONE",
                    "operator_id": self.colleague_uid,
                    "operator_name": "Bob",
                    "action": "add",
                    "action_time": int(now) - 10,
                    "target_msg_row_id": 9815,
                    "target_sender_id": self.my_uid,
                    "target_sender_name": "Owner",
                    "target_direction": "out",
                    "target_content": "请帮忙开通测试环境账号权限",
                    "root_id": "",
                    "anchor": "",
                    "scope": "chat",
                    "position": 113,
                }
                row.update(overrides)
                return decision_gate.evaluate_reaction_row(
                    row,
                    db_path,
                    cfg=self.base_cfg,
                    my_uid=self.my_uid,
                    ai_sent_ids=set(),
                    now_ts=now,
                )

            # 1a. P2P colleague confirmation/ack emojis (DONE/OK/GET/THUMBSUP) -> IGNORE when llm_confirm_gate disabled
            for ack_emoji in ("DONE", "OK", "Get", "THUMBSUP", "YES"):
                self.assertEqual(eval_r(emoji_type=ack_emoji)["action"], "IGNORE")

            # 1b. P2P colleague strong alert/question emojis on our message -> WAKE (0ms Layer-1)
            for strong_emoji in ("QUESTION", "CROSS", "URGENT"):
                d1 = eval_r(emoji_type=strong_emoji)
                self.assertEqual(d1["action"], "WAKE")
                self.assertEqual(d1["category"], "p2p_reaction_signal")

            # 2. P2P colleague weak emoji (LAUGH / HEART) -> IGNORE
            self.assertEqual(eval_r(emoji_type="LAUGH")["action"], "IGNORE")
            self.assertEqual(eval_r(emoji_type="HEART")["action"], "IGNORE")

            # 3. P2P colleague reacting to their own message -> IGNORE
            self.assertEqual(
                eval_r(emoji_type="QUESTION", target_direction="in", target_sender_id=self.colleague_uid)["action"],
                "IGNORE",
            )

            # 4. Owner reacting OK/YES/DONE/THUMBSUP to bot DM card -> WAKE (quick approval preserved)
            for owner_emoji in ("OK", "Yes", "DONE", "THUMBSUP"):
                d_app = eval_r(
                    chat_id=self.owner_dm_chat,
                    chat_name="AvatarBot",
                    operator_id=self.my_uid,
                    operator_name="Owner",
                    emoji_type=owner_emoji,
                    target_direction="in",
                    target_sender_id=self.bot_uid,
                    target_sender_name="AvatarBot",
                )
                self.assertEqual(d_app["action"], "WAKE")
                self.assertEqual(d_app["category"], "owner_reaction_approval")

            # 5. Owner reacting THUMBSUP in regular P2P chat -> IGNORE
            self.assertEqual(
                eval_r(operator_id=self.my_uid, operator_name="Owner", emoji_type="THUMBSUP")["action"],
                "IGNORE",
            )

            # 6. Group unrelated message QUESTION -> IGNORE
            self.assertEqual(
                eval_r(
                    emoji_type="QUESTION",
                    chat_id=self.dev_group_chat,
                    chat_name="Engineering Group",
                    chat_type=2,
                    target_direction="in",
                    target_sender_id="222",
                    target_sender_name="Charlie",
                )["action"],
                "IGNORE",
            )

            # 7a. Group active bot topic message Get/OK -> IGNORE when llm_confirm_gate disabled
            self.assertEqual(
                eval_r(
                    emoji_type="Get",
                    msg_id="root_1",
                    target_msg_row_id=10,
                    chat_id=self.product_group_chat,
                    chat_name="Product Feedback Group",
                    chat_type=2,
                    root_id="root_1",
                    anchor="root_1",
                    scope="topic",
                    target_direction="in",
                    target_sender_id="111",
                    target_sender_name="Alice",
                )["action"],
                "IGNORE",
            )

            # 7b. Group active bot topic message QUESTION -> WAKE
            d_grp = eval_r(
                emoji_type="QUESTION",
                msg_id="root_1",
                target_msg_row_id=10,
                chat_id=self.product_group_chat,
                chat_name="Product Feedback Group",
                chat_type=2,
                root_id="root_1",
                anchor="root_1",
                scope="topic",
                target_direction="in",
                target_sender_id="111",
                target_sender_name="Alice",
            )
            self.assertEqual(d_grp["action"], "WAKE")
            self.assertEqual(d_grp["category"], "group_reaction_signal")

            # 8. Remove action, stale reaction, bot self, system chat, dedicated bot route -> IGNORE
            self.assertEqual(eval_r(emoji_type="QUESTION", action="remove")["action"], "IGNORE")
            self.assertEqual(eval_r(emoji_type="QUESTION", action_time=int(now) - 7200)["action"], "IGNORE")
            self.assertEqual(eval_r(emoji_type="QUESTION", operator_id=self.bot_uid, operator_name="AvatarBot")["action"], "IGNORE")
            self.assertEqual(eval_r(emoji_type="QUESTION", chat_id="9990001", chat_name="飞书团队")["action"], "IGNORE")
            self.assertEqual(eval_r(emoji_type="QUESTION", chat_id=self.dedicated_bot_group, chat_type=2)["action"], "IGNORE")

    def test_reaction_llm_confirm_gate_two_layer_behavior(self) -> None:
        now = 1_800_000_000.0
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            db_path = td_path / "messages.db"
            env_path = td_path / ".env"
            env_path.write_text("GATE_API_KEY=example-test-key-123\nGATE_BASE_URL=https://api.example.com/v1\n", encoding="utf-8")
            _create_test_db(db_path)

            cfg = json.loads(json.dumps(self.base_cfg))
            cfg["decision_gate"]["enabled"] = True
            cfg["decision_gate"]["model"] = "example-decision-model"
            cfg["reaction_watch"]["llm_confirm_gate"] = {
                "enabled": True,
                "confirm_emojis": ["OK", "DONE", "THUMBSUP"],
                "min_confidence": 0.65,
                "timeout_secs": 8.0,
                "context_limit": 4,
            }

            def eval_r(**overrides):
                row = {
                    "id": 2,
                    "msg_id": self.sample_msg_id,
                    "chat_id": self.p2p_chat,
                    "chat_name": "Bob",
                    "chat_type": 1,
                    "emoji_type": "OK",
                    "operator_id": self.colleague_uid,
                    "operator_name": "Bob",
                    "action": "add",
                    "action_time": int(now) - 5,
                    "target_msg_row_id": 20,
                    "target_sender_id": self.my_uid,
                    "target_sender_name": "Owner",
                    "target_direction": "out",
                    "target_content": "本次热更是连同补丁 A 一并合入，还是只发补丁 B？",
                    "root_id": "",
                    "anchor": "",
                    "scope": "chat",
                    "position": 20,
                }
                row.update(overrides)
                return decision_gate.evaluate_reaction_row(
                    row,
                    db_path,
                    cfg=cfg,
                    env_path=env_path,
                    my_uid=self.my_uid,
                    ai_sent_ids=set(),
                    now_ts=now,
                )

            with mock.patch.object(
                decision_gate,
                "_call_reaction_decision_model",
                return_value={
                    "action": "WAKE",
                    "category": "confirm_to_proceed",
                    "confidence": 0.93,
                    "reason": "reaction_decisions:confirm_to_proceed(0.93,900ms)",
                },
            ) as m_llm:
                d_wake = eval_r(emoji_type="OK")
                self.assertEqual(d_wake["action"], "WAKE")
                self.assertEqual(d_wake["layer"], "reaction_llm")
                self.assertEqual(d_wake["category"], "p2p_reaction_confirm")
                self.assertEqual(m_llm.call_count, 1)

            with mock.patch.object(
                decision_gate,
                "_call_reaction_decision_model",
                return_value={
                    "action": "IGNORE",
                    "category": "reaction_llm_passive_ack",
                    "confidence": 0.96,
                    "reason": "reaction_decisions:passive_ack(0.96,800ms)",
                },
            ) as m_llm:
                d_ign = eval_r(emoji_type="OK", target_content="分两步配置自定义机器人即可")
                self.assertEqual(d_ign["action"], "IGNORE")
                self.assertEqual(d_ign["layer"], "reaction_llm")
                self.assertEqual(d_ign["category"], "reaction_llm_passive_ack")
                self.assertEqual(m_llm.call_count, 1)

            # 0ms short-circuits must NEVER invoke LLM
            with mock.patch.object(decision_gate, "_call_reaction_decision_model") as m_llm:
                self.assertEqual(eval_r(emoji_type="LAUGH")["action"], "IGNORE")
                self.assertEqual(
                    eval_r(emoji_type="OK", target_direction="in", target_sender_id=self.colleague_uid)["action"],
                    "IGNORE",
                )
                self.assertEqual(eval_r(emoji_type="QUESTION")["action"], "WAKE")
                self.assertEqual(m_llm.call_count, 0)

            # LLM exception gracefully degrades to IGNORE
            with mock.patch.object(
                decision_gate,
                "_call_reaction_decision_model",
                side_effect=RuntimeError("timeout"),
            ):
                d_err = eval_r(emoji_type="DONE")
                self.assertEqual(d_err["action"], "IGNORE")
                self.assertEqual(d_err["category"], "reaction_llm_error_ignore")

    def test_live_chat_guard_allows_owner_prior_msg_blocks_owner_subsequent_msg(self) -> None:
        env_cfg = mock.MagicMock()
        ev = {
            "event_kind": "reaction",
            "id": 0,
            "reaction_id": 5,
            "msg_id": self.sample_msg_id,
            "target_msg_row_id": 9815,
            "chat_id": self.p2p_chat,
            "chat_type": "P2P",
            "direction": "in",
            "reaction": {"action_time": 1796706724},
            "gate": {"category": "p2p_reaction_signal"},
        }

        # Owner sent the original message 46s BEFORE reaction -> must NOT block!
        with mock.patch.object(
            larkx_watch,
            "_check_owner_live_chat_guard",
            return_value={
                "blocked": True,
                "reason": "owner_recent_msg",
                "owner_messages": [{"id": 9815, "create_time": 1796706678, "reason": "owner_recent_msg"}],
            },
        ):
            res = router_state.check_event_live_chat_guard(env_cfg, ev)
            self.assertFalse(res["blocked"])
            self.assertEqual(res.get("bypassed_for"), "reaction_owner_prior_only")

        # Owner stepped in 30s AFTER reaction -> MUST block!
        with mock.patch.object(
            larkx_watch,
            "_check_owner_live_chat_guard",
            return_value={
                "blocked": True,
                "reason": "owner_replied_after",
                "owner_messages": [{"id": 9820, "create_time": 1796706754, "reason": "owner_replied_after"}],
            },
        ):
            res2 = router_state.check_event_live_chat_guard(env_cfg, ev)
            self.assertTrue(res2["blocked"])

        # Owner quick approval reaction -> NEVER blocked
        ev_app = dict(ev, direction="out", gate={"category": "owner_reaction_approval"})
        res3 = router_state.check_event_live_chat_guard(env_cfg, ev_app)
        self.assertFalse(res3["blocked"])

    def test_dual_cursor_wakeup_pull_and_backward_compatible_ack(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            queue_path = td_path / "inbox-queue.jsonl"
            proc_path = td_path / "processed_cursor.json"
            push_path = td_path / "lane-push-state.json"
            wh_path = td_path / "webhook.json"
            cfg_path = td_path / "config.json"

            proc_path.write_text(json.dumps({"last_processed_id": 9823}), encoding="utf-8")
            wh_path.write_text(json.dumps({"webhook_url": "http://127.0.0.1:9/hook", "secret": "s"}), encoding="utf-8")
            cfg_path.write_text(
                json.dumps(
                    {
                        "direct_webhook_routes": [
                            {
                                "name": "test_lane",
                                "enabled": True,
                                "chat_ids": [self.p2p_chat],
                                "queue_file": str(queue_path),
                                "processed_cursor_file": str(proc_path),
                                "webhook_config_file": str(wh_path),
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )

            # Enqueue reaction #1 (no new message beyond 9823)
            ev1 = {
                "event_kind": "reaction",
                "id": 0,
                "reaction_id": 1,
                "msg_id": self.sample_msg_id,
                "target_msg_row_id": 9815,
                "time": "2026-12-07 21:12:04",
                "chat_id": self.p2p_chat,
                "chat_name": "Bob",
                "chat_type": "P2P",
                "sender_id": self.colleague_uid,
                "sender_name": "Bob",
                "direction": "in",
                "msg_type": "REACTION",
                "content": "[表情回复 DONE] Bob 对消息贴了表情 DONE",
                "reaction": {"reaction_id": 1, "emoji_type": "DONE", "action_time": 1796706724},
                "gate": {"category": "p2p_reaction_signal"},
            }
            feishu_inbox_daemon._append_queue(queue_path, {"events": [ev1]})

            # Verify instant_ack is always skipped for reaction events
            self.assertFalse(
                feishu_inbox_daemon._maybe_dispatch_instant_ack({"instant_ack": {"enabled": True}}, ev1)
            )

            # Verify 3-cursor wakes up on reaction-only update
            lanes = {
                "test_lane": {
                    "name": "test_lane",
                    "webhook_kind": "test_events",
                    "webhook_config_file": wh_path,
                    "queue_file": queue_path,
                    "processed_cursor_file": proc_path,
                    "fallback_cooldown_secs": 120.0,
                }
            }
            push_state = {
                "test_lane": {
                    "latest_queued_id": 9823,
                    "last_pushed_id": 9823,
                    "latest_queued_reaction_id": 1,
                    "last_pushed_reaction_id": 0,
                    "last_push_ts": 0.0,
                }
            }
            delivered = []
            with mock.patch.object(
                feishu_inbox_daemon,
                "_post_webhook",
                side_effect=lambda cfg, payload: (delivered.append(payload) or True, 200, "ok"),
            ):
                feishu_inbox_daemon._flush_lane_wakeups(lanes, push_state, push_path, now=1000.0)
            self.assertEqual(len(delivered), 1)
            self.assertEqual(delivered[0]["latest_queued_reaction_id"], 1)
            self.assertEqual(push_state["test_lane"]["last_pushed_reaction_id"], 1)

            # Pull via router_state (mock _enrich_events to avoid touching real DB)
            with mock.patch.object(router_state, "_enrich_events", side_effect=lambda evs, cfg: evs):
                buf = []
                with mock.patch("builtins.print", side_effect=lambda s: buf.append(s)):
                    router_state.cmd_pull(mock.MagicMock(config=str(cfg_path), lane="test_lane"))
                pulled = json.loads("\n".join(buf))
                self.assertEqual(pulled["count"], 1)
                self.assertEqual(pulled["max_event_id"], 9823)
                self.assertEqual(pulled["max_reaction_id"], 1)

                # Another reaction #2 arrives while master is processing #1
                ev2 = dict(ev1, reaction_id=2, reaction={"reaction_id": 2, "emoji_type": "OK", "action_time": 1796706730})
                feishu_inbox_daemon._append_queue(queue_path, {"events": [ev2]})

                # Legacy ack command (only --last-id 9823, NO --last-reaction-id!)
                buf2 = []
                with mock.patch("builtins.print", side_effect=lambda s: buf2.append(s)):
                    router_state.cmd_ack(
                        mock.MagicMock(config=str(cfg_path), lane="test_lane", last_id=9823, last_reaction_id=None)
                    )
                acked = json.loads("\n".join(buf2))
                self.assertEqual(acked["last_processed_id"], 9823)
                self.assertEqual(acked["last_processed_reaction_id"], 1)
                self.assertEqual(acked["remaining_count"], 1)
                self.assertEqual(acked["remaining_events"][0]["reaction_id"], 2)

                # Second legacy ack finishes reaction #2
                buf3 = []
                with mock.patch("builtins.print", side_effect=lambda s: buf3.append(s)):
                    router_state.cmd_ack(
                        mock.MagicMock(config=str(cfg_path), lane="test_lane", last_id=9823, last_reaction_id=None)
                    )
                acked2 = json.loads("\n".join(buf3))
                self.assertEqual(acked2["last_processed_id"], 9823)
                self.assertEqual(acked2["last_processed_reaction_id"], 2)
                self.assertEqual(acked2["remaining_count"], 0)

    def test_query_new_reactions_and_backfill_runner(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "messages.db"
            _create_test_db(db_path)
            con = sqlite3.connect(str(db_path))
            con.execute(
                """
                INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                    sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                VALUES (9815, ?, ?, 'Bob', 1, 'chat', '', '',
                    ?, 'Owner', 4, 'TEXT', '请帮忙开通测试环境权限', 113, 1796706678, 'out')
                """,
                (self.sample_msg_id, self.p2p_chat, self.my_uid),
            )
            con.execute(
                """
                INSERT INTO message_reactions (id, msg_id, chat_id, chat_name, chat_type, emoji_type,
                    operator_id, operator_name, action, action_time, nano_time, source)
                VALUES (1, ?, ?, 'Bob', 1, 'DONE',
                    ?, 'Bob', 'add', 1796706724, 1796706724650824228, 'ws')
                """,
                (self.sample_msg_id, self.p2p_chat, self.colleague_uid),
            )
            con.commit()
            con.close()

            rows, max_id = feishu_inbox_daemon._query_new_reactions(db_path, 0)
            self.assertEqual(max_id, 1)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["target_msg_row_id"], 9815)
            self.assertIn("测试环境权限", rows[0]["target_content"])

            ev = feishu_inbox_daemon._serialize_reaction_event(
                rows[0],
                {"layer": "reaction_rule", "category": "p2p_reaction_signal", "reason": "ok"},
                my_uid=self.my_uid,
            )
            self.assertEqual(ev["event_kind"], "reaction")
            self.assertEqual(ev["reaction_id"], 1)
            self.assertEqual(ev["reaction"]["emoji_type"], "DONE")
            self.assertIn("DONE", ev["content"])

            # Backfill runner success + rate-limit backoff
            logs = []
            calls = [
                {"ok": True, "checked_messages": 10, "fetched_reactions": 2, "inserted": 1},
                {"ok": False, "rate_limited": True, "error": "429"},
            ]
            runner = feishu_inbox_daemon.ReactionBackfillRunner(
                sync_fn=lambda *a, **kw: calls.pop(0),
                log_fn=logs.append,
            )
            env_cfg = mock.MagicMock(db_path=db_path)
            self.assertTrue(runner.maybe_trigger(time.time(), env_cfg, self.base_cfg, force=True, synchronous=True))
            self.assertEqual(runner.consecutive_errors, 0)
            self.assertTrue(any("REACTION_BACKFILL_OK" in x for x in logs))
            self.assertTrue(runner.maybe_trigger(time.time(), env_cfg, self.base_cfg, force=True, synchronous=True))
            self.assertEqual(runner.consecutive_errors, 1)
            self.assertTrue(any("REACTION_BACKFILL_FAILED" in x for x in logs))

    def test_larkx_protobuf_decode_and_storage_dedup(self) -> None:
        cfg = larkx_watch.EnvConfig()
        venv_py = cfg.larkx_dir / ".venv" / "bin" / "python"
        if not venv_py.is_file():
            self.skipTest("Optional local LarkAgentX venv not installed")
        script = r"""
import tempfile
from pathlib import Path
from larkx.proto import decoders, lark_all_pb2 as L
from larkx.storage import Storage

# 1. cmd=27 PushReactions decode
pr = L.reactions.PushReactions()
mr = pr.messageReactions.add()
mr.messageId = '1000000000000009001'
mr.updateTime = 1796706724
mr.nanoUpdateTime = 1796706724650824228
r = mr.reactions.add()
r.type = 'DONE'
r.count = 1
r.userIds.append('1000000000000000003')
r.udpateTimes['1000000000000000003'] = 1796706724
r.nanoUpdateTimes['1000000000000000003'] = 1796706724650824228

evs27 = decoders.decode_reaction_packet({'cmd': 27, 'payload': pr.SerializeToString()})
assert len(evs27) == 1, evs27
assert evs27[0]['msg_id'] == '1000000000000009001'
assert evs27[0]['emoji_type'] == 'DONE'
assert evs27[0]['operator_id'] == '1000000000000000003'
assert evs27[0]['action'] == 'add'
assert evs27[0]['nano_time'] == 1796706724650824228

# 2. cmd=137 PushReactionStatus decode (add + cancel)
prs = L.reactions.PushReactionStatus()
st1 = prs.userReactionStatus.add()
st1.userId = '1000000000000000003'
st1.messageId = '1000000000000009001'
st1.reactionType = 'DONE'
st1.isCancelled = False
st1.nanoUpdateTime = 1796706724650824999
st2 = prs.userReactionStatus.add()
st2.userId = '1000000000000000003'
st2.messageId = '1000000000000009001'
st2.reactionType = 'DONE'
st2.isCancelled = True
st2.nanoUpdateTime = 1796706799000000000

evs137 = decoders.decode_reaction_packet({'cmd': 137, 'payload': prs.SerializeToString()})
assert len(evs137) == 2, evs137
assert evs137[0]['action'] == 'add'
assert evs137[1]['action'] == 'remove'

# 3. Storage idempotent dedup across cmd=27, backfill, and cmd=137 within 2s
with tempfile.TemporaryDirectory() as td:
    st = Storage(url=f'sqlite:///{Path(td) / "test.db"}')
    assert st.save_reaction(evs27[0], chat_id='c1', chat_name='Bob', chat_type=1, operator_name='Bob', source='ws') is True
    assert st.save_reaction(evs27[0], chat_id='c1', chat_name='Bob', chat_type=1, operator_name='Bob', source='backfill') is False
    assert st.save_reaction(evs137[0], chat_id='c1', chat_name='Bob', chat_type=1, operator_name='Bob', source='ws') is False
    assert st.save_reaction(evs137[1], chat_id='c1', chat_name='Bob', chat_type=1, operator_name='Bob', source='ws') is True
print('LARKX_PROTO_STORAGE_OK')
"""
        proc = subprocess.run(
            [str(venv_py), "-c", script],
            cwd=str(cfg.larkx_dir),
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr}\nstdout={proc.stdout}")
        self.assertIn("LARKX_PROTO_STORAGE_OK", proc.stdout)

    def test_owner_colleague_reaction_gate_scope_and_noise_filters(self) -> None:
        now = 1_800_000_000.0
        direct_chat = "1000000000000000030"
        plain_p2p = "1000000000000000031"
        ai_p2p = "1000000000000000032"
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            db_path = td_path / "messages.db"
            cfg_path = td_path / "feishu-inbox-config.json"
            _create_test_db(db_path)
            con = sqlite3.connect(str(db_path))
            con.execute(
                """
                INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                    sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                VALUES (10, 'root_active', ?, 'Engineering Group', 2, 'topic', 'root_active', 'root_active',
                    '111', 'Alice', 4, 'TEXT', '这个报错帮看下', 10, ?, 'in'),
                       (11, 'bot_active_rep', ?, 'Engineering Group', 2, 'topic', 'root_active', 'root_active',
                    ?, 'AvatarBot', 14, 'CARD', '已定位根因', -3, ?, 'in')
                """,
                (self.dev_group_chat, int(now) - 100, self.dev_group_chat, self.bot_uid, int(now) - 80),
            )
            con.commit()
            con.close()

            cfg = json.loads(json.dumps(self.base_cfg))
            cfg["listener"] = {"mention_names": ["OwnerName"]}
            cfg["direct_webhook_routes"] = [
                {
                    "name": "support_direct",
                    "enabled": True,
                    "chat_ids": [direct_chat],
                    "chat_name": "Direct Support Group",
                }
            ]
            cfg_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")

            bindings_path = td_path / "auto-bindings.json"
            bindings_path.write_text(json.dumps({"bindings": {}}, ensure_ascii=False), encoding="utf-8")

            def eval_owner(**overrides):
                extra_cfg = overrides.pop("_cfg", cfg)
                extra_ai_sent = overrides.pop("_ai_sent_ids", set())
                extra_bindings = overrides.pop("_bindings_file", bindings_path)
                row = {
                    "id": 2962,
                    "msg_id": "1000000000000009100",
                    "chat_id": direct_chat,
                    "chat_name": "Direct Support Group",
                    "chat_type": 2,
                    "emoji_type": "OK",
                    "operator_id": self.my_uid,
                    "operator_name": "OwnerName",
                    "action": "add",
                    "action_time": int(now) - 5,
                    "target_msg_row_id": 500,
                    "target_sender_id": self.colleague_uid,
                    "target_sender_name": "Bob",
                    "target_direction": "in",
                    "target_content": "这个插件 @OwnerName 你那边方便搞吗",
                    "root_id": "",
                    "anchor": "",
                    "scope": "chat",
                    "position": 500,
                }
                row.update(overrides)
                return decision_gate.evaluate_reaction_row(
                    row,
                    db_path,
                    cfg=extra_cfg,
                    my_uid=self.my_uid,
                    ai_sent_ids=extra_ai_sent,
                    bindings_file=extra_bindings,
                    now_ts=now,
                )

            # 1. Owner reacts confirmation/signal emojis in monitored direct lane -> WAKE owner_colleague_reaction
            for emoji in ("OK", "Get", "DONE", "THUMBSUP", "CLAP", "ONIT", "CHECKMARK", "CROSSMARK", "NO"):
                d = eval_owner(emoji_type=emoji)
                self.assertEqual(d["action"], "WAKE", f"expected WAKE for owner {emoji}")
                self.assertEqual(d["category"], "owner_colleague_reaction")
                self.assertEqual(d["layer"], "reaction_rule")

            # 2. Works via config_path (regression check for _load_gate_config)
            d_path = decision_gate.evaluate_reaction_row(
                {
                    "id": 2963,
                    "msg_id": "1000000000000009100",
                    "chat_id": direct_chat,
                    "chat_name": "Direct Support Group",
                    "chat_type": 2,
                    "emoji_type": "OK",
                    "operator_id": self.my_uid,
                    "operator_name": "OwnerName",
                    "action": "add",
                    "action_time": int(now) - 5,
                    "target_sender_id": self.colleague_uid,
                    "target_sender_name": "Bob",
                    "target_direction": "in",
                    "target_content": "这个麻烦看下",
                },
                db_path,
                config_path=cfg_path,
                my_uid=self.my_uid,
                ai_sent_ids=set(),
                now_ts=now,
            )
            self.assertEqual(d_path["action"], "WAKE")
            self.assertEqual(d_path["category"], "owner_colleague_reaction")

            # 3. Non-direct group active AI/bot topic -> WAKE owner_colleague_reaction
            d_topic = eval_owner(
                chat_id=self.dev_group_chat,
                chat_name="Engineering Group",
                msg_id="root_active",
                root_id="root_active",
                anchor="root_active",
                scope="topic",
                target_content="这个报错帮看下",
            )
            self.assertEqual(d_topic["action"], "WAKE")
            self.assertEqual(d_topic["category"], "owner_colleague_reaction")

            # 4. Non-direct group without active topic, but @OwnerName in content -> WAKE owner_colleague_reaction
            d_mention = eval_owner(
                chat_id=self.dev_group_chat,
                chat_name="Engineering Group",
                msg_id="m_mention_owner",
                target_content="@OwnerName 这个方案可以推进吗",
            )
            self.assertEqual(d_mention["action"], "WAKE")
            self.assertEqual(d_mention["category"], "owner_colleague_reaction")

            # 5. Tightened P2P inbound scope (prevent unrelated personal P2P noise)
            con = sqlite3.connect(str(db_path))
            con.execute(
                """
                INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                    sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                VALUES
                    (20, 'm_p2p_manual_out', ?, 'Friend', 1, 'chat', '', '',
                     ?, 'OwnerName', 4, 'TEXT', '周末一起吃饭', 1, ?, 'out'),
                    (21, 'm_p2p_ai_out', ?, 'Bob', 1, 'chat', '', '',
                     ?, 'OwnerName', 4, 'TEXT', '已同步发版状态', 1, ?, 'out')
                """,
                (plain_p2p, self.my_uid, int(now) - 120, ai_p2p, self.my_uid, int(now) - 90),
            )
            con.commit()
            con.close()

            # 5a. Ordinary personal P2P with NO AI participation/binding/whitelist -> IGNORE
            d_p2p_plain = eval_owner(
                chat_id=plain_p2p,
                chat_name="Friend",
                chat_type=1,
                msg_id="m_p2p_plain_in",
                target_direction="in",
                target_content="好的周末见",
            )
            self.assertEqual(d_p2p_plain["action"], "IGNORE")
            self.assertEqual(d_p2p_plain["category"], "reaction_owner_self")

            # 5b. P2P with recent AI participation (hits ai_sent_ids) -> WAKE owner_colleague_reaction
            d_p2p_ai = eval_owner(
                chat_id=ai_p2p,
                chat_name="Bob",
                chat_type=1,
                msg_id="m_p2p_in",
                target_direction="in",
                target_content="明天上午十点评审可以吗",
                _ai_sent_ids={"m_p2p_ai_out"},
            )
            self.assertEqual(d_p2p_ai["action"], "WAKE")
            self.assertEqual(d_p2p_ai["category"], "owner_colleague_reaction")

            # 5c. P2P with active binding in bindings_file -> WAKE owner_colleague_reaction
            bound_p2p_file = td_path / "p2p-bindings.json"
            bound_p2p_file.write_text(
                json.dumps(
                    {
                        "bindings": {
                            f"chat:{plain_p2p}": {
                                "chat_id": plain_p2p,
                                "thread_id": "mcp:00000000-0000-0000-0000-000000000000",
                                "updated_ts": int(now) - 60,
                            }
                        }
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            d_p2p_bound = eval_owner(
                chat_id=plain_p2p,
                chat_name="Friend",
                chat_type=1,
                msg_id="m_p2p_bound_in",
                target_direction="in",
                target_content="按方案推进",
                _bindings_file=bound_p2p_file,
            )
            self.assertEqual(d_p2p_bound["action"], "WAKE")
            self.assertEqual(d_p2p_bound["category"], "owner_colleague_reaction")

            # 5d. P2P in reaction_watch.owner_watch_chat_ids whitelist -> WAKE owner_colleague_reaction
            cfg_wl = json.loads(json.dumps(cfg))
            cfg_wl.setdefault("reaction_watch", {})["owner_watch_chat_ids"] = [plain_p2p]
            d_p2p_wl = eval_owner(
                chat_id=plain_p2p,
                chat_name="Friend",
                chat_type=1,
                msg_id="m_p2p_wl_in",
                target_direction="in",
                target_content="这个先这么定了",
                _cfg=cfg_wl,
            )
            self.assertEqual(d_p2p_wl["action"], "WAKE")
            self.assertEqual(d_p2p_wl["category"], "owner_colleague_reaction")

            # 6. Noise filters -> IGNORE (zero noise!)
            for weak_emoji in ("LAUGH", "HEART", "SMILE", "HAHA"):
                d_w = eval_owner(emoji_type=weak_emoji)
                self.assertEqual(d_w["action"], "IGNORE", f"expected IGNORE for {weak_emoji}")
                self.assertEqual(d_w["category"], "reaction_owner_self")

            d_unrel = eval_owner(
                chat_id=self.dev_group_chat,
                chat_name="Engineering Group",
                msg_id="m_random_chat",
                target_content="中午大家吃什么",
            )
            self.assertEqual(d_unrel["action"], "IGNORE")
            self.assertEqual(d_unrel["category"], "reaction_owner_self")

            d_rem = eval_owner(action="remove")
            self.assertEqual(d_rem["action"], "IGNORE")
            self.assertEqual(d_rem["category"], "reaction_remove")

            d_self = eval_owner(target_direction="out", target_sender_id=self.my_uid)
            self.assertEqual(d_self["action"], "IGNORE")
            self.assertEqual(d_self["category"], "reaction_owner_self")

            # 7. Example config loads owner_colleague_emojis cleanly
            example_cfg_path = SCRIPTS_DIR.parent / "config" / "feishu-inbox-config.example.json"
            if example_cfg_path.is_file():
                ex_cfg = json.loads(example_cfg_path.read_text(encoding="utf-8"))
                ex_rw = decision_gate.get_reaction_watch_config(ex_cfg)
                for expected in ("OK", "GET", "DONE", "THUMBSUP", "CLAP", "ONIT", "CHECKMARK", "CROSSMARK", "NO"):
                    self.assertIn(expected, ex_rw["owner_colleague_emojis"])
                self.assertNotIn("LAUGH", ex_rw["owner_colleague_emojis"])
                self.assertNotIn("HEART", ex_rw["owner_colleague_emojis"])

    def test_owner_colleague_reaction_routing_zero_hop_no_ack_and_guard_exempt(self) -> None:
        now = int(time.time())
        direct_chat = "1000000000000000030"
        target_mid = "1000000000000009100"
        target_tid = "mcp:11111111-1111-1111-1111-111111111111"
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            db_path = td_path / "messages.db"
            queue_path = td_path / "support-direct-queue.jsonl"
            proc_path = td_path / "support-direct-processed.json"
            wh_path = td_path / "webhook-support.json"
            _create_test_db(db_path)

            con = sqlite3.connect(str(db_path))
            con.execute(
                """
                INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                    sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                VALUES (500, ?, ?, 'Direct Support Group', 2, 'chat', '', '',
                    ?, 'Bob', 4, 'TEXT', '这个插件 @OwnerName 你那边方便搞吗', 500, ?, 'in')
                """,
                (target_mid, direct_chat, self.colleague_uid, now - 15),
            )
            con.execute(
                """
                INSERT INTO message_reactions (id, msg_id, chat_id, chat_name, chat_type, emoji_type,
                    operator_id, operator_name, action, action_time, nano_time, source)
                VALUES (2962, ?, ?, 'Direct Support Group', 2, 'OK',
                    ?, 'OwnerName', 'add', ?, ?, 'ws')
                """,
                (target_mid, direct_chat, self.my_uid, now - 5, (now - 5) * 1_000_000_000),
            )
            con.commit()
            con.close()

            wh_path.write_text(json.dumps({"webhook_url": "http://127.0.0.1:9/hook", "secret": "s"}), encoding="utf-8")
            proc_path.write_text(json.dumps({"last_processed_id": 500, "last_processed_reaction_id": 0}), encoding="utf-8")
            cfg = {
                "direct_webhook_routes": [
                    {
                        "name": "support_direct",
                        "enabled": True,
                        "chat_ids": [direct_chat],
                        "chat_name": "Direct Support Group",
                        "webhook_config_file": str(wh_path),
                        "queue_file": str(queue_path),
                        "processed_cursor_file": str(proc_path),
                        "target_thread_id": target_tid,
                        "instant_ack": {"enabled": True, "chat_ids": [direct_chat]},
                    }
                ]
            }

            rows, max_rid = feishu_inbox_daemon._query_new_reactions(db_path, 0)
            self.assertEqual(max_rid, 2962)
            self.assertEqual(len(rows), 1)
            rdec = decision_gate.evaluate_reaction_row(
                rows[0], db_path, cfg=cfg, my_uid=self.my_uid, ai_sent_ids=set(), now_ts=float(now)
            )
            self.assertEqual(rdec["action"], "WAKE")
            self.assertEqual(rdec["category"], "owner_colleague_reaction")

            rev = feishu_inbox_daemon._serialize_reaction_event(rows[0], rdec, my_uid=self.my_uid)
            self.assertEqual(rev["direction"], "out")
            self.assertIn("[主人表情表态]", rev["content"])

            # 1. Never triggers instant_ack
            lane_cfg = {"name": "support_direct", "instant_ack": {"enabled": True, "chat_ids": [direct_chat]}}
            self.assertFalse(feishu_inbox_daemon._maybe_dispatch_instant_ack(lane_cfg, rev))
            self.assertFalse(
                feishu_inbox_daemon._maybe_dispatch_instant_ack(lane_cfg, dict(rev, event_kind="message", direction="in"))
            )

            # 2. Exempt from check_event_live_chat_guard
            env_cfg = mock.MagicMock(db_path=db_path)
            with mock.patch.object(
                larkx_watch,
                "_check_owner_live_chat_guard",
                return_value={"blocked": True, "reason": "owner_reacted_to_target_msg", "owner_messages": []},
            ):
                self.assertFalse(router_state.check_event_live_chat_guard(env_cfg, rev)["blocked"])
                self.assertFalse(
                    router_state.check_event_live_chat_guard(env_cfg, dict(rev, direction="in"))["blocked"]
                )

            # 3. Routes cleanly to support_direct lane
            lanes, chat_to_lane, shards = feishu_inbox_daemon._build_lanes(cfg, wh_path)
            self.assertEqual(
                feishu_inbox_daemon._select_lane_for_event(rev, lanes, chat_to_lane, shards, gate_cfg=cfg),
                "support_direct",
            )

            # 4. Zero-hop dispatch renders owner_colleague_reaction + context reaction tag and advances reaction cursor
            feishu_inbox_daemon._append_queue(queue_path, {"events": [rev]})
            sent_messages = []

            def _fake_send(tid: str, body: str):
                sent_messages.append((tid, body))
                return True, {"runId": "run_1", "status": "queued"}, ""

            with mock.patch.object(larkx_watch, "EnvConfig", return_value=env_cfg), mock.patch.object(
                router_state, "record_span_events"
            ):
                res = router_state.dispatch_bound_lane(
                    "support_direct", cfg, daemon_zero_hop=True, send_fn=_fake_send
                )
            self.assertTrue(res["ok"])
            self.assertEqual(res["last_processed_reaction_id"], 2962)
            self.assertEqual(len(sent_messages), 1)
            tid, body = sent_messages[0]
            self.assertEqual(tid, target_tid)
            self.assertIn(f"[主人表情表态] OwnerName 对 Bob 的消息(msg_id={target_mid}) 贴了 OK 表情", body)
            self.assertIn("勿重复向主人请示", body)
            self.assertIn("[表情: OwnerName:OK]", body)

    def test_recent_chat_context_and_larkx_recent_reactions_with_remove_and_legacy_db(self) -> None:
        now = int(time.time())
        direct_chat = "1000000000000000030"
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            db_path = td_path / "messages.db"
            _create_test_db(db_path)
            con = sqlite3.connect(str(db_path))
            con.execute(
                """
                INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                    sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                VALUES
                    (1, 'm_with_react', ?, 'Direct Support Group', 2, 'chat', '', '',
                     'u_bob', 'Bob', 4, 'TEXT', '这个插件 @OwnerName 你那边方便搞吗', 1, ?, 'in'),
                    (2, 'm_removed_react', ?, 'Direct Support Group', 2, 'chat', '', '',
                     'u_alice', 'Alice', 4, 'TEXT', '已取消表情的测试消息', 2, ?, 'in'),
                    (3, 'm_plain', ?, 'Direct Support Group', 2, 'chat', '', '',
                     'u_charlie', 'Charlie', 4, 'TEXT', '无表情普通消息', 3, ?, 'in')
                """,
                (direct_chat, now - 60, direct_chat, now - 40, direct_chat, now - 20),
            )
            con.execute(
                """
                INSERT INTO message_reactions (id, msg_id, chat_id, chat_name, chat_type, emoji_type,
                    operator_id, operator_name, action, action_time, nano_time, source)
                VALUES
                    (1, 'm_with_react', ?, 'Direct Support Group', 2, 'OK',
                     ?, 'OwnerName', 'add', ?, ?, 'ws'),
                    (2, 'm_with_react', ?, 'Direct Support Group', 2, 'Get',
                     'u_alice', 'Alice', 'add', ?, ?, 'ws'),
                    (3, 'm_removed_react', ?, 'Direct Support Group', 2, 'OK',
                     ?, 'OwnerName', 'add', ?, ?, 'ws'),
                    (4, 'm_removed_react', ?, 'Direct Support Group', 2, 'OK',
                     ?, 'OwnerName', 'remove', ?, ?, 'ws')
                """,
                (
                    direct_chat, self.my_uid, now - 50, (now - 50) * 1_000_000_000,
                    direct_chat, now - 45, (now - 45) * 1_000_000_000,
                    direct_chat, self.my_uid, now - 35, (now - 35) * 1_000_000_000,
                    direct_chat, self.my_uid, now - 30, (now - 30) * 1_000_000_000,
                ),
            )
            con.commit()
            con.close()

            # 1. router_state._fetch_recent_chat_context omits 'reactions' when empty
            ctx = router_state._fetch_recent_chat_context(db_path, direct_chat, "", 100, limit=6)
            self.assertEqual(len(ctx), 3)
            self.assertEqual(
                [(r["operator_name"], r["emoji_type"]) for r in ctx[0]["reactions"]],
                [("OwnerName", "OK"), ("Alice", "Get")],
            )
            self.assertNotIn("reactions", ctx[1])
            self.assertNotIn("reactions", ctx[2])

            # 2. larkx_watch.cmd_recent text output
            env_cfg = mock.MagicMock(db_path=db_path)
            args_txt = mock.MagicMock(chat_id=direct_chat, sync=False, since_id=None, limit=10, json=False)
            lines_out = []
            with mock.patch("builtins.print", side_effect=lambda s: lines_out.append(s)):
                rc = larkx_watch.cmd_recent(env_cfg, args_txt)
            self.assertEqual(rc, 0)
            self.assertEqual(len(lines_out), 3)
            self.assertTrue(lines_out[0].endswith("[表情: OwnerName:OK, Alice:Get]"))
            self.assertNotIn("[表情:", lines_out[1])
            self.assertTrue(lines_out[2].endswith("| 无表情普通消息"))

            # 3. larkx_watch.cmd_recent --json output
            args_json = mock.MagicMock(chat_id=direct_chat, sync=False, since_id=None, limit=10, json=True)
            json_buf = []
            with mock.patch("builtins.print", side_effect=lambda s: json_buf.append(s)):
                rc_j = larkx_watch.cmd_recent(env_cfg, args_json)
            self.assertEqual(rc_j, 0)
            parsed = json.loads("\n".join(json_buf))
            self.assertEqual(len(parsed[0]["reactions"]), 2)
            self.assertNotIn("reactions", parsed[1])
            self.assertNotIn("reactions", parsed[2])

            # 4. Legacy DB without message_reactions table
            legacy_db = td_path / "legacy.db"
            con_l = sqlite3.connect(str(legacy_db))
            con_l.execute(
                """
                CREATE TABLE messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    msg_id VARCHAR(32) NOT NULL,
                    chat_id VARCHAR(32) NOT NULL,
                    chat_name VARCHAR(256),
                    chat_type INTEGER,
                    scope VARCHAR(8),
                    anchor VARCHAR(32),
                    root_id VARCHAR(32),
                    parent_id VARCHAR(32),
                    sender_id VARCHAR(32),
                    sender_name VARCHAR(256),
                    msg_type INTEGER,
                    msg_type_name VARCHAR(32),
                    content TEXT,
                    position INTEGER,
                    create_time BIGINT,
                    direction VARCHAR(4),
                    stored_at DATETIME
                )
                """
            )
            con_l.execute(
                "INSERT INTO messages (msg_id, chat_id, chat_name, chat_type, sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction) "
                "VALUES ('m_leg', 'c1', 'LegacyChat', 2, 'u1', 'Colleague', 4, 'TEXT', '老库消息', 1, ?, 'in')",
                (now - 10,),
            )
            con_l.commit()
            con_l.close()

            leg_ctx = router_state._fetch_recent_chat_context(legacy_db, "c1", "", 100, limit=5)
            self.assertEqual(len(leg_ctx), 1)
            self.assertNotIn("reactions", leg_ctx[0])
            leg_lines = []
            with mock.patch("builtins.print", side_effect=lambda s: leg_lines.append(s)):
                self.assertEqual(
                    larkx_watch.cmd_recent(
                        mock.MagicMock(db_path=legacy_db),
                        mock.MagicMock(chat_id="c1", sync=False, since_id=None, limit=5, json=False),
                    ),
                    0,
                )
            self.assertEqual(len(leg_lines), 1)
            self.assertNotIn("[表情:", leg_lines[0])
            leg_json = []
            with mock.patch("builtins.print", side_effect=lambda s: leg_json.append(s)):
                self.assertEqual(
                    larkx_watch.cmd_recent(
                        mock.MagicMock(db_path=legacy_db),
                        mock.MagicMock(chat_id="c1", sync=False, since_id=None, limit=5, json=True),
                    ),
                    0,
                )
            self.assertNotIn("reactions", json.loads("\n".join(leg_json))[0])

    def test_live_chat_guard_blocks_after_owner_reaction_and_handles_remove_and_bot_approval(self) -> None:
        now = int(time.time())
        direct_chat = "1000000000000000030"
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "messages.db"
            _create_test_db(db_path)
            con = sqlite3.connect(str(db_path))
            con.execute(
                """
                INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                    sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                VALUES
                    (10, 'm_target_ok', ?, 'Direct Support Group', 2, 'chat', '', '',
                     ?, 'Bob', 4, 'TEXT', '这个插件 @OwnerName 你那边方便搞吗', 10, ?, 'in'),
                    (11, 'm_topic_root', ?, 'Direct Support Group', 2, 'topic', 'm_topic_root', 'm_topic_root',
                     ?, 'Bob', 4, 'TEXT', '话题根消息', 11, ?, 'in'),
                    (12, 'm_topic_child', ?, 'Direct Support Group', 2, 'topic', 'm_topic_root', 'm_topic_root',
                     'u_alice', 'Alice', 4, 'TEXT', '跟进一句', -3, ?, 'in'),
                    (13, 'm_bot_card', ?, 'AvatarBot', 1, 'chat', '', '',
                     ?, 'AvatarBot', 14, 'CARD', '请示发版审批', 13, ?, 'in')
                """,
                (
                    direct_chat, self.colleague_uid, now - 30,
                    direct_chat, self.colleague_uid, now - 40,
                    direct_chat, now - 20,
                    self.owner_dm_chat, self.bot_uid, now - 15,
                ),
            )
            con.execute(
                """
                INSERT INTO message_reactions (id, msg_id, chat_id, chat_name, chat_type, emoji_type,
                    operator_id, operator_name, action, action_time, nano_time, source)
                VALUES
                    (1, 'm_target_ok', ?, 'Direct Support Group', 2, 'OK',
                     ?, 'OwnerName', 'add', ?, ?, 'ws'),
                    (2, 'm_topic_root', ?, 'Direct Support Group', 2, 'Get',
                     ?, 'OwnerName', 'add', ?, ?, 'ws'),
                    (3, 'm_bot_card', ?, 'AvatarBot', 1, 'OK',
                     ?, 'OwnerName', 'add', ?, ?, 'ws')
                """,
                (
                    direct_chat, self.my_uid, now - 10, (now - 10) * 1_000_000_000,
                    direct_chat, self.my_uid, now - 8, (now - 8) * 1_000_000_000,
                    self.owner_dm_chat, self.my_uid, now - 5, (now - 5) * 1_000_000_000,
                ),
            )
            con.commit()

            env_cfg = mock.MagicMock(db_path=db_path)
            env_cfg.my_user_id.return_value = self.my_uid

            # A. Direct reply to m_target_ok -> BLOCKED with owner_reacted_to_target_msg & [表情: OK]
            g1 = larkx_watch._check_owner_live_chat_guard(
                env_cfg,
                chat_id=direct_chat,
                quote_id="m_target_ok",
                effective_root_id="m_target_ok",
                reply_in_thread=True,
                live_guard_secs=180,
                reply_to_msg_id="m_target_ok",
                gate_cfg=self.base_cfg,
            )
            self.assertIsNotNone(g1)
            self.assertEqual(g1["aborted"], "live_chat_guard")
            self.assertEqual(g1["owner_messages"][0]["reason"], "owner_reacted_to_target_msg")
            self.assertEqual(g1["owner_messages"][0]["snippet"], "[表情: OK]")

            # B. Reply to m_topic_child in same topic where owner reacted Get on m_topic_root -> BLOCKED
            g2 = larkx_watch._check_owner_live_chat_guard(
                env_cfg,
                chat_id=direct_chat,
                quote_id=None,
                effective_root_id="m_topic_root",
                reply_in_thread=True,
                live_guard_secs=180,
                reply_to_msg_id="m_topic_child",
                gate_cfg=self.base_cfg,
            )
            self.assertIsNotNone(g2)
            self.assertEqual(g2["owner_messages"][0]["reason"], "owner_reacted_in_same_topic")
            self.assertEqual(g2["owner_messages"][0]["snippet"], "[表情: Get]")

            # C. Bot-authored approval message (owner_reaction_approval) -> MUST NOT be blocked!
            g_bot = larkx_watch._check_owner_live_chat_guard(
                env_cfg,
                chat_id=self.owner_dm_chat,
                quote_id="m_bot_card",
                effective_root_id=None,
                reply_in_thread=False,
                live_guard_secs=180,
                reply_to_msg_id="m_bot_card",
                gate_cfg=self.base_cfg,
            )
            self.assertIsNone(g_bot)

            # D. After owner removes OK on m_target_ok and adds weak LAUGH -> MUST NOT be blocked!
            con.execute(
                """
                INSERT INTO message_reactions (id, msg_id, chat_id, chat_name, chat_type, emoji_type,
                    operator_id, operator_name, action, action_time, nano_time, source)
                VALUES
                    (4, 'm_target_ok', ?, 'Direct Support Group', 2, 'OK',
                     ?, 'OwnerName', 'remove', ?, ?, 'ws'),
                    (5, 'm_target_ok', ?, 'Direct Support Group', 2, 'LAUGH',
                     ?, 'OwnerName', 'add', ?, ?, 'ws')
                """,
                (
                    direct_chat, self.my_uid, now - 3, (now - 3) * 1_000_000_000,
                    direct_chat, self.my_uid, now - 2, (now - 2) * 1_000_000_000,
                ),
            )
            con.commit()
            con.close()

            g_after_remove = larkx_watch._check_owner_live_chat_guard(
                env_cfg,
                chat_id=direct_chat,
                quote_id="m_target_ok",
                effective_root_id="m_target_ok",
                reply_in_thread=True,
                live_guard_secs=180,
                reply_to_msg_id="m_target_ok",
                gate_cfg=self.base_cfg,
            )
            self.assertIsNone(g_after_remove)

    def test_live_chat_guard_same_topic_earlier_reaction_does_not_block_new_question(self) -> None:
        now = int(time.time())
        t0 = now - 90
        direct_chat = "1000000000000000030"
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "messages.db"
            _create_test_db(db_path)
            con = sqlite3.connect(str(db_path))
            con.execute(
                """
                INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                    sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                VALUES
                    (10, 'm_A', ?, 'Direct Support Group', 2, 'topic', 'm_A', 'm_A',
                     ?, 'Bob', 4, 'TEXT', '话题问题A', 10, ?, 'in'),
                    (11, 'm_B_normal', ?, 'Direct Support Group', 2, 'topic', 'm_A', 'm_A',
                     'u_alice', 'Alice', 4, 'TEXT', '顺便问下新问题B怎么处理', -3, ?, 'in'),
                    (12, 'm_B_summon', ?, 'Direct Support Group', 2, 'topic', 'm_A', 'm_A',
                     'u_alice', 'Alice', 4, 'TEXT', '@OwnerName ai 帮我看下新问题B', -3, ?, 'in'),
                    (13, 'm_old_direct', ?, 'Direct Support Group', 2, 'chat', '', '',
                     ?, 'Bob', 4, 'TEXT', '十分钟前主人直接贴OK的消息', 13, ?, 'in')
                """,
                (
                    direct_chat, self.colleague_uid, t0,
                    direct_chat, t0 + 60,
                    direct_chat, t0 + 60,
                    direct_chat, self.colleague_uid, now - 700,
                ),
            )
            con.execute(
                """
                INSERT INTO message_reactions (id, msg_id, chat_id, chat_name, chat_type, emoji_type,
                    operator_id, operator_name, action, action_time, nano_time, source)
                VALUES
                    (1, 'm_A', ?, 'Direct Support Group', 2, 'OK',
                     ?, 'OwnerName', 'add', ?, ?, 'ws'),
                    (2, 'm_old_direct', ?, 'Direct Support Group', 2, 'OK',
                     ?, 'OwnerName', 'add', ?, ?, 'ws')
                """,
                (
                    direct_chat, self.my_uid, t0 + 10, (t0 + 10) * 1_000_000_000,
                    direct_chat, self.my_uid, now - 600, (now - 600) * 1_000_000_000,
                ),
            )
            con.commit()

            env_cfg = mock.MagicMock(db_path=db_path)
            env_cfg.my_user_id.return_value = self.my_uid

            ev_b_normal = {
                "event_kind": "message",
                "id": 11,
                "msg_id": "m_B_normal",
                "root_id": "m_A",
                "scope": "topic",
                "position": -3,
                "chat_id": direct_chat,
                "chat_type": "GROUP",
                "direction": "in",
                "gate": {"category": "bound_chat"},
            }
            ev_b_summon = {
                "event_kind": "message",
                "id": 12,
                "msg_id": "m_B_summon",
                "root_id": "m_A",
                "scope": "topic",
                "position": -3,
                "chat_id": direct_chat,
                "chat_type": "GROUP",
                "direction": "in",
                "gate": {"category": "inbound_ai_summon"},
            }

            # Phase 1: Owner reacted to A at t0+10s (< B at t0+60s) -> MUST ALLOW both normal & inbound_ai_summon
            self.assertIsNone(
                larkx_watch._check_owner_live_chat_guard(
                    env_cfg,
                    chat_id=direct_chat,
                    quote_id="m_B_normal",
                    effective_root_id="m_A",
                    reply_in_thread=True,
                    live_guard_secs=180,
                    reply_to_msg_id="m_B_normal",
                )
            )
            self.assertFalse(router_state.check_event_live_chat_guard(env_cfg, ev_b_normal)["blocked"])
            self.assertIsNone(
                larkx_watch._check_owner_live_chat_guard(
                    env_cfg,
                    chat_id=direct_chat,
                    quote_id="m_B_summon",
                    effective_root_id="m_A",
                    reply_in_thread=True,
                    live_guard_secs=180,
                    reply_to_msg_id="m_B_summon",
                )
            )
            self.assertFalse(router_state.check_event_live_chat_guard(env_cfg, ev_b_summon)["blocked"])

            # Direct target reaction remains blocked even beyond 180s window
            g_old = larkx_watch._check_owner_live_chat_guard(
                env_cfg,
                chat_id=direct_chat,
                quote_id="m_old_direct",
                effective_root_id="m_old_direct",
                reply_in_thread=True,
                live_guard_secs=180,
                reply_to_msg_id="m_old_direct",
            )
            self.assertIsNotNone(g_old)
            self.assertEqual(g_old["owner_messages"][0]["reason"], "owner_reacted_to_target_msg")

            # Phase 2: Owner reacts Get in same topic at t0+70s (AFTER B at t0+60s) -> MUST BLOCK both
            con.execute(
                """
                INSERT INTO message_reactions (id, msg_id, chat_id, chat_name, chat_type, emoji_type,
                    operator_id, operator_name, action, action_time, nano_time, source)
                VALUES (3, 'm_A', ?, 'Direct Support Group', 2, 'Get',
                        ?, 'OwnerName', 'add', ?, ?, 'ws')
                """,
                (direct_chat, self.my_uid, t0 + 70, (t0 + 70) * 1_000_000_000),
            )
            con.commit()
            con.close()

            g_after_normal = larkx_watch._check_owner_live_chat_guard(
                env_cfg,
                chat_id=direct_chat,
                quote_id="m_B_normal",
                effective_root_id="m_A",
                reply_in_thread=True,
                live_guard_secs=180,
                reply_to_msg_id="m_B_normal",
            )
            self.assertIsNotNone(g_after_normal)
            self.assertEqual(g_after_normal["owner_messages"][0]["reason"], "owner_reacted_in_same_topic")
            self.assertTrue(router_state.check_event_live_chat_guard(env_cfg, ev_b_normal)["blocked"])

            g_after_summon = larkx_watch._check_owner_live_chat_guard(
                env_cfg,
                chat_id=direct_chat,
                quote_id="m_B_summon",
                effective_root_id="m_A",
                reply_in_thread=True,
                live_guard_secs=180,
                reply_to_msg_id="m_B_summon",
            )
            self.assertIsNotNone(g_after_summon)
            self.assertEqual(g_after_summon["owner_messages"][0]["reason"], "owner_reacted_in_same_topic")
            self.assertTrue(router_state.check_event_live_chat_guard(env_cfg, ev_b_summon)["blocked"])

    def test_sync_reactions_two_tier_preserves_all_primary_and_covers_secondary(self) -> None:
        now = int(time.time())
        direct_chat = "1000000000000000030"
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            db_path = td_path / "messages.db"
            _create_test_db(db_path)

            con = sqlite3.connect(str(db_path))
            expected_primary = []
            for i in range(1, 31):
                mid = f"m_pri_{i:02d}"
                expected_primary.append(mid)
                if i <= 15:
                    cid, sid, direction = self.p2p_chat, self.my_uid, "out"
                elif i <= 25:
                    cid, sid, direction = direct_chat, self.bot_uid, "in"
                else:
                    cid, sid, direction = self.owner_dm_chat, self.colleague_uid, "in"
                con.execute(
                    """
                    INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                        sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                    VALUES (?, ?, ?, 'PrimaryChat', 2, 'chat', '', '', ?, 'Sender', 4, 'TEXT', 'pri', ?, ?, ?)
                    """,
                    (i, mid, cid, sid, i, now - 600 + i, direction),
                )
            for j in range(1, 21):
                rid = 30 + j
                mid = f"m_col_{j:02d}"
                con.execute(
                    """
                    INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                        sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                    VALUES (?, ?, ?, 'Direct Support Group', 2, 'chat', '', '', ?, 'Colleague', 4, 'TEXT', 'col', ?, ?, 'in')
                    """,
                    (rid, mid, direct_chat, self.colleague_uid, rid, now - 100 + j),
                )
            con.commit()
            con.close()

            stub_dir = td_path / "stub_pkg"
            (stub_dir / "larkx").mkdir(parents=True)
            capture_path = td_path / "captured.json"
            (stub_dir / "larkx" / "__init__.py").write_text("", encoding="utf-8")
            (stub_dir / "larkx" / "auth.py").write_text(
                "class AuthExpired(Exception): pass\n"
                "class LarkAuth:\n"
                f"    user_id = '{self.my_uid}'\n",
                encoding="utf-8",
            )
            (stub_dir / "larkx" / "client.py").write_text(
                "import json\n"
                "class LarkClient:\n"
                "    def __init__(self, auth): self.auth = auth\n"
                "    def pull_reactions(self, cands):\n"
                f"        open({str(capture_path)!r}, 'w', encoding='utf-8').write(json.dumps(list(cands)))\n"
                "        return []\n",
                encoding="utf-8",
            )
            (stub_dir / "larkx" / "storage.py").write_text(
                "class Storage:\n"
                "    def save_reaction(self, *a, **kw): return False\n",
                encoding="utf-8",
            )

            env = dict(**__import__("os").environ)
            env["PYTHONPATH"] = str(stub_dir)
            payload = {
                "db_path": str(db_path),
                "lookback_secs": 3600,
                "max_messages": 30,
                "ignore_chat_ids": [],
                "bot_numeric_ids": [self.bot_uid],
                "owner_dm_chat_ids": [self.owner_dm_chat],
                "watch_chat_ids": [direct_chat],
                "mention_names": ["OwnerName"],
                "dry_run": True,
            }
            proc = subprocess.run(
                [sys.executable, "-c", larkx_watch.SYNC_REACTIONS_LARKX_PY],
                input=json.dumps(payload),
                capture_output=True,
                text=True,
                env=env,
                timeout=15,
            )
            self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr}\nstdout={proc.stdout}")
            res = json.loads(proc.stdout.strip().splitlines()[-1])
            self.assertTrue(res["ok"])
            self.assertEqual(res["api_calls"], 1)
            self.assertEqual(res["primary_checked"], 30)
            self.assertEqual(res["secondary_checked"], 10)
            self.assertEqual(res["checked_messages"], 40)

            captured = json.loads(capture_path.read_text(encoding="utf-8"))
            self.assertEqual(len(captured), 40)
            self.assertEqual(set(captured[:30]), set(expected_primary))
            self.assertEqual(captured[30:], [f"m_col_{j:02d}" for j in range(20, 10, -1)])

    def test_fetch_active_reactions_map_chunks_over_500_msg_ids(self) -> None:
        now = int(time.time())
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "messages.db"
            _create_test_db(db_path)
            con = sqlite3.connect(str(db_path))
            con.row_factory = sqlite3.Row
            all_ids = [f"m_chunk_{i:04d}" for i in range(1200)]
            con.execute(
                """
                INSERT INTO message_reactions (id, msg_id, chat_id, chat_name, chat_type, emoji_type,
                    operator_id, operator_name, action, action_time, nano_time, source)
                VALUES
                    (1, 'm_chunk_0000', 'c1', 'Group', 2, 'OK', ?, 'OwnerName', 'add', ?, ?, 'ws'),
                    (2, 'm_chunk_0505', 'c1', 'Group', 2, 'DONE', ?, 'Bob', 'add', ?, ?, 'ws'),
                    (3, 'm_chunk_0600', 'c1', 'Group', 2, 'OK', ?, 'OwnerName', 'add', ?, ?, 'ws'),
                    (4, 'm_chunk_0600', 'c1', 'Group', 2, 'OK', ?, 'OwnerName', 'remove', ?, ?, 'ws'),
                    (5, 'm_chunk_1199', 'c1', 'Group', 2, 'THUMBSUP', ?, 'OwnerName', 'add', ?, ?, 'ws')
                """,
                (
                    self.my_uid, now - 50, (now - 50) * 1_000_000_000,
                    self.colleague_uid, now - 40, (now - 40) * 1_000_000_000,
                    self.my_uid, now - 30, (now - 30) * 1_000_000_000,
                    self.my_uid, now - 20, (now - 20) * 1_000_000_000,
                    self.my_uid, now - 10, (now - 10) * 1_000_000_000,
                ),
            )
            con.commit()

            rmap_all = larkx_watch.fetch_active_reactions_map(con, all_ids)
            self.assertEqual(set(rmap_all.keys()), {"m_chunk_0000", "m_chunk_0505", "m_chunk_1199"})
            self.assertEqual(rmap_all["m_chunk_0000"][0]["emoji_type"], "OK")
            self.assertEqual(rmap_all["m_chunk_0505"][0]["emoji_type"], "DONE")
            self.assertEqual(rmap_all["m_chunk_1199"][0]["emoji_type"], "THUMBSUP")

            rmap_owner = larkx_watch.fetch_active_reactions_map(con, all_ids, operator_id=self.my_uid)
            self.assertEqual(set(rmap_owner.keys()), {"m_chunk_0000", "m_chunk_1199"})
            con.close()

    def test_owner_guard_uses_unified_decision_gate_emojis_with_fallback(self) -> None:
        now = int(time.time())
        direct_chat = "1000000000000000030"
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "messages.db"
            _create_test_db(db_path)
            con = sqlite3.connect(str(db_path))
            con.execute(
                """
                INSERT INTO messages (id, msg_id, chat_id, chat_name, chat_type, scope, anchor, root_id,
                    sender_id, sender_name, msg_type, msg_type_name, content, position, create_time, direction)
                VALUES (1, 'm_custom', ?, 'Direct Support Group', 2, 'chat', '', '',
                        ?, 'Bob', 4, 'TEXT', '测试自定义表情', 1, ?, 'in')
                """,
                (direct_chat, self.colleague_uid, now - 30),
            )
            con.execute(
                """
                INSERT INTO message_reactions (id, msg_id, chat_id, chat_name, chat_type, emoji_type,
                    operator_id, operator_name, action, action_time, nano_time, source)
                VALUES (1, 'm_custom', ?, 'Direct Support Group', 2, 'CUSTOM_ACK',
                        ?, 'OwnerName', 'add', ?, ?, 'ws')
                """,
                (direct_chat, self.my_uid, now - 10, (now - 10) * 1_000_000_000),
            )
            con.commit()
            con.close()

            env_cfg = mock.MagicMock(db_path=db_path)
            env_cfg.my_user_id.return_value = self.my_uid

            custom_cfg = {"reaction_watch": {"owner_colleague_emojis": ["CUSTOM_ACK"]}}
            g_custom = larkx_watch._check_owner_live_chat_guard(
                env_cfg,
                chat_id=direct_chat,
                quote_id="m_custom",
                effective_root_id="m_custom",
                reply_in_thread=True,
                live_guard_secs=180,
                reply_to_msg_id="m_custom",
                gate_cfg=custom_cfg,
            )
            self.assertIsNotNone(g_custom)
            self.assertEqual(g_custom["owner_messages"][0]["snippet"], "[表情: CUSTOM_ACK]")

            with mock.patch.object(decision_gate, "get_reaction_watch_config", side_effect=RuntimeError("boom")):
                fb = larkx_watch._get_owner_guard_reaction_emojis()
                self.assertEqual(fb, larkx_watch.OWNER_GUARD_REACTION_EMOJIS)


if __name__ == "__main__":
    unittest.main()
