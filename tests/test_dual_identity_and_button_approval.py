#!/usr/bin/env python3
"""Comprehensive tests for dual-identity routing (Send Identity × Approval Policy × Execution Channel)
and strict button-only approval mode (`permissions.approval_mode = 'card_button_only'`).
"""

from __future__ import annotations

import io
import json
import sqlite3
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import bot_p2p_watcher  # noqa: E402
import card_action_handler  # noqa: E402
import decision_gate  # noqa: E402
import feishu_inbox_daemon  # noqa: E402
import feishu_reply  # noqa: E402
import identity_policy  # noqa: E402
import larkx_watch  # noqa: E402
import router_state  # noqa: E402
import setup as setup_mod  # noqa: E402


def _init_messages_db(db_path: Path, rows: list[tuple]) -> None:
    con = sqlite3.connect(str(db_path))
    try:
        con.execute(
            """
            CREATE TABLE messages (
                id INTEGER PRIMARY KEY,
                msg_id TEXT,
                chat_id TEXT,
                chat_name TEXT,
                chat_type INTEGER,
                scope TEXT,
                position INTEGER,
                root_id TEXT,
                parent_id TEXT,
                anchor TEXT,
                sender_id TEXT,
                sender_name TEXT,
                msg_type INTEGER,
                msg_type_name TEXT,
                content TEXT,
                create_time INTEGER,
                direction TEXT
            )
            """
        )
        con.executemany(
            """
            INSERT INTO messages (
                id, msg_id, chat_id, chat_name, chat_type, scope, position,
                root_id, parent_id, anchor, sender_id, sender_name,
                msg_type, msg_type_name, content, create_time, direction
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        con.commit()
    finally:
        con.close()


class TestDualIdentityRoutingAndButtonApproval(unittest.TestCase):
    def _dual_identity_cfg(
        self,
        *,
        td_path: Path,
        group_id: str = "7200000000000000001",
        group_oc: str = "oc_group_dual_001",
        approval_mode: str = "standard",
        both_precedence: str = "user",
        allow_bot_fallback: bool = False,
        bot_policy: str = "auto_reply",
        bot_target_thread: str = "mcp:bot-assistant-thread",
        bot_lane: str = "",
        chat_overrides: dict | None = None,
    ) -> dict:
        return {
            "listener": {
                "owner_name": "Alex",
                "mention_names": ["Alex", "小明"],
            },
            "owner_bot_dm": {
                "chat_ids": ["7000000000000000001"],
                "oc_chat_id": "oc_owner_dm_001",
                "owner_open_id": "ou_owner_001",
                "bot_name": "AvatarBot",
            },
            "bot_identity": {
                "bot_name": "AvatarBot",
                "bot_numeric_id": "9990001",
                "mention_names": ["AvatarBot"],
                "auto_reply_as_bot_on_mention": True,
                "auto_reply_as_bot_in_bot_topics": True,
                "group_oc_chat_ids": {group_id: group_oc},
            },
            "interactive_cards": {
                "callback_bus_enabled": True,
                "authorized_open_ids": ["ou_owner_001"],
            },
            "chat_thread_bindings": {
                group_id: {
                    "thread_id": "mcp:personal-master",
                    "project_id": "proj-personal",
                    "chat_name": "双身份研发群",
                }
            },
            "permissions": {
                "auto_reply_feishu": False,
                "reply_flow": "confirm_before_send",
                "approval_mode": approval_mode,
                "approval_tokens_file": str(td_path / "approval-tokens.json"),
                "auto_reply_allowlist_chat_ids": [],
                "live_chat_guard": {"enabled": False},
                "identity_routing": {
                    "enabled": True,
                    "both_mentions_precedence": both_precedence,
                    "allow_bot_fallback_to_user": allow_bot_fallback,
                    "isolate_bot_topic_bindings": True,
                    "identities": {
                        "user": {
                            "approval_policy": "confirm_before_send",
                            "auto_reply_allowlist_chat_ids": [],
                            "execution_channel": "personal",
                        },
                        "bot": {
                            "approval_policy": bot_policy,
                            "auto_reply_allowlist_chat_ids": [],
                            "execution_channel": "bot_assistant",
                            "lane": bot_lane,
                            "target_thread_id": bot_target_thread,
                            "target_project_id": "proj-bot",
                            "chat_overrides": chat_overrides or {},
                        },
                    },
                },
            },
            "pmo_collaboration": {
                "dispatch_log_file": str(td_path / "dispatch.jsonl"),
            },
        }

    def test_example_config_keeps_fail_closed_defaults(self) -> None:
        cfg_path = REPO_ROOT / "config" / "feishu-inbox-config.example.json"
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        perms = cfg["permissions"]
        self.assertEqual(perms["approval_mode"], "standard")
        ir = perms["identity_routing"]
        self.assertIs(ir["enabled"], False)
        self.assertEqual(ir["both_mentions_precedence"], "user")
        self.assertIs(ir["allow_bot_fallback_to_user"], False)
        self.assertIs(ir["isolate_bot_topic_bindings"], True)
        self.assertEqual(ir["identities"]["user"]["approval_policy"], "confirm_before_send")
        self.assertEqual(ir["identities"]["bot"]["approval_policy"], "confirm_before_send")

    def test_same_group_decoupled_identity_permissions_and_chat_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            group_id = "7200000000000000001"
            other_group = "7200000000000000002"
            cfg = self._dual_identity_cfg(
                td_path=td_path,
                group_id=group_id,
                bot_policy="auto_reply",
                chat_overrides={other_group: {"approval_policy": "confirm_before_send"}},
            )
            # Even if legacy global auto_reply_feishu is true, explicit identity_routing user policy still holds
            cfg["permissions"]["auto_reply_feishu"] = True
            cfg["permissions"]["auto_reply_allowlist_chat_ids"] = [group_id]

            u_ok, u_reason = identity_policy.is_auto_reply_allowed(cfg, group_id, identity="user")
            b_ok, b_reason = identity_policy.is_auto_reply_allowed(cfg, group_id, identity="bot")
            b_ov_ok, b_ov_reason = identity_policy.is_auto_reply_allowed(cfg, other_group, identity="bot")

            self.assertFalse(u_ok)
            self.assertEqual(u_reason, "identity_user_confirm_before_send")
            self.assertTrue(b_ok)
            self.assertEqual(b_reason, "identity_bot_auto_reply")
            self.assertFalse(b_ov_ok)
            self.assertEqual(b_ov_reason, "identity_bot_chat_override_confirm")

    def test_simultaneous_owner_and_bot_mention_precedence_across_gate_router_and_reply(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            group_id = "7200000000000000001"
            cfg = self._dual_identity_cfg(td_path=td_path, group_id=group_id)
            db_path = td_path / "messages.db"
            _init_messages_db(
                db_path,
                [
                    (1, "m_owner", group_id, "双身份研发群", 2, "chat", 1, "", "", "", "u_col", "Alice", 1, "TEXT", "@小明 这个问题怎么看", 1766654000, "in"),
                    (2, "m_bot", group_id, "双身份研发群", 2, "chat", 2, "", "", "", "u_col", "Alice", 1, "TEXT", "@AvatarBot 查下文档", 1766654005, "in"),
                    (3, "m_both", group_id, "双身份研发群", 2, "chat", 3, "", "", "", "u_col", "Alice", 1, "TEXT", "@小明 @AvatarBot 一起确认下方案", 1766654010, "in"),
                ],
            )

            # 1. decision_gate: simultaneous @Owner + @Bot prioritizes owner (not inbound_bot_summon)
            # Remove chat_thread_bindings briefly to exercise Layer 1D mention branch directly
            cfg_unb = json.loads(json.dumps(cfg))
            cfg_unb["chat_thread_bindings"] = {}
            cfg_unb["decision_gate"] = {"enabled": False, "log_file": str(td_path / "gate.log")}
            cfg_unb_path = td_path / "cfg_unb.json"
            cfg_unb_path.write_text(json.dumps(cfg_unb, ensure_ascii=False), encoding="utf-8")
            dec_both = decision_gate.evaluate_row(
                {
                    "id": 3,
                    "msg_id": "m_both",
                    "chat_id": group_id,
                    "chat_name": "双身份研发群",
                    "chat_type": 2,
                    "sender_id": "u_col",
                    "sender_name": "Alice",
                    "msg_type_name": "TEXT",
                    "content": "@小明 @AvatarBot 一起确认下方案",
                    "create_time": 0,
                },
                db_path,
                config_path=cfg_unb_path,
            )
            self.assertEqual(dec_both["action"], "WAKE")
            self.assertEqual(dec_both["category"], "inbound_owner_priority_mention")
            self.assertEqual(dec_both["mention_target"], "both")
            self.assertEqual(dec_both["preferred_identity"], "user")

            # 2. router_state._enrich_events: same group splits @Owner, @Bot, and @Both accurately
            events = [
                {"id": 1, "msg_id": "m_owner", "chat_id": group_id, "chat_name": "双身份研发群", "chat_type": "GROUP", "sender_name": "Alice", "content": "@小明 这个问题怎么看", "root_id": "m_owner"},
                {"id": 2, "msg_id": "m_bot", "chat_id": group_id, "chat_name": "双身份研发群", "chat_type": "GROUP", "sender_name": "Alice", "content": "@AvatarBot 查下文档", "root_id": "m_bot"},
                {"id": 3, "msg_id": "m_both", "chat_id": group_id, "chat_name": "双身份研发群", "chat_type": "GROUP", "sender_name": "Alice", "content": "@小明 @AvatarBot 一起确认下方案", "root_id": "m_both"},
            ]
            env_stub = mock.MagicMock()
            env_stub.db_path = db_path
            with (
                mock.patch.object(router_state, "BINDINGS_FILE", td_path / "bindings.json"),
                mock.patch.object(router_state.larkx_watch, "EnvConfig", return_value=env_stub),
            ):
                enriched = router_state._enrich_events(events, cfg)

            ev_owner, ev_bot, ev_both = enriched
            # @Owner -> user, personal channel, personal master, confirm required
            self.assertEqual(ev_owner["reply_identity"], "user")
            self.assertEqual(ev_owner["mention_target"], "owner")
            self.assertEqual(ev_owner["execution_channel"], "personal")
            self.assertFalse(ev_owner["auto_reply_allowed"])
            self.assertEqual(ev_owner["bound"]["thread_id"], "mcp:personal-master")
            self.assertEqual(ev_owner["binding_key"], f"topic:{group_id}:m_owner")

            # @Bot -> bot, bot_assistant channel, dedicated bot thread, auto_reply allowed, isolated topic binding
            self.assertEqual(ev_bot["reply_identity"], "bot")
            self.assertEqual(ev_bot["mention_target"], "bot")
            self.assertTrue(ev_bot["bot_summon"])
            self.assertEqual(ev_bot["execution_channel"], "bot_assistant")
            self.assertTrue(ev_bot["auto_reply_allowed"])
            self.assertEqual(ev_bot["bound"]["thread_id"], "mcp:bot-assistant-thread")
            self.assertEqual(ev_bot["bound"]["source"], "identity_channel")
            self.assertEqual(ev_bot["binding_key"], f"topic:bot:{group_id}:m_bot")

            # @Owner + @Bot -> user wins! personal channel, personal master, confirm required
            self.assertEqual(ev_both["reply_identity"], "user")
            self.assertEqual(ev_both["mention_target"], "both")
            self.assertFalse(ev_both["bot_summon"])
            self.assertEqual(ev_both["execution_channel"], "personal")
            self.assertFalse(ev_both["auto_reply_allowed"])
            self.assertEqual(ev_both["bound"]["thread_id"], "mcp:personal-master")

            # 3. feishu_reply._resolve_group_bot_reply: @Both does NOT resolve to bot; @Bot DOES resolve to bot
            resolved_both = {"root": "m_both", "quote": "m_both", "at": [], "chat_type": 2, "chat_name": "双身份研发群", "mode": "group_topic"}
            self.assertIsNone(
                feishu_reply._resolve_group_bot_reply(
                    cfg_data=cfg, db_path=db_path, chat_id=group_id, reply_to="m_both", resolved=resolved_both, as_mode="auto"
                )
            )
            resolved_bot = {"root": "m_bot", "quote": "m_bot", "at": [], "chat_type": 2, "chat_name": "双身份研发群", "mode": "group_topic"}
            bt = feishu_reply._resolve_group_bot_reply(
                cfg_data=cfg, db_path=db_path, chat_id=group_id, reply_to="m_bot", resolved=resolved_bot, as_mode="auto"
            )
            self.assertIsNotNone(bt)
            self.assertEqual(bt["reason"], "reply_to_bot_mention")

    def test_feishu_reply_same_group_allows_bot_auto_and_blocks_user_and_both(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            group_id = "7200000000000000001"
            cfg = self._dual_identity_cfg(td_path=td_path, group_id=group_id)
            cfg_path = td_path / "config.json"
            cfg_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
            db_path = td_path / "messages.db"
            _init_messages_db(
                db_path,
                [
                    (1, "m_owner", group_id, "双身份研发群", 2, "chat", 1, "", "", "", "u_col", "Alice", 1, "TEXT", "@小明 帮我看看", 1766654000, "in"),
                    (2, "m_bot", group_id, "双身份研发群", 2, "chat", 2, "", "", "", "u_col", "Alice", 1, "TEXT", "@AvatarBot 查下文档", 1766654005, "in"),
                    (3, "m_both", group_id, "双身份研发群", 2, "chat", 3, "", "", "", "u_col", "Alice", 1, "TEXT", "@小明 @AvatarBot 请确认", 1766654010, "in"),
                ],
            )
            env_stub = mock.MagicMock()
            env_stub.db_path = db_path
            env_stub.my_user_id.return_value = "u_owner"

            def _run_reply(reply_to: str, extra_args: list[str] | None = None):
                argv = [
                    "feishu_reply.py",
                    "--chat-id", group_id,
                    "--reply-to", reply_to,
                    "--text", "测试回复内容",
                    "--config", str(cfg_path),
                    "--no-log",
                    "--execute",
                    *(extra_args or []),
                ]
                out_buf, err_buf = io.StringIO(), io.StringIO()
                fake_proc = mock.MagicMock(returncode=0, stdout='{"data":{"message_id":"om_bot_sent_1"}}', stderr="")
                with (
                    mock.patch.object(sys, "argv", argv),
                    mock.patch.object(feishu_reply.larkx_watch, "EnvConfig", return_value=env_stub),
                    mock.patch.object(feishu_reply, "_resolve_om_message_id", return_value="om_target_bot_1"),
                    mock.patch("subprocess.run", return_value=fake_proc) as mock_sub,
                    redirect_stdout(out_buf),
                    redirect_stderr(err_buf),
                ):
                    rc = feishu_reply.main()
                return rc, out_buf.getvalue(), err_buf.getvalue(), mock_sub

            # @Owner -> blocked (exit 3), no subprocess called
            rc_u, out_u, _, sub_u = _run_reply("m_owner")
            self.assertEqual(rc_u, 3)
            sub_u.assert_not_called()
            p_u = json.loads(out_u)
            self.assertEqual(p_u["aborted"], "confirmation_required")
            self.assertEqual(p_u["identity"], "user")

            # @Owner + @Bot -> blocked (exit 3, user priority!), no subprocess called
            rc_both, out_both, _, sub_both = _run_reply("m_both")
            self.assertEqual(rc_both, 3)
            sub_both.assert_not_called()
            p_both = json.loads(out_both)
            self.assertEqual(p_both["aborted"], "confirmation_required")
            self.assertEqual(p_both["identity"], "user")

            # @Bot -> allowed automatically! executes via lark-cli --as bot
            rc_b, out_b, _, sub_b = _run_reply("m_bot")
            self.assertEqual(rc_b, 0)
            sub_b.assert_called_once()
            p_b = json.loads(out_b)
            self.assertTrue(p_b["ok"])
            self.assertEqual(p_b["identity"], "bot")

    def test_bot_unresolved_om_id_never_silently_falls_back_to_user(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            group_id = "7200000000000000001"
            cfg = self._dual_identity_cfg(td_path=td_path, group_id=group_id, allow_bot_fallback=False)
            cfg_path = td_path / "config.json"
            cfg_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
            db_path = td_path / "messages.db"
            _init_messages_db(
                db_path,
                [(2, "m_bot", group_id, "双身份研发群", 2, "chat", 2, "", "", "", "u_col", "Alice", 1, "TEXT", "@AvatarBot 查下文档", 1766654005, "in")],
            )
            env_stub = mock.MagicMock()
            env_stub.db_path = db_path
            env_stub.my_user_id.return_value = "u_owner"

            argv = [
                "feishu_reply.py", "--chat-id", group_id, "--reply-to", "m_bot",
                "--text", "机器人回复", "--config", str(cfg_path), "--no-log", "--execute",
            ]
            out_buf, err_buf = io.StringIO(), io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv),
                mock.patch.object(feishu_reply.larkx_watch, "EnvConfig", return_value=env_stub),
                mock.patch.object(feishu_reply, "_resolve_om_message_id", return_value=""),
                mock.patch("subprocess.run") as mock_sub,
                redirect_stdout(out_buf),
                redirect_stderr(err_buf),
            ):
                rc = feishu_reply.main()
            self.assertEqual(rc, 1)
            mock_sub.assert_not_called()
            self.assertIn("OM_MESSAGE_ID_UNRESOLVED_NO_USER_FALLBACK", err_buf.getvalue())

            # Even when allow_bot_fallback_to_user=True, falling back to user still hits user confirmation gate (exit 3)!
            cfg["permissions"]["identity_routing"]["allow_bot_fallback_to_user"] = True
            cfg_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
            out_buf2, err_buf2 = io.StringIO(), io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv),
                mock.patch.object(feishu_reply.larkx_watch, "EnvConfig", return_value=env_stub),
                mock.patch.object(feishu_reply, "_resolve_om_message_id", return_value=""),
                mock.patch("subprocess.run") as mock_sub2,
                redirect_stdout(out_buf2),
                redirect_stderr(err_buf2),
            ):
                rc2 = feishu_reply.main()
            self.assertEqual(rc2, 3)
            mock_sub2.assert_not_called()
            self.assertEqual(json.loads(out_buf2.getvalue())["identity"], "user")

    def test_daemon_lane_and_topic_binding_isolation_in_same_group(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            group_id = "7200000000000000001"
            cfg = self._dual_identity_cfg(
                td_path=td_path, group_id=group_id, bot_lane="bot_direct"
            )
            lanes = {
                "main_inbox": {"name": "main_inbox"},
                "personal_direct": {"name": "personal_direct"},
                "bot_direct": {"name": "bot_direct"},
                "topic_direct": {"name": "topic_direct"},
            }
            chat_to_lane = {group_id: "personal_direct"}

            ev_owner = {"chat_id": group_id, "chat_type": "GROUP", "msg_id": "m1", "root_id": "m1", "content": "@小明 查下状态"}
            ev_bot = {"chat_id": group_id, "chat_type": "GROUP", "msg_id": "m2", "root_id": "m2", "content": "@AvatarBot 查下文档"}
            ev_both = {"chat_id": group_id, "chat_type": "GROUP", "msg_id": "m3", "root_id": "m3", "content": "@小明 @AvatarBot 确认下"}

            lane_owner = feishu_inbox_daemon._select_lane_for_event(ev_owner, lanes, chat_to_lane, [], gate_cfg=cfg)
            lane_bot = feishu_inbox_daemon._select_lane_for_event(ev_bot, lanes, chat_to_lane, [], gate_cfg=cfg)
            lane_both = feishu_inbox_daemon._select_lane_for_event(ev_both, lanes, chat_to_lane, [], gate_cfg=cfg)

            self.assertEqual(lane_owner, "personal_direct")
            self.assertEqual(lane_bot, "bot_direct")
            self.assertEqual(lane_both, "personal_direct")

    def test_strict_card_button_only_blocks_text_and_emoji_shortcuts(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg = self._dual_identity_cfg(td_path=td_path, approval_mode="card_button_only")
            dlog = td_path / "dispatch.jsonl"
            dlog.write_text(
                json.dumps(
                    {
                        "ts": "2026-12-25T17:00:00",
                        "chat_id": "7000000000000000001",
                        "sent_msg_id": "om_card_99",
                        "source_thread": "mcp:worker-1",
                        "mode": "owner_bot_dm",
                        "summary": "回复草稿确认",
                    },
                    ensure_ascii=False,
                )
                + "\n",
                encoding="utf-8",
            )

            # 1. Text short-confirm ("发吧") MUST be disabled under card_button_only
            short_hit = router_state.resolve_short_confirm_target(
                {
                    "event_kind": "message",
                    "chat_id": "7000000000000000001",
                    "msg_id": "m_confirm_text",
                    "content": "发吧",
                    "time": "2026-12-25 17:00:20",
                    "has_media": False,
                },
                cfg,
                dispatch_log_path=dlog,
            )
            self.assertIsNone(short_hit)

            # 2. Emoji approval (OK on bot card in owner_bot_dm) MUST be ignored under card_button_only
            db_path = td_path / "messages.db"
            _init_messages_db(db_path, [])
            cfg["decision_gate"] = {"log_file": str(td_path / "gate.log")}
            dec_react = decision_gate.evaluate_reaction_row(
                {
                    "id": 10,
                    "msg_id": "m_card_1",
                    "chat_id": "7000000000000000001",
                    "chat_name": "AvatarBot",
                    "chat_type": 1,
                    "action": "add",
                    "emoji_type": "OK",
                    "operator_id": "u_owner",
                    "operator_name": "Alex",
                    "target_sender_id": "9990001",
                    "target_sender_name": "AvatarBot",
                    "target_direction": "in",
                    "action_time": 0,
                },
                db_path,
                cfg=cfg,
                my_uid="u_owner",
            )
            self.assertEqual(dec_react["action"], "IGNORE")
            self.assertEqual(dec_react["category"], "reaction_button_only_mode")

    def test_strict_card_button_only_end_to_end_token_lifecycle_and_replay_protection(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            group_id = "7200000000000000001"
            cfg = self._dual_identity_cfg(td_path=td_path, group_id=group_id, approval_mode="card_button_only")
            cfg_path = td_path / "config.json"
            cfg_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")

            # Step 1: Verify card button embeds target scope metadata
            card_raw = feishu_reply._build_bot_card_json(
                "拟回复草稿内容",
                "回复草稿确认",
                source_thread="mcp:worker-strict",
                actions_raw="确认发送=approve_reply|primary,暂缓=defer|default",
                chat_id="7000000000000000001",
                target_chat_id=group_id,
                target_reply_to="m_owner_1",
                target_identity="user",
            )
            card_obj = json.loads(card_raw)
            btn_val = card_obj["body"]["elements"][-2]["columns"][0]["elements"][0]["behaviors"][0]["value"]
            self.assertEqual(btn_val["target_chat_id"], group_id)
            self.assertEqual(btn_val["target_reply_to"], "m_owner_1")
            self.assertEqual(btn_val["target_identity"], "user")

            # Step 2: Reject/defer click MUST NOT mint an approval token
            dispatched: list[str] = []
            res_defer = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev_defer_1",
                    "operator": {"open_id": "ou_owner_001"},
                    "action": {
                        "value": {
                            "action": "defer",
                            "label": "暂缓",
                            "source_thread": "mcp:worker-strict",
                            "chat_id": "7000000000000000001",
                        }
                    },
                    "context": {"open_message_id": "om_card_1", "open_chat_id": "oc_owner_dm_001"},
                },
                cfg,
                send_fn=lambda tid, body: (dispatched.append(body) or True, {"runId": "r1"}, ""),
                update_card_fn=lambda *a: (True, "mock"),
            )
            self.assertTrue(res_defer["ok"])
            self.assertNotIn("approval_token", res_defer)

            # Step 3: Authorized approve_reply button click mints a scoped single-use approval token
            res_approve = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev_approve_1",
                    "operator": {"open_id": "ou_owner_001"},
                    "action": {"value": btn_val},
                    "context": {"open_message_id": "om_card_1", "open_chat_id": "oc_owner_dm_001"},
                },
                cfg,
                send_fn=lambda tid, body: (dispatched.append(body) or True, {"runId": "r2"}, ""),
                update_card_fn=lambda *a: (True, "mock"),
            )
            self.assertTrue(res_approve["ok"])
            tok = res_approve.get("approval_token", "")
            self.assertTrue(tok.startswith("apr_"))
            self.assertIn(f"--approval-token {tok}", dispatched[-1])

            # Step 4: Sending with --confirmed WITHOUT --approval-token is blocked (exit 3)
            out_buf = io.StringIO()
            with redirect_stdout(out_buf), redirect_stderr(io.StringIO()):
                rc_missing = feishu_reply._enforce_reply_confirmation_gate(
                    cfg, group_id, execute=True, confirmed=True, identity="user", source_thread="mcp:worker-strict", reply_to="m_owner_1"
                )
            self.assertEqual(rc_missing, 3)
            self.assertEqual(json.loads(out_buf.getvalue())["aborted"], "button_approval_required")
            self.assertEqual(json.loads(out_buf.getvalue())["reason"], "missing_approval_token")

            # Step 5: Scope mismatch (wrong or omitted chat_id/identity/thread/reply_to) is blocked
            for kwargs, expected_reason in [
                ({"chat_id": "7200000000000000099", "identity": "user", "source_thread": "mcp:worker-strict", "reply_to": "m_owner_1"}, "approval_token_chat_mismatch"),
                ({"chat_id": group_id, "identity": "bot", "source_thread": "mcp:worker-strict", "reply_to": "m_owner_1"}, "approval_token_identity_mismatch"),
                ({"chat_id": group_id, "identity": "user", "source_thread": "mcp:other-worker", "reply_to": "m_owner_1"}, "approval_token_thread_mismatch"),
                ({"chat_id": group_id, "identity": "user", "source_thread": "", "reply_to": "m_owner_1"}, "approval_token_thread_mismatch"),
                ({"chat_id": group_id, "identity": "user", "source_thread": "mcp:worker-strict", "reply_to": "m_other"}, "approval_token_reply_to_mismatch"),
                ({"chat_id": group_id, "identity": "user", "source_thread": "mcp:worker-strict", "reply_to": ""}, "approval_token_reply_to_mismatch"),
            ]:
                ok, reason, _ = identity_policy.verify_approval_token(cfg, tok, **kwargs)
                self.assertFalse(ok)
                self.assertEqual(reason, expected_reason)

            # Step 6: larkx_watch._check_send_confirmation_policy claims, fails-then-releases on retry, then consumes permanently
            claim_1: dict = {}
            blk_missing = larkx_watch._check_send_confirmation_policy(
                group_id, config_path=str(cfg_path), confirmed=True
            )
            self.assertIsNotNone(blk_missing)
            self.assertEqual(blk_missing["aborted"], "button_approval_required")

            blk_ok = larkx_watch._check_send_confirmation_policy(
                group_id,
                config_path=str(cfg_path),
                confirmed=True,
                approval_token=tok,
                source_thread="mcp:worker-strict",
                reply_to="m_owner_1",
                claim_token=True,
                _claim_out=claim_1,
            )
            self.assertIsNone(blk_ok)
            self.assertEqual(claim_1["token"], tok)

            # Simulate 502 failure -> release claim so immediate retry can proceed
            identity_policy.finalize_approval_token(cfg, tok, claim_id=claim_1["claim_id"], release=True)

            # Retry claim succeeds & marks permanently used
            claim_2: dict = {}
            blk_retry = larkx_watch._check_send_confirmation_policy(
                group_id,
                config_path=str(cfg_path),
                confirmed=True,
                approval_token=tok,
                source_thread="mcp:worker-strict",
                reply_to="m_owner_1",
                claim_token=True,
                _claim_out=claim_2,
            )
            self.assertIsNone(blk_retry)
            identity_policy.finalize_approval_token(cfg, tok, claim_id=claim_2["claim_id"], mark_used=True)

            # Step 7: Replay of the spent token is strictly rejected!
            blk_replay = larkx_watch._check_send_confirmation_policy(
                group_id,
                config_path=str(cfg_path),
                confirmed=True,
                approval_token=tok,
                source_thread="mcp:worker-strict",
                reply_to="m_owner_1",
            )
            self.assertIsNotNone(blk_replay)
            self.assertEqual(blk_replay["aborted"], "button_approval_required")
            self.assertEqual(blk_replay["reason"], "approval_token_already_used")

    def test_bot_p2p_watcher_honors_bot_identity_policy_and_button_only_hints(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg_bot_auto = self._dual_identity_cfg(td_path=td_path, bot_policy="auto_reply")
            ev_auto = bot_p2p_watcher.build_colleague_bot_p2p_event(
                {
                    "message_id": "om_col_1",
                    "chat_id": "oc_col_p2p_1",
                    "sender_open_id": "ou_col_1",
                    "content": "查下项目文档",
                    "message_type": "text",
                    "create_time": "1766654000000",
                },
                cfg_bot_auto,
                seq=1,
                sender_name="Alice",
            )
            self.assertTrue(ev_auto["auto_reply_allowed"])
            self.assertFalse(ev_auto["reply_confirmation_required"])
            self.assertEqual(ev_auto["execution_channel"], "bot_assistant")

            cfg_btn_only = self._dual_identity_cfg(
                td_path=td_path, bot_policy="confirm_before_send", approval_mode="card_button_only"
            )
            ev_btn = bot_p2p_watcher.build_colleague_bot_p2p_event(
                {
                    "message_id": "om_col_2",
                    "chat_id": "oc_col_p2p_1",
                    "sender_open_id": "ou_col_1",
                    "content": "帮我回复一下",
                    "message_type": "text",
                    "create_time": "1766654010000",
                },
                cfg_btn_only,
                seq=2,
                sender_name="Alice",
            )
            self.assertFalse(ev_btn["auto_reply_allowed"])
            self.assertEqual(ev_btn["approval_mode"], "card_button_only")
            self.assertIn("--approval-token", ev_btn["reply_cmd_after_confirm"])

    def test_setup_approval_mode_cli_and_doctor_diagnostics(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            argv = [
                "setup.py",
                "--non-interactive",
                "--state-dir", str(state_dir),
                "--owner-name", "Alex",
                "--approval-mode", "card_button_only",
            ]
            with mock.patch.object(sys, "argv", argv), redirect_stdout(io.StringIO()):
                rc = setup_mod.main()
            self.assertEqual(rc, 0)
            written = json.loads((state_dir / "config.json").read_text(encoding="utf-8"))
            self.assertEqual(written["permissions"]["approval_mode"], "card_button_only")
            self.assertIs(written["permissions"]["auto_reply_feishu"], False)

            doc_out = io.StringIO()
            with redirect_stdout(doc_out):
                setup_mod.run_doctor(state_dir, state_dir / "config.json", state_dir / ".env")
            self.assertIn("approval_mode=card_button_only", doc_out.getvalue())
            self.assertIn("Strict button-only approval readiness", doc_out.getvalue())

    def test_mention_prefix_collision_and_chat_id_oc_alias_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            group_id = "7200000000000000001"
            group_oc = "oc_group_dual_001"
            cfg = self._dual_identity_cfg(
                td_path=td_path,
                group_id=group_id,
                group_oc=group_oc,
                bot_policy="auto_reply",
                chat_overrides={group_id: {"approval_policy": "confirm_before_send"}},
            )
            # @AlexBot and @小明AI助手 must NOT false-match @Alex or @小明
            m_en = identity_policy.classify_mentions("@AlexBot check docs", ["Alex"], ["AlexBot"], cfg=cfg)
            self.assertEqual(m_en["mention_target"], "bot")
            self.assertFalse(m_en["has_owner_mention"])
            self.assertTrue(m_en["has_bot_mention"])

            m_zh = identity_policy.classify_mentions("@小明AI助手 查下文档", ["小明"], ["小明AI助手"], cfg=cfg)
            self.assertEqual(m_zh["mention_target"], "bot")
            self.assertFalse(m_zh["has_owner_mention"])
            self.assertTrue(m_zh["has_bot_mention"])

            m_both = identity_policy.classify_mentions("@小明 @小明AI助手 一起确认", ["小明"], ["小明AI助手"], cfg=cfg)
            self.assertEqual(m_both["mention_target"], "both")
            self.assertEqual(m_both["preferred_identity"], "user")

            # Numeric chat_id override MUST also block its mapped oc_* alias
            ok_num, reason_num = identity_policy.is_auto_reply_allowed(cfg, group_id, identity="bot")
            ok_oc, reason_oc = identity_policy.is_auto_reply_allowed(cfg, group_oc, identity="bot")
            self.assertFalse(ok_num)
            self.assertEqual(reason_num, "identity_bot_chat_override_confirm")
            self.assertFalse(ok_oc)
            self.assertEqual(reason_oc, "identity_bot_chat_override_confirm")

    def test_owner_bot_dm_and_bot_p2p_never_hijacked_by_bot_identity_channel(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg = self._dual_identity_cfg(
                td_path=td_path,
                bot_lane="bot_direct",
                bot_target_thread="mcp:bot-assistant-thread",
            )
            lanes = {
                "main_inbox": {"name": "main_inbox"},
                "bot_direct": {"name": "bot_direct"},
                "topic_direct": {"name": "topic_direct"},
            }
            ev_owner_dm = {
                "chat_id": "7000000000000000001",
                "chat_type": "P2P",
                "msg_id": "m_odm_1",
                "content": "查一下状态",
            }
            lane_odm = feishu_inbox_daemon._select_lane_for_event(ev_owner_dm, lanes, {}, [], gate_cfg=cfg)
            self.assertEqual(lane_odm, "main_inbox")
            self.assertIsNone(router_state.resolve_bound_topic_target(ev_owner_dm, cfg))

            ev_bot_p2p = {
                "event_kind": "bot_p2p_message",
                "channel": "feishu_bot_p2p",
                "chat_id": "oc_col_p2p_1",
                "chat_type": "P2P",
                "msg_id": "om_col_1",
                "content": "帮我查下资料",
            }
            lane_bp = feishu_inbox_daemon._select_lane_for_event(ev_bot_p2p, lanes, {}, [], gate_cfg=cfg)
            self.assertEqual(lane_bp, "main_inbox")
            self.assertIsNone(router_state.resolve_bound_topic_target(ev_bot_p2p, cfg))

    def test_card_button_only_blocks_unverified_root_and_open_om_and_explicit_as_bot_override(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            group_id = "7200000000000000001"
            cfg = self._dual_identity_cfg(
                td_path=td_path,
                group_id=group_id,
                approval_mode="card_button_only",
                bot_policy="auto_reply",
            )
            cfg_path = td_path / "config.json"
            cfg_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
            db_path = td_path / "messages.db"
            _init_messages_db(
                db_path,
                [(3, "m_both", group_id, "双身份研发群", 2, "chat", 3, "", "", "", "u_col", "Alice", 1, "TEXT", "@小明 @AvatarBot 一起确认", 1766654010, "in")],
            )
            env_stub = mock.MagicMock()
            env_stub.db_path = db_path
            env_stub.my_user_id.return_value = "u_owner"

            # 1. owner_bot_dm --root om_external --confirmed --execute (no token) MUST be blocked
            out1 = io.StringIO()
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "feishu_reply.py", "--chat-id", "7000000000000000001", "--root", "om_external_999",
                        "--text", "尝试注入外部话题", "--config", str(cfg_path), "--no-log", "--confirmed", "--execute",
                    ],
                ),
                mock.patch("subprocess.run") as sub1,
                redirect_stdout(out1),
                redirect_stderr(io.StringIO()),
            ):
                rc1 = feishu_reply.main()
            self.assertEqual(rc1, 3)
            sub1.assert_not_called()
            self.assertEqual(json.loads(out1.getvalue())["aborted"], "button_approval_required")

            # 2. allowlisted oc_* chat paired with unverified om_external --confirmed --execute (no token) MUST be blocked
            out2 = io.StringIO()
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "feishu_reply.py", "--chat-id", "oc_allow_bot_p2p", "--reply-to", "om_other_chat_888",
                        "--text", "尝试跨会话回复", "--config", str(cfg_path), "--no-log", "--confirmed", "--execute",
                    ],
                ),
                mock.patch("subprocess.run") as sub2,
                redirect_stdout(out2),
                redirect_stderr(io.StringIO()),
            ):
                rc2 = feishu_reply.main()
            self.assertEqual(rc2, 3)
            sub2.assert_not_called()
            self.assertEqual(json.loads(out2.getvalue())["aborted"], "button_approval_required")

            # 3. Explicit --as bot on an @Owner+@Bot message MUST still hit user confirmation gate (exit 3)
            out3 = io.StringIO()
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "feishu_reply.py", "--chat-id", group_id, "--reply-to", "m_both", "--as", "bot",
                        "--text", "尝试用 --as bot 绕过个人审批", "--config", str(cfg_path), "--no-log", "--execute",
                    ],
                ),
                mock.patch.object(feishu_reply.larkx_watch, "EnvConfig", return_value=env_stub),
                mock.patch("subprocess.run") as sub3,
                redirect_stdout(out3),
                redirect_stderr(io.StringIO()),
            ):
                rc3 = feishu_reply.main()
            self.assertEqual(rc3, 3)
            sub3.assert_not_called()
            p3 = json.loads(out3.getvalue())
            self.assertEqual(p3["aborted"], "confirmation_required")
            self.assertEqual(p3["identity"], "user")

    def test_unknown_card_button_and_double_click_do_not_mint_extra_tokens(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg = self._dual_identity_cfg(td_path=td_path, approval_mode="card_button_only")

            # Unknown/navigation button MUST NOT mint any approval token
            res_nav = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev_nav_1",
                    "operator": {"open_id": "ou_owner_001"},
                    "action": {
                        "value": {
                            "action": "view_details",
                            "label": "查看详情",
                            "source_thread": "mcp:worker-1",
                            "chat_id": "7000000000000000001",
                        }
                    },
                    "context": {"open_message_id": "om_card_nav", "open_chat_id": "oc_owner_dm_001"},
                },
                cfg,
                send_fn=lambda tid, body: (True, {"runId": "r1"}, ""),
                update_card_fn=lambda *a: (True, "mock"),
            )
            self.assertTrue(res_nav["ok"])
            self.assertNotIn("approval_token", res_nav)

            # Rapid double-click (two different event_ids on same card_message_id) mints ONLY one token
            ev_click_1 = {
                "event_id": "ev_dbl_1",
                "operator": {"open_id": "ou_owner_001"},
                "action": {
                    "value": {
                        "action": "approve_reply",
                        "label": "确认发送",
                        "source_thread": "mcp:worker-1",
                        "chat_id": "7000000000000000001",
                    }
                },
                "context": {"open_message_id": "om_card_dbl", "open_chat_id": "oc_owner_dm_001"},
            }
            ev_click_2 = json.loads(json.dumps(ev_click_1))
            ev_click_2["event_id"] = "ev_dbl_2"

            r1 = card_action_handler.handle_card_action_event(
                ev_click_1, cfg, send_fn=lambda tid, body: (True, {"runId": "r1"}, ""), update_card_fn=lambda *a: (True, "mock")
            )
            r2 = card_action_handler.handle_card_action_event(
                ev_click_2, cfg, send_fn=lambda tid, body: (True, {"runId": "r2"}, ""), update_card_fn=lambda *a: (True, "mock")
            )
            self.assertTrue(r1.get("approval_token", "").startswith("apr_"))
            self.assertNotIn("approval_token", r2)

            # External group card spoofing action.value.chat_id = owner_dm MUST NOT mint any approval token
            ev_spoof = {
                "event_id": "ev_spoof_ext_1",
                "operator": {"open_id": "ou_owner_001"},
                "action": {
                    "value": {
                        "action": "approve_reply",
                        "label": "确认发送",
                        "source_thread": "mcp:worker-1",
                        "chat_id": "7000000000000000001",
                    }
                },
                "context": {"open_message_id": "om_card_ext_group", "open_chat_id": "oc_external_group_999"},
            }
            r_spoof = card_action_handler.handle_card_action_event(
                ev_spoof, cfg, send_fn=lambda tid, body: (True, {"runId": "r3"}, ""), update_card_fn=lambda *a: (True, "mock")
            )
            self.assertTrue(r_spoof["ok"])
            self.assertNotIn("approval_token", r_spoof)

    def test_symmetric_all_turbo_and_separate_user_bot_smart_reply_masters(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            group_id = "7200000000000000001"
            cfg = {
                "master_thread_id": "mcp:global-dispatcher",
                "listener": {"owner_name": "Alex", "mention_names": ["Alex", "小明"]},
                "owner_bot_dm": {
                    "chat_ids": ["7000000000000000001"],
                    "oc_chat_id": "oc_owner_dm_001",
                    "owner_open_id": "ou_owner_001",
                    "bot_name": "AvatarBot",
                },
                "bot_identity": {
                    "bot_name": "AvatarBot",
                    "mention_names": ["AvatarBot"],
                    "group_oc_chat_ids": {group_id: "oc_group_dual_001"},
                },
                "persona": {"autonomy_mode": "turbo"},
                "permissions": {
                    "auto_reply_feishu": True,
                    "approval_mode": "standard",
                    "live_chat_guard": {"enabled": False},
                    "identity_routing": {
                        "enabled": True,
                        "both_mentions_precedence": "user",
                        "identities": {
                            "user": {
                                "autonomy_mode": "turbo",
                                "master_thread_id": "mcp:personal-smart-master",
                            },
                            "bot": {
                                "autonomy_mode": "turbo",
                                "master_thread_id": "mcp:bot-smart-master",
                            },
                        },
                    },
                },
                "pmo_collaboration": {"dispatch_log_file": str(td_path / "dispatch.jsonl")},
            }
            db_path = td_path / "messages.db"
            _init_messages_db(db_path, [])
            env_stub = mock.MagicMock()
            env_stub.db_path = db_path

            events = [
                {"id": 1, "msg_id": "m_u", "chat_id": group_id, "chat_name": "研发群", "chat_type": "GROUP", "sender_name": "Alice", "content": "@小明 同步下进度", "root_id": "m_u"},
                {"id": 2, "msg_id": "m_b", "chat_id": group_id, "chat_name": "研发群", "chat_type": "GROUP", "sender_name": "Alice", "content": "@AvatarBot 查下文档", "root_id": "m_b"},
                {"event_kind": "bot_p2p_message", "channel": "feishu_bot_p2p", "bot_p2p_id": 1, "msg_id": "om_bp_1", "chat_id": "oc_col_p2p", "chat_type": "P2P", "sender_name": "Alice", "content": "查下接口"},
            ]
            with (
                mock.patch.object(router_state, "BINDINGS_FILE", td_path / "bindings.json"),
                mock.patch.object(router_state.larkx_watch, "EnvConfig", return_value=env_stub),
            ):
                enriched = router_state._enrich_events(events, cfg)

            ev_u, ev_b, ev_bp = enriched
            # Personal @Owner -> Turbo auto_reply + dedicated personal smart-reply master
            self.assertEqual(ev_u["reply_identity"], "user")
            self.assertEqual(ev_u["autonomy_mode"], "turbo")
            self.assertTrue(ev_u["auto_reply_allowed"])
            self.assertEqual(ev_u["identity_master_thread_id"], "mcp:personal-smart-master")
            self.assertEqual(ev_u["bound"]["thread_id"], "mcp:personal-smart-master")

            # Group @Bot -> Turbo auto_reply + dedicated bot smart-reply master
            self.assertEqual(ev_b["reply_identity"], "bot")
            self.assertEqual(ev_b["autonomy_mode"], "turbo")
            self.assertTrue(ev_b["auto_reply_allowed"])
            self.assertEqual(ev_b["identity_master_thread_id"], "mcp:bot-smart-master")
            self.assertEqual(ev_b["bound"]["thread_id"], "mcp:bot-smart-master")

            # Colleague Bot P2P -> Turbo auto_reply + dedicated bot smart-reply master
            self.assertEqual(ev_bp["reply_identity"], "bot")
            self.assertEqual(ev_bp["autonomy_mode"], "turbo")
            self.assertTrue(ev_bp["auto_reply_allowed"])
            self.assertEqual(ev_bp["identity_master_thread_id"], "mcp:bot-smart-master")
            self.assertEqual(ev_bp["bound"]["thread_id"], "mcp:bot-smart-master")

            # Policy summary exposes both identities' autonomy_mode & master_thread_id
            summary = identity_policy.build_reply_policy_summary(cfg)
            self.assertEqual(summary["identity_routing"]["user_autonomy_mode"], "turbo")
            self.assertEqual(summary["identity_routing"]["bot_autonomy_mode"], "turbo")
            self.assertEqual(summary["identity_routing"]["user_master_thread_id"], "mcp:personal-smart-master")
            self.assertEqual(summary["identity_routing"]["bot_master_thread_id"], "mcp:bot-smart-master")

    def test_per_identity_approval_mode_and_setup_cli_presets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            # Preset 1: Hybrid (user=strict+card_button_only, bot=turbo+own master) via setup.py
            state_hybrid = td_path / "hybrid"
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "setup.py",
                        "--non-interactive",
                        "--state-dir", str(state_hybrid),
                        "--owner-name", "Alex",
                        "--user-autonomy-mode", "strict",
                        "--user-approval-mode", "card_button_only",
                        "--user-master-thread-id", "mcp:user-master",
                        "--bot-autonomy-mode", "turbo",
                        "--bot-master-thread-id", "mcp:bot-master",
                    ],
                ),
                redirect_stdout(io.StringIO()),
            ):
                rc1 = setup_mod.main()
            self.assertEqual(rc1, 0)
            cfg_h = json.loads((state_hybrid / "config.json").read_text(encoding="utf-8"))
            ir_h = cfg_h["permissions"]["identity_routing"]
            self.assertTrue(ir_h["enabled"])
            self.assertEqual(ir_h["identities"]["user"]["autonomy_mode"], "strict")
            self.assertEqual(ir_h["identities"]["user"]["approval_policy"], "confirm_before_send")
            self.assertEqual(ir_h["identities"]["user"]["approval_mode"], "card_button_only")
            self.assertEqual(ir_h["identities"]["user"]["master_thread_id"], "mcp:user-master")
            self.assertEqual(ir_h["identities"]["bot"]["autonomy_mode"], "turbo")
            self.assertEqual(ir_h["identities"]["bot"]["approval_policy"], "auto_reply")
            self.assertEqual(ir_h["identities"]["bot"]["master_thread_id"], "mcp:bot-master")

            # Under hybrid config (top-level approval_mode='standard'), user STILL enforces card_button_only!
            out_u = io.StringIO()
            with redirect_stdout(out_u), redirect_stderr(io.StringIO()):
                rc_u = feishu_reply._enforce_reply_confirmation_gate(
                    cfg_h, "7200000000000000001", execute=True, confirmed=True, identity="user"
                )
            self.assertEqual(rc_u, 3)
            self.assertEqual(json.loads(out_u.getvalue())["aborted"], "button_approval_required")

            # While bot is turbo auto_reply!
            rc_b = feishu_reply._enforce_reply_confirmation_gate(
                cfg_h, "7200000000000000001", execute=True, confirmed=False, identity="bot"
            )
            self.assertIsNone(rc_b)

            # Doctor reports both identities and button-only readiness
            doc_out = io.StringIO()
            with redirect_stdout(doc_out):
                setup_mod.run_doctor(state_hybrid, state_hybrid / "config.json", state_hybrid / ".env")
            self.assertIn("user=strict/confirm_before_send/card_button_only master=mcp:user-master", doc_out.getvalue())
            self.assertIn("bot=turbo/auto_reply/standard master=mcp:bot-master", doc_out.getvalue())
            self.assertIn("Strict button-only approval readiness", doc_out.getvalue())

            # Preset 2: All-Turbo with separate user & bot masters via setup.py
            state_turbo = td_path / "turbo"
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "setup.py",
                        "--non-interactive",
                        "--state-dir", str(state_turbo),
                        "--owner-name", "Alex",
                        "--autonomy-mode", "turbo",
                        "--user-master-thread-id", "mcp:alex-turbo-master",
                        "--bot-master-thread-id", "mcp:bot-turbo-master",
                    ],
                ),
                redirect_stdout(io.StringIO()),
            ):
                rc2 = setup_mod.main()
            self.assertEqual(rc2, 0)
            cfg_t = json.loads((state_turbo / "config.json").read_text(encoding="utf-8"))
            self.assertIs(cfg_t["permissions"]["auto_reply_feishu"], True)
            self.assertEqual(cfg_t["permissions"]["identity_routing"]["identities"]["user"]["autonomy_mode"], "turbo")
            self.assertEqual(cfg_t["permissions"]["identity_routing"]["identities"]["bot"]["autonomy_mode"], "turbo")
            self.assertEqual(cfg_t["permissions"]["identity_routing"]["identities"]["bot"]["master_thread_id"], "mcp:bot-turbo-master")


if __name__ == "__main__":
    unittest.main()
