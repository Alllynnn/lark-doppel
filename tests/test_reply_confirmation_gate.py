#!/usr/bin/env python3
"""Unit tests for the tightened default external-reply confirmation mode.

Verifies code, config template, setup defaults, larkx_watch send gate, feishu_reply gate,
card_action_handler round trip, router_state pull/enrich/dispatch metadata & shell safety,
bot_p2p_watcher hints, instant_ack, and fast_l0_responder all stay consistent.
"""

from __future__ import annotations

import argparse
import io
import json
import shlex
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
import fast_l0_responder  # noqa: E402
import feishu_inbox_daemon  # noqa: E402
import feishu_reply  # noqa: E402
import larkx_watch  # noqa: E402
import router_state  # noqa: E402
import setup as setup_mod  # noqa: E402


class TestDefaultReplyConfirmationPolicy(unittest.TestCase):
    def test_example_config_defaults_to_tightened_confirm_before_send(self) -> None:
        cfg_path = REPO_ROOT / "config" / "feishu-inbox-config.example.json"
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        self.assertEqual(cfg["persona"]["autonomy_mode"], "strict")
        self.assertIs(cfg["permissions"]["auto_reply_feishu"], False)
        self.assertEqual(cfg["permissions"]["reply_flow"], "confirm_before_send")
        self.assertEqual(cfg["permissions"]["auto_reply_allowlist_chat_ids"], [])
        self.assertTrue(cfg["interactive_cards"]["auto_decision_actions_enabled"])

    def test_feishu_reply_blocks_external_execute_when_disabled_or_omitted(self) -> None:
        for cfg_data in (
            {"permissions": {"auto_reply_feishu": False, "reply_flow": "confirm_before_send"}},
            {},
        ):
            with tempfile.TemporaryDirectory() as td:
                cfg_path = Path(td) / "config.json"
                cfg_path.write_text(json.dumps(cfg_data, ensure_ascii=False), encoding="utf-8")
                argv = [
                    "feishu_reply.py",
                    "--chat-id",
                    "7100000000000000001",
                    "--text",
                    "排查完毕，准备外发",
                    "--config",
                    str(cfg_path),
                    "--no-log",
                    "--execute",
                ]
                out_buf = io.StringIO()
                err_buf = io.StringIO()
                with (
                    mock.patch.object(sys, "argv", argv),
                    mock.patch("subprocess.run") as mock_subproc,
                    redirect_stdout(out_buf),
                    redirect_stderr(err_buf),
                ):
                    rc = feishu_reply.main()
                self.assertEqual(rc, 3)
                mock_subproc.assert_not_called()
                payload = json.loads(out_buf.getvalue())
                self.assertFalse(payload["ok"])
                self.assertEqual(payload["aborted"], "confirmation_required")
                self.assertEqual(payload["reason"], "confirmation_required_by_default")
                self.assertIn("--confirmed", payload["hint"])
                self.assertIn("requires human confirmation", err_buf.getvalue())

    def test_feishu_reply_blocks_colleague_bot_p2p_and_forged_card_patch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            dlog_path = td_path / "dispatch.jsonl"
            dlog_path.write_text(
                json.dumps(
                    {
                        "ts": "2026-12-25T14:00:00",
                        "chat_id": "7000000000000000001",
                        "sent_msg_id": "om_known_owner_card_1",
                        "mode": "owner_bot_dm",
                    },
                    ensure_ascii=False,
                )
                + "\n"
                + json.dumps(
                    {
                        "ts": "2026-12-25T14:01:00",
                        "chat_id": "7100000000000000002",
                        "sent_msg_id": "om_ext_card_1",
                        "mode": "bot_group_reply",
                    },
                    ensure_ascii=False,
                )
                + "\n",
                encoding="utf-8",
            )
            cfg_data = {
                "owner_bot_dm": {
                    "chat_ids": ["7000000000000000001"],
                    "oc_chat_id": "oc_owner_dm_001",
                    "owner_open_id": "ou_owner_001",
                    "bot_name": "AvatarBot",
                },
                "permissions": {"auto_reply_feishu": False},
                "pmo_collaboration": {"dispatch_log_file": str(dlog_path)},
            }
            cfg_path = td_path / "config.json"
            cfg_path.write_text(json.dumps(cfg_data, ensure_ascii=False), encoding="utf-8")

            # Colleague bot P2P (`oc_*`) blocked with exit code 3 when --execute without --confirmed
            argv_oc = [
                "feishu_reply.py",
                "--chat-id",
                "oc_colleague_dm_999",
                "--text",
                "草稿回复",
                "--config",
                str(cfg_path),
                "--no-log",
                "--execute",
            ]
            out_oc = io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv_oc),
                mock.patch("subprocess.run") as mock_subproc,
                redirect_stdout(out_oc),
                redirect_stderr(io.StringIO()),
            ):
                rc_oc = feishu_reply.main()
            self.assertEqual(rc_oc, 3)
            mock_subproc.assert_not_called()
            self.assertEqual(json.loads(out_oc.getvalue())["aborted"], "confirmation_required")

            # Forged card patch: owner DM --chat-id paired with external om_* message_id MUST be blocked!
            argv_forged_patch = [
                "feishu_reply.py",
                "--chat-id",
                "7000000000000000001",
                "--update-message-id",
                "om_ext_card_1",
                "--text",
                "试图借 owner_dm chat_id 绕过更新外部卡片",
                "--config",
                str(cfg_path),
                "--execute",
            ]
            out_forged = io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv_forged_patch),
                mock.patch("subprocess.run") as mock_subproc,
                redirect_stdout(out_forged),
                redirect_stderr(io.StringIO()),
            ):
                rc_forged = feishu_reply.main()
            self.assertEqual(rc_forged, 3)
            mock_subproc.assert_not_called()
            self.assertEqual(json.loads(out_forged.getvalue())["aborted"], "confirmation_required")

            # Genuine owner DM card patch (om_known_owner_card_1 logged under owner_bot_dm) succeeds
            ok_patch_proc = mock.Mock(returncode=0, stdout='{"code": 0}', stderr="")
            argv_owner_patch = [
                "feishu_reply.py",
                "--chat-id",
                "7000000000000000001",
                "--update-message-id",
                "om_known_owner_card_1",
                "--text",
                "进度更新",
                "--config",
                str(cfg_path),
                "--execute",
            ]
            with (
                mock.patch.object(sys, "argv", argv_owner_patch),
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"),
                mock.patch("subprocess.run", return_value=ok_patch_proc),
                redirect_stdout(io.StringIO()),
            ):
                rc_owner_patch = feishu_reply.main()
            self.assertEqual(rc_owner_patch, 0)

            # Confirmed external card patch succeeds and logs human_confirmed=True
            argv_conf_patch = [
                "feishu_reply.py",
                "--chat-id",
                "7100000000000000002",
                "--update-message-id",
                "om_ext_card_1",
                "--text",
                "主人确认后更新外部卡片",
                "--config",
                str(cfg_path),
                "--confirmed",
                "--execute",
            ]
            with (
                mock.patch.object(sys, "argv", argv_conf_patch),
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"),
                mock.patch("subprocess.run", return_value=ok_patch_proc),
                redirect_stdout(io.StringIO()),
            ):
                rc_conf_patch = feishu_reply.main()
            self.assertEqual(rc_conf_patch, 0)
            records = [json.loads(ln) for ln in dlog_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
            self.assertEqual(records[-1]["mode"], "bot_card_patch")
            self.assertTrue(records[-1].get("human_confirmed"))

    def test_owner_dm_missing_open_id_and_as_user_fail_safe(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "config.json"
            # Missing owner_open_id -> explicit OWNER_OPEN_ID_MISSING error (rc=1), not confusing rc=3
            cfg_path.write_text(
                json.dumps(
                    {
                        "owner_bot_dm": {"chat_ids": ["7000000000000000001"], "owner_open_id": ""},
                        "permissions": {"auto_reply_feishu": False},
                    }
                ),
                encoding="utf-8",
            )
            argv_missing = [
                "feishu_reply.py",
                "--chat-id",
                "7000000000000000001",
                "--text",
                "草稿确认卡",
                "--config",
                str(cfg_path),
                "--execute",
            ]
            err_buf = io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv_missing),
                mock.patch("subprocess.run") as mock_subproc,
                redirect_stdout(io.StringIO()),
                redirect_stderr(err_buf),
            ):
                rc_missing = feishu_reply.main()
            self.assertEqual(rc_missing, 1)
            mock_subproc.assert_not_called()
            self.assertEqual(json.loads(err_buf.getvalue())["error"], "OWNER_OPEN_ID_MISSING")

            # Passing --as user on owner DM fails safe (rc=3) when auto_reply_feishu=false
            cfg_path.write_text(
                json.dumps(
                    {
                        "owner_bot_dm": {"chat_ids": ["7000000000000000001"], "owner_open_id": "ou_owner_001"},
                        "permissions": {"auto_reply_feishu": False},
                    }
                ),
                encoding="utf-8",
            )
            argv_as_user = [
                "feishu_reply.py",
                "--chat-id",
                "7000000000000000001",
                "--as",
                "user",
                "--text",
                "user mode send",
                "--config",
                str(cfg_path),
                "--execute",
            ]
            out_user = io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv_as_user),
                mock.patch("subprocess.run") as mock_subproc,
                redirect_stdout(out_user),
                redirect_stderr(io.StringIO()),
            ):
                rc_user = feishu_reply.main()
            self.assertEqual(rc_user, 3)
            mock_subproc.assert_not_called()
            self.assertEqual(json.loads(out_user.getvalue())["aborted"], "confirmation_required")

    def test_feishu_reply_allows_owner_bot_dm_dry_run_confirmed_and_allowlist(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg_path = td_path / "config.json"
            dlog_path = td_path / "dispatch.jsonl"
            cfg_data = {
                "owner_bot_dm": {
                    "chat_id": "7000000000000000001",
                    "owner_open_id": "ou_owner_001",
                    "bot_name": "AvatarBot",
                },
                "permissions": {
                    "auto_reply_feishu": False,
                    "reply_flow": "confirm_before_send",
                    "auto_reply_allowlist_chat_ids": ["7200000000000000009"],
                },
                "pmo_collaboration": {"dispatch_log_file": str(dlog_path)},
            }
            cfg_path.write_text(json.dumps(cfg_data, ensure_ascii=False), encoding="utf-8")

            # 1. Owner Bot DM (configured via singular `chat_id`) is ALWAYS allowed
            ok_bot_proc = mock.Mock(
                returncode=0,
                stdout='{"code": 0, "data": {"message_id": "om_dm_draft_1"}}',
                stderr="",
            )
            argv_owner = [
                "feishu_reply.py",
                "--chat-id",
                "7000000000000000001",
                "--title",
                "回复草稿确认",
                "--text",
                "拟发给同事的回复草稿，请确认",
                "--no-auto-actions",
                "--config",
                str(cfg_path),
                "--no-log",
                "--execute",
            ]
            out_owner = io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv_owner),
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"),
                mock.patch("subprocess.run", return_value=ok_bot_proc) as mock_subproc,
                redirect_stdout(out_owner),
            ):
                rc_owner = feishu_reply.main()
            self.assertEqual(rc_owner, 0)
            self.assertEqual(mock_subproc.call_count, 1)
            self.assertTrue(json.loads(out_owner.getvalue())["ok"])

            # 2. Dry-run preview on external chat succeeds without --confirmed
            argv_dry = [
                "feishu_reply.py",
                "--chat-id",
                "oc_colleague_dm_123",
                "--text",
                "预览草稿",
                "--config",
                str(cfg_path),
            ]
            out_dry = io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv_dry),
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"),
                redirect_stdout(out_dry),
            ):
                rc_dry = feishu_reply.main()
            self.assertEqual(rc_dry, 0)
            self.assertTrue(json.loads(out_dry.getvalue())["dry_run"])

            # 3. External chat WITH --confirmed succeeds, forwards --confirmed & --config to larkx_watch, and logs human_confirmed=True
            env_cfg = mock.MagicMock()
            env_cfg.db_path = td_path / "missing.db"
            env_cfg.my_user_id.return_value = "u_owner"
            ok_user_proc = mock.Mock(
                returncode=0,
                stdout='{"ok": true, "msg_id": "m_confirmed_1"}\n',
                stderr="",
            )
            captured_cmds: list[list[str]] = []

            def fake_run(cmd, **kwargs):
                captured_cmds.append(list(cmd))
                return ok_user_proc

            argv_confirmed = [
                "feishu_reply.py",
                "--chat-id",
                "7100000000000000005",
                "--text",
                "主人已确认的正式回复",
                "--config",
                str(cfg_path),
                "--confirmed",
                "--execute",
            ]
            with (
                mock.patch.object(sys, "argv", argv_confirmed),
                mock.patch.object(feishu_reply.larkx_watch, "EnvConfig", return_value=env_cfg),
                mock.patch("subprocess.run", side_effect=fake_run),
                redirect_stdout(io.StringIO()),
            ):
                rc_conf = feishu_reply.main()
            self.assertEqual(rc_conf, 0)
            self.assertIn("--confirmed", captured_cmds[-1])
            self.assertIn("--config", captured_cmds[-1])
            log_lines = [json.loads(ln) for ln in dlog_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
            self.assertEqual(len(log_lines), 1)
            self.assertTrue(log_lines[0].get("human_confirmed"))

            # 4. Allowlisted external chat succeeds without --confirmed
            argv_allow = [
                "feishu_reply.py",
                "--chat-id",
                "7200000000000000009",
                "--text",
                "白名单群自动回复",
                "--config",
                str(cfg_path),
                "--no-log",
                "--execute",
            ]
            with (
                mock.patch.object(sys, "argv", argv_allow),
                mock.patch.object(feishu_reply.larkx_watch, "EnvConfig", return_value=env_cfg),
                mock.patch("subprocess.run", side_effect=fake_run),
                redirect_stdout(io.StringIO()),
            ):
                rc_allow = feishu_reply.main()
            self.assertEqual(rc_allow, 0)

    def test_larkx_watch_cmd_send_enforces_confirmation_gate(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg_path = td_path / "config.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "permissions": {
                            "auto_reply_feishu": False,
                            "auto_reply_allowlist_chat_ids": ["7200000000000000009"],
                        }
                    }
                ),
                encoding="utf-8",
            )
            env_cfg = mock.MagicMock()
            env_cfg.db_path = td_path / "missing.db"

            def _make_args(**overrides):
                base = dict(
                    chat_id="7100000000000000001",
                    oc_chat_id=None,
                    backend="larkx",
                    format="plain",
                    title=None,
                    root=None,
                    quote=None,
                    at=None,
                    no_auto_at=False,
                    live_guard_secs=0,
                    guard_reply_to=None,
                    guard_after_ts=None,
                    guard_any_recent=False,
                    force_after_owner=True,
                    config=str(cfg_path),
                    confirmed=False,
                    idempotency_key=None,
                    text="测试消息",
                    text_file=None,
                    text_stdin=False,
                    execute=True,
                )
                base.update(overrides)
                return argparse.Namespace(**base)

            # 1. larkx backend blocked with exit code 3 when unconfirmed
            out1 = io.StringIO()
            with (
                mock.patch.object(larkx_watch, "run_larkx_py") as mock_larkx,
                redirect_stdout(out1),
                redirect_stderr(io.StringIO()),
            ):
                rc1 = larkx_watch.cmd_send(env_cfg, _make_args())
            self.assertEqual(rc1, 3)
            mock_larkx.assert_not_called()
            self.assertEqual(json.loads(out1.getvalue())["aborted"], "confirmation_required")

            # 2. lark-cli backend blocked with exit code 3 when unconfirmed
            out2 = io.StringIO()
            with (
                mock.patch("subprocess.run") as mock_sub,
                redirect_stdout(out2),
                redirect_stderr(io.StringIO()),
            ):
                rc2 = larkx_watch.cmd_send(
                    env_cfg,
                    _make_args(backend="lark-cli", chat_id=None, oc_chat_id="oc_ext_001"),
                )
            self.assertEqual(rc2, 3)
            mock_sub.assert_not_called()
            self.assertEqual(json.loads(out2.getvalue())["aborted"], "confirmation_required")

            # 3. larkx backend succeeds with --confirmed
            with (
                mock.patch.object(larkx_watch.avatar_paths, "get_state_dir", return_value=td_path),
                mock.patch.object(larkx_watch, "run_larkx_py", return_value=(
                    0, '{"ok": true, "chat_id": "7100000000000000001", "msg_id": "101"}', "")),
                mock.patch.object(larkx_watch, "_record_ai_sent_id"),
                redirect_stdout(io.StringIO()),
            ):
                rc3 = larkx_watch.cmd_send(env_cfg, _make_args(confirmed=True))
            self.assertEqual(rc3, 0)

            # 4. Allowlisted chat succeeds without --confirmed
            with (
                mock.patch.object(larkx_watch.avatar_paths, "get_state_dir", return_value=td_path),
                mock.patch.object(larkx_watch, "run_larkx_py", return_value=(
                    0, '{"ok": true, "chat_id": "7200000000000000009", "msg_id": "102"}', "")),
                mock.patch.object(larkx_watch, "_record_ai_sent_id"),
                redirect_stdout(io.StringIO()),
            ):
                rc4 = larkx_watch.cmd_send(env_cfg, _make_args(chat_id="7200000000000000009"))
            self.assertEqual(rc4, 0)

    def test_router_state_pull_enrich_and_shell_safe_dispatch_prompts(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            queue_path = td_path / "inbox-queue.jsonl"
            proc_path = td_path / "processed_cursor.json"
            cfg_path = td_path / "config.json"
            cfg_strict = {
                "owner_bot_dm": {
                    "chat_id": "7000000000000000001",
                    "owner_open_id": "ou_owner_001",
                    "bot_name": "AvatarBot",
                },
                "permissions": {
                    "auto_reply_feishu": False,
                    "reply_flow": "confirm_before_send",
                    "auto_reply_allowlist_chat_ids": ["7200000000000000009"],
                    "live_chat_guard": {"enabled": False},
                },
                "memory": {"mode": "none"},
                "fast_path": {"preinject_memory": False},
                "pmo_collaboration": {"dispatch_log_file": str(td_path / "dispatch.jsonl")},
            }
            cfg_path.write_text(json.dumps(cfg_strict, ensure_ascii=False), encoding="utf-8")

            # Write two simple questions: one external group, one owner DM
            queue_path.write_text(
                json.dumps(
                    {
                        "events": [
                            {
                                "id": 1,
                                "msg_id": "m_ext_1",
                                "chat_id": "7100000000000000001",
                                "chat_name": "研发群",
                                "chat_type": "GROUP",
                                "sender_name": "同事甲",
                                "content": "周会一般几点开？",
                                "has_media": False,
                                "time": "2026-12-25 14:20:00",
                            },
                            {
                                "id": 2,
                                "msg_id": "m_owner_2",
                                "chat_id": "7000000000000000001",
                                "chat_name": "AvatarBot",
                                "chat_type": "P2P",
                                "sender_name": "Owner",
                                "content": "周会一般几点开？",
                                "has_media": False,
                                "time": "2026-12-25 14:20:05",
                            },
                        ]
                    },
                    ensure_ascii=False,
                )
                + "\n",
                encoding="utf-8",
            )

            pull_out = io.StringIO()
            fake_env = mock.MagicMock()
            fake_env.db_path = td_path / "missing.db"
            with (
                mock.patch.object(router_state, "STATE_DIR", td_path),
                mock.patch.object(router_state, "BINDINGS_FILE", td_path / "auto-bindings.json"),
                mock.patch.object(router_state.larkx_watch, "EnvConfig", return_value=fake_env),
                redirect_stdout(pull_out),
            ):
                rc = router_state.cmd_pull(argparse.Namespace(lane="main_inbox", config=str(cfg_path)))
            self.assertEqual(rc, 0)
            payload = json.loads(pull_out.getvalue())
            self.assertFalse(payload["reply_policy"]["auto_reply_feishu"])
            self.assertTrue(payload["reply_policy"]["confirmation_required_by_default"])
            self.assertEqual(payload["reply_policy"]["reply_flow"], "confirm_before_send")

            ev_ext, ev_owner = payload["events"][0], payload["events"][1]
            # External simple question in strict mode MUST downgrade from l1_master_direct so a worker handles approval card
            self.assertFalse(ev_ext["auto_reply_allowed"])
            self.assertTrue(ev_ext["reply_confirmation_required"])
            self.assertFalse(ev_ext["fast_answer_candidate"])
            self.assertEqual(ev_ext["intent_tier"], "l2_readonly_light")
            # Owner DM simple question stays l1_master_direct & fast_answer_candidate=True
            self.assertTrue(ev_owner["auto_reply_allowed"])
            self.assertFalse(ev_owner["reply_confirmation_required"])
            self.assertTrue(ev_owner["fast_answer_candidate"])
            self.assertEqual(ev_owner["intent_tier"], "l1_master_direct")

            # Hostile group name in bound topic dispatch MUST be shell-quoted safely (no command substitution)
            hostile_name = 'x$(touch /tmp/pwn)`id`"\nrm -rf /'
            hostile_ev = {
                "id": 10,
                "msg_id": "m_ext_10",
                "chat_id": "7100000000000000001",
                "chat_name": hostile_name,
                "sender_name": "同事甲",
                "content": "请问接口 500 怎么处理？",
                "time": "2026-12-25 14:20:00",
                "auto_reply_allowed": False,
                "bound": {"source": "auto_topic_binding", "thread_id": "mcp:worker-1"},
            }
            strict_msg = router_state._format_bound_topic_dispatch_message("mcp:worker-1", [hostile_ev], cfg=cfg_strict)
            expected_title_arg = shlex.quote('回复草稿确认 · x$(touch /tmp/pwn)`id`" rm -rf /')
            self.assertIn(f"--title {expected_title_arg}", strict_msg)
            self.assertNotIn('--title "回复草稿确认', strict_msg)
            self.assertIn("等待确认期间请勿 `settle`/归档当前线程", strict_msg)

            # Owner short-confirm text reply ("发吧") instructs sending to original external chat with --confirmed (no --force-after-owner)
            confirm_ev = {
                "id": 11,
                "msg_id": "m_owner_11",
                "chat_id": "7000000000000000001",
                "chat_name": "AvatarBot",
                "sender_name": "Owner",
                "content": "发吧",
                "time": "2026-12-25 14:21:00",
                "bound": {"source": "owner_dm_short_confirm", "thread_id": "mcp:worker-1", "delta_secs": 15},
            }
            confirm_msg = router_state._format_bound_topic_dispatch_message("mcp:worker-1", [confirm_ev], cfg=cfg_strict)
            self.assertIn("原外部会话的 `chat_id` 与 `reply_to`", confirm_msg)
            self.assertIn("--confirmed --text-stdin --execute", confirm_msg)
            self.assertIn("不要加 `--force-after-owner`", confirm_msg)

    def test_card_action_handler_approval_and_defer_round_trip(self) -> None:
        cfg = {
            "owner_bot_dm": {
                "chat_ids": ["7000000000000000001"],
                "owner_open_id": "ou_owner_001",
                "bot_name": "AvatarBot",
            },
            "interactive_cards": {"authorized_open_ids": ["ou_owner_001"]},
        }
        sent_prompts: list[str] = []

        def fake_send(tid: str, body: str):
            sent_prompts.append(body)
            return True, {"runId": "r1", "status": "ok"}, ""

        def fake_update(_tok, _mid, _body, _title):
            return True, "ok"

        # 1. approve_reply instructs sending to original external chat with --confirmed and WITHOUT --force-after-owner
        ev_approve = {
            "event_id": "ev_app_1",
            "operator": {"open_id": "ou_owner_001"},
            "context": {"open_message_id": "om_card_1"},
            "action": {
                "value": {
                    "action": "approve_reply",
                    "label": "确认发送",
                    "prompt": "确认发送",
                    "source_thread": "mcp:worker-draft-1",
                }
            },
        }
        res_app = card_action_handler.handle_card_action_event(
            ev_approve, cfg, send_fn=fake_send, update_card_fn=fake_update, seen_event_ids=set()
        )
        self.assertTrue(res_app["ok"])
        self.assertIn("原外部会话的 `chat_id` 与 `reply_to`", sent_prompts[-1])
        self.assertIn("--confirmed --text-stdin --execute", sent_prompts[-1])
        self.assertIn("不要加 `--force-after-owner`", sent_prompts[-1])
        self.assertIn("chat_id=7000000000000000001", sent_prompts[-1])

        # 2. owner_handle and defer instruct NOT to send
        for idx, (act, lbl) in enumerate((("owner_handle", "我亲自回"), ("defer", "暂缓")), start=2):
            ev_stop = {
                "event_id": f"ev_stop_{idx}",
                "operator": {"open_id": "ou_owner_001"},
                "context": {"open_message_id": f"om_card_{idx}"},
                "action": {
                    "value": {
                        "action": act,
                        "label": lbl,
                        "prompt": lbl,
                        "source_thread": "mcp:worker-draft-1",
                    }
                },
            }
            res_stop = card_action_handler.handle_card_action_event(
                ev_stop, cfg, send_fn=fake_send, update_card_fn=fake_update, seen_event_ids=set()
            )
            self.assertTrue(res_stop["ok"])
            self.assertIn("请不要向原外部同事或群会话发送回复", sent_prompts[-1])

        # 3. custom_opinion includes guardrail on revising before external send
        ev_custom = {
            "event_id": "ev_custom_4",
            "operator": {"open_id": "ou_owner_001"},
            "context": {"open_message_id": "om_card_4"},
            "action": {
                "value": {
                    "action": "custom_opinion",
                    "label": "其他意见",
                    "source_thread": "mcp:worker-draft-1",
                },
                "form_value": {"custom_opinion": "语气再温和一点，改完再给我确认一次"},
            },
        }
        res_custom = card_action_handler.handle_card_action_event(
            ev_custom, cfg, send_fn=fake_send, update_card_fn=fake_update, seen_event_ids=set()
        )
        self.assertTrue(res_custom["ok"])
        self.assertIn("先修订草稿再次发卡确认，切勿擅自外发", sent_prompts[-1])

    def test_colleague_bot_p2p_event_keeps_confirmed_out_of_default_hint(self) -> None:
        raw = {
            "chat_id": "oc_colleague_001",
            "message_id": "om_msg_001",
            "sender_id": "ou_colleague_001",
            "message_type": "text",
            "content": "帮我看下构建失败原因",
        }
        ev_default = bot_p2p_watcher.build_colleague_bot_p2p_event(
            raw, {"permissions": {"auto_reply_feishu": False}}, seq=1, sender_name="Bob"
        )
        self.assertFalse(ev_default["auto_reply_allowed"])
        self.assertTrue(ev_default["reply_confirmation_required"])
        # Default reply_cmd_hint MUST NOT include --confirmed so premature runs hit exit code 3
        self.assertNotIn("--confirmed", ev_default["reply_cmd_hint"])
        self.assertIn("--confirmed", ev_default["reply_cmd_after_confirm"])
        self.assertIn("auto_reply_feishu=false", ev_default["security_notice"])

        ev_opt_in = bot_p2p_watcher.build_colleague_bot_p2p_event(
            raw, {"permissions": {"auto_reply_feishu": True}}, seq=2, sender_name="Bob"
        )
        self.assertTrue(ev_opt_in["auto_reply_allowed"])
        self.assertFalse(ev_opt_in["reply_confirmation_required"])
        self.assertNotIn("reply_cmd_after_confirm", ev_opt_in)

    def test_instant_ack_and_fast_l0_llm_qa_respect_strict_reply_policy(self) -> None:
        lane = {"name": "vip_direct", "instant_ack": {"enabled": True, "chat_ids": ["7100000000000000001"]}}
        ev = {
            "id": 99,
            "msg_id": "m_99",
            "chat_id": "7100000000000000001",
            "direction": "in",
            "content": "请问昨天发布的新版本有变更记录吗？",
            "has_media": False,
            "gate": {"category": "work_request"},
        }
        cfg_strict = {
            "permissions": {"auto_reply_feishu": False, "auto_reply_allowlist_chat_ids": []},
            "fast_l0": {"enabled": True, "deterministic_commands": True, "llm_qa": {"enabled": True}},
        }
        with mock.patch("threading.Thread") as mock_thread:
            dispatched = feishu_inbox_daemon._maybe_dispatch_instant_ack(lane, ev, gate_cfg=cfg_strict)
        self.assertFalse(dispatched)
        mock_thread.assert_not_called()

        # fast_l0 llm_qa skips external chat in strict mode (does not burn LLM call)
        self.assertFalse(fast_l0_responder.is_l0_candidate(ev, cfg_strict))

        # Allowlisting the chat permits fast_l0 llm_qa
        cfg_allow = {
            "permissions": {"auto_reply_feishu": False, "auto_reply_allowlist_chat_ids": ["7100000000000000001"]},
            "fast_l0": {"enabled": True, "deterministic_commands": True, "llm_qa": {"enabled": True}},
        }
        self.assertTrue(fast_l0_responder.is_l0_candidate(ev, cfg_allow))

    def test_external_channel_enrichment_sets_reply_confirmation_required(self) -> None:
        fake_adapter = mock.MagicMock()
        fake_adapter.channel_name = "wechat"
        fake_adapter.check_live_chat_guard.return_value = {"blocked": False}
        fake_adapter.fetch_recent_context.return_value = []
        cfg = {"permissions": {"live_chat_guard": {"enabled": False}}, "memory": {"mode": "none"}}
        enriched = router_state._enrich_external_channel_events(
            fake_adapter,
            [{"chat_id": "wx_room_1", "sender_name": "Bob", "content": "hello", "auto_reply_allowed": False}],
            cfg,
        )
        self.assertEqual(len(enriched), 1)
        self.assertFalse(enriched[0]["auto_reply_allowed"])
        self.assertTrue(enriched[0]["reply_confirmation_required"])
        # P2-4: external channel with auto_reply_allowed=False also downgrades from l1_master_direct
        self.assertFalse(enriched[0]["fast_answer_candidate"])
        self.assertEqual(enriched[0]["intent_tier"], "l2_readonly_light")

    def test_owner_dm_unverified_root_and_allowlist_external_om_and_patch_laundering_blocked(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            dlog_path = td_path / "dispatch.jsonl"
            cfg_path = td_path / "config.json"
            cfg_data = {
                "owner_bot_dm": {
                    "chat_ids": ["7000000000000000001"],
                    "oc_chat_id": "oc_owner_dm_001",
                    "owner_open_id": "ou_owner_001",
                    "bot_name": "AvatarBot",
                },
                "permissions": {
                    "auto_reply_feishu": False,
                    "auto_reply_allowlist_chat_ids": ["oc_allowlisted_colleague_1", "7200000000000000009"],
                },
                "pmo_collaboration": {"dispatch_log_file": str(dlog_path)},
            }
            cfg_path.write_text(json.dumps(cfg_data, ensure_ascii=False), encoding="utf-8")

            # P1-A: --chat-id <owner_dm> --root om_EXTERNAL --execute MUST be blocked with rc=3!
            argv_root_bypass = [
                "feishu_reply.py",
                "--chat-id",
                "7000000000000000001",
                "--root",
                "om_EXTERNAL_COLLEAGUE_TOPIC",
                "--text",
                "拟发送草稿（带审批按钮）",
                "--config",
                str(cfg_path),
                "--no-auto-actions",
                "--execute",
            ]
            out_rb = io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv_root_bypass),
                mock.patch("subprocess.run") as mock_sub,
                redirect_stdout(out_rb),
                redirect_stderr(io.StringIO()),
            ):
                rc_rb = feishu_reply.main()
            self.assertEqual(rc_rb, 3)
            mock_sub.assert_not_called()
            self.assertEqual(json.loads(out_rb.getvalue())["reason"], "unverified_owner_dm_topic_root")

            # P1-A laundering check: blocked -> --confirmed send -> STILL blocked on subsequent unconfirmed send!
            ok_send = mock.Mock(returncode=0, stdout='{"code": 0, "data": {"message_id": "om_bot_in_ext_1"}}', stderr="")
            with (
                mock.patch.object(sys, "argv", [*argv_root_bypass, "--confirmed"]),
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"),
                mock.patch("subprocess.run", return_value=ok_send),
                redirect_stdout(io.StringIO()),
            ):
                rc_rb_conf = feishu_reply.main()
            self.assertEqual(rc_rb_conf, 0)
            with (
                mock.patch.object(sys, "argv", argv_root_bypass),
                mock.patch("subprocess.run") as mock_sub,
                redirect_stdout(io.StringIO()),
                redirect_stderr(io.StringIO()),
            ):
                rc_rb_again = feishu_reply.main()
            self.assertEqual(rc_rb_again, 3)
            mock_sub.assert_not_called()

            # P2-1a: Allowlisted oc_* chat with unverified --reply-to om_EXTERNAL MUST be blocked (rc=3)
            argv_allow_om = [
                "feishu_reply.py",
                "--chat-id",
                "oc_allowlisted_colleague_1",
                "--reply-to",
                "om_EXTERNAL_UNRELATED_CHAT",
                "--text",
                "试探回复",
                "--config",
                str(cfg_path),
                "--execute",
            ]
            out_aom = io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv_allow_om),
                mock.patch("subprocess.run") as mock_sub,
                redirect_stdout(out_aom),
                redirect_stderr(io.StringIO()),
            ):
                rc_aom = feishu_reply.main()
            self.assertEqual(rc_aom, 3)
            mock_sub.assert_not_called()
            self.assertEqual(json.loads(out_aom.getvalue())["reason"], "unverified_allowlist_om_target")

            # P2-1a laundering check: blocked -> --confirmed send -> STILL blocked on subsequent unconfirmed send!
            ok_send2 = mock.Mock(returncode=0, stdout='{"code": 0, "data": {"message_id": "om_bot_in_ext_2"}}', stderr="")
            with (
                mock.patch.object(sys, "argv", [*argv_allow_om, "--confirmed"]),
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"),
                mock.patch("subprocess.run", return_value=ok_send2),
                redirect_stdout(io.StringIO()),
            ):
                rc_aom_conf = feishu_reply.main()
            self.assertEqual(rc_aom_conf, 0)
            with (
                mock.patch.object(sys, "argv", argv_allow_om),
                mock.patch("subprocess.run") as mock_sub,
                redirect_stdout(io.StringIO()),
                redirect_stderr(io.StringIO()),
            ):
                rc_aom_again = feishu_reply.main()
            self.assertEqual(rc_aom_again, 3)
            mock_sub.assert_not_called()

            # P2-1b: Allowlisted chat with unverified --update-message-id om_EXTERNAL MUST be blocked (rc=3)
            argv_allow_patch = [
                "feishu_reply.py",
                "--chat-id",
                "7200000000000000009",
                "--update-message-id",
                "om_EXTERNAL_CARD_999",
                "--text",
                "试图更新外部卡片",
                "--config",
                str(cfg_path),
                "--execute",
            ]
            out_ap = io.StringIO()
            with (
                mock.patch.object(sys, "argv", argv_allow_patch),
                mock.patch("subprocess.run") as mock_sub,
                redirect_stdout(out_ap),
                redirect_stderr(io.StringIO()),
            ):
                rc_ap = feishu_reply.main()
            self.assertEqual(rc_ap, 3)
            mock_sub.assert_not_called()
            self.assertEqual(json.loads(out_ap.getvalue())["reason"], "unverified_patch_message_id")

            # P2-2: Confirmed patch of an external om_* under owner_dm chat_id MUST NOT launder ownership
            ok_patch = mock.Mock(returncode=0, stdout='{"code": 0}', stderr="")
            argv_conf_patch = [
                "feishu_reply.py",
                "--chat-id",
                "7000000000000000001",
                "--update-message-id",
                "om_EXTERNAL_LAUNDER_1",
                "--text",
                "一次性确认 patch",
                "--config",
                str(cfg_path),
                "--confirmed",
                "--execute",
            ]
            with (
                mock.patch.object(sys, "argv", argv_conf_patch),
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"),
                mock.patch("subprocess.run", return_value=ok_patch),
                redirect_stdout(io.StringIO()),
            ):
                rc_cp = feishu_reply.main()
            self.assertEqual(rc_cp, 0)

            # Subsequent UNCONFIRMED patch of om_EXTERNAL_LAUNDER_1 MUST STILL BE BLOCKED (rc=3)!
            argv_unconf_again = [
                "feishu_reply.py",
                "--chat-id",
                "7000000000000000001",
                "--update-message-id",
                "om_EXTERNAL_LAUNDER_1",
                "--text",
                "未确认再次 patch",
                "--config",
                str(cfg_path),
                "--execute",
            ]
            with (
                mock.patch.object(sys, "argv", argv_unconf_again),
                mock.patch("subprocess.run") as mock_sub,
                redirect_stdout(io.StringIO()),
                redirect_stderr(io.StringIO()),
            ):
                rc_again = feishu_reply.main()
            self.assertEqual(rc_again, 3)
            mock_sub.assert_not_called()

    def test_patch_logging_preserves_original_card_body_and_short_confirm_routing(self) -> None:
        # P1-B regression test
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            dlog_path = td_path / "dispatch.jsonl"
            cfg = {
                "owner_bot_dm": {
                    "chat_ids": ["7000000000000000001"],
                    "owner_open_id": "ou_owner_001",
                    "bot_name": "AvatarBot",
                },
                "pmo_collaboration": {"dispatch_log_file": str(dlog_path)},
            }
            dlog_path.write_text(
                json.dumps(
                    {
                        "ts": "2026-12-25T14:20:00",
                        "chat_id": "7000000000000000001",
                        "sent_msg_id": "om_draft_card_1",
                        "mode": "owner_bot_dm",
                        "source_thread": "mcp:worker-orig-1",
                        "summary": "回复草稿确认",
                        "card_title": "回复草稿确认",
                        "card_brief": "brief summary",
                        "card_body": "FULL ORIGINAL DRAFT BODY",
                        "has_actions": True,
                    },
                    ensure_ascii=False,
                )
                + "\n"
                + json.dumps(
                    {
                        "ts": "2026-12-25T14:20:20",
                        "chat_id": "7000000000000000001",
                        "sent_msg_id": "om_draft_card_1",
                        "mode": "bot_card_patch",
                        "source_thread": "",
                        "summary": "进度 80%",
                    },
                    ensure_ascii=False,
                )
                + "\n",
                encoding="utf-8",
            )

            # 1. card_action_handler still recovers FULL ORIGINAL DRAFT BODY after a patch row
            ct, cb, cbody = card_action_handler._lookup_dispatch_card_record("om_draft_card_1", cfg)
            self.assertEqual(ct, "回复草稿确认")
            self.assertEqual(cb, "brief summary")
            self.assertEqual(cbody, "FULL ORIGINAL DRAFT BODY")

            # 2. router_state short-confirm ("发吧") still resolves to mcp:worker-orig-1 despite patch row with empty source_thread
            hit = router_state.resolve_short_confirm_target(
                {
                    "event_kind": "message",
                    "chat_id": "7000000000000000001",
                    "msg_id": "m_owner_go_1",
                    "content": "发吧",
                    "time": "2026-12-25 14:20:30",
                    "has_media": False,
                },
                cfg,
                db_path=td_path / "missing.db",
                dispatch_log_path=dlog_path,
            )
            self.assertIsNotNone(hit)
            self.assertEqual(hit["thread_id"], "mcp:worker-orig-1")

    def test_strict_owner_summon_and_card_stop_variants_consistent(self) -> None:
        # P2-3: owner-summoned external event in strict mode MUST NOT emit --force-after-owner in step 3 command
        cfg_strict = {
            "owner_bot_dm": {"chat_id": "7000000000000000001", "owner_open_id": "ou_owner_001"},
            "permissions": {"auto_reply_feishu": False},
        }
        ev_summon = {
            "id": 20,
            "msg_id": "m_sum_20",
            "chat_id": "7100000000000000001",
            "chat_name": "研发群",
            "sender_name": "Owner",
            "content": "ai 帮我回一下这个群问题",
            "time": "2026-12-25 14:25:00",
            "gate": {"category": "owner_ai_summon"},
            "auto_reply_allowed": False,
            "bound": {"source": "auto_topic_binding", "thread_id": "mcp:worker-2"},
        }
        msg = router_state._format_bound_topic_dispatch_message("mcp:worker-2", [ev_summon], cfg=cfg_strict)
        self.assertNotIn("发送时请加 --force-after-owner", msg)
        self.assertNotIn("--reply-to m_sum_20 --force-after-owner", msg)
        self.assertIn("--reply-to m_sum_20 \\\n", msg)

        # P2-5: deny / hold / decision choice '暂缓' all map to stop prompt (never "推进执行")
        cfg_cards = {
            "owner_bot_dm": {"chat_ids": ["7000000000000000001"], "owner_open_id": "ou_owner_001"},
            "interactive_cards": {"authorized_open_ids": ["ou_owner_001"]},
        }
        for idx, (act, choice_lbl) in enumerate(
            (("deny", "拒绝"), ("hold", "先放一放"), ("avatar_decision", "暂缓")), start=1
        ):
            captured: list[str] = []
            ev = {
                "event_id": f"ev_variant_{idx}",
                "operator": {"open_id": "ou_owner_001"},
                "context": {"open_message_id": f"om_v_{idx}"},
                "action": {
                    "value": {
                        "action": act,
                        "choice": choice_lbl,
                        "label": choice_lbl,
                        "source_thread": "mcp:worker-v1",
                    }
                },
            }
            res = card_action_handler.handle_card_action_event(
                ev,
                cfg_cards,
                send_fn=lambda _tid, body: (captured.append(body), (True, {"runId": "r1"}, ""))[1],
                update_card_fn=lambda *_a: (True, "ok"),
                seen_event_ids=set(),
            )
            self.assertTrue(res["ok"])
            self.assertIn("请不要向原外部同事或群会话发送回复", captured[-1])
            self.assertNotIn("请立刻按该选项推进执行", captured[-1])

        # Explicit approve action code wins over label keywords (e.g. "确认取消订单"), while generic "不同意" rejects
        self.assertEqual(card_action_handler._classify_card_action("approve", "确认取消订单"), "approve")
        self.assertEqual(card_action_handler._classify_card_action("avatar_decision", "不同意"), "reject")
        self.assertEqual(card_action_handler._classify_card_action("avatar_decision", "不批准"), "reject")

    def test_setup_writes_both_chat_id_and_chat_ids_and_doctor_checks_consistency(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            fake_larkx = Path(td) / "LarkAgentX"
            fake_larkx.mkdir()
            # 1. Incomplete owner_bot_dm (chat_id without open_id) triggers warning during setup & doctor
            buf = io.StringIO()
            argv = [
                "setup.py",
                "--non-interactive",
                "--state-dir",
                str(state_dir),
                "--owner-name",
                "Alice",
                "--owner-bot-chat-id",
                "7001",
                "--larkx-dir",
                str(fake_larkx),
            ]
            with mock.patch.object(sys, "argv", argv), redirect_stdout(buf):
                rc = setup_mod.main()
            self.assertEqual(rc, 0)
            self.assertIn("owner_bot_dm is incomplete", buf.getvalue())
            cfg = json.loads((state_dir / "config.json").read_text(encoding="utf-8"))
            self.assertEqual(cfg["owner_bot_dm"]["chat_id"], "7001")
            self.assertIn("7001", cfg["owner_bot_dm"]["chat_ids"])

            # 2. Doctor detects incomplete owner_bot_dm AND persona/auto_reply mismatch
            cfg["persona"]["autonomy_mode"] = "strict"
            cfg["permissions"]["auto_reply_feishu"] = True
            (state_dir / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
            doc_buf = io.StringIO()
            with redirect_stdout(doc_buf):
                setup_mod.run_doctor(state_dir, state_dir / "config.json", state_dir / ".env")
            doc_out = doc_buf.getvalue()
            self.assertIn("INCOMPLETE: chat_id=7001", doc_out)
            self.assertIn("OWNER_OPEN_ID_MISSING", doc_out)
            self.assertIn("disagrees with permissions.auto_reply_feishu", doc_out)


if __name__ == "__main__":
    unittest.main()
