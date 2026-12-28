#!/usr/bin/env python3
"""Unit tests for P2P topic auto-follow reply-in-thread, digest cards, and dynamic bot-name summons:
1. `feishu_reply._resolve_threading` (personal-account P2P):
   - P2P topic reply (`position == -3`, `scope == 'chat'`, `root_id != ''`) -> `p2p_topic_reply` with `--root` only
   - Local-saved P2P topic reply (`position == 0`, `scope == 'topic'`, `root_id != ''`) -> `p2p_topic_reply`
   - Normal P2P main-stream quote reply (`position > 0`, `root_id != ''`, `parent_id != ''`, `scope == 'chat'`) -> `p2p_quote_reply`
   - Normal P2P plain message (`position > 0`, `root_id == ''`) -> `p2p_quote_reply`
   - `--no-topic` override on P2P topic message -> `p2p_quote_reply`
2. `feishu_reply._send_owner_bot_dm` (Owner Bot DM channel):
   - P2P topic message (`position == -3`, `root_id == R`) -> resolves `om_*` for `R`, calls `+messages-reply --as bot --message-id <om_R> --reply-in-thread`
   - Multi-turn P2P topic reply -> still resolves `R` -> `--reply-in-thread`
   - Card failure inside topic -> retries `--markdown` STILL inside topic; if thread reply fails -> falls back to main DM stream
   - Unresolved `om_*` -> graceful fallback to normal `+messages-send`
   - Normal P2P main-stream quote reply & plain message -> keeps `+messages-send`
   - `--no-topic` override -> keeps `+messages-send`
   - Explicit `--root` (`om_*`) -> uses `+messages-reply --reply-in-thread`
   - Digest card layout (`--card-style digest` + `--card-footer`)
3. `router_state.resolve_reply_chain_target` & `_format_bound_topic_dispatch_message`:
   - Multi-turn P2P topic where `parent_id` is a child message not directly in dispatch log -> falls back to `root_id`
   - P2P topic where a worker previously replied inside that topic -> matches via `root_id` (`topic_root_dispatch`)
4. Dynamic bot-name summon trigger word (without `@`) across `decision_gate`, `feishu_inbox_daemon`, and `larkx_watch`.
"""

from __future__ import annotations

import io
import json
import sqlite3
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import decision_gate  # noqa: E402
import feishu_inbox_daemon  # noqa: E402
import feishu_reply  # noqa: E402
import larkx_watch  # noqa: E402
import router_state  # noqa: E402


def _make_messages_db(db_path: Path) -> sqlite3.Connection:
    con = sqlite3.connect(db_path)
    con.execute(
        """
        CREATE TABLE messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            msg_id TEXT UNIQUE,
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
            direction TEXT,
            msg_type INTEGER,
            msg_type_name TEXT,
            create_time INTEGER,
            stored_at INTEGER,
            content TEXT
        )
        """
    )
    con.commit()
    return con


def _insert_msg(
    con: sqlite3.Connection,
    *,
    msg_id: str,
    chat_id: str,
    chat_name: str,
    chat_type: int = 1,
    scope: str = "chat",
    position: int = 100,
    root_id: str = "",
    parent_id: str = "",
    anchor: str = "",
    sender_id: str = "1000000000000000010",
    sender_name: str = "Owner",
    direction: str = "out",
    msg_type: int = 4,
    msg_type_name: str = "TEXT",
    create_time: int = 1797907000,
    content: str = "test",
) -> int:
    cur = con.execute(
        """
        INSERT INTO messages (msg_id, chat_id, chat_name, chat_type, scope, position,
                              root_id, parent_id, anchor, sender_id, sender_name,
                              direction, msg_type, msg_type_name, create_time, content)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            msg_id,
            chat_id,
            chat_name,
            chat_type,
            scope,
            position,
            root_id,
            parent_id,
            anchor,
            sender_id,
            sender_name,
            direction,
            msg_type,
            msg_type_name,
            create_time,
            content,
        ),
    )
    con.commit()
    return int(cur.lastrowid or 0)


class TestP2PTopicReplyAndBotTrigger(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.tmp.name)
        self.db_path = self.tmp_dir / "messages.db"
        self.con = _make_messages_db(self.db_path)
        self.owner_uid = "1000000000000000010"
        self.bot_uid = "1000000000000000020"
        self.bot_dm_chat = "1000000000000000001"
        self.bot_dm_oc = "oc_chat_owner_dm_demo"
        self.peer_p2p_chat = "1000000000000000002"
        self.group_chat = "1000000000000000003"
        self.om_cache = self.tmp_dir / "om-id-cache.json"
        self.dispatch_log = self.tmp_dir / "dispatch-log.jsonl"
        self.bindings_path = self.tmp_dir / "auto-bindings.json"

        # 1. Owner Bot DM: bot card root (pos=2374) + owner topic reply (pos=-3) + multi-turn child reply (pos=-3)
        _insert_msg(
            self.con,
            msg_id="1000000000000000101",
            chat_id=self.bot_dm_chat,
            chat_name="AvatarBot",
            position=2374,
            sender_id=self.bot_uid,
            sender_name="AvatarBot",
            direction="in",
            msg_type=14,
            msg_type_name="CARD",
            create_time=1797907055,
            content="[卡片] 架构调研与价值评估",
        )
        _insert_msg(
            self.con,
            msg_id="1000000000000000102",
            chat_id=self.bot_dm_chat,
            chat_name="AvatarBot",
            scope="chat",
            position=-3,
            root_id="1000000000000000101",
            parent_id="1000000000000000101",
            create_time=1797907181,
            content="第2和第3项可以做",
        )
        _insert_msg(
            self.con,
            msg_id="1000000000000000103",
            chat_id=self.bot_dm_chat,
            chat_name="AvatarBot",
            scope="chat",
            position=-3,
            root_id="1000000000000000101",
            parent_id="1000000000000000102",
            create_time=1797907250,
            content="再补充一个细节",
        )
        # Owner Bot DM: normal main-stream quote reply (pos=2369 > 0, has root_id & parent_id!)
        _insert_msg(
            self.con,
            msg_id="1000000000000000104",
            chat_id=self.bot_dm_chat,
            chat_name="AvatarBot",
            position=2368,
            sender_id=self.bot_uid,
            sender_name="AvatarBot",
            direction="in",
            msg_type=14,
            msg_type_name="CARD",
            create_time=1797906741,
            content="[卡片] 构建任务完成通知",
        )
        _insert_msg(
            self.con,
            msg_id="1000000000000000105",
            chat_id=self.bot_dm_chat,
            chat_name="AvatarBot",
            scope="chat",
            position=2369,
            root_id="1000000000000000104",
            parent_id="1000000000000000104",
            create_time=1797906777,
            content="普通主界面引用回复",
        )
        # Owner Bot DM: plain message (pos=2377)
        _insert_msg(
            self.con,
            msg_id="1000000000000000106",
            chat_id=self.bot_dm_chat,
            chat_name="AvatarBot",
            scope="chat",
            position=2377,
            create_time=1797907446,
            content="普通消息",
        )

        # 2. Personal-account P2P (Colleague):
        _insert_msg(
            self.con,
            msg_id="1000000000000000201",
            chat_id=self.peer_p2p_chat,
            chat_name="Colleague",
            scope="chat",
            position=-3,
            root_id="1000000000000000200",
            parent_id="1000000000000000200",
            sender_id="1000000000000000030",
            sender_name="Colleague",
            direction="in",
            content="没问题就按这个来。",
        )
        _insert_msg(
            self.con,
            msg_id="1000000000000000202",
            chat_id=self.peer_p2p_chat,
            chat_name="Colleague",
            scope="topic",
            position=0,
            root_id="1000000000000000200",
            parent_id="1000000000000000200",
            anchor="1000000000000000200",
            sender_id=self.owner_uid,
            sender_name="我",
            direction="out",
            content="本地已发送的话题内消息",
        )
        _insert_msg(
            self.con,
            msg_id="1000000000000000203",
            chat_id=self.peer_p2p_chat,
            chat_name="Colleague",
            scope="chat",
            position=2529,
            root_id="1000000000000000204",
            parent_id="1000000000000000204",
            sender_id="1000000000000000030",
            sender_name="Colleague",
            direction="in",
            content="这是普通主界面引用回复",
        )
        _insert_msg(
            self.con,
            msg_id="1000000000000000204",
            chat_id=self.peer_p2p_chat,
            chat_name="Colleague",
            scope="chat",
            position=2528,
            sender_id="1000000000000000030",
            sender_name="Colleague",
            direction="in",
            content="普通私聊消息",
        )

        self.bot_dm = {
            "chat_id": self.bot_dm_chat,
            "oc_chat_id": self.bot_dm_oc,
            "owner_open_id": "ou_owner_ok",
            "bot_name": "AvatarBot",
        }
        self.cfg_with_log = {
            "listener": {"mention_names": ["Owner"]},
            "bot_identity": {
                "bot_name": "AvatarBot",
                "bot_numeric_id": self.bot_uid,
                "mention_names": ["AvatarBot", "小助手"],
            },
            "owner_bot_dm": {
                "chat_ids": [self.bot_dm_chat],
                "oc_chat_id": self.bot_dm_oc,
                "owner_open_id": "ou_owner_ok",
                "bot_name": "AvatarBot",
            },
            "pmo_collaboration": {"dispatch_log_file": str(self.dispatch_log)},
        }

    def tearDown(self) -> None:
        self.con.close()
        self.tmp.cleanup()

    def _make_dm_args(self, **overrides) -> SimpleNamespace:
        base = {
            "chat_id": self.bot_dm_chat,
            "reply_to": None,
            "root": None,
            "quote": None,
            "no_topic": False,
            "format": "auto",
            "card_style": "default",
            "card_footer": "",
            "progress_stage": "",
            "progress_steps": "",
            "actions": "",
            "kind": "direct_reply",
            "source_thread": "mcp:worker-thread-1",
            "summary": "",
            "title": "测试标题",
            "no_log": False,
            "execute": True,
        }
        base.update(overrides)
        return SimpleNamespace(**base)

    # ------------------------------------------------------------------
    # 1. Personal-account P2P (`_resolve_threading`)
    # ------------------------------------------------------------------
    def test_p2p_user_topic_reply_auto_uses_root_without_child_quote(self) -> None:
        res = feishu_reply._resolve_threading(
            cfg_data={},
            db_path=self.db_path,
            my_uid=self.owner_uid,
            chat_id=self.peer_p2p_chat,
            reply_to="1000000000000000201",
            explicit_root=None,
            explicit_quote=None,
            explicit_at=[],
        )
        self.assertEqual(res["mode"], "p2p_topic_reply")
        self.assertEqual(res["root"], "1000000000000000200")
        self.assertIsNone(res["quote"])
        self.assertEqual(res["at"], [])

    def test_p2p_user_local_saved_topic_scope_detected(self) -> None:
        res = feishu_reply._resolve_threading(
            cfg_data={},
            db_path=self.db_path,
            my_uid=self.owner_uid,
            chat_id=self.peer_p2p_chat,
            reply_to="1000000000000000202",
            explicit_root=None,
            explicit_quote=None,
            explicit_at=[],
        )
        self.assertEqual(res["mode"], "p2p_topic_reply")
        self.assertEqual(res["root"], "1000000000000000200")
        self.assertIsNone(res["quote"])

    def test_p2p_user_normal_quote_reply_stays_main_stream_quote(self) -> None:
        res = feishu_reply._resolve_threading(
            cfg_data={},
            db_path=self.db_path,
            my_uid=self.owner_uid,
            chat_id=self.peer_p2p_chat,
            reply_to="1000000000000000203",
            explicit_root=None,
            explicit_quote=None,
            explicit_at=[],
        )
        self.assertEqual(res["mode"], "p2p_quote_reply")
        self.assertIsNone(res["root"])
        self.assertEqual(res["quote"], "1000000000000000203")

    def test_p2p_user_plain_message_stays_main_stream_quote(self) -> None:
        res = feishu_reply._resolve_threading(
            cfg_data={},
            db_path=self.db_path,
            my_uid=self.owner_uid,
            chat_id=self.peer_p2p_chat,
            reply_to="1000000000000000204",
            explicit_root=None,
            explicit_quote=None,
            explicit_at=[],
        )
        self.assertEqual(res["mode"], "p2p_quote_reply")
        self.assertIsNone(res["root"])
        self.assertEqual(res["quote"], "1000000000000000204")

    def test_p2p_user_no_topic_override_disables_topic_follow(self) -> None:
        res = feishu_reply._resolve_threading(
            cfg_data={},
            db_path=self.db_path,
            my_uid=self.owner_uid,
            chat_id=self.peer_p2p_chat,
            reply_to="1000000000000000201",
            explicit_root=None,
            explicit_quote=None,
            explicit_at=[],
            no_topic=True,
        )
        self.assertEqual(res["mode"], "p2p_quote_reply")
        self.assertIsNone(res["root"])
        self.assertEqual(res["quote"], "1000000000000000201")

    # ------------------------------------------------------------------
    # 2. Owner Bot DM (`_resolve_owner_bot_dm` & `_send_owner_bot_dm`)
    # ------------------------------------------------------------------
    def test_resolve_owner_bot_dm_includes_oc_chat_id(self) -> None:
        dm = feishu_reply._resolve_owner_bot_dm(self.cfg_with_log, self.bot_dm_chat)
        self.assertIsNotNone(dm)
        self.assertEqual(dm["oc_chat_id"], self.bot_dm_oc)

    def test_owner_bot_dm_topic_reply_uses_messages_reply_in_thread(self) -> None:
        args = self._make_dm_args(reply_to="1000000000000000102")
        ok_proc = SimpleNamespace(
            returncode=0,
            stdout='{"ok":true,"data":{"message_id":"om_msg_reply_in_thread_1"}}',
            stderr="",
        )
        with (
            mock.patch.object(
                feishu_reply, "_resolve_om_message_id", return_value="om_msg_root_2374"
            ) as mock_resolve,
            mock.patch.object(feishu_reply.subprocess, "run", return_value=ok_proc) as mock_run,
        ):
            with redirect_stdout(io.StringIO()) as stdout:
                rc = feishu_reply._send_owner_bot_dm(
                    self.bot_dm,
                    "好的，第2和第3项已完成。",
                    "调研落地完成",
                    args,
                    self.cfg_with_log,
                    db_path=self.db_path,
                    om_cache_path=self.om_cache,
                )
        self.assertEqual(rc, 0)
        mock_resolve.assert_called_once_with(
            self.db_path, self.bot_dm_oc, "1000000000000000101", cache_path=self.om_cache
        )
        cmd = mock_run.call_args.args[0]
        self.assertIn("+messages-reply", cmd)
        self.assertIn("--reply-in-thread", cmd)
        self.assertIn("om_msg_root_2374", cmd)
        self.assertIn("interactive", cmd)
        out = json.loads(stdout.getvalue())
        self.assertEqual(out["mode"], "owner_bot_dm_topic_reply")
        self.assertTrue(out["reply_in_thread"])
        self.assertEqual(out["root_id"], "1000000000000000101")
        self.assertEqual(out["om_reply_to"], "om_msg_root_2374")

        log_rows = [json.loads(line) for line in self.dispatch_log.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(log_rows), 1)
        self.assertEqual(log_rows[0]["root_id"], "1000000000000000101")
        self.assertEqual(log_rows[0]["om_reply_to"], "om_msg_root_2374")
        self.assertEqual(log_rows[0]["mode"], "owner_bot_dm_topic_reply")

    def test_owner_bot_dm_multiturn_topic_reply_still_targets_topic_root(self) -> None:
        args = self._make_dm_args(reply_to="1000000000000000103", execute=False)
        with (
            mock.patch.object(
                feishu_reply, "_resolve_om_message_id", return_value="om_msg_root_2374"
            ) as mock_resolve,
            mock.patch.object(feishu_reply.subprocess, "run") as mock_run,
        ):
            with redirect_stdout(io.StringIO()) as stdout:
                rc = feishu_reply._send_owner_bot_dm(
                    self.bot_dm,
                    "收到补充细节。",
                    None,
                    args,
                    self.cfg_with_log,
                    db_path=self.db_path,
                    om_cache_path=self.om_cache,
                )
        self.assertEqual(rc, 0)
        mock_resolve.assert_called_once_with(
            self.db_path, self.bot_dm_oc, "1000000000000000101", cache_path=self.om_cache
        )
        mock_run.assert_not_called()
        out = json.loads(stdout.getvalue())
        self.assertTrue(out["dry_run"])
        self.assertEqual(out["mode"], "owner_bot_dm_topic_reply")
        self.assertTrue(out["reply_in_thread"])
        self.assertIn("+messages-reply", out["cmd"])
        self.assertIn("--reply-in-thread", out["cmd"])

    def test_owner_bot_dm_normal_quote_and_plain_stay_messages_send_when_event_threading_disabled(self) -> None:
        cfg_disabled = {
            **self.cfg_with_log,
            "owner_bot_dm": {
                **self.cfg_with_log["owner_bot_dm"],
                "event_threading": {"enabled": False},
            },
        }
        ok_proc = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_msg_main_1"}}', stderr="")
        for mid in ("1000000000000000105", "1000000000000000106"):
            with self.subTest(reply_to=mid):
                args = self._make_dm_args(reply_to=mid, no_log=True)
                with (
                    mock.patch.object(feishu_reply, "_resolve_om_message_id") as mock_resolve,
                    mock.patch.object(feishu_reply.subprocess, "run", return_value=ok_proc) as mock_run,
                ):
                    with redirect_stdout(io.StringIO()) as stdout:
                        rc = feishu_reply._send_owner_bot_dm(
                            self.bot_dm,
                            "主界面普通回复",
                            "普通回复",
                            args,
                            cfg_disabled,
                            db_path=self.db_path,
                            om_cache_path=self.om_cache,
                        )
                self.assertEqual(rc, 0)
                mock_resolve.assert_not_called()
                cmd = mock_run.call_args.args[0]
                self.assertIn("+messages-send", cmd)
                self.assertNotIn("--reply-in-thread", cmd)
                out = json.loads(stdout.getvalue())
                self.assertEqual(out["mode"], "owner_bot_dm")
                self.assertNotIn("reply_in_thread", out)

    def test_owner_bot_dm_no_topic_override_stays_messages_send(self) -> None:
        args = self._make_dm_args(reply_to="1000000000000000102", no_topic=True, no_log=True)
        ok_proc = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_msg_main_2"}}', stderr="")
        with (
            mock.patch.object(feishu_reply, "_resolve_om_message_id") as mock_resolve,
            mock.patch.object(feishu_reply.subprocess, "run", return_value=ok_proc) as mock_run,
        ):
            with redirect_stdout(io.StringIO()) as stdout:
                rc = feishu_reply._send_owner_bot_dm(
                    self.bot_dm,
                    "显式主界面回复",
                    "主界面",
                    args,
                    self.cfg_with_log,
                    db_path=self.db_path,
                    om_cache_path=self.om_cache,
                )
        self.assertEqual(rc, 0)
        mock_resolve.assert_not_called()
        cmd = mock_run.call_args.args[0]
        self.assertIn("+messages-send", cmd)
        self.assertNotIn("--reply-in-thread", cmd)
        self.assertEqual(json.loads(stdout.getvalue())["mode"], "owner_bot_dm")

    def test_owner_bot_dm_explicit_om_root_uses_reply_in_thread(self) -> None:
        args = self._make_dm_args(root="om_msg_explicit_root_999", no_log=True, execute=False)
        with redirect_stdout(io.StringIO()) as stdout:
            rc = feishu_reply._send_owner_bot_dm(
                self.bot_dm,
                "指定 root 进话题",
                None,
                args,
                self.cfg_with_log,
                db_path=self.db_path,
                om_cache_path=self.om_cache,
            )
        self.assertEqual(rc, 0)
        out = json.loads(stdout.getvalue())
        self.assertEqual(out["mode"], "owner_bot_dm_topic_reply")
        self.assertEqual(out["om_reply_to"], "om_msg_explicit_root_999")
        self.assertIn("--reply-in-thread", out["cmd"])

    def test_owner_bot_dm_topic_card_fallback_stays_in_thread_then_falls_back_to_main(self) -> None:
        args = self._make_dm_args(reply_to="1000000000000000102", no_log=True)
        err = SimpleNamespace(returncode=1, stdout="", stderr="card err")
        ok = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_msg_md_thread"}}', stderr="")
        with (
            mock.patch.object(feishu_reply, "_resolve_om_message_id", return_value="om_msg_root_2374"),
            mock.patch.object(feishu_reply.subprocess, "run", side_effect=[err, ok]) as mock_run,
        ):
            with redirect_stdout(io.StringIO()) as stdout:
                rc = feishu_reply._send_owner_bot_dm(
                    self.bot_dm,
                    "正文",
                    "标题",
                    args,
                    self.cfg_with_log,
                    db_path=self.db_path,
                )
        self.assertEqual(rc, 0)
        self.assertEqual(mock_run.call_count, 2)
        self.assertIn("--reply-in-thread", mock_run.call_args_list[1].args[0])
        self.assertIn("--markdown", mock_run.call_args_list[1].args[0])
        out = json.loads(stdout.getvalue())
        self.assertEqual(out["mode"], "owner_bot_dm_topic_reply")
        self.assertEqual(out["format"], "bot_markdown_fallback")

        ok_main = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_msg_main_fb"}}', stderr="")
        with (
            mock.patch.object(feishu_reply, "_resolve_om_message_id", return_value="om_msg_root_2374"),
            mock.patch.object(feishu_reply.subprocess, "run", side_effect=[err, err, ok_main]) as mock_run2,
        ):
            with redirect_stdout(io.StringIO()) as stdout2, redirect_stderr(io.StringIO()):
                rc2 = feishu_reply._send_owner_bot_dm(
                    self.bot_dm,
                    "正文",
                    "标题",
                    args,
                    self.cfg_with_log,
                    db_path=self.db_path,
                )
        self.assertEqual(rc2, 0)
        self.assertEqual(mock_run2.call_count, 3)
        self.assertIn("+messages-send", mock_run2.call_args_list[2].args[0])
        out2 = json.loads(stdout2.getvalue())
        self.assertEqual(out2["mode"], "owner_bot_dm+topic_fallback")

    def test_owner_bot_dm_unresolved_om_id_falls_back_gracefully(self) -> None:
        args = self._make_dm_args(reply_to="1000000000000000102", no_log=True)
        ok_main = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_msg_main_3"}}', stderr="")
        with (
            mock.patch.object(feishu_reply, "_resolve_om_message_id", return_value=""),
            mock.patch.object(feishu_reply.subprocess, "run", return_value=ok_main) as mock_run,
        ):
            with redirect_stdout(io.StringIO()) as stdout, redirect_stderr(io.StringIO()) as stderr:
                rc = feishu_reply._send_owner_bot_dm(
                    self.bot_dm,
                    "正文",
                    "标题",
                    args,
                    self.cfg_with_log,
                    db_path=self.db_path,
                )
        self.assertEqual(rc, 0)
        self.assertIn("falling back to normal bot DM send", stderr.getvalue())
        self.assertIn("+messages-send", mock_run.call_args.args[0])
        self.assertEqual(json.loads(stdout.getvalue())["mode"], "owner_bot_dm")

    def test_digest_card_style_groups_sections_and_footer(self) -> None:
        card_raw = feishu_reply._build_bot_card_json(
            "概览一句\n\n## 今日进展\n- 完成 A\n\n## 待确认\n- 确认 B",
            "每日进展摘要",
            card_style="digest",
            card_footer="自动汇总 · 仅做参考",
        )
        card = json.loads(card_raw)
        self.assertEqual(card["schema"], "2.0")
        self.assertNotIn("header", card)
        elements = card["body"]["elements"]
        col_sets = [el for el in elements if el.get("tag") == "column_set"]
        self.assertEqual(len(col_sets), 2)
        self.assertTrue(any("每日进展摘要" in str(el.get("content") or "") for el in elements))
        self.assertTrue(any("自动汇总 · 仅做参考" in str(el.get("content") or "") for el in elements))

    # ------------------------------------------------------------------
    # 3. `router_state.resolve_reply_chain_target` for multi-turn P2P topics
    # ------------------------------------------------------------------
    def test_router_state_multiturn_p2p_topic_falls_back_to_root_id(self) -> None:
        self.om_cache.write_text(
            json.dumps({"map": {"1000000000000000101": "om_msg_root_2374"}}, ensure_ascii=False),
            encoding="utf-8",
        )
        self.dispatch_log.write_text(
            json.dumps(
                {
                    "ts": "2026-12-22T10:37:35",
                    "chat_id": self.bot_dm_chat,
                    "sent_msg_id": "om_msg_root_2374",
                    "source_thread": "mcp:worker-research",
                    "summary": "架构调研与价值评估",
                },
                ensure_ascii=False,
            )
            + "\n",
            encoding="utf-8",
        )
        ev = {
            "chat_id": self.bot_dm_chat,
            "msg_id": "1000000000000000103",
            "parent_id": "1000000000000000102",
            "root_id": "1000000000000000101",
            "position": -3,
            "scope": "chat",
            "content": "再补充一个细节",
        }
        hit = router_state.resolve_reply_chain_target(
            ev,
            self.cfg_with_log,
            db_path=self.db_path,
            dispatch_log_path=self.dispatch_log,
            om_cache_path=self.om_cache,
        )
        self.assertIsNotNone(hit)
        self.assertEqual(hit["thread_id"], "mcp:worker-research")
        self.assertEqual(hit["matched_via"], "om_cache")
        self.assertEqual(hit["topic_key"], "1000000000000000101")

        # Verify P2P topic dispatch formatting includes `--reply-in-thread` hint
        ev_with_bound = dict(ev, bound=hit, chat_name="AvatarBot", sender_name="Owner", time="2026-12-22 10:40:00")
        msg = router_state._format_bound_topic_dispatch_message("mcp:worker-research", [ev_with_bound])
        self.assertIn("话题内追问直投", msg)
        self.assertIn("--reply-in-thread", msg)

    def test_router_state_p2p_topic_matches_prior_topic_root_dispatch_log(self) -> None:
        self.dispatch_log.write_text(
            json.dumps(
                {
                    "ts": "2026-12-22T10:40:00",
                    "chat_id": self.bot_dm_chat,
                    "sent_msg_id": "om_msg_thread_reply_1",
                    "root_id": "1000000000000000106",
                    "source_thread": "mcp:owner-topic-worker",
                    "summary": "私聊话题回复",
                },
                ensure_ascii=False,
            )
            + "\n",
            encoding="utf-8",
        )
        ev = {
            "chat_id": self.bot_dm_chat,
            "msg_id": "1000000000000000107",
            "parent_id": "1000000000000000106",
            "root_id": "1000000000000000106",
            "position": -3,
            "scope": "chat",
            "content": "继续在这个话题聊",
        }
        hit = router_state.resolve_reply_chain_target(
            ev,
            self.cfg_with_log,
            db_path=self.db_path,
            dispatch_log_path=self.dispatch_log,
            om_cache_path=self.om_cache,
        )
        self.assertIsNotNone(hit)
        self.assertEqual(hit["thread_id"], "mcp:owner-topic-worker")
        self.assertEqual(hit["matched_via"], "topic_root_dispatch")

    # ------------------------------------------------------------------
    # 4. Dynamic bot-name summon trigger word (without `@`)
    # ------------------------------------------------------------------
    def test_dynamic_bot_name_trigger_word_inbound_outgoing_and_guard(self) -> None:
        cfg_path = self.tmp_dir / "cfg.json"
        cfg_path.write_text(json.dumps(self.cfg_with_log, ensure_ascii=False), encoding="utf-8")
        now_ts = int(time.time())

        # Inbound P2P message starting with configured bot name + punctuation -> Layer 1 inbound_ai_summon
        rid_in = _insert_msg(
            self.con,
            msg_id="1000000000000000301",
            chat_id=self.peer_p2p_chat,
            chat_name="Colleague",
            chat_type=1,
            sender_id="1000000000000000030",
            sender_name="Colleague",
            direction="in",
            content="小助手，写一个简短的版本管理文档",
            create_time=now_ts - 10,
        )
        con_ro = larkx_watch.open_ro_db(self.db_path)
        try:
            row_in = con_ro.execute("SELECT * FROM messages WHERE id = ?", (rid_in,)).fetchone()
        finally:
            con_ro.close()
        dec = decision_gate.evaluate_row(row_in, self.db_path, config_path=cfg_path)
        self.assertEqual(dec["action"], "WAKE")
        self.assertEqual(dec["layer"], "rule")
        self.assertEqual(dec["category"], "inbound_ai_summon")

        # Inbound helper positive & negative boundary cases
        for pos in (
            "小助手，帮我看看",
            "小助手 查下日志",
            "小助手：总结一下",
            "@Owner 小助手，帮我看看",
            "@Owner 小助手",
            "AvatarBot, check logs",
            "ai 帮我看下",
        ):
            self.assertTrue(
                decision_gate._matches_inbound_ai_summon(pos, ["Owner"], ["AvatarBot", "小助手"]),
                f"expected match: {pos}",
            )
        for neg in (
            "我是个小助手，请问怎么用",
            "这个小助手用户反馈不错",
            "小助手教程在哪里",
            "@Owner 小助手用户反馈报错",
        ):
            self.assertFalse(
                decision_gate._matches_inbound_ai_summon(neg, ["Owner"], ["AvatarBot", "小助手"]),
                f"unexpected match: {neg}",
            )

        # Outgoing owner_ai_summon positive & negative cases
        rid_pos1 = _insert_msg(
            self.con,
            msg_id="1000000000000000302",
            chat_id=self.peer_p2p_chat,
            chat_name="Colleague",
            chat_type=1,
            sender_id=self.owner_uid,
            sender_name="Owner",
            direction="out",
            content="小助手，整理一下这个需求",
            create_time=now_ts - 8,
        )
        rid_pos2 = _insert_msg(
            self.con,
            msg_id="1000000000000000303",
            chat_id=self.group_chat,
            chat_name="Project Group",
            chat_type=2,
            sender_id=self.owner_uid,
            sender_name="Owner",
            direction="out",
            content="@Colleague 小助手，帮查一下这个问题",
            create_time=now_ts - 7,
        )
        rid_neg1 = _insert_msg(
            self.con,
            msg_id="1000000000000000304",
            chat_id=self.peer_p2p_chat,
            chat_name="Colleague",
            chat_type=1,
            sender_id=self.owner_uid,
            sender_name="Owner",
            direction="out",
            content="小助手用户反馈不错",
            create_time=now_ts - 6,
        )
        rid_neg2 = _insert_msg(
            self.con,
            msg_id="1000000000000000305",
            chat_id=self.peer_p2p_chat,
            chat_name="Colleague",
            chat_type=1,
            sender_id=self.owner_uid,
            sender_name="Owner",
            direction="out",
            content="小助手 刚回的那个有点长",
            create_time=now_ts - 5,
        )
        out_matched, _ = feishu_inbox_daemon._query_outgoing_ai_summons(
            self.db_path,
            0,
            gate_cfg=self.cfg_with_log,
            ai_sent_ids=set(),
            bindings_file=self.bindings_path,
        )
        out_by_id = {int(r["id"]): cat for r, cat, _ in out_matched}
        self.assertEqual(out_by_id.get(rid_pos1), "owner_ai_summon")
        self.assertEqual(out_by_id.get(rid_pos2), "owner_ai_summon")
        self.assertNotIn(rid_neg1, out_by_id)
        self.assertNotIn(rid_neg2, out_by_id)

        # Guard & outgoing topic helper consistency
        bot_set = {"AvatarBot", "小助手"}
        for pos in ("小助手 帮查下", "小助手，帮查下", "@Colleague 小助手，帮查下", "[富文本] 小助手，帮查下", "@小助手 查下"):
            self.assertTrue(larkx_watch._is_owner_summon_for_guard(pos, bot_set), f"guard expected match: {pos}")
        for neg in ("我是小助手，问个问题", "小助手用户反馈报错"):
            self.assertFalse(larkx_watch._is_owner_summon_for_guard(neg, bot_set), f"guard unexpected match: {neg}")
            self.assertFalse(decision_gate._matches_outgoing_ai_word(neg, list(bot_set)), f"topic unexpected match: {neg}")
        for pos in ("小助手，帮查下", "[富文本] 小助手 查下", "@Colleague 小助手，帮查下", "ai 查下"):
            self.assertTrue(decision_gate._matches_outgoing_ai_word(pos, list(bot_set)), f"topic expected match: {pos}")


if __name__ == "__main__":
    unittest.main()
