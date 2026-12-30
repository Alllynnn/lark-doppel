#!/usr/bin/env python3
"""Offline unit tests for lightweight native im/v1/messages lookup and batch om-id cache warming."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import feishu_reply as reply  # noqa: E402


def _response(data, **fields):
    return subprocess.CompletedProcess([], 0, json.dumps({"data": data, **fields}))


def _item(pos, mid, content=""):
    return {
        "message_id": mid,
        "message_position": pos,
        "create_time": "1700000000000",
        "body": {"content": content},
    }


class TestOmIdResolution(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Path(tmp.name) / "messages.db"
        self.cache = Path(tmp.name) / "om-id-cache.json"

        run_patcher = mock.patch.object(subprocess, "run")
        self.run_cli = run_patcher.start()
        self.addCleanup(run_patcher.stop)

        cli_patcher = mock.patch.object(reply, "_find_lark_cli", return_value="lark-cli")
        cli_patcher.start()
        self.addCleanup(cli_patcher.stop)

    def resolve(self, mid: str) -> str:
        return reply._resolve_om_message_id(self.db, "oc_test", mid, cache_path=self.cache)

    def mapping(self):
        return json.loads(self.cache.read_text(encoding="utf-8"))["map"]

    def test_native_window_and_snippets(self):
        post = {
            "zh_cn": {
                "title": "标题",
                "content": [[{"tag": "text", "text": "正文"}, {"tag": "a", "text": "链接"}]],
            }
        }
        items = [
            _item("9", "om_test_a", json.dumps({"text": '引号"和换行\n原文'})),
            _item(8, "om_test_b", json.dumps(post)),
            _item(7, "om_test_c", "{plain"),
            _item(6, "om_test_d", '{"other":"raw"}'),
        ]
        self.run_cli.return_value = _response({"items": items}, ok=True)
        msgs = reply._query_bot_chat_messages(
            "oc_test", 99, "2024-01-01T08:00:00+08:00", "2024-01-01T00:02:00.999Z"
        )
        self.run_cli.assert_called_once()
        cmd = self.run_cli.call_args.args[0]
        self.assertEqual(
            cmd[:7],
            ["lark-cli", "api", "GET", "/open-apis/im/v1/messages", "--as", "bot", "--params"],
        )
        self.assertEqual(
            json.loads(cmd[7]),
            {
                "container_id_type": "chat",
                "container_id": "oc_test",
                "page_size": 50,
                "sort_type": "ByCreateTimeDesc",
                "start_time": "1704067200",
                "end_time": "1704067320",
            },
        )
        self.assertEqual(msgs[0]["create_time"], items[0]["create_time"])
        self.assertEqual(msgs[0]["message_position"], "9")
        self.assertEqual(msgs[0]["content"], '引号"和换行\n原文')
        self.assertEqual(reply._match_om_id_in_messages(msgs, -3, "[富文本]正文链接"), "om_test_b")
        self.assertIn("标题", msgs[1]["content"])
        self.assertEqual(msgs[2]["content"], "{plain")
        self.assertEqual(msgs[3]["content"], '{"other":"raw"}')

    def test_empty_page_and_legacy_envelope(self):
        legacy = [{"message_id": "om_test_old", "content": "原文"}]
        self.run_cli.side_effect = [_response({"items": []}, code=0), _response({"messages": legacy})]
        self.assertEqual(reply._query_bot_chat_messages("oc_test", 1), [])
        self.run_cli.assert_called_once()
        params = json.loads(self.run_cli.call_args.args[0][-1])
        self.assertEqual(params["page_size"], 5)
        self.assertNotIn("start_time", params)
        self.assertNotIn("end_time", params)
        self.assertEqual(reply._query_bot_chat_messages("oc_test"), legacy)
        self.assertEqual(self.run_cli.call_count, 2)

    def test_native_failure_retries_legacy(self):
        valid = {"items": [_item(2, "om_test_wrong")]}
        failures = [
            subprocess.CompletedProcess([], 1, json.dumps({"data": valid})),
            subprocess.CompletedProcess([], 0, "{"),
            _response(valid, code=42),
            _response(valid, ok=False),
            _response(valid, code=False),
            _response({}),
            _response({"items": [None]}),
            _response({"items": [{}]}),
        ]
        legacy = [{"message_id": "om_test_old", "content": "old"}]
        start, end = "2024-01-01T00:00:00Z", "2024-01-01T00:01:00Z"
        for failure in failures:
            with self.subTest(failure=failure):
                self.run_cli.reset_mock()
                self.run_cli.side_effect = [failure, _response({"messages": legacy})]
                self.assertEqual(reply._query_bot_chat_messages("oc_test", 1, start, end), legacy)
                self.assertEqual(self.run_cli.call_count, 2)
                self.assertEqual(
                    self.run_cli.call_args.args[0],
                    [
                        "lark-cli",
                        "im",
                        "+chat-messages-list",
                        "--chat-id",
                        "oc_test",
                        "--as",
                        "bot",
                        "--no-reactions",
                        "--page-size",
                        "5",
                        "--format",
                        "json",
                        "--start",
                        start,
                        "--end",
                        end,
                    ],
                )

    def test_native_timeout_fails_fast_without_legacy_fallback(self):
        self.run_cli.side_effect = subprocess.TimeoutExpired("api", 8)
        self.assertEqual(reply._query_bot_chat_messages("oc_test", 10), [])
        self.run_cli.assert_called_once()
        self.assertEqual(self.run_cli.call_args.kwargs["timeout"], 8)

    def create_db(self):
        con = sqlite3.connect(self.db)
        try:
            con.execute(
                """CREATE TABLE messages (id INTEGER PRIMARY KEY, msg_id TEXT, chat_id TEXT,
                chat_name, chat_type, scope, position INTEGER, root_id, parent_id, anchor, sender_id,
                sender_name, direction, create_time INTEGER, content)"""
            )
            con.executemany(
                "INSERT INTO messages(msg_id,chat_id,position,create_time) VALUES (?,?,?,1700000000000)",
                [
                    ("101", "7", 1),
                    ("102", "7", 2),
                    ("103", "7", -3),
                    ("104", "7", 0),
                    ("105", "7", 3),
                    ("999", "8", 2),
                    ("not_numeric", "7", 4),
                ],
            )
            con.commit()
        finally:
            con.close()

    def test_page_warms_neighbor_without_subprocess(self):
        self.create_db()
        items = [
            _item("1", "om_test_one"),
            _item(2, "om_test_two"),
            _item(-3, "om_test_topic"),
            _item(0, "om_test_zero"),
            _item(3, "invalid"),
            _item(4, "om_test_four"),
            _item("bad", "om_test_bad"),
        ]
        self.run_cli.return_value = _response({"items": items})
        statements = []
        connect = sqlite3.connect

        def traced(database, **kwargs):
            con = connect(database, **kwargs)
            con.set_trace_callback(statements.append)
            return con

        with (
            mock.patch.object(sqlite3, "connect", side_effect=traced) as opened,
            mock.patch.object(reply, "_save_json_atomic", wraps=reply._save_json_atomic) as save,
        ):
            self.assertEqual(self.resolve("101"), "om_test_one")
            save.assert_called_once()
            self.assertEqual(self.mapping(), {"101": "om_test_one", "102": "om_test_two"})
            self.assertEqual(len(statements), 2)  # target metadata + one page query
            self.assertIn("position IN", statements[1])
            self.assertIn("mode=ro", opened.call_args.args[0])
            self.assertTrue(opened.call_args.kwargs["uri"])
            self.run_cli.assert_called_once()
            self.run_cli.reset_mock()
            self.assertEqual(self.resolve("102"), "om_test_two")
            self.run_cli.assert_not_called()
            self.assertEqual(len(statements), 2)

    def test_latest_page_after_window_miss(self):
        self.create_db()
        self.run_cli.side_effect = [
            _response({"items": []}),
            _response({"items": [_item(1, "om_test_a"), _item(2, "om_test_b")]}),
        ]
        self.assertEqual(self.resolve("101"), "om_test_a")
        self.assertEqual(self.mapping(), {"101": "om_test_a", "102": "om_test_b"})
        self.assertEqual(self.run_cli.call_count, 2)
        self.assertNotIn("start_time", json.loads(self.run_cli.call_args.args[0][-1]))

    def test_topic_snippet_and_positive_neighbor_share_one_write(self):
        self.create_db()
        self.run_cli.return_value = _response(
            {"items": [_item(-3, "om_test_topic", '{"text":"来自话题"}'), _item(2, "om_test_neighbor")]}
        )
        with (
            mock.patch.object(
                reply,
                "_lookup_message",
                return_value={"position": -3, "chat_id": "7", "content": "来自话题"},
            ),
            mock.patch.object(reply, "_save_json_atomic", wraps=reply._save_json_atomic) as save,
        ):
            self.assertEqual(self.resolve("103"), "om_test_topic")
            save.assert_called_once()
        self.assertEqual(self.mapping(), {"103": "om_test_topic", "102": "om_test_neighbor"})

    def test_metadata_db_open_failure_is_nonfatal(self):
        self.db.touch()
        with mock.patch.object(sqlite3, "connect", side_effect=sqlite3.OperationalError("locked")):
            self.assertEqual(self.resolve("101"), "")
        self.run_cli.assert_not_called()
        self.assertFalse(self.cache.exists())

    def test_db_unavailable_keeps_single_match(self):
        self.run_cli.return_value = _response(
            {"items": [_item(1, "om_test_first"), _item(2, "om_test_second")]}
        )
        for i, chat in enumerate(["7", "", "7"]):
            if i == 1:
                self.db.write_bytes(b"invalid SQLite")
            with self.subTest(i=i), mock.patch.object(
                reply, "_lookup_message", return_value={"position": 1, "chat_id": chat}
            ):
                self.assertEqual(self.resolve(str(i)), "om_test_first")
                self.assertEqual(self.mapping(), {str(k): "om_test_first" for k in range(i + 1)})

    def test_cross_chat_timestamp_mismatch_blocks_cache_poisoning(self):
        self.create_db()
        # Simulate API returning messages from another chat (same positions 1,2, but create_time off by 1 hour)
        wrong_chat_items = [
            {
                "message_id": "om_test_wrong_1",
                "message_position": "1",
                "create_time": "1700003600000",
                "body": {"content": "{}"},
            },
            {
                "message_id": "om_test_wrong_2",
                "message_position": "2",
                "create_time": "1700003605000",
                "body": {"content": "{}"},
            },
        ]
        pairs = reply._page_om_ids(self.db, "7", wrong_chat_items)
        self.assertEqual(pairs, {})

        # Within 10s skew (seconds in DB vs ms in API) should match cleanly
        con = sqlite3.connect(self.db)
        try:
            con.execute("UPDATE messages SET create_time = 1700000002 WHERE msg_id = '102'")
            con.commit()
        finally:
            con.close()
        ok_items = [
            {
                "message_id": "om_test_ok_2",
                "message_position": "2",
                "create_time": "1700000000500",
                "body": {"content": "{}"},
            },
        ]
        self.assertEqual(reply._page_om_ids(self.db, "7", ok_items), {"102": "om_test_ok_2"})

    def test_missing_pos_and_snippet_short_circuits(self):
        self.create_db()
        self.assertEqual(self.resolve("104"), "")  # pos=0 and content=None
        self.assertEqual(self.resolve("999999"), "")  # not in DB
        self.run_cli.assert_not_called()

    def test_batch_trim_and_single_compatibility(self):
        self.assertEqual(reply._cache_om_ids_batch(self.cache, {"": "om_test_bad", "1": "bad"}), 0)
        self.assertFalse(self.cache.exists())
        self.assertIsNone(reply._cache_om_id(self.cache, "legacy", "om_test_legacy"))
        self.assertEqual(self.mapping()["legacy"], "om_test_legacy")
        pairs = {str(i): f"om_test_{i}" for i in range(1999)}
        self.assertEqual(reply._cache_om_ids_batch(self.cache, pairs), 1999)
        self.assertEqual(len(self.mapping()), 2000)
        reply._cache_om_ids_batch(self.cache, {"1999": "om_test_1999"})
        self.assertEqual(self.mapping(), {str(i): f"om_test_{i}" for i in range(500, 2000)})


if __name__ == "__main__":
    unittest.main()
