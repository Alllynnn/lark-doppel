"""Offline regression tests for the inbox, approval spool and dispatch boundaries."""
import argparse
import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing, redirect_stdout
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import bot_p2p_watcher as p2p
import card_action_handler
import decision_gate
import feishu_inbox_daemon as daemon
import feishu_reply
import identity_policy
import larkx_watch
import platform_compat
import router_state as router
import state_ledger


def frame(*events):
    return json.dumps({"events": events}, ensure_ascii=False) + "\n"


class InboxReliability(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.queue = self.root / "inbox-queue.jsonl"
        self.proc = self.root / "processed_cursor.json"
        self.db = self.root / "messages.db"
        self.config = self.root / "config.json"
        self.config.write_text("{}", encoding="utf-8")
        self.args = argparse.Namespace(config=str(self.config), lane="main_inbox", last_id=11)
        for patch in (
            mock.patch.object(router, "STATE_DIR", self.root),
            mock.patch.object(router, "SPAN_TRACE_FILE", self.root / "span.jsonl"),
            mock.patch.object(router, "_enrich_events", side_effect=lambda events, cfg: events),
            mock.patch.object(router, "build_recent_active_threads", return_value=[]),
            mock.patch.object(router, "_load_memory_md_summary", return_value=""),
            mock.patch.object(router, "_load_open_task_cards_summary", return_value={}),
            mock.patch.object(state_ledger, "_default_db_path", return_value=self.root / "ledger.db"),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def read_state(self):
        return json.loads(self.proc.read_text(encoding="utf-8"))

    def run_cli(self, fn, **kwargs):
        buf = io.StringIO()
        args = argparse.Namespace(**{**vars(self.args), **kwargs})
        with redirect_stdout(buf):
            self.assertEqual(fn(args), 0)
        return json.loads(buf.getvalue())

    def test_inbound_between_queries_waits_for_next_snapshot(self):
        with closing(sqlite3.connect(self.db)) as con:
            con.execute("""CREATE TABLE messages (id INTEGER PRIMARY KEY, msg_id, chat_id,
                chat_name, chat_type, scope, position, root_id, parent_id, anchor, sender_id,
                sender_name, msg_type, msg_type_name, content, create_time, direction, stored_at)""")
            con.execute("INSERT INTO messages(id,direction) VALUES(100,'in')")
            con.commit()
            original = larkx_watch._query_new_rows

            def interleave(*args, **kwargs):
                result = original(*args, **kwargs)
                con.executemany(
                    "INSERT INTO messages(id,chat_id,chat_type,direction) VALUES(?, 'chat', 1, ?)",
                    [(101, "in"), (102, "out")],
                )
                con.commit()
                return result

            with mock.patch.object(larkx_watch, "_query_new_rows", side_effect=interleave):
                rows, _, cursor = daemon._scan_messages(self.db, 100, {}, set(), my_uid="")
            self.assertEqual((rows, cursor), ([], 100))
            rows, _, cursor = daemon._scan_messages(self.db, cursor, {}, set(), my_uid="")
            self.assertEqual(([r["id"] for r in rows], cursor), ([101], 102))

    def test_existing_corrupt_cursor_never_seeds_from_max(self):
        cur, mirror = self.root / "cursor", self.root / "mirror"
        with closing(sqlite3.connect(self.db)) as con:
            for table in ("messages", "message_reactions"):
                con.execute(f"CREATE TABLE {table}(id)")
                con.execute(f"INSERT INTO {table} VALUES(108)")
            con.commit()
        self.assertEqual(daemon._init_cursor(cur, mirror, self.db), 108)
        for bad in ("{", "{}", '{"last_id":true,"last_reaction_id":-1}'):
            cur.write_text(bad, encoding="utf-8")
            mirror.write_text(bad, encoding="utf-8")
            with self.assertRaises(ValueError):
                daemon._init_cursor(cur, mirror, self.db)
            with self.assertRaises(ValueError):
                daemon._init_reaction_cursor(cur, self.db)
            self.assertEqual(cur.read_text(encoding="utf-8"), bad)
        mirror.write_text('{"last_id":100}', encoding="utf-8")
        self.assertEqual(daemon._init_cursor(cur, mirror, self.db), 100)
        self.assertEqual(larkx_watch._load_state(cur), 100)

    def test_lf_only_keeps_unicode_batch(self):
        for sep in ("\u2028", "\u2029", "\x85"):
            with self.subTest(sep=repr(sep)):
                self.queue.write_text(frame({"id": 41, "content": "a"+sep+"b"}, {"id": 42})
                                      + frame({"id": 43}), encoding="utf-8")
                events = router._read_unprocessed_events(self.queue, 40)
                self.assertEqual([e["id"] for e in events], [41, 42, 43])
                self.assertEqual(events[0]["content"], "a"+sep+"b")

    def test_compaction_and_fallback_serialize_on_same_lock(self):
        self.proc.write_text('{"last_processed_id":500}', encoding="utf-8")
        self.queue.write_text(frame({"id": 501, "content": "\u2028"}) +
                              frame({"id": 0, "gate": {"category": "system_alert"}}) +
                              frame({"id": 1}) * 500, encoding="utf-8")
        started, done = threading.Event(), threading.Event()
        original = platform_compat.atomic_write_text

        def append():
            started.set()
            router._append_fallback_to_main_inbox([{"id": 503}])
            done.set()

        worker = threading.Thread(target=append)
        def during_replace(path, *args, **kwargs):
            worker.start()
            self.assertTrue(started.wait(3))
            self.assertFalse(done.wait(0.1))
            return original(path, *args, **kwargs)

        with mock.patch.object(platform_compat, "atomic_write_text", side_effect=during_replace):
            self.assertTrue(daemon._append_queue(self.queue, {"events": [{"id": 502}]}, self.proc))
        worker.join(4)
        self.assertTrue(done.is_set())
        events = router._read_unprocessed_events(self.queue, 500)
        self.assertEqual(sorted(e["id"] for e in events), [0, 501, 502, 503])

    def test_queue_failure_never_advances_through_bad_frame(self):
        self.queue.write_bytes(b'{"events":[')
        self.assertFalse(daemon._append_queue(self.queue, {"events": [{"id": 9}]}))
        self.assertEqual(self.queue.read_bytes(), b'{"events":[')
        self.queue.write_text('{"events":[\n' + frame({"id": 9}), encoding="utf-8")
        with self.assertRaises(ValueError):
            router._read_unprocessed_events(self.queue, 0)

    def test_append_fsync_failure_blocks_ack_but_trim_failure_does_not_repeat_append(self):
        with mock.patch("os.fsync", side_effect=OSError("disk")):
            self.assertFalse(daemon._append_queue(self.queue, {"events": [{"id": 2}]}))
        self.queue.write_text(frame({"id": 1}) * 501, encoding="utf-8")
        with mock.patch.object(platform_compat, "atomic_write_text", side_effect=OSError("trim")):
            self.assertTrue(daemon._append_queue(self.queue, {"events": [{"id": 3}]}))
        self.assertEqual(self.queue.read_bytes().count(b'"id": 3'), 1)

    def dispatch(self, send):
        return router.dispatch_bound_lane("main_inbox", {}, daemon_zero_hop=True, send_fn=send)

    def test_reaction_not_deduped_by_original_message(self):
        cache = self.root / "zero-hop-sent-dedupe.json"
        cache.write_text(json.dumps({"t|m10": time.time()}), encoding="utf-8")
        base = {"msg_id": "m10", "bound": {"thread_id": "t"}, "chat_id": "c"}
        reaction = dict(base, event_kind="reaction", reaction_id=77)
        self.queue.write_text(frame(reaction), encoding="utf-8")
        send = mock.Mock(return_value=(True, {"runId": "r"}, ""))
        with mock.patch.object(router, "state_ledger", None):
            self.dispatch(send)
            self.assertEqual(send.call_count, 1)
            self.assertEqual(self.read_state()["last_processed_reaction_id"], 77)
            self.proc.unlink()
            self.dispatch(send)
            self.assertEqual(send.call_count, 1)
            self.queue.write_text(frame(dict(reaction, reaction_id=78)), encoding="utf-8")
            self.dispatch(send)
            self.assertEqual(send.call_count, 2)
            self.queue.write_text(frame(dict(base, event_kind="bot_p2p_message", bot_p2p_id=78)), encoding="utf-8")
            self.dispatch(send)
            self.assertEqual(send.call_count, 3)
            self.assertEqual(self.read_state()["last_processed_bot_p2p_id"], 78)
            self.dispatch(send)
            self.assertEqual(send.call_count, 3)

    def test_ledger_ack_is_scoped_to_one_event_and_target(self):
        base = {"msg_id": "m", "bound": {"thread_id": "t"}, "chat_id": "c"}
        msg = dict(base, id=10)
        react = dict(base, event_kind="reaction", reaction_id=11)
        bp = dict(base, event_kind="bot_p2p_message", bot_p2p_id=11)
        db = self.root / "ledger.db"
        with mock.patch.dict(os.environ, {"FEISHU_TEST_MODE": "0"}):
            self.assertEqual(state_ledger.record_queued_events("main_inbox", [msg, react, bp], db_path=db), 3)
            self.queue.write_text(frame(msg), encoding="utf-8")
            send = mock.Mock(return_value=(True, {"runId": "r"}, ""))
            self.dispatch(send)
            with closing(sqlite3.connect(db)) as con:
                rows = con.execute("SELECT event_kind FROM events WHERE status='dispatched'").fetchall()
                self.assertEqual(rows, [("message",)])
            for target, expected in [("t", 2), ("t", 2), ("other", 3)]:
                self.proc.unlink()
                (self.root / "zero-hop-sent-dedupe.json").unlink(missing_ok=True)
                self.queue.write_text(frame(dict(react, bound={"thread_id": target})), encoding="utf-8")
                self.dispatch(send)
                self.assertEqual(send.call_count, expected)

    def test_same_thread_different_reply_scopes_are_separate(self):
        base = {"msg_id": "m", "bound": {"thread_id": "t"}, "chat_id": "c", "root_id": "a"}
        self.queue.write_text(frame(dict(base, id=1), dict(base, id=2, chat_id="other", msg_id="n"),
                                    dict(base, id=3, root_id="b", msg_id="o"),
                                    dict(base, id=4, reply_identity="bot", msg_id="p")), encoding="utf-8")
        send = mock.Mock(return_value=(True, {}, ""))
        self.dispatch(send)
        self.assertEqual(send.call_count, 4)

    def test_cli_negative_receipt_keeps_queue_pending(self):
        self.queue.write_text(frame({"id": 1, "bound": {"thread_id": "t"}}), encoding="utf-8")
        with mock.patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, '{"ok":false}', "")):
            self.assertFalse(self.dispatch(None)["ok"])
        self.assertFalse(self.proc.exists())
        self.assertFalse((self.root / "zero-hop-sent-dedupe.json").exists())

    def test_cli_requires_positive_receipt(self):
        for raw in ("", "bad", "[]", "{}", '{"ok":false}', '{"ok":0}', '{"ok":"false"}',
                    '{"ok":false,"runId":"r"}', '{"error":"denied","ok":true}', '{"status":"failed","runId":"r"}'):
            with self.subTest(raw=raw), mock.patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, raw, "")):
                self.assertFalse(router.t3_cli_thread_send("t", "body")[0])
        for raw in ('{"ok":true}', '{"runId":"r","status":"queued"}'):
            with mock.patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, raw, "")):
                self.assertTrue(router.t3_cli_thread_send("t", "body")[0])

    def test_ack_cannot_borrow_another_pull(self):
        self.proc.write_text('{"last_processed_id":10,"last_processed_reaction_id":8,"custom":"keep"}', encoding="utf-8")
        self.queue.write_text(frame({"id": 11}), encoding="utf-8")
        self.run_cli(router.cmd_pull)
        alert = {"id": 0, "time": "2099-01-01T00:00:00", "gate": {"category": "system_alert"}}
        daemon._append_queue(self.queue, {"events": [
            {"event_kind": "reaction", "reaction_id": 9},
            {"event_kind": "bot_p2p_message", "bot_p2p_id": 12}, alert]})
        self.run_cli(router.cmd_pull)
        self.assertEqual(self.run_cli(router.cmd_ack)["remaining_count"], 3)
        self.assertEqual(self.read_state()["last_processed_reaction_id"], 8)
        self.assertEqual(self.read_state()["custom"], "keep")
        self.assertEqual(self.run_cli(router.cmd_ack, last_reaction_id=9, last_bot_p2p_id=12,
                                      last_alert_ts=alert["time"])["remaining_count"], 0)

    def test_two_reaction_pulls_require_explicit_ack(self):
        self.queue.write_text(frame({"event_kind": "reaction", "reaction_id": 3}), encoding="utf-8")
        self.run_cli(router.cmd_pull)
        daemon._append_queue(self.queue, {"events": [{"event_kind": "reaction", "reaction_id": 4}]})
        self.run_cli(router.cmd_pull)
        self.assertEqual(self.run_cli(router.cmd_ack, last_id=0)["remaining_count"], 2)
        self.assertEqual(self.run_cli(router.cmd_ack, last_id=0, last_reaction_id=3)["remaining_count"], 1)

    def test_slow_pull_and_dispatch_never_regress_ack(self):
        self.proc.write_text('{"last_processed_id":10}', encoding="utf-8")
        self.queue.write_text(frame({"id": 12, "bound": {"thread_id": "t"}}), encoding="utf-8")
        def concurrent_ack(events, cfg):
            with mock.patch.object(router, "_enrich_events", side_effect=lambda e, c: e):
                self.run_cli(router.cmd_ack, last_id=11, last_bot_p2p_id=7)
            return events
        with mock.patch.object(router, "_enrich_events", side_effect=concurrent_ack):
            self.run_cli(router.cmd_pull)
        self.assertEqual(self.read_state()["last_processed_id"], 11)
        def send(*args):
            self.run_cli(router.cmd_ack, last_id=13, last_reaction_id=42)
            return True, {}, ""
        self.dispatch(send)
        self.assertEqual(self.read_state()["last_processed_id"], 13)
        self.assertEqual(self.read_state()["last_processed_reaction_id"], 42)
        self.assertEqual(self.read_state()["last_processed_bot_p2p_id"], 7)

    def test_om_cache_reports_write_failure_and_preserves_invalid_input(self):
        cache = self.root / "om-id-cache.json"
        for bad in ("{", '{"map":[]}'):
            cache.write_text(bad, encoding="utf-8")
            self.assertEqual(feishu_reply._cache_om_ids_batch(cache, {"1": "om_a"}), 0)
            self.assertEqual(cache.read_text(encoding="utf-8"), bad)
        cache.write_text('{"map":{"1":"om_a"}}', encoding="utf-8")
        with mock.patch.object(platform_compat, "atomic_write_text", side_effect=OSError("disk")):
            self.assertEqual(feishu_reply._cache_om_ids_batch(cache, {"2": "om_b"}), 0)
        self.assertEqual(json.loads(cache.read_text(encoding="utf-8"))["map"], {"1": "om_a"})

    def watcher(self):
        return p2p.BotP2PWatcher(
            cfg_loader=lambda: {"bot_p2p_dm": {"fetch_recent_context": False}},
            state_file=self.root / "state.json", replay_file=self.root / "spool.jsonl",
            user_lookup_fn=lambda oid: oid, log_fn=lambda msg: None,
        )

    def spool(self, mid):
        rec = {"approval_id": "a", "sender_open_id": "ou_user", "raw_event": {
            "sender_id": "ou_user", "message_id": mid, "chat_id": "oc_chat", "content": "read\u2028this"}}
        with (self.root / "spool.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def test_replay_survives_interruption_and_partial_ack(self):
        self.spool("one")
        self.spool("two")
        self.spool("two")
        watcher = self.watcher()
        first = watcher.drain_events()
        self.assertEqual([ev["msg_id"] for ev in first], ["one", "two"])
        self.assertEqual(watcher.drain_events(), [])
        restarted = self.watcher()
        batch = restarted.drain_events()
        self.assertEqual([ev["msg_id"] for ev in batch], ["one", "two"])
        self.spool("three")
        restarted.ack_replay_events(batch[:1])
        restarted = self.watcher()
        remaining = restarted.drain_events()
        self.assertEqual([e["msg_id"] for e in remaining], ["two"])
        restarted.ack_replay_events(remaining)
        tail = restarted.drain_events()
        self.assertEqual([e["msg_id"] for e in tail], ["three"])
        restarted.ack_replay_events(tail)
        self.assertFalse(self.watcher().drain_events())

    def test_replay_materialize_failure_and_ack_io_error_are_retryable(self):
        self.spool("one")
        watcher = self.watcher()
        with mock.patch.object(watcher, "_materialize_event", side_effect=ValueError("input")):
            self.assertEqual(watcher.drain_events(), [])
        batch = watcher.drain_events()
        self.assertEqual(len(batch), 1)
        with mock.patch.object(platform_compat, "atomic_write_text", side_effect=OSError("disk")):
            with self.assertRaises(OSError):
                watcher.ack_replay_events(batch)
        self.assertEqual(len(self.watcher().drain_events()), 1)

    def test_unknown_or_missing_approval_cannot_grant_permanent_access(self):
        for aid in ("unknown", ""):
            res = p2p.resolve_pending_approval(
                decision="approve_permanent", approval_id=aid, sender_open_id="ou_user",
                operator_open_id="ou_owner", allowlist_file=self.root / "allow.json",
                pending_file=self.root / "pending.json", replay_file=self.root / "spool.jsonl",
            )
            self.assertFalse(res["ok"])
            self.assertFalse((self.root / "allow.json").exists())

    def test_malformed_permissions_do_not_grant_access(self):
        cfg = {"permissions": {"auto_reply_feishu": True, "identity_routing": {
            "enabled": "false", "identities": {"user": {"approval_policy": "auto_reply"}}}}}
        self.assertFalse(identity_policy.is_auto_reply_allowed(cfg, "chat")[0])
        self.assertFalse(identity_policy.is_auto_reply_allowed(
            {"permissions": {"auto_reply_feishu": True}}, "chat", identity="unknown")[0])
        self.assertEqual(card_action_handler._authorized_operator_ids(
            {"interactive_cards": {"authorized_open_ids": "ou_user"}}), set())

    def test_gate_degradation_never_sends_instant_ack(self):
        with mock.patch.object(daemon.threading, "Thread") as worker:
            dispatched = daemon._maybe_dispatch_instant_ack(
                {"instant_ack": {"enabled": True}, "name": "main_inbox"},
                {"chat_id": "chat", "msg_id": "m", "direction": "in", "reply_identity": "user",
                 "gate": {"layer": "fail_open"}},
                gate_cfg={"permissions": {"auto_reply_feishu": True}},
            )
            self.assertFalse(dispatched)
            worker.assert_not_called()

    def test_media_paths_and_size_checked_before_encoding(self):
        outside = self.root / "secret"
        outside.write_bytes(b"private")
        for mode in ("outside", "symlink", "oversize"):
            def download(**kwargs):
                path = kwargs["out_dir"] / "attachment"
                if mode == "outside":
                    path = outside
                elif mode == "symlink":
                    try:
                        path.symlink_to(outside)
                    except OSError:
                        self.skipTest("symlinks unavailable")
                else:
                    path.write_bytes(b"x" * 64)
                return [{"path": str(path), "bytes": 1}], "ok"
            with self.subTest(mode=mode), mock.patch.object(decision_gate, "_download_media_for_gate", side_effect=download), \
                 mock.patch.object(decision_gate, "_encode_image_part", return_value=(None, 0, "bad")) as encode:
                decision_gate._prepare_multimodal_parts({}, self.db, "image", {"image_max_raw_bytes": 32})
                encode.assert_not_called()

    def test_media_probe_does_not_inherit_credentials(self):
        with mock.patch.dict(os.environ, {"GATE_API_KEY": "test-only", "LARK_APP_SECRET": "test-only"}), \
             mock.patch("shutil.which", return_value="ffprobe"), mock.patch("subprocess.run") as run:
            decision_gate._probe_media_duration_secs(self.root / "a sample")
        env = run.call_args.kwargs["env"]
        self.assertNotIn("GATE_API_KEY", env)
        self.assertNotIn("LARK_APP_SECRET", env)

    def test_unscoped_or_invalid_expiry_cannot_authorize_send(self):
        path = self.root / "tokens.json"
        cfg = {"permissions": {"approval_tokens_file": str(path)}}
        for override in ({"target_chat_id": ""}, {"target_identity": ""}, {"expires_at": 0},
                         {"expires_at": "NaN"}, {"operator_open_id": ""}, {"expires_at": "bad"}):
            record = dict(target_chat_id="c", target_identity="user", source_thread="t",
                          operator_open_id="owner", expires_at=time.time() + 60)
            record.update(override)
            path.write_text(json.dumps({"tokens": {"test": record}}), encoding="utf-8")
            with self.subTest(override=override):
                result = identity_policy.verify_approval_token(
                    cfg, "test", chat_id="c", identity="user", source_thread="t")
                self.assertFalse(result[0])

    def test_confirmed_reply_with_conflicting_chat_never_sends(self):
        args = ["feishu_reply.py", "--config", str(self.config), "--chat-id", "c", "--reply-to",
                "10", "--as", "user", "--confirmed", "--execute", "--text", "test"]
        with mock.patch.object(sys, "argv", args), mock.patch.object(feishu_reply, "_lookup_message",
                return_value={"chat_id": "other", "chat_name": "other", "chat_type": 2}), \
                mock.patch.object(larkx_watch, "EnvConfig") as env, mock.patch("subprocess.run") as run, \
                redirect_stdout(io.StringIO()):
            env.return_value.db_path = self.db
            self.assertEqual(feishu_reply.main(), 3)
            run.assert_not_called()

    def test_gate_log_excludes_content_and_free_text(self):
        log = self.root / "gate.log"
        decision_gate._log_decision(log, {"msg_id": "m", "content": "private", "sender_name": "private"},
                                    {"layer": "fail_open", "action": "WAKE", "reason": "private"})
        data = log.read_text(encoding="utf-8")
        self.assertNotIn("private", data)
        self.assertEqual(json.loads(data)["msg_id"], "m")

    def test_approval_batch_with_one_bad_item_keeps_failed_item(self):
        self.spool("ok")
        self.spool("retry")
        watcher = self.watcher()
        original = watcher._materialize_event

        def materialize(raw, *args, **kwargs):
            if raw["message_id"] == "retry":
                raise ValueError("bad")
            return original(raw, *args, **kwargs)

        with mock.patch.object(watcher, "_materialize_event", side_effect=materialize):
            batch = watcher.drain_events()
        self.assertEqual([e["msg_id"] for e in batch], ["ok"])
        watcher.ack_replay_events(batch)
        self.assertEqual([e["msg_id"] for e in self.watcher().drain_events()], ["retry"])

    def test_gate_exception_enters_review_without_exception_text(self):
        row = {"id": 1, "chat_id": "c"}
        cfg = argparse.Namespace(db_path=self.db)
        with mock.patch.object(daemon, "_maybe_refetch_placeholder_row", return_value=(row, None)), \
             mock.patch.object(decision_gate, "evaluate_row", side_effect=RuntimeError("private")):
            result = daemon._evaluate_inbound_rows_batch([row], cfg, self.config, None)
        decision = result[0][2]
        self.assertEqual(decision["layer"], "fail_open")
        self.assertNotIn("private", str(decision))

    def test_playlist_never_reaches_media_tools(self):
        def download(**kwargs):
            path = kwargs["out_dir"] / "movie"
            path.write_bytes(b"#EXTM3U\nexample\n")
            return [{"path": str(path), "content_type": "video/mp4"}], "ok"
        with mock.patch.object(decision_gate, "_download_media_for_gate", side_effect=download), \
             mock.patch.object(decision_gate, "_encode_video_part", return_value=(None, 0, "bad")) as encode:
            decision_gate._prepare_multimodal_parts({}, self.db, "video", {})
            encode.assert_not_called()

    def test_om_cache_write_failure_returns_zero(self):
        with mock.patch.object(platform_compat, "atomic_write_text", side_effect=OSError("disk")):
            self.assertEqual(feishu_reply._cache_om_ids_batch(self.root / "cache.json", {"1": "om_a"}), 0)

    def test_concurrent_acks_merge_each_watermark(self):
        from concurrent.futures import ThreadPoolExecutor
        self.queue.write_text(frame({"id": 10}, {"event_kind": "reaction", "reaction_id": 9}), encoding="utf-8")
        barrier = threading.Barrier(2)
        def ack(last_id, rid):
            barrier.wait(timeout=3)
            return router.cmd_ack(argparse.Namespace(config=str(self.config), lane="main_inbox",
                                                     last_id=last_id, last_reaction_id=rid))
        with redirect_stdout(io.StringIO()), ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(ack, 10, 0), pool.submit(ack, 0, 9)]
            self.assertEqual([job.result(timeout=5) for job in jobs], [0, 0])
        state = self.read_state()
        self.assertEqual((state["last_processed_id"], state["last_processed_reaction_id"]), (10, 9))

    def test_bot_p2p_rejects_invalid_policy_and_identifiers(self):
        raw = {"chat_type": "p2p", "sender_type": "user", "sender_id": "ou_colleague",
               "chat_id": "oc_chat", "message_id": "om_msg", "content": "please check"}
        for setting, fields in [({"enabled": "false"}, {}), ({"deny_open_ids": "ou_colleague"}, {}),
                                ({}, {"message_id": "om_msg\n--extra"}), ({}, {"chat_id": ["oc_chat"]})]:
            with self.subTest(setting=setting, fields=fields):
                cfg = {"bot_p2p_dm": {"enabled": True, **setting}}
                self.assertFalse(p2p.evaluate_raw_bot_p2p_event({**raw, **fields}, cfg)[0])

    def test_confirmed_reply_cannot_override_known_topic(self):
        args = ["feishu_reply.py", "--config", str(self.config), "--chat-id", "c", "--reply-to",
                "10", "--root", "12", "--as", "user", "--confirmed", "--execute", "--text", "test"]
        with mock.patch.object(sys, "argv", args), mock.patch.object(feishu_reply, "_lookup_message",
                return_value={"chat_id": "c", "root_id": "11", "chat_type": 2}), \
                mock.patch.object(larkx_watch, "EnvConfig") as env, mock.patch("subprocess.run") as run, \
                mock.patch.object(feishu_reply, "_resolve_threading", side_effect=AssertionError("wrong topic")), \
                redirect_stdout(io.StringIO()):
            env.return_value.db_path = self.db
            self.assertEqual(feishu_reply.main(), 3)
            run.assert_not_called()

    def test_recording_callback_never_reports_business_approval(self):
        import importlib
        from contextlib import redirect_stderr
        sdk = mock.MagicMock()
        sdk.P2CardActionTriggerResponse.side_effect = lambda value: value
        with mock.patch.dict(sys.modules, {"lark_oapi": mock.MagicMock(),
                "lark_oapi.event.callback.model.p2_card_action_trigger": sdk}):
            recorder = importlib.import_module("card_callback_daemon")
        log = self.root / "receipts.jsonl"
        callback = recorder.build_card_action_handler(log)
        data = mock.MagicMock()
        data.event.action.value = {"kind": "avatar_decision_custom", "decision_id": "d"}
        data.event.action.form_value = {"custom_reply": "private"}
        data.event.operator.open_id = "ou_user"
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            response = callback(data)
            with mock.patch.object(recorder, "_append_callback_record", side_effect=OSError("private")):
                failed = callback(data)
        self.assertEqual(json.loads(log.read_text(encoding="utf-8"))["custom_reply"], "private")
        self.assertNotIn("private", out.getvalue())
        self.assertNotIn("已确认", str(response))
        self.assertIn("已收到", str(response))
        self.assertEqual(failed["toast"]["type"], "error")
        self.assertNotIn("card", failed)

    def _reply(self, chat, *args, results=None):
        from contextlib import redirect_stderr
        cmd = ["feishu_reply.py", "--chat-id", chat, "--config", str(self.config), "--text",
               "test", "--source-thread", "thread", "--execute", "--no-log", *args]
        out = io.StringIO()
        with (mock.patch.object(sys, "argv", cmd),
              mock.patch.object(feishu_reply, "DEFAULT_STATE_DIR", self.root),
              mock.patch.object(feishu_reply, "DEFAULT_OM_ID_CACHE", self.root / "cache.json"),
              mock.patch.object(feishu_reply, "DEFAULT_DISPATCH_LOG", self.root / "dispatch.jsonl"),
              mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"),
              mock.patch.object(larkx_watch, "EnvConfig") as env,
              mock.patch.object(larkx_watch, "_check_owner_live_chat_guard", return_value=None),
              mock.patch("subprocess.run", side_effect=results,
                         return_value=subprocess.CompletedProcess([], 0, '{"code":0}', "")) as run,
              redirect_stdout(out), redirect_stderr(io.StringIO())):
            env.return_value.db_path = self.db
            env.return_value.my_user_id.return_value = "user"
            rc = feishu_reply.main()
        return rc, out.getvalue(), run

    def test_foreign_open_message_rejected_before_any_send(self):
        self.config.write_text(json.dumps({"permissions": {"auto_reply_feishu": True},
            "bot_identity": {"group_oc_chat_ids": {"100": "oc_a"}}}), encoding="utf-8")
        self.queue.write_text(frame({"chat_id": "oc_b", "msg_id": "om_b"}), encoding="utf-8")
        (self.root / "dispatch.jsonl").write_text('{"chat_id":"oc_b","sent_msg_id":"om_sent"}\n')
        (self.root / "cache.json").write_text('{"map":{"42":"om_cache"}}')
        def lookup(_, mid):
            return {"chat_id": "200"} if mid == "42" else None
        for chat, flag, mid in [("oc_a", "--reply-to", "om_b"), ("oc_a", "--quote", "om_sent"),
                                ("100", "--reply-to", "om_cache"), ("100", "--root", "om_b"),
                                ("oc_a", "--update-message-id", "om_sent")]:
            with self.subTest(chat=chat, flag=flag, mid=mid), mock.patch.object(
                    feishu_reply, "_lookup_message", side_effect=lookup):
                rc, out, run = self._reply(chat, "--as", "bot", flag, mid, "--confirmed")
                self.assertEqual(rc, 3, out)
                self.assertEqual(json.loads(out)["aborted"], "reply_chat_mismatch")
                run.assert_not_called()

    def test_numeric_bot_allowlist_cannot_authorize_unknown_om(self):
        cfg = {"permissions": {"auto_reply_allowlist_chat_ids": ["100"]},
               "bot_identity": {"group_oc_chat_ids": {"100": "oc_a"}}}
        self.config.write_text(json.dumps(cfg))
        args = ["--as", "bot", "--reply-to", "om_child"]
        rc, out, run = self._reply("100", *args)
        self.assertEqual(rc, 3, out)
        self.assertEqual(json.loads(out)["reason"], "unverified_allowlist_om_target")
        run.assert_not_called()
        self.queue.write_text(frame({"chat_id": "oc_a", "msg_id": "om_child"}))
        rc, out, run = self._reply("100", *args)
        self.assertEqual(rc, 0, out)
        self.assertIn("+messages-reply", run.call_args.args[0])

    def _button_token(self, identity, mid):
        cfg = {"permissions": {"approval_mode": "card_button_only",
                               "approval_tokens_file": str(self.root / "tokens.json")}}
        self.config.write_text(json.dumps(cfg))
        rec = identity_policy.issue_approval_token(cfg, operator_open_id="owner", source_thread="thread",
            action_code="approve_reply", target_chat_id="100", target_identity=identity, target_reply_to=mid)
        return rec["token"]

    def test_card_patch_uses_approved_message_and_consumes_once(self):
        token = self._button_token("bot", "om_card")
        with mock.patch.object(feishu_reply, "_patch_bot_card", return_value=0) as patch:
            for mid, expected in [("om_wrong", 3), ("om_card", 0), ("om_card", 3)]:
                rc, out, _ = self._reply("100", "--update-message-id", mid, "--confirmed", "--approval-token", token)
                self.assertEqual(rc, expected, out)
            patch.assert_called_once()

    def test_root_approval_survives_502_quote_fallback(self):
        token = self._button_token("user", "42")
        results = [subprocess.CompletedProcess([], 1, "", "502"), subprocess.CompletedProcess([], 0, "{}", "")]
        rc, out, run = self._reply("100", "--as", "user", "--root", "42", "--confirmed",
                                   "--approval-token", token, results=results)
        self.assertEqual(rc, 0, out)
        self.assertEqual(run.call_count, 2)
        for call, flag in zip(run.call_args_list, ("--root", "--quote")):
            cmd = call.args[0]
            self.assertEqual(cmd[cmd.index(flag)+1], "42")
            self.assertEqual(cmd[cmd.index("--guard-reply-to")+1], "42")

    def test_bot_p2p_approval_hint_binds_target(self):
        ev = p2p.build_colleague_bot_p2p_event(
            {"sender_id": "ou_user", "chat_id": "oc_a", "message_id": "om_child", "content": "check"},
            {"permissions": {"approval_mode": "card_button_only"}}, seq=1, sender_name="User", recent_context=[])
        for flag in ("--target-chat-id oc_a", "--target-reply-to om_child", "--target-identity bot"):
            self.assertIn(flag, ev["security_notice"])

    def test_external_partial_utf8_does_not_drop_complete_records(self):
        adapter = router.channel_adapter.JsonlQueueChannelAdapter({"state_dir": str(self.root)})
        self.queue.write_bytes(b'{"id":1}\n{"id":2,"content":"\xe4')
        self.assertEqual([e["channel_event_id"] for e in adapter.pull_events(0)], [1])
        with self.queue.open("ab") as stream:
            stream.write(b'\xb8\xad"}\n')
        self.assertEqual([e["channel_event_id"] for e in adapter.pull_events(1)], [2])

    def test_group_lookup_survives_optional_cache_write_failure(self):
        result = subprocess.CompletedProcess([], 0, '{"data":{"chats":[{"name":"A","chat_id":"oc_a"}]}}', "")
        with mock.patch.object(feishu_reply, "_save_json_atomic", side_effect=OSError("disk")), \
             mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"), \
             mock.patch("subprocess.run", return_value=result):
            self.assertEqual(feishu_reply._resolve_bot_group_oc_chat_id({}, "100", "A", self.root / "cache"), "oc_a")

    def test_bad_lane_cursor_blocks_dispatch_before_side_effects(self):
        self.proc.write_text("{")
        self.queue.write_text(frame({"id": 1, "bound": {"thread_id": "t"}}))
        send = mock.Mock(return_value=(True, {}, ""))
        with self.assertRaises(ValueError):
            self.dispatch(send)
        send.assert_not_called()

    def test_undated_alert_is_not_acknowledged_as_zero(self):
        self.queue.write_text('{"system_alert":true,"events":[{"id":0}]}\n')
        self.assertEqual(self.run_cli(router.cmd_ack)["remaining_count"], 1)

    def test_stuck_replay_does_not_starve_new_approvals(self):
        watcher = self.watcher()
        self.spool("stuck")
        original = watcher._materialize_event

        def materialize(raw, *args, **kwargs):
            if raw["message_id"] == "stuck":
                raise ValueError("bad")
            return original(raw, *args, **kwargs)

        with mock.patch.object(watcher, "_materialize_event", side_effect=materialize):
            self.assertEqual(watcher.drain_events(), [])
            self.spool("new")
            batch = watcher.drain_events()
            self.assertEqual([e["msg_id"] for e in batch], ["new"])
            watcher.ack_replay_events(batch)
        self.assertEqual([e["msg_id"] for e in self.watcher().drain_events()], ["stuck"])

    def test_numeric_reply_cannot_resolve_to_foreign_open_message(self):
        cfg = {"permissions": {"auto_reply_allowlist_chat_ids": ["100"]},
               "bot_identity": {"group_oc_chat_ids": {"100": "oc_a"}}}
        self.config.write_text(json.dumps(cfg))
        self.queue.write_bytes(frame({"chat_id": "oc_b", "msg_id": "om_child"}).encode() + b'{"partial":"\xe4')
        with mock.patch.object(feishu_reply, "_resolve_om_message_id", return_value="om_child"):
            rc, out, run = self._reply("100", "--as", "bot", "--reply-to", "10", "--confirmed")
        self.assertEqual(rc, 3, out)
        self.assertEqual(json.loads(out)["aborted"], "reply_chat_mismatch")
        run.assert_not_called()

    def test_invalid_replay_preserved_without_blocking_valid_neighbor(self):
        raw = b'{"raw_event":"invalid"}\n\xff\n'
        (self.root / "spool.jsonl").write_bytes(raw)
        self.spool("good")
        watcher = self.watcher()
        batch = watcher.drain_events()
        self.assertEqual([e["msg_id"] for e in batch], ["good"])
        watcher.ack_replay_events(batch)
        self.assertFalse(self.watcher().drain_events())
        backup, = self.root.glob("spool.processing.jsonl.invalid-*")
        self.assertEqual(backup.read_bytes(), raw)

    def test_direct_send_backends_bind_root_without_a_quote(self):
        from contextlib import redirect_stderr
        for backend in ("larkx", "lark-cli"):
            args = argparse.Namespace(backend=backend, chat_id="100", oc_chat_id="oc_a", quote=None,
                                      root="42", format="plain", execute=True, force_after_owner=True)
            with (self.subTest(backend=backend), redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()),
                  mock.patch.object(larkx_watch, "_read_text_input", return_value="check"),
                  mock.patch.object(larkx_watch, "_resolve_quote_and_mentions", return_value=("42", None, True, [])),
                  mock.patch.object(larkx_watch, "_check_send_confirmation_policy",
                                    return_value={"reason": "test"}) as guard,
                  mock.patch("subprocess.run") as run):
                self.assertEqual(larkx_watch.cmd_send(mock.Mock(), args), 3)
                self.assertEqual(guard.call_args.kwargs["reply_to"], "42")
                run.assert_not_called()

    def test_owner_dm_rechecks_resolved_id_against_other_queues(self):
        cfg = {"owner_bot_dm": {"chat_ids": ["100"], "oc_chat_id": "oc_owner", "owner_open_id": "ou_owner"}}
        self.config.write_text(json.dumps(cfg))
        self.queue.write_text(frame({"chat_id": "oc_other", "msg_id": "om_elsewhere"}))
        with mock.patch.object(feishu_reply, "_resolve_om_message_id", return_value="om_elsewhere"):
            rc, out, run = self._reply("100", "--root", "42", "--confirmed")
        self.assertEqual(rc, 3, out)
        self.assertEqual(json.loads(out)["reason"], "mismatched_owner_dm_om_cache")
        run.assert_not_called()

    def test_patch_accepts_verified_chat_alias_only(self):
        cfg = {"permissions": {"auto_reply_allowlist_chat_ids": ["100"]},
               "bot_identity": {"group_oc_chat_ids": {"100": "oc_a"}}}
        self.config.write_text(json.dumps(cfg))
        (self.root / "dispatch.jsonl").write_text('{"chat_id":"oc_a","sent_msg_id":"om_card"}\n')
        with mock.patch.object(feishu_reply, "_patch_bot_card", return_value=0) as patch:
            rc, out, _ = self._reply("100", "--update-message-id", "om_card")
            self.assertEqual(rc, 0, out)
            patch.assert_called_once()

    def test_first_button_only_prompt_lists_scope_flags(self):
        self.config.write_text(json.dumps({"permissions": {"approval_mode": "card_button_only"}}))
        rc, out, run = self._reply("100", "--as", "user", "--reply-to", "42")
        self.assertEqual(rc, 3)
        run.assert_not_called()
        for flag in ("--source-thread", "--target-chat-id", "--target-reply-to", "--target-identity"):
            self.assertIn(flag, json.loads(out)["hint"])

    def test_unknown_open_topic_requires_approval_of_actual_root(self):
        for allowed in (False, True):
            cfg = {"permissions": {"approval_mode": "card_button_only",
                    "auto_reply_allowlist_chat_ids": ["oc_a"] if allowed else [],
                    "approval_tokens_file": str(self.root / "tokens.json")}}
            self.config.write_text(json.dumps(cfg))
            for mid, expected in (("om_child", 3), ("om_root", 0)):
                token = identity_policy.issue_approval_token(cfg, operator_open_id="owner", source_thread="thread",
                    action_code="approve_reply", target_chat_id="oc_a", target_identity="bot", target_reply_to=mid)
                with self.subTest(allowed=allowed, mid=mid):
                    rc, out, run = self._reply("oc_a", "--reply-to", "om_child", "--root", "om_root",
                                                "--confirmed", "--approval-token", token["token"])
                    self.assertEqual(rc, expected, out)
                    if expected == 3:
                        run.assert_not_called()
                    else:
                        self.assertIn("om_root", run.call_args.args[0])
