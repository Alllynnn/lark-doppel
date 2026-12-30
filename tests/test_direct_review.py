"""Standalone direct reviews: exercise real card payloads and token policy, no live I/O."""
import io
import os
import threading
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import avatar_paths
import card_action_handler as handler
import direct_review
import feishu_reply
import identity_policy
import larkx_watch
import personal_delivery
import state_ledger
import review_workbench
import router_state


def callbacks(obj):
    if isinstance(obj, list):
        for child in obj:
            yield from callbacks(child)
    if isinstance(obj, dict):
        if obj.get("type") == "callback":
            yield obj["value"]
        for child in obj.values():
            yield from callbacks(child)


class DirectReviewTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.db = self.root / "messages.db"
        with closing(sqlite3.connect(self.db)) as db:
            db.executescript("""
                CREATE TABLE messages(id INTEGER PRIMARY KEY, msg_id, chat_id, chat_type, chat_name,
                  scope, position, root_id, parent_id, anchor, sender_id, sender_name, direction,
                  create_time, content);
                INSERT INTO messages VALUES (1,'21','20',2,'群聊','topic',-3,'19','','',
                                               '7','Alex','in',100,'test');
                INSERT INTO messages VALUES (2,'31','30',1,'Casey','chat',1,'','','',
                                               '8','Casey','in',101,'hello');
            """)
        self.path = self.root / "config.json"
        self.cfg = {
            "master_thread_id": "main-router",
            "owner_bot_dm": {"chat_ids": ["10"], "owner_open_id": "ou_owner", "oc_chat_id": "oc_private"},
            "permissions": {"approval_mode": "card_button_only", "auto_reply_feishu": False},
            "pmo_collaboration": {"dispatch_log_file": str(self.root / "log.jsonl")},
        }
        self.path.write_text(json.dumps(self.cfg), encoding="utf-8")
        self.body = "第一行 **原稿**\n第二行 <test>"
        self.worker = Mock(return_value=(True, {}, ""))
        self.update = Mock(return_value=(True, "ok"))
        env = Mock(db_path=self.db)
        env.my_user_id.return_value = "100"
        self.replace(avatar_paths, "get_state_dir", return_value=self.root)
        self.replace(larkx_watch, "EnvConfig", return_value=env)
        self.replace(router_state, "t3_cli_thread_show", return_value=(
            True, {"thread": {"threadId": "worker-1"}}, ""))
        self.replace(feishu_reply, "_find_lark_cli", return_value="mock-cli")
        self.publish_card = self.replace(review_workbench, "_send_owner_dm_card_raw",
                                         return_value=(True, "om_1", "ok"))
        self.transport = self.replace(subprocess, "run", return_value=subprocess.CompletedProcess(
            [], 0, '{"ok":true,"chat_id":"20","msg_id":"99"}', ""))

    def replace(self, obj, name, **kwargs):
        ctx = patch.object(obj, name, **kwargs)
        self.addCleanup(ctx.stop)
        return ctx.start()

    def publish(self, number=1, cid="20", mid="21", rc=0, execute=True, extra=()):
        argv = ["feishu_reply.py", "--direct-review", "--config", str(self.path),
                "--chat-id", "10", "--as", "bot", "--target-chat-id", cid, "--target-identity", "user",
                "--decision-id", f"send-{number}", "--source-thread", "worker-1",
                "--text", self.body, "--format", "plain", *extra]
        if mid:
            argv += ["--target-reply-to", mid]
        if execute:
            argv.append("--execute")
        out = io.StringIO()
        with patch.object(sys, "argv", argv), redirect_stdout(out), redirect_stderr(out):
            self.assertEqual(feishu_reply.main(), rc, out.getvalue())
        if rc or not execute:
            return
        self.card = self.publish_card.call_args.args[2]
        self.buttons = {v.get("choice", "edit"): v for v in callbacks(self.card)}

    def click(self, label="确认发送", card="om_1", submit=None, submit_progress=None, **overrides):
        event = {"event_id": "evt1", "operator_open_id": "ou_owner", "message_id": card,
                 "chat_id": "oc_private", "action_value": self.buttons[label], **overrides}
        return handler.handle_card_action_event(event, self.cfg, config_path=self.path,
                                                send_fn=self.worker, update_card_fn=self.update,
                                                submit_direct=submit, submit_progress=submit_progress)

    def test_direct_group_send_exact_text_and_token(self):
        self.publish()
        self.assertEqual(set(self.buttons), {"确认发送", "取消发送", "我亲自回", "edit"})
        self.assertIn(self.body, self.card["body"]["elements"][0]["text"]["content"])
        result = self.click()
        self.assertEqual(result["status"], "sent")
        self.assertNotIn("approval_token", result)
        self.worker.assert_not_called()
        cmd = self.transport.call_args.args[0]
        self.assertEqual(self.transport.call_args.kwargs["input"], self.body)
        self.assertEqual(cmd[cmd.index("--root") + 1], "19")
        self.assertNotIn("--force-after-owner", cmd)
        self.assertIn("--confirmed", cmd)
        token = cmd[cmd.index("--approval-token") + 1]
        def check(cid):
            return larkx_watch._check_send_confirmation_policy(
                cid, config_path=str(self.path), confirmed=True, approval_token=token,
                source_thread="worker-1", reply_to="21", claim_token=True)
        self.assertIsNotNone(check("30"))
        self.assertIsNotNone(check("20"))
        self.assertFalse(self.click(event_id="another")["ok"])
        self.transport.assert_called_once()
        rows = [json.loads(line) for line in (self.root / "log.jsonl").read_text("utf8").splitlines()]
        self.assertEqual([r["action"] for r in rows], ["draft_review", "approved_send"])
        self.assertEqual(rows[-1]["sent_msg_id"], "99")
        self.assertNotIn(token, str(rows))

    def test_owner_cancel_or_takeover_retires_card(self):
        for n, label in enumerate(("取消发送", "我亲自回"), 1):
            card = f"om_{n}"
            self.publish_card.return_value = (True, card, "ok")
            self.publish(n)
            self.assertTrue(self.click(label, card)["ok"])
            self.assertFalse(self.click(card=card)["ok"])
        self.worker.assert_not_called()
        self.transport.assert_not_called()

    def test_only_nonempty_edits_wake_worker(self):
        self.publish()
        self.assertFalse(self.click("edit")["ok"])
        self.assertFalse(self.click(form_value={"custom_reply": "change"})["ok"])
        self.assertEqual(self.click("edit", form_value={"custom_reply": "change"})["status"], "editing")
        self.worker.assert_called_once()
        self.assertEqual(self.worker.call_args.args[0], "worker-1")
        self.assertIn("change", self.worker.call_args.args[1])
        self.assertFalse(self.click()["ok"])
        self.transport.assert_not_called()

    def test_proactive_private_message(self):
        self.transport.return_value.stdout = '{"ok":true,"chat_id":"30","msg_id":"32"}'
        self.publish(cid="30", mid="")
        self.assertTrue(self.click()["ok"])
        cmd = self.transport.call_args.args[0]
        self.assertIn("--guard-after-ts", cmd)
        self.assertNotIn("--quote", cmd)

    def test_wrong_origin_operator_thread_card_or_unknown_choice(self):
        self.publish()
        for bad in ({"chat_id": "oc_other"}, {"chat_id": ""}, {"operator_open_id": "ou_other"},
                    {"card": "om_wrong"}, {"context": {"open_chat_id": "oc_other"}},
                    {"event_id": ""}):
            self.assertFalse(self.click(**bad)["ok"])
        for bad in ({"source_thread": "wrong"}, {"choice": "OK"}, {"decision_id": "other"}):
            self.assertFalse(self.click(action_value={**self.buttons["确认发送"], **bad})["ok"])
        self.transport.assert_not_called()
        self.worker.assert_not_called()

    def test_superseded_or_expired(self):
        self.publish()
        update = self.replace(handler, "_default_update_card")
        old = self.buttons["确认发送"]
        self.publish_card.return_value = (True, "om_2", "ok")
        self.publish(2)
        update.assert_called_once()
        self.assertFalse(self.click(action_value=old)["ok"])
        with patch.object(direct_review, "TTL", -1):
            self.assertFalse(self.click(card="om_2")["ok"])
        self.transport.assert_not_called()

    def test_missing_or_changed_context(self):
        self.publish(cid="30", mid="21", rc=1)
        self.publish()
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE messages SET content='edited' WHERE msg_id='21'")
            db.commit()
        self.assertEqual(self.click()["status"], "blocked")
        self.transport.assert_not_called()

    def test_unverified_delivery_never_retried(self):
        self.publish()
        self.transport.side_effect = subprocess.TimeoutExpired(["secret-placeholder"], 10)
        self.assertEqual(self.click()["status"], "unknown")
        self.assert_spent()
        self.assertFalse(self.click()["ok"])
        self.publish(2, rc=1)
        self.transport.assert_called_once()
        self.worker.assert_not_called()

    def test_concurrent_clicks_and_patch_failure(self):
        self.publish()
        self.update.side_effect = OSError("offline")
        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(lambda i: self.click(event_id=str(i)), (1, 2)))
        self.assertEqual(sum(r["ok"] for r in results), 1)
        self.transport.assert_called_once()

    def test_guard_and_missing_token(self):
        self.publish()
        self.transport.return_value.returncode = 2
        self.transport.return_value.stdout = '{"ok":false,"aborted":"live_chat_guard","chat_id":"20"}'
        self.assertEqual(self.click()["status"], "takeover")
        self.assert_spent()
        self.publish_card.return_value = (True, "om_2", "ok")
        self.publish(2)
        with patch.object(identity_policy, "issue_approval_token", return_value={"token": ""}):
            self.assertFalse(self.click(card="om_2")["ok"])
        self.transport.assert_called_once()

    def test_dry_run_and_invalid_flags(self):
        self.publish(execute=False)
        self.publish(extra=["--force-after-owner"], rc=1)
        self.publish(extra=["--target-identity", "bot"], rc=1)
        self.publish(extra=["--chat-id", "30"], rc=1)
        self.publish(extra=["--no-log"], rc=1)
        self.publish_card.assert_not_called()
        self.assertFalse((self.root / "feishu-state.db").exists())


    def test_confirmation_uses_only_stored_address_and_source(self):
        self.publish(cid="30", mid="31", extra=["--format", "rich"])
        self.transport.return_value.stdout = '{"ok":true,"chat_id":"30","msg_id":"32"}'
        altered = dict(self.buttons["确认发送"], target_chat_id="88", target_reply_to="77",
                       target_identity="bot", prompt="replace original")
        self.assertTrue(self.click(action_value=altered)["ok"])
        cmd = self.transport.call_args.args[0]
        for key, value in (("--chat-id", "30"), ("--quote", "31"), ("--format", "rich")):
            self.assertEqual(cmd[cmd.index(key) + 1], value)
        self.assertEqual(self.transport.call_args.kwargs["input"], self.body)

    def test_missing_receipt_never_reenters_send(self):
        self.publish()
        self.transport.return_value.stdout = "invalid JSON"
        self.assertEqual(self.click()["status"], "unknown")
        self.assertFalse(self.click(event_id="retry")["ok"])
        self.transport.assert_called_once()

    def test_disabled_guard_or_weaker_policy_is_not_direct_review(self):
        self.publish()
        self.cfg["permissions"]["approval_mode"] = "standard"
        self.assertEqual(self.click()["status"], "blocked")
        self.cfg["permissions"]["live_chat_guard"] = {"enabled": False}
        self.path.write_text(json.dumps(self.cfg), encoding="utf8")
        self.publish(2, rc=1)
        self.transport.assert_not_called()

    def test_no_interactive_receipt_no_delivery(self):
        self.publish_card.return_value = (False, "", "unavailable")
        self.publish(rc=1)
        card = self.publish_card.call_args.args[2]
        self.buttons = {v.get("choice", "edit"): v for v in callbacks(card)}
        self.assertFalse(self.click()["ok"])
        self.transport.assert_not_called()
        self.publish_card.assert_called_once()

    def test_tampered_snapshot_rejected(self):
        self.publish()
        with closing(sqlite3.connect(self.root / "feishu-state.db")) as db:
            row = db.execute("SELECT snapshot FROM direct_reviews").fetchone()
            draft = json.loads(row[0])
            draft["text"] = "changed"
            db.execute("UPDATE direct_reviews SET snapshot=?", (json.dumps(draft),))
            db.commit()
        self.assertFalse(self.click()["ok"])
        self.transport.assert_not_called()

    def mock_cli(self, *, real_guard=False):
        def run_cli(cmd, **kwargs):
            args = larkx_watch.build_parser().parse_args(cmd[2:])
            output = io.StringIO()
            with patch.object(sys, "stdin", io.StringIO(kwargs["input"])), redirect_stdout(output):
                rc = larkx_watch.cmd_send(larkx_watch.EnvConfig(), args)
            return subprocess.CompletedProcess(cmd, rc, output.getvalue(), "")

        self.transport.side_effect = run_cli
        sender = self.replace(larkx_watch, "run_larkx_py", return_value=(
            0, '{"ok":true,"chat_id":"20","msg_id":"99"}', ""))
        self.replace(larkx_watch, "_record_ai_sent_id")
        guard = None if real_guard else self.replace(larkx_watch, "_check_owner_live_chat_guard", return_value=None)
        return sender, guard

    def test_guarded_cli_integration_without_live_feishu(self):
        self.publish()
        sender, guard = self.mock_cli()
        result = self.click()
        self.assertEqual(result["status"], "sent")
        self.assertEqual(guard.call_args.kwargs["reply_to_msg_id"], "21")
        payload = sender.call_args.kwargs["payload"]
        self.assertEqual(payload["text"], self.body)
        self.assertEqual(payload["effective_root_id"], "19")
        self.assertEqual(payload["chat_id"], "20")
        self.assertEqual(payload["mentions"][0]["user_id"], "7")
        self.worker.assert_not_called()

    def legacy(self):
        token = identity_policy.issue_approval_token(
            self.cfg, source_thread="worker-2", operator_open_id="ou_owner", action_code="confirm_send",
            target_chat_id="20", target_reply_to="21", target_identity="user",
        )["token"]
        args = larkx_watch.build_parser().parse_args([
            "send", "--chat-id", "20", "--guard-reply-to", "21", "--root", "19", "--text", "old",
            "--config", str(self.path), "--confirmed", "--source-thread", "worker-2",
            "--approval-token", token, "--execute",
        ])
        return larkx_watch.cmd_send(larkx_watch.EnvConfig(), args)

    def assert_spent(self):
        cmd = self.transport.call_args.args[0]
        token = cmd[cmd.index("--approval-token") + 1]
        ok, reason, _ = identity_policy.verify_approval_token(
            self.cfg, token, source_thread="worker-1", chat_id="20", reply_to="21",
            identity="user", claim=True, direct_review_id="send-1")
        self.assertFalse(ok)
        self.assertEqual(reason, "approval_token_already_used")

    def test_direct_in_progress_and_unknown_block_legacy(self):
        self.publish()
        sender, _ = self.mock_cli()
        entered, release = threading.Event(), threading.Event()

        def delayed(*args, **kwargs):
            entered.set()
            release.wait(5)
            return 2, '{"ok":false,"aborted":"live_chat_guard","chat_id":"20"}', ""

        sender.side_effect = delayed
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(self.click)
            try:
                self.assertTrue(entered.wait(5))
                self.assertEqual(self.legacy(), 3)
            finally:
                release.set()
            self.assertEqual(future.result()["status"], "unknown")
        self.assertEqual(self.legacy(), 3)
        sender.assert_called_once()
        self.assert_spent()

    def test_legacy_in_progress_blocks_direct(self):
        self.publish()
        sender, _ = self.mock_cli()
        entered, release = threading.Event(), threading.Event()

        def delayed(*args, **kwargs):
            entered.set()
            release.wait(5)
            return 0, '{"ok":true,"chat_id":"20","msg_id":"88"}', ""

        sender.side_effect = delayed
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(self.legacy)
            try:
                self.assertTrue(entered.wait(5))
                self.assertEqual(self.click()["status"], "blocked")
            finally:
                release.set()
            self.assertEqual(future.result(), 0)
        sender.assert_called_once()
        self.publish(2, rc=1)

    def test_custom_log_still_blocks_original_message(self):
        self.publish()
        with patch.dict(os.environ, FEISHU_TEST_MODE="0"):
            feishu_reply._append_dispatch_log(self.root / "elsewhere" / "custom.jsonl", {
                "chat_id": "20", "reply_to": "21", "sent_msg_id": "89", "source_thread": "worker-2",
            })
        self.assertEqual(self.click()["status"], "blocked")
        self.transport.assert_not_called()

    def test_config_unreadable_in_child(self):
        self.publish()
        sender, _ = self.mock_cli()
        self.path.write_text("{", encoding="utf8")
        self.assertEqual(self.click()["status"], "blocked")
        sender.assert_not_called()
        self.assert_spent()

    def test_db_disappears_after_callback_preflight(self):
        self.publish()
        sender, _ = self.mock_cli()
        run = self.transport.side_effect

        def remove_db(*args, **kwargs):
            self.db.rename(self.root / "unavailable.db")
            return run(*args, **kwargs)

        self.transport.side_effect = remove_db
        self.assertEqual(self.click()["status"], "blocked")
        sender.assert_not_called()
        self.assert_spent()

    def test_malformed_receipts_stay_unknown(self):
        for code, data in [(0, {"ok": 1, "msg_id": "34"}), (0, {"ok": True, "msg_id": " "}),
                           (0, {"ok": True, "msg_id": "om_bad"}), (2, {"ok": False}),
                           (3, {"ok": False, "aborted": "live_chat_guard"}),
                           (2, {"ok": False, "aborted": "live_chat_guard", "chat_id": "77"})]:
            self.assertEqual(personal_delivery.outcome(
                code, json.dumps({"chat_id": "20", **data}), "20", allow_abort=True), ("unknown", ""))

    def test_failed_replacement_leaves_original_usable(self):
        self.publish()
        self.publish_card.return_value = (False, "", "offline")
        self.publish(2, rc=1)
        self.assertEqual(self.click()["status"], "sent")
        with closing(state_ledger._connect()) as db:
            self.assertEqual(db.execute("SELECT snapshot FROM direct_reviews WHERE decision_id='send-2'").fetchone()[0], "")

    def test_retry_opinion_only(self):
        self.publish()
        self.worker.return_value = (False, {}, "offline")
        self.assertEqual(self.click("edit", form_value={"custom_reply": "fix"})["status"], "edit_failed")
        self.assertFalse(self.click()["ok"])
        self.worker.return_value = (True, {}, "")
        self.assertTrue(self.click("edit", event_id="next", form_value={"custom_reply": "fix"})["ok"])
        self.assertIn(self.body, self.worker.call_args.args[1])
        self.transport.assert_not_called()

    def test_direct_card_cannot_degrade_to_legacy(self):
        self.publish()
        bad = dict(self.buttons["确认发送"], kind="avatar_decision")
        self.assertFalse(self.click(action_value=bad)["ok"])
        self.worker.assert_not_called()
        self.assertIn("decision_opinion_form", json.dumps(self.card))

    def test_resolution_never_redelivers_or_reopens_card(self):
        self.publish()
        self.transport.return_value.stdout = "{}"
        self.assertEqual(self.click()["status"], "unknown")
        check = personal_delivery.resolve
        args = ("send-1", "not_sent", "", "checked original chat")
        self.assertTrue(check(*args)["dry_run"])
        self.publish(2, rc=1)
        with self.assertRaises(ValueError):
            check("send-1", "sent", "", "no evidence", True)
        self.assertFalse(check(*args, execute=True)["dry_run"])
        self.assertFalse(self.click()["ok"])
        with closing(state_ledger._connect()) as db:
            self.assertEqual(db.execute("SELECT reason FROM personal_delivery_events WHERE status='not_sent'").fetchone()[0], args[-1])
        self.publish_card.return_value = (True, "om_3", "ok")
        self.publish(3)
        self.transport.assert_called_once()

    def test_stale_claim_requires_manual_check(self):
        decision = personal_delivery.claim("20", "21", "worker-2")
        with self.assertRaises(ValueError):
            personal_delivery.resolve(decision, "not_sent", "", "too soon", True)
        with closing(state_ledger._connect()) as db:
            db.execute("UPDATE personal_delivery_events SET ts=ts-300")
        personal_delivery.resolve(decision, "sent", "99", "verified", True)
        self.assertFalse(personal_delivery.finish(decision, "unknown"))
        self.publish(rc=1)

    def test_pre_ledger_sending_card_can_be_resolved_only_after_last_possible_click(self):
        self.publish()
        args = ("send-1", "not_sent", "", "checked history and stopped old sender")
        with closing(state_ledger._connect()) as db:
            db.execute("UPDATE direct_reviews SET status='sending',snapshot='',created=created-86400")
            with self.assertRaises(ValueError):
                personal_delivery.resolve(*args, execute=True)
            db.execute("UPDATE direct_reviews SET created=created-181")
            self.assertTrue(personal_delivery.resolve(*args)["dry_run"])
            self.assertTrue(personal_delivery.occupied(db, "20", "21", "worker-1"))
            personal_delivery.resolve(*args, execute=True)
            self.assertFalse(personal_delivery.occupied(db, "20", "21", "worker-1"))
        self.assertFalse(self.click()["ok"])
        self.transport.assert_not_called()

    def test_retry_sql_only(self):
        self.publish()
        connect = state_ledger._connect
        attempts = []

        def flaky():
            if self.transport.called and not attempts:
                attempts.append(1)
                raise sqlite3.OperationalError("database is locked")
            return connect()

        self.replace(state_ledger, "_connect", side_effect=flaky)
        self.assertEqual(self.click()["status"], "sent")
        self.assertTrue(attempts)
        self.transport.assert_called_once()

    def test_reserve_before_queue_and_handle_other_clicks(self):
        self.publish()
        queue = []
        self.assertEqual(self.click(submit=queue.append)["status"], "sending")
        self.assertFalse(self.click(submit=queue.append)["ok"])
        self.publish_card.return_value = (True, "om_2", "ok")
        self.publish(2, cid="30", mid="31")
        self.assertEqual(self.click("取消发送", "om_2")["status"], "cancelled")
        self.transport.assert_not_called()
        self.assertEqual(queue.pop()()["status"], "sent")
        self.transport.assert_called_once()

    def test_topic_takeover_precedes_context_change(self):
        self.publish()
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("INSERT INTO messages VALUES (3,'32','20',2,'群聊','topic',-4,'19','21','',"
                       "'100','owner','out',102,'manual')")
            db.commit()
        self.assertEqual(self.click()["status"], "takeover")
        self.transport.assert_not_called()

    def test_unrelated_private_topic_does_not_invalidate(self):
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE messages SET scope='topic',position=-3,root_id='29' WHERE msg_id='31'")
            db.commit()
        self.publish(cid="30", mid="31")
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("INSERT INTO messages VALUES (3,'32','30',1,'Casey','topic',-4,'28','','',"
                       "'8','Casey','in',102,'other')")
            db.commit()
        self.transport.return_value.stdout = '{"ok":true,"chat_id":"30","msg_id":"33"}'
        self.assertEqual(self.click()["status"], "sent")

    def test_owner_activity_retires_only_same_topic(self):
        self.publish()
        update = self.replace(handler, "_default_update_card")
        direct_review.retire_for_owner("20", ["22"])
        update.assert_not_called()
        direct_review.retire_for_owner("20", ["19"])
        update.assert_called_once()
        self.assertFalse(self.click()["ok"])
        self.transport.assert_not_called()

    def test_private_topic_guard_ignores_other_owner_messages_and_reactions(self):
        with closing(sqlite3.connect(self.db)) as db:
            db.executescript("""
                UPDATE messages SET scope='topic',position=-3,root_id='29' WHERE msg_id='31';
                INSERT INTO messages VALUES (3,'32','30',1,'Casey','topic',-3,'28','','',
                    '8','Casey','in',102,'other topic');
                CREATE TABLE message_reactions(id, msg_id, emoji_type, operator_id, operator_name,
                    action, action_time, nano_time);
            """)
        self.publish(cid="30", mid="31")
        sender, _ = self.mock_cli(real_guard=True)
        sender.return_value = (0, '{"ok":true,"chat_id":"30","msg_id":"99"}', "")
        with closing(sqlite3.connect(self.db)) as db:
            db.executescript("""
                INSERT INTO messages VALUES (4,'33','30',1,'Casey','topic',-3,'28','32','',
                    '100','owner','out',103,'manual');
                INSERT INTO message_reactions VALUES (1,'32','OK','100','owner','add',104,0);
            """)
        self.assertEqual(self.click()["status"], "sent")
        sender.assert_called_once()

    def test_private_topic_owner_takeover_survives_other_topic_traffic(self):
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE messages SET scope='topic',position=-3,root_id='29' WHERE msg_id='31'")
            db.commit()
        self.publish(cid="30", mid="31")
        with closing(sqlite3.connect(self.db)) as db:
            db.executemany("INSERT INTO messages VALUES (?,?,'30',1,'Casey','topic',-3,?,'','',"
                           "'100','owner','out',?,'manual')",
                           [(i, str(i + 30), '29' if i == 3 else '28', 100 + i) for i in range(3, 26)])
            db.commit()
        self.assertEqual(self.click()["status"], "takeover")
        self.transport.assert_not_called()

    def test_broken_reaction_table_blocks_before_issuing_token(self):
        self.publish()
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("CREATE TABLE message_reactions(id)")
        self.assertEqual(self.click()["status"], "blocked")
        self.transport.assert_not_called()

    def test_child_guard_failure_is_not_takeover_or_ambiguous_delivery(self):
        self.publish()
        sender, _ = self.mock_cli(real_guard=True)
        run = self.transport.side_effect

        def break_reactions(*args, **kwargs):
            with closing(sqlite3.connect(self.db)) as db:
                db.execute("CREATE TABLE message_reactions(id)")
            return run(*args, **kwargs)

        self.transport.side_effect = break_reactions
        self.assertEqual(self.click()["status"], "blocked")
        sender.assert_not_called()
        self.assert_spent()

    def test_owner_reply_between_callback_and_transport_takes_precedence(self):
        self.publish()
        sender, _ = self.mock_cli(real_guard=True)
        run = self.transport.side_effect

        def owner_replies(*args, **kwargs):
            with closing(sqlite3.connect(self.db)) as db:
                db.execute("INSERT INTO messages VALUES (3,'32','20',2,'群聊','topic',-3,'19','21','',"
                           "'100','owner','out',102,'manual')")
                db.commit()
            return run(*args, **kwargs)

        self.transport.side_effect = owner_replies
        self.assertEqual(self.click()["status"], "takeover")
        sender.assert_not_called()
        self.assert_spent()

    def test_child_still_rejects_changed_draft_context_without_takeover(self):
        self.publish()
        sender, _ = self.mock_cli(real_guard=True)
        run = self.transport.side_effect

        def edit_original(*args, **kwargs):
            with closing(sqlite3.connect(self.db)) as db:
                db.execute("UPDATE messages SET content='edited' WHERE msg_id='21'")
                db.commit()
            return run(*args, **kwargs)

        self.transport.side_effect = edit_original
        self.assertEqual(self.click()["status"], "blocked")
        sender.assert_not_called()
        self.assert_spent()

    def test_slow_progress_cannot_delay_send_or_overwrite_result(self):
        self.publish()
        started, sent, release = threading.Event(), threading.Event(), threading.Event()

        def update(token, card, body, title):
            if title == "发送中":
                started.set()
                release.wait(5)
                raise OSError("progress unavailable")
            return True, "ok"

        def deliver(*args, **kwargs):
            sent.set()
            return self.transport.return_value

        self.update.side_effect = update
        self.transport.side_effect = deliver
        jobs = []
        with ThreadPoolExecutor(2) as pool:
            self.click(submit=jobs.append, submit_progress=pool.submit, token="callback")
            try:
                self.assertTrue(started.wait(5))
                result = pool.submit(jobs.pop())
                self.assertTrue(sent.wait(5))
                self.update.assert_called_once_with("", "om_1", "发送中 · send-1", "发送中")
            finally:
                release.set()
            self.assertEqual(result.result()["status"], "sent")
        self.update.assert_called_with("callback", "om_1", "已发送 · send-1", "已发送")
        self.transport.assert_called_once()

    def personal_args(self, cid="20", mid="21", worker="worker-1", *, auto=False, root_only=False):
        argv = ["send", "--chat-id", cid, "--text", "business", "--config", str(self.path),
                "--source-thread", worker, "--execute"]
        if mid:
            argv.extend(["--root" if root_only else "--guard-reply-to", mid])
        if not auto:
            token = identity_policy.issue_approval_token(
                self.cfg, source_thread=worker, operator_open_id="ou_owner", action_code="confirm_send",
                target_chat_id=cid, target_reply_to=mid, target_identity="user",
            )["token"]
            argv.extend(["--confirmed", "--approval-token", token])
        return larkx_watch.build_parser().parse_args(argv)

    def send_personal(self, args):
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            return larkx_watch.cmd_send(larkx_watch.EnvConfig(), args)

    def test_legacy_failure_and_manual_unlock_require_fresh_approval(self):
        sender, _ = self.mock_cli()
        sender.return_value = (1, "", "502")
        args = self.personal_args()
        self.assertEqual(self.send_personal(args), 1)
        with closing(state_ledger._connect()) as db:
            decision = db.execute("SELECT decision_id FROM direct_reviews WHERE status='unknown'").fetchone()[0]
        personal_delivery.resolve(decision, "not_sent", "", "checked original", True)
        sender.return_value = (0, '{"ok":true,"chat_id":"20","msg_id":"99"}', "")
        self.assertEqual(self.send_personal(args), 3)
        sender.assert_called_once()
        self.assertEqual(self.send_personal(self.personal_args()), 0)

    def test_legacy_timeout_spends_token_before_transport(self):
        sender, _ = self.mock_cli()
        args = self.personal_args()
        sender.side_effect = subprocess.TimeoutExpired("send", 30)
        with self.assertRaises(subprocess.TimeoutExpired):
            self.send_personal(args)
        ok, reason, _ = identity_policy.verify_approval_token(
            self.cfg, args.approval_token, source_thread="worker-1", chat_id="20", reply_to="21", identity="user")
        self.assertFalse(ok)
        self.assertEqual(reason, "approval_token_already_used")

    def test_root_only_legacy_claim_uses_original(self):
        sender, _ = self.mock_cli()
        self.assertEqual(self.send_personal(self.personal_args(mid="19", root_only=True)), 0)
        self.assertFalse(personal_delivery.claim("20", "19", "worker-2"))
        sender.assert_called_once()

    def test_proactive_dm_and_allowlist_respect_direct_claim(self):
        self.publish(cid="30", mid="")
        queue = []
        self.assertEqual(self.click(submit=queue.append)["status"], "sending")
        sender, _ = self.mock_cli()
        self.assertEqual(self.send_personal(self.personal_args("30", "")), 3)
        self.cfg["permissions"]["auto_reply_allowlist_chat_ids"] = ["30"]
        self.path.write_text(json.dumps(self.cfg), encoding="utf8")
        self.assertEqual(self.send_personal(self.personal_args("30", "", auto=True)), 3)
        sender.assert_not_called()
        sender.return_value = (0, '{"ok":true,"chat_id":"30","msg_id":"98"}', "")
        self.assertEqual(self.send_personal(self.personal_args("30", "", "worker-2", auto=True)), 0)

    def test_allowlist_reply_cannot_bypass_direct_reservation(self):
        self.publish()
        self.assertEqual(self.click(submit=lambda job: None)["status"], "sending")
        sender, _ = self.mock_cli()
        self.cfg["permissions"]["auto_reply_allowlist_chat_ids"] = ["20"]
        self.path.write_text(json.dumps(self.cfg), encoding="utf8")
        self.assertEqual(self.send_personal(self.personal_args(worker="worker-2", auto=True)), 3)
        sender.assert_not_called()

    def test_group_takeover_survives_twenty_unrelated_replies(self):
        self.publish()
        with closing(sqlite3.connect(self.db)) as db, db:
            db.executemany("INSERT INTO messages VALUES (?,?,'20',2,'group','topic',-4,?,'','',"
                           "'100','owner','out',?,'manual')",
                           [(i, str(i+100), "19" if i == 3 else "18", i+100) for i in range(3, 24)])
        self.assertEqual(self.click()["status"], "takeover")
        self.transport.assert_not_called()

    def test_parent_quote_outside_topic_changes_snapshot(self):
        self.publish()
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("INSERT INTO messages VALUES (3,'33','20',2,'group','chat',3,'','21','',"
                       "'8','Casey','in',102,'quoted')")
        self.assertEqual(self.click()["status"], "blocked")
        self.transport.assert_not_called()

    def test_replacement_during_edit_failure_stays_superseded(self):
        self.publish()
        queue = []
        old = self.buttons["edit"]
        self.click("edit", submit=queue.append, form_value={"custom_reply": "edit"})
        self.replace(handler, "_default_update_card")
        self.publish_card.return_value = (True, "om_2", "ok")
        self.publish(2)
        self.worker.return_value = (False, {}, "offline")
        self.assertEqual(queue.pop()()["status"], "superseded")
        self.assertFalse(self.click("edit", action_value=old, form_value={"custom_reply":"retry"})["ok"])
        self.worker.assert_called_once()
        self.assertEqual(self.click(card="om_2")["status"], "sent")

    def test_owner_chat_map_supported_by_transport(self):
        owner = self.cfg["owner_bot_dm"]
        owner["oc_chat_ids"] = {"10": owner.pop("oc_chat_id")}
        self.path.write_text(json.dumps(self.cfg), encoding="utf8")
        self.publish()
        sender, _ = self.mock_cli()
        self.assertEqual(self.click()["status"], "sent")
        sender.assert_called_once()

    def test_instant_ack_leaves_business_reply_available(self):
        sender, _ = self.mock_cli()
        self.cfg["permissions"]["auto_reply_allowlist_chat_ids"] = ["20"]
        self.path.write_text(json.dumps(self.cfg), encoding="utf8")
        self.assertEqual(self.send_personal(self.personal_args(worker="daemon:instant_ack:main_inbox", auto=True)), 0)
        self.assertEqual(self.send_personal(self.personal_args(auto=True)), 0)
        self.assertEqual(self.send_personal(self.personal_args(auto=True)), 3)
        self.assertEqual(sender.call_count, 2)

    def test_owner_quoting_topic_child_in_main_chat_takes_over(self):
        self.publish()
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("INSERT INTO messages VALUES (3,'33','20',2,'group','chat',3,'','21','',"
                       "'100','owner','out',102,'quoted')")
        self.assertEqual(self.click()["status"], "takeover")
        self.transport.assert_not_called()

    def test_allowlist_change_does_not_preserve_supplied_approval(self):
        sender, _ = self.mock_cli()
        args = self.personal_args()
        self.cfg["permissions"]["auto_reply_allowlist_chat_ids"] = ["20"]
        self.path.write_text(json.dumps(self.cfg), encoding="utf8")
        self.assertEqual(self.send_personal(args), 0)
        ok, reason, _ = identity_policy.verify_approval_token(
            self.cfg, args.approval_token, source_thread="worker-1", chat_id="20", reply_to="21", identity="user")
        self.assertFalse(ok)
        self.assertEqual(reason, "approval_token_already_used")
        sender.assert_called_once()
