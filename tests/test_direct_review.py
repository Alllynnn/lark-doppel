"""Standalone direct reviews: exercise real card payloads and token policy, no live I/O."""
import io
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

    def click(self, label="确认发送", card="om_1", **overrides):
        event = {"event_id": "evt1", "operator_open_id": "ou_owner", "message_id": card,
                 "chat_id": "oc_private", "action_value": self.buttons[label], **overrides}
        return handler.handle_card_action_event(event, self.cfg, config_path=self.path,
                                                send_fn=self.worker, update_card_fn=self.update)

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
        self.assertIsNone(check("20"))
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
        old = self.buttons["确认发送"]
        self.publish_card.return_value = (True, "om_2", "ok")
        self.publish(2)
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
        self.assertEqual(self.click()["status"], "takeover")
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

    def test_guarded_cli_integration_without_live_feishu(self):
        self.publish()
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
        guard = self.replace(larkx_watch, "_check_owner_live_chat_guard", return_value=None)
        result = self.click()
        self.assertEqual(result["status"], "sent")
        self.assertEqual(guard.call_args.kwargs["reply_to_msg_id"], "21")
        payload = sender.call_args.kwargs["payload"]
        self.assertEqual(payload["text"], self.body)
        self.assertEqual(payload["effective_root_id"], "19")
        self.assertEqual(payload["chat_id"], "20")
        self.assertEqual(payload["mentions"][0]["user_id"], "7")
        self.worker.assert_not_called()
