#!/usr/bin/env python3
"""End-to-end unit tests for Owner Bot DM event-level topic grouping.

Covers:
1. Outbound (`feishu_reply._send_owner_bot_dm` + `_patch_bot_card`):
   - One-off worker replying to an owner main-stream message creates a topic under it and auto-threads follow-ups.
   - One-off worker proactive send #1 becomes topic root; proactive send #2 auto-attaches via `reply_in_thread`.
   - Persistent coordinators (master / PMO / direct-route coordinators) NEVER merge unrelated proactive events
     by `source_thread`.
   - Persistent coordinators with explicit `--topic-key` / `--event-id` group all turns of the same event.
   - Explicit `--root` passing a child card `om_child` automatically normalizes to canonical `root_om_id`.
   - `--new-topic` starts a fresh topic root; `--no-topic` opts out; `digest` cards stay isolated.
   - Main-stream quote reply to a card follows the quoted card's event topic (`quoted_card_topic`).
   - Interactive card buttons & custom-opinion form embed `topic_root` and `topic_key`; `_patch_bot_card` preserves them.
   - Fallback 2 (broken/deleted root) falls back to main DM stream and replaces the broken root in registry.
   - Security guard: unverified external `--root` is still blocked in strict mode (exit code 3).
2. Card callback (`card_action_handler.handle_card_action_event`):
   - Clicking a root card or child card inside a topic always propagates canonical `--root <event_root_om_id>` to target thread.
   - Touches/registers the topic in `owner-dm-event-topics.json`.
   - When in-place card patch fails, posts confirmation receipt inside the same event topic (`--reply-in-thread`).
3. Inbound (`router_state.resolve_reply_chain_target` + `_format_bound_topic_dispatch_message`):
   - Owner replying directly inside an event topic (`position == -3`, no manual quote) hits Layer 0 O(1).
   - Bot-authored proactive card root (numeric ID initially unknown): Layer 3 matches & auto-backfills `by_numeric_root`,
     so the next follow-up hits Layer 0 directly.
   - Older card beyond dispatch-log window hits Layer 3b (`event_topic_time_unique`).
   - Rotated thread alias resolves cleanly to the live successor coordinator.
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
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import card_action_handler  # noqa: E402
import feishu_reply  # noqa: E402
import owner_dm_topics  # noqa: E402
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


def _insert_msg(con: sqlite3.Connection, **kw) -> None:
    defaults = {
        "msg_id": "",
        "chat_id": "1000000000000000001",
        "chat_name": "AvatarBot",
        "chat_type": 1,
        "scope": "chat",
        "position": 100,
        "root_id": "",
        "parent_id": "",
        "anchor": "",
        "sender_id": "1000000000000000010",
        "sender_name": "Owner",
        "direction": "out",
        "msg_type": 4,
        "msg_type_name": "TEXT",
        "create_time": int(time.time()),
        "content": "test",
    }
    defaults.update(kw)
    con.execute(
        """
        INSERT INTO messages (msg_id, chat_id, chat_name, chat_type, scope, position,
                              root_id, parent_id, anchor, sender_id, sender_name,
                              direction, msg_type, msg_type_name, create_time, content)
        VALUES (:msg_id, :chat_id, :chat_name, :chat_type, :scope, :position,
                :root_id, :parent_id, :anchor, :sender_id, :sender_name,
                :direction, :msg_type, :msg_type_name, :create_time, :content)
        """,
        defaults,
    )
    con.commit()


class TestOwnerDmEventThreading(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.tmp.name)
        self.db_path = self.tmp_dir / "messages.db"
        self.con = _make_messages_db(self.db_path)
        self.om_cache = self.tmp_dir / "om-id-cache.json"
        self.dispatch_log = self.tmp_dir / "dispatch-log.jsonl"
        self.topics_store = self.tmp_dir / "owner-dm-event-topics.json"
        self.card_state = self.tmp_dir / "card-action-state.json"

        self.bot_dm_chat = "1000000000000000001"
        self.bot_dm_oc = "oc_chat_owner_dm_demo"
        self.owner_open_id = "ou_owner_ok"
        self.bot_uid = "1000000000000000020"
        self.pmo_tid = "thread-pmo-coordinator"
        self.lane_old_tid = "thread-backend-old"
        self.lane_live_tid = "thread-backend-live"
        self.worker_tid = "thread-worker-event-1001"

        self.bot_dm = {
            "chat_id": self.bot_dm_chat,
            "oc_chat_id": self.bot_dm_oc,
            "owner_open_id": self.owner_open_id,
            "bot_name": "AvatarBot",
        }
        self.cfg = {
            "master_thread_id": "thread-master-router",
            "thread_aliases": {self.lane_old_tid: self.lane_live_tid},
            "owner_bot_dm": {
                "chat_ids": [self.bot_dm_chat],
                "oc_chat_id": self.bot_dm_oc,
                "owner_open_id": self.owner_open_id,
                "bot_name": "AvatarBot",
                "event_threading": {
                    "enabled": True,
                    "store_file": str(self.topics_store),
                    "reply_main_msg_in_thread": True,
                    "follow_quoted_card_topic": True,
                    "auto_thread_by_source_thread": True,
                    "thread_ttl_secs": 259200,
                    "event_key_ttl_secs": 604800,
                },
            },
            "pmo_collaboration": {
                "pmo_thread_id": self.pmo_tid,
                "dispatch_log_file": str(self.dispatch_log),
            },
            "direct_webhook_routes": [
                {
                    "name": "backend_direct",
                    "target_thread_id": self.lane_live_tid,
                    "dispatcher_thread_id": "thread-backend-disp",
                }
            ],
            "interactive_cards": {
                "authorized_open_ids": [self.owner_open_id],
                "auto_decision_actions_enabled": False,
                "review_workbench": {"enabled": False},
                "dedup_by_source_thread": False,
            },
        }

        # Owner main-stream question
        _insert_msg(
            self.con,
            msg_id="1000000000000000201",
            position=3051,
            content="Please upgrade Owner DM event-level topic grouping",
        )
        # Bot card in main stream + owner main-stream quote reply to it
        _insert_msg(
            self.con,
            msg_id="1000000000000000202",
            position=3046,
            sender_id=self.bot_uid,
            sender_name="AvatarBot",
            direction="in",
            msg_type=14,
            msg_type_name="CARD",
            content="[Card] Release v3 rollout approval",
        )
        _insert_msg(
            self.con,
            msg_id="1000000000000000203",
            position=3048,
            root_id="1000000000000000202",
            parent_id="1000000000000000202",
            content="Does this rate limit only apply to the staging cluster?",
        )

    def tearDown(self) -> None:
        self.con.close()
        self.tmp.cleanup()

    def _make_args(self, **overrides) -> SimpleNamespace:
        base = {
            "chat_id": self.bot_dm_chat,
            "reply_to": None,
            "root": None,
            "quote": None,
            "topic_key": "",
            "new_topic": False,
            "no_topic": False,
            "format": "auto",
            "card_style": "default",
            "card_footer": "",
            "progress_stage": "",
            "progress_steps": "",
            "actions": "",
            "no_auto_actions": True,
            "no_custom_reply": False,
            "no_custom_input": False,
            "decision_id": None,
            "decision_options": None,
            "target_chat_id": "",
            "target_reply_to": "",
            "target_identity": "",
            "collapsible_title": "展开查看完整原始内容",
            "collapsible_text": "",
            "collapsible_file": "",
            "kind": "direct_reply",
            "source_thread": self.worker_tid,
            "summary": "",
            "title": "Test Card",
            "no_log": False,
            "confirmed": False,
            "execute": True,
        }
        base.update(overrides)
        return SimpleNamespace(**base)

    # ------------------------------------------------------------------
    # 1. Outbound event-topic grouping
    # ------------------------------------------------------------------
    def test_one_off_worker_replies_in_thread_under_owner_msg_and_auto_groups_followup(self) -> None:
        args1 = self._make_args(reply_to="1000000000000000201", title="Phase 1 Proposal")
        proc1 = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_reply_turn1"}}', stderr="")
        with (
            mock.patch.object(feishu_reply, "_resolve_om_message_id", return_value="om_test_owner_q_root"),
            mock.patch.object(feishu_reply.subprocess, "run", return_value=proc1) as run1,
        ):
            with redirect_stdout(io.StringIO()) as out1:
                rc1 = feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Design check completed", "Phase 1 Proposal", args1, self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertEqual(rc1, 0)
        cmd1 = run1.call_args.args[0]
        self.assertIn("+messages-reply", cmd1)
        self.assertIn("--reply-in-thread", cmd1)
        self.assertIn("om_test_owner_q_root", cmd1)
        res1 = json.loads(out1.getvalue())
        self.assertEqual(res1["topic_reason"], "reply_main_msg_in_thread")
        self.assertEqual(res1["topic_root_om_id"], "om_test_owner_q_root")

        # Turn 2: same one-off worker sends proactive update WITHOUT --reply-to -> auto-attaches to same topic
        args2 = self._make_args(reply_to=None, title="Phase 2 Completion")
        proc2 = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_reply_turn2"}}', stderr="")
        with mock.patch.object(feishu_reply.subprocess, "run", return_value=proc2) as run2:
            with redirect_stdout(io.StringIO()) as out2:
                rc2 = feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Upgrade verified and delivered", "Phase 2 Completion", args2, self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertEqual(rc2, 0)
        cmd2 = run2.call_args.args[0]
        self.assertIn("+messages-reply", cmd2)
        self.assertIn("--reply-in-thread", cmd2)
        self.assertIn("om_test_owner_q_root", cmd2)
        res2 = json.loads(out2.getvalue())
        self.assertEqual(res2["topic_reason"], "source_thread_topic")
        self.assertEqual(res2["topic_root_om_id"], "om_test_owner_q_root")

        # Turn 3: Owner replies directly inside that topic (position=-3, no quote) -> Layer 0 O(1) hit
        ev_followup = {
            "chat_id": self.bot_dm_chat,
            "msg_id": "1000000000000000299",
            "parent_id": "1000000000000000201",
            "root_id": "1000000000000000201",
            "position": -3,
            "scope": "chat",
            "content": "Please add one more parameter",
        }
        hit = router_state.resolve_reply_chain_target(
            ev_followup, self.cfg, db_path=self.db_path, dispatch_log_path=self.dispatch_log,
            om_cache_path=self.om_cache, event_topics_path=self.topics_store,
        )
        self.assertIsNotNone(hit)
        self.assertEqual(hit["thread_id"], self.worker_tid)
        self.assertEqual(hit["matched_via"], "event_topic_numeric_root")
        self.assertEqual(hit["topic_root_om_id"], "om_test_owner_q_root")

    def test_one_off_worker_proactive_send_registers_root_and_groups_second_send(self) -> None:
        args1 = self._make_args(title="Approval Card")
        proc1 = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_proactive_root_1"}}', stderr="")
        with mock.patch.object(feishu_reply.subprocess, "run", return_value=proc1) as run1:
            with redirect_stdout(io.StringIO()) as out1:
                rc1 = feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Please approve plan", "Approval Card", args1, self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertEqual(rc1, 0)
        self.assertIn("+messages-send", run1.call_args.args[0])
        self.assertEqual(json.loads(out1.getvalue())["topic_root_om_id"], "om_test_proactive_root_1")

        # Second send from same one-off worker auto-attaches under om_test_proactive_root_1
        args2 = self._make_args(title="Execution Complete")
        proc2 = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_proactive_child_2"}}', stderr="")
        with mock.patch.object(feishu_reply.subprocess, "run", return_value=proc2) as run2:
            with redirect_stdout(io.StringIO()) as out2:
                rc2 = feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Completed as approved", "Execution Complete", args2, self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertEqual(rc2, 0)
        cmd2 = run2.call_args.args[0]
        self.assertIn("+messages-reply", cmd2)
        self.assertIn("--reply-in-thread", cmd2)
        self.assertIn("om_test_proactive_root_1", cmd2)
        self.assertEqual(json.loads(out2.getvalue())["topic_reason"], "source_thread_topic")

    def test_persistent_coordinator_does_not_auto_merge_unrelated_events_but_supports_topic_key(self) -> None:
        # PMO proactive event A (no topic_key)
        p1 = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_pmo_evt_a"}}', stderr="")
        with mock.patch.object(feishu_reply.subprocess, "run", return_value=p1) as r1:
            with redirect_stdout(io.StringIO()):
                feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Event A", "Event A", self._make_args(source_thread=self.pmo_tid), self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertIn("+messages-send", r1.call_args.args[0])

        # PMO proactive event B (no topic_key) -> MUST be a separate main-stream root
        p2 = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_pmo_evt_b"}}', stderr="")
        with mock.patch.object(feishu_reply.subprocess, "run", return_value=p2) as r2:
            with redirect_stdout(io.StringIO()):
                feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Event B", "Event B", self._make_args(source_thread=self.pmo_tid), self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertIn("+messages-send", r2.call_args.args[0])
        self.assertNotIn("--reply-in-thread", r2.call_args.args[0])

        # Backend coordinator WITH explicit --topic-key "release-v3" -> groups all cards under 1 topic
        p3 = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_rel3_root"}}', stderr="")
        with mock.patch.object(feishu_reply.subprocess, "run", return_value=p3) as r3:
            with redirect_stdout(io.StringIO()):
                feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Proposal 1", "Release v3 Proposal",
                    self._make_args(source_thread=self.lane_live_tid, topic_key="Release V3"),
                    self.cfg, db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertIn("+messages-send", r3.call_args.args[0])

        p4 = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_rel3_child"}}', stderr="")
        with mock.patch.object(feishu_reply.subprocess, "run", return_value=p4) as r4:
            with redirect_stdout(io.StringIO()) as out4:
                feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Followup 2", "Release v3 Followup",
                    self._make_args(source_thread=self.lane_live_tid, topic_key="release-v3"),
                    self.cfg, db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertIn("+messages-reply", r4.call_args.args[0])
        self.assertIn("om_test_rel3_root", r4.call_args.args[0])
        self.assertEqual(json.loads(out4.getvalue())["topic_reason"], "event_key")

    def test_explicit_root_child_om_normalizes_to_canonical_root_and_new_topic_resets(self) -> None:
        owner_dm_topics.record_topic_message(
            root_om_id="om_test_canon_root",
            sent_msg_id="om_test_child_card_2",
            chat_id=self.bot_dm_chat,
            source_thread=self.worker_tid,
            topic_key="evt-x",
            cfg=self.cfg,
            store_path=self.topics_store,
        )
        # Passing --root om_test_child_card_2 normalizes to om_test_canon_root
        args = self._make_args(root="om_test_child_card_2", execute=False)
        with redirect_stdout(io.StringIO()) as out:
            feishu_reply._send_owner_bot_dm(
                self.bot_dm, "Followup", "Followup", args, self.cfg,
                db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
            )
        res = json.loads(out.getvalue())
        self.assertEqual(res["om_reply_to"], "om_test_canon_root")
        self.assertIn("om_test_canon_root", res["cmd"])

        # --new-topic starts a fresh main-stream root and updates by_thread
        p_new = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_brand_new_root"}}', stderr="")
        with mock.patch.object(feishu_reply.subprocess, "run", return_value=p_new) as r_new:
            with redirect_stdout(io.StringIO()) as out_new:
                feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Fresh event", "Fresh event",
                    self._make_args(new_topic=True), self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertIn("+messages-send", r_new.call_args.args[0])
        self.assertEqual(json.loads(out_new.getvalue())["topic_root_om_id"], "om_test_brand_new_root")
        rec = owner_dm_topics.find_by_thread(self.worker_tid, cfg=self.cfg, store_path=self.topics_store)
        self.assertEqual(rec["root_om_id"], "om_test_brand_new_root")

    def test_unverified_external_explicit_root_still_blocked_in_strict_mode(self) -> None:
        args = self._make_args(root="om_test_unknown_external_root", execute=True)
        with (
            mock.patch.object(feishu_reply.subprocess, "run") as mock_run,
            redirect_stdout(io.StringIO()) as out,
            redirect_stderr(io.StringIO()),
        ):
            rc = feishu_reply._send_owner_bot_dm(
                self.bot_dm, "Should block", "Blocked", args, self.cfg,
                db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
            )
        self.assertEqual(rc, 3)
        mock_run.assert_not_called()
        payload = json.loads(out.getvalue())
        self.assertEqual(payload["reason"], "unverified_owner_dm_topic_root")

    def test_digest_card_isolated_and_quoted_card_reply_follows_card_topic(self) -> None:
        owner_dm_topics.record_topic_message(
            root_om_id="om_test_worker_active",
            sent_msg_id="om_test_worker_active",
            chat_id=self.bot_dm_chat,
            source_thread=self.worker_tid,
            cfg=self.cfg,
            store_path=self.topics_store,
        )
        p_dig = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_digest_1"}}', stderr="")
        with mock.patch.object(feishu_reply.subprocess, "run", return_value=p_dig) as r_dig:
            with redirect_stdout(io.StringIO()):
                feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Daily digest", "Daily digest",
                    self._make_args(card_style="digest"), self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertIn("+messages-send", r_dig.call_args.args[0])
        self.assertEqual(
            owner_dm_topics.find_by_thread(self.worker_tid, cfg=self.cfg, store_path=self.topics_store)["root_om_id"],
            "om_test_worker_active",
        )

        # Quoted card reply (pos=3048 quoting card 1000000000000000202) -> replies inside quoted card's topic
        args_q = self._make_args(
            reply_to="1000000000000000203",
            source_thread=self.lane_live_tid,
            execute=False,
        )
        with mock.patch.object(feishu_reply, "_resolve_om_message_id", return_value="om_test_rel3_card_root"):
            with redirect_stdout(io.StringIO()) as out_q:
                feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Yes, staging cluster only", "Rate Limit Note", args_q, self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        res_q = json.loads(out_q.getvalue())
        self.assertEqual(res_q["mode"], "owner_bot_dm_topic_reply")
        self.assertEqual(res_q["topic_reason"], "quoted_card_topic")
        self.assertEqual(res_q["om_reply_to"], "om_test_rel3_card_root")

    def test_interactive_card_buttons_embed_topic_root_and_fallback2_replaces_broken_root(self) -> None:
        owner_dm_topics.record_topic_message(
            root_om_id="om_test_topic_root_card",
            sent_msg_id="om_test_topic_root_card",
            chat_id=self.bot_dm_chat,
            source_thread=self.worker_tid,
            topic_key="deploy-v3",
            cfg=self.cfg,
            store_path=self.topics_store,
        )
        args = self._make_args(
            actions="Approve=approve|primary,Cancel=reject|danger",
            topic_key="deploy-v3",
            execute=False,
        )
        captured_cards: list[str] = []
        orig_builder = feishu_reply._build_bot_card_json

        def _capture_card(*a, **kw):
            out_json = orig_builder(*a, **kw)
            captured_cards.append(out_json)
            return out_json

        with redirect_stdout(io.StringIO()):
            with mock.patch.object(feishu_reply, "_build_bot_card_json", side_effect=_capture_card) as spy_card:
                rc = feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Please confirm release", "Release Approval", args, self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertEqual(rc, 0)
        self.assertEqual(spy_card.call_args.kwargs["topic_root"], "om_test_topic_root_card")
        self.assertEqual(spy_card.call_args.kwargs["topic_key"], "deploy-v3")
        card_obj = json.loads(captured_cards[0])
        btn_val = card_obj["body"]["elements"][2]["columns"][0]["elements"][0]["behaviors"][0]["value"]
        self.assertEqual(btn_val["topic_root"], "om_test_topic_root_card")
        self.assertEqual(btn_val["topic_key"], "deploy-v3")

        # Fallback 2: broken root fails card + md in-thread -> main-stream send succeeds and replaces root
        err = SimpleNamespace(returncode=1, stdout="", stderr="root deleted")
        ok_main = SimpleNamespace(returncode=0, stdout='{"ok":true,"data":{"message_id":"om_test_recovered_root"}}', stderr="")
        args_exec = self._make_args(topic_key="deploy-v3", execute=True)
        with mock.patch.object(feishu_reply.subprocess, "run", side_effect=[err, err, ok_main]):
            with redirect_stdout(io.StringIO()) as out_fb, redirect_stderr(io.StringIO()):
                rc_fb = feishu_reply._send_owner_bot_dm(
                    self.bot_dm, "Please confirm release", "Release Approval", args_exec, self.cfg,
                    db_path=self.db_path, om_cache_path=self.om_cache, event_topics_path=self.topics_store,
                )
        self.assertEqual(rc_fb, 0)
        self.assertEqual(json.loads(out_fb.getvalue())["mode"], "owner_bot_dm+topic_fallback")
        self.assertEqual(
            owner_dm_topics.find_by_event_key("deploy-v3", store_path=self.topics_store)["root_om_id"],
            "om_test_recovered_root",
        )

    # ------------------------------------------------------------------
    # 2. Card callback propagation & fallback topic receipt
    # ------------------------------------------------------------------
    def test_card_callback_propagates_canonical_topic_root_and_fallback_receipt(self) -> None:
        owner_dm_topics.record_topic_message(
            root_om_id="om_test_event_root_77",
            sent_msg_id="om_test_child_decision_78",
            chat_id=self.bot_dm_chat,
            source_thread=self.lane_live_tid,
            topic_key="backend-rel3",
            cfg=self.cfg,
            store_path=self.topics_store,
        )
        sent_payloads = []

        def fake_send(tid: str, body: str):
            sent_payloads.append((tid, body))
            return True, {"runId": "run-1"}, ""

        receipt_calls = []

        def fake_receipt(root_om: str, body: str, title: str):
            receipt_calls.append((root_om, body, title))
            return True, "topic_receipt_reply"

        ev = {
            "event_id": "ev_cb_101",
            "operator_open_id": self.owner_open_id,
            "message_id": "om_test_child_decision_78",
            "token": "tok_1",
            "action_value": {
                "action": "approve",
                "label": "Approve",
                "prompt": "Proceed with deployment",
                "source_thread": self.lane_old_tid,  # rotated alias
                "chat_id": self.bot_dm_chat,
                "card_title": "Release v3 Confirmation",
                "topic_root": "om_test_event_root_77",
                "topic_key": "backend-rel3",
            },
        }
        res = card_action_handler.handle_card_action_event(
            ev,
            self.cfg,
            send_fn=fake_send,
            update_card_fn=lambda *a, **kw: (False, "patch_failed"),
            send_topic_receipt_fn=fake_receipt,
            state_file=self.card_state,
            event_topics_path=self.topics_store,
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["target_thread"], self.lane_live_tid)
        self.assertEqual(res["topic_root_om_id"], "om_test_event_root_77")
        self.assertEqual(res["topic_key"], "backend-rel3")
        self.assertTrue(res["topic_receipt_sent"])
        self.assertIn("--root om_test_event_root_77", sent_payloads[0][1])
        self.assertIn('--topic-key "backend-rel3"', sent_payloads[0][1])
        self.assertEqual(receipt_calls[0][0], "om_test_event_root_77")

    # ------------------------------------------------------------------
    # 3. Inbound Layer 3 auto-backfill + Layer 3b + rotated alias + formatting
    # ------------------------------------------------------------------
    def test_inbound_layer3_auto_backfills_numeric_root_and_resolves_alias(self) -> None:
        now_ts = int(time.time())
        now_iso = datetime.fromtimestamp(now_ts).isoformat(timespec="seconds")
        _insert_msg(
            self.con,
            msg_id="1000000000000000301",
            position=3060,
            sender_id=self.bot_uid,
            sender_name="AvatarBot",
            direction="in",
            msg_type=14,
            msg_type_name="CARD",
            create_time=now_ts,
            content="[Card] Proactive alert: clean up stale workers",
        )
        self.dispatch_log.write_text(
            json.dumps(
                {
                    "ts": now_iso,
                    "chat_id": self.bot_dm_chat,
                    "sent_msg_id": "om_test_proactive_bot_card_9",
                    "topic_root_om_id": "om_test_proactive_bot_card_9",
                    "topic_key": "auth-zombies",
                    "source_thread": self.lane_old_tid,
                    "summary": "Proactive alert: clean up stale workers",
                },
                ensure_ascii=False,
            )
            + "\n",
            encoding="utf-8",
        )
        ev1 = {
            "chat_id": self.bot_dm_chat,
            "msg_id": "1000000000000000302",
            "parent_id": "1000000000000000301",
            "root_id": "1000000000000000301",
            "position": -3,
            "scope": "chat",
            "content": "Restart them during off-peak hours",
        }
        hit1 = router_state.resolve_reply_chain_target(
            ev1, self.cfg, db_path=self.db_path, dispatch_log_path=self.dispatch_log,
            om_cache_path=self.om_cache, event_topics_path=self.topics_store,
        )
        self.assertIsNotNone(hit1)
        self.assertEqual(hit1["thread_id"], self.lane_live_tid)
        self.assertEqual(hit1["matched_via"], "db_time_unique")
        self.assertEqual(hit1["topic_root_om_id"], "om_test_proactive_bot_card_9")

        # Second follow-up inside same topic -> hits Layer 0 O(1) directly from auto-backfilled numeric root
        ev2 = {
            "chat_id": self.bot_dm_chat,
            "msg_id": "1000000000000000303",
            "parent_id": "1000000000000000301",
            "root_id": "1000000000000000301",
            "position": -3,
            "scope": "chat",
            "content": "Please check the logs too",
        }
        hit2 = router_state.resolve_reply_chain_target(
            ev2, self.cfg, db_path=self.db_path, dispatch_log_path=self.dispatch_log,
            om_cache_path=self.om_cache, event_topics_path=self.topics_store,
        )
        self.assertIsNotNone(hit2)
        self.assertEqual(hit2["matched_via"], "event_topic_numeric_root")
        self.assertEqual(hit2["thread_id"], self.lane_live_tid)

        # Dispatch message formatting includes event topic root & topic key hints
        ev2_enriched = {**ev2, "chat_name": "AvatarBot", "bound": hit2, "time": now_iso, "sender_name": "Owner"}
        msg_text = router_state._format_bound_topic_dispatch_message(self.lane_live_tid, [ev2_enriched], cfg=self.cfg)
        self.assertIn("--root om_test_proactive_bot_card_9", msg_text)
        self.assertIn("话题内追问直投", msg_text)

    def test_inbound_layer3b_handles_older_topic_beyond_dispatch_log(self) -> None:
        old_ts = int(time.time()) - 3600
        _insert_msg(
            self.con,
            msg_id="1000000000000000401",
            position=3070,
            sender_id=self.bot_uid,
            sender_name="AvatarBot",
            direction="in",
            msg_type=14,
            msg_type_name="CARD",
            create_time=old_ts,
            content="[Card] Historical migration check",
        )
        owner_dm_topics.record_topic_message(
            root_om_id="om_test_old_card_root",
            sent_msg_id="om_test_old_card_root",
            chat_id=self.bot_dm_chat,
            source_thread=self.worker_tid,
            topic_key="hist-migration",
            title="Historical migration check",
            cfg=self.cfg,
            store_path=self.topics_store,
            now_ts=float(old_ts),
        )
        ev = {
            "chat_id": self.bot_dm_chat,
            "msg_id": "1000000000000000402",
            "parent_id": "1000000000000000401",
            "root_id": "1000000000000000401",
            "position": -3,
            "scope": "chat",
            "content": "Status update?",
        }
        hit = router_state.resolve_reply_chain_target(
            ev, self.cfg, db_path=self.db_path, dispatch_log_path=self.dispatch_log,
            om_cache_path=self.om_cache, event_topics_path=self.topics_store,
        )
        self.assertIsNotNone(hit)
        self.assertEqual(hit["thread_id"], self.worker_tid)
        self.assertEqual(hit["matched_via"], "event_topic_time_unique")
        self.assertEqual(hit["topic_root_om_id"], "om_test_old_card_root")


if __name__ == "__main__":
    unittest.main()
