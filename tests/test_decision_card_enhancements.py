#!/usr/bin/env python3
"""Unit tests for decision card mobile layout, custom opinion form, and auto-decision fallback."""

from __future__ import annotations

import argparse
import json
import sys
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import card_action_handler  # noqa: E402
import feishu_reply  # noqa: E402


class TestDecisionCardEnhancements(unittest.TestCase):
    def test_long_action_labels_stack_full_width_vertically(self) -> None:
        actions = [
            {"label": "现在补齐模板并推送 GitHub", "action": "push", "type": "primary", "prompt": "push"},
            {"label": "先本地改好暂不推送", "action": "local", "type": "default", "prompt": "local"},
        ]
        elems = feishu_reply._build_card_action_elements(actions, source_thread="mcp:worker-1", chat_id="1001")
        self.assertEqual(len(elems), 2)
        for el in elems:
            self.assertEqual(el["tag"], "button")
            self.assertEqual(el["width"], "fill")

    def test_short_three_buttons_use_trisect_column_set(self) -> None:
        actions = [
            {"label": "同意", "action": "approve", "type": "primary", "prompt": "ok"},
            {"label": "暂缓", "action": "defer", "type": "default", "prompt": "defer"},
            {"label": "拒绝", "action": "reject", "type": "danger", "prompt": "reject"},
        ]
        elems = feishu_reply._build_card_action_elements(actions, source_thread="mcp:worker-1", chat_id="1001")
        self.assertEqual(len(elems), 1)
        self.assertEqual(elems[0]["tag"], "column_set")
        self.assertEqual(elems[0]["flex_mode"], "trisect")

    def test_bot_card_includes_custom_opinion_form_when_actions_present(self) -> None:
        raw = feishu_reply._build_bot_card_json(
            "请确认是否合并 PR #42",
            "PR 合并请示",
            actions_raw="同意=approve|primary,拒绝=reject|danger",
            source_thread="mcp:worker-42",
            chat_id="1001",
        )
        card = json.loads(raw)
        tags = [el.get("tag") for el in card["body"]["elements"]]
        self.assertIn("form", tags)

    def test_infer_auto_decision_actions_triggers_on_approval_prompt_and_skips_reports(self) -> None:
        cfg = {"master_thread_id": "mcp:master-1", "interactive_cards": {"auto_decision_actions_enabled": True}}
        args = argparse.Namespace(
            actions="",
            no_auto_actions=False,
            format="auto",
            kind="direct_reply",
            card_style="default",
            source_thread="mcp:worker-99",
        )
        inferred, reason = feishu_reply._infer_auto_decision_actions(
            "改动已验证完成，请您拍板是否现在发布？",
            "发布请示",
            args,
            cfg,
        )
        self.assertTrue(inferred)
        self.assertEqual(reason, "title_approval_signal")
        parsed = json.loads(inferred)
        self.assertEqual(len(parsed), 3)

        # Completed report should NOT get auto buttons
        inferred_done, reason_done = feishu_reply._infer_auto_decision_actions(
            "发布已完成，线上监控正常。",
            "版本发布已完成",
            args,
            cfg,
        )
        self.assertEqual(inferred_done, "")
        self.assertEqual(reason_done, "completed_title")

        # Master thread should NOT get auto buttons
        args_master = argparse.Namespace(**{**vars(args), "source_thread": "mcp:master-1"})
        inferred_master, reason_master = feishu_reply._infer_auto_decision_actions(
            "请您拍板是否执行？",
            "请示",
            args_master,
            cfg,
        )
        self.assertEqual(inferred_master, "")
        self.assertEqual(reason_master, "invalid_source_thread")

    def test_card_action_handler_extracts_custom_opinion_and_builds_confirmed_card(self) -> None:
        event = {
            "event_id": "ev-opinion-1",
            "operator_id": "ou_owner_1",
            "message_id": "om_card_1",
            "token": "tok_1",
            "action": {
                "value": {
                    "action": "custom_opinion",
                    "label": "其他意见",
                    "source_thread": "mcp:worker-99",
                    "card_title": "发布请示",
                    "card_summary": "准备发布 v1.2.0",
                },
                "form_value": {"custom_opinion": "先合入测试分支，明天上午再发"},
            },
        }
        cfg = {
            "owner_bot_dm": {"owner_open_id": "ou_owner_1", "chat_id": "1001"},
            "interactive_cards": {"authorized_open_ids": ["ou_owner_1"]},
        }
        dispatched = []
        updated = []
        res = card_action_handler.handle_card_action_event(
            event,
            cfg,
            send_fn=lambda tid, msg: (dispatched.append((tid, msg)) or (True, {"runId": "r1"}, "")),
            update_card_fn=lambda tok, mid, body, title: (updated.append((title, body)) or (True, "ok")),
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["custom_opinion"], "先合入测试分支，明天上午再发")
        self.assertEqual(len(dispatched), 1)
        self.assertIn("先合入测试分支", dispatched[0][1])
        self.assertEqual(len(updated), 1)
        self.assertIn("已提交意见", updated[0][0])
        self.assertIn("发布请示", updated[0][1])

    def test_card_action_handler_supports_decision_options_choice_and_empty_custom_reject(self) -> None:
        cfg = {
            "owner_bot_dm": {"owner_open_id": "ou_owner_1", "chat_id": "1001"},
            "interactive_cards": {"authorized_open_ids": ["ou_owner_1"]},
        }
        dispatched = []
        updated = []

        ev_choice = {
            "event_id": "ev-dec-choice-1",
            "operator_id": "ou_owner_1",
            "message_id": "om_card_dec_1",
            "token": "tok_dec_1",
            "action_value": json.dumps(
                {
                    "kind": "avatar_decision",
                    "decision_id": "dec_100",
                    "choice": "我亲自回复",
                    "source_thread": "mcp:worker-99",
                },
                ensure_ascii=False,
            ),
        }
        res_choice = card_action_handler.handle_card_action_event(
            ev_choice,
            cfg,
            send_fn=lambda tid, msg: (dispatched.append((tid, msg)) or (True, {"runId": "r2"}, "")),
            update_card_fn=lambda tok, mid, body, title: (updated.append((title, body)) or (True, "ok")),
        )
        self.assertTrue(res_choice["ok"])
        self.assertEqual(res_choice["label"], "我亲自回复")
        self.assertEqual(res_choice["decision_id"], "dec_100")
        self.assertIn("我亲自回复", dispatched[-1][1])
        self.assertIn("dec_100", dispatched[-1][1])
        self.assertIn("我亲自回复", updated[-1][0])

        ev_empty_custom = {
            "event_id": "ev-dec-custom-empty-1",
            "operator_id": "ou_owner_1",
            "message_id": "om_card_dec_2",
            "token": "tok_dec_2",
            "action_value": json.dumps(
                {
                    "kind": "avatar_decision_custom",
                    "decision_id": "dec_101",
                    "source_thread": "mcp:worker-99",
                },
                ensure_ascii=False,
            ),
            "form_value": json.dumps({"custom_reply": "   "}),
        }
        res_empty = card_action_handler.handle_card_action_event(
            ev_empty_custom,
            cfg,
            send_fn=lambda tid, msg: (dispatched.append((tid, msg)) or (True, {"runId": "r3"}, "")),
            update_card_fn=lambda tok, mid, body, title: (updated.append((title, body)) or (True, "ok")),
        )
        self.assertFalse(res_empty["ok"])
        self.assertEqual(res_empty["reason"], "empty_custom_opinion")
        self.assertEqual(len(dispatched), 1)

    def test_supervise_consume_loop_reconnects_then_exits_on_signal_state(self) -> None:
        import tempfile

        calls = {"n": 0}
        logs = []

        def _fake_consume(_cfg_path, *, log_fn=None, stop_state=None):
            calls["n"] += 1
            if calls["n"] == 1:
                return 1
            if stop_state is not None:
                stop_state["stopped_by_signal"] = True
            return 0

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            rc = card_action_handler.supervise_consume_loop(
                td_path / "config.json",
                lock_file=td_path / "card-action-handler.lock",
                min_backoff=0.01,
                max_backoff=0.02,
                consume_fn=_fake_consume,
                sleep_fn=lambda _s: None,
                log_fn=logs.append,
            )
            self.assertEqual(rc, 0)
            self.assertEqual(calls["n"], 2)
            self.assertTrue(any("reconnecting" in line for line in logs))
            self.assertTrue(any("stopped by signal" in line for line in logs))


if __name__ == "__main__":
    unittest.main()
