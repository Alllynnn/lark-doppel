#!/usr/bin/env python3
"""Unit tests for default group topic threading, card mention normalization, PDF encoding, and unpulled retry."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import decision_gate  # noqa: E402
import feishu_inbox_daemon  # noqa: E402
import feishu_reply  # noqa: E402
import richtext_md  # noqa: E402


class TestFyiNoticeAndGroupTopic(unittest.TestCase):
    def test_should_force_group_topic_defaults_and_overrides(self) -> None:
        self.assertTrue(feishu_reply._should_force_group_topic({}, "9000001"))
        self.assertFalse(feishu_reply._should_force_group_topic({}, "9000001", no_topic=True))

        cfg_no_topic = {
            "permissions": {
                "reply_threading_policy": {
                    "default_group_reply_in_thread": True,
                    "no_topic_chat_ids": ["9000001"],
                }
            }
        }
        self.assertFalse(feishu_reply._should_force_group_topic(cfg_no_topic, "9000001"))
        self.assertTrue(feishu_reply._should_force_group_topic(cfg_no_topic, "9000002"))

        cfg_global_off = {
            "permissions": {
                "reply_threading_policy": {
                    "default_group_reply_in_thread": False,
                }
            }
        }
        self.assertFalse(feishu_reply._should_force_group_topic(cfg_global_off, "9000002"))

    def test_card_mentions_preserve_code_and_convert_prose(self) -> None:
        md = (
            'Hi <at user_id="ou_123">Alice</at>, check `<at user_id="ou_456">Bob</at>`.\n'
            "```html\n"
            '<at user_id="ou_789">Charlie</at>\n'
            "```\n"
        )
        out = richtext_md.normalize_fenced_code_blocks(md, feishu_reply._convert_card_mentions)
        self.assertIn("<at id=ou_123></at>", out)
        self.assertIn('`<at user_id="ou_456">Bob</at>`', out)
        self.assertIn('<at user_id="ou_789">Charlie</at>', out)

    def test_encode_pdf_part_valid_and_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            valid_pdf = Path(td) / "sample.pdf"
            valid_pdf.write_bytes(b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n")
            part, nbytes, status = decision_gate._encode_pdf_part(
                valid_pdf, "application/pdf", {"pdf_max_raw_bytes": 1024, "max_inline_payload_bytes": 1024}
            )
            self.assertEqual(status, "ok_pdf")
            self.assertIsNotNone(part)
            self.assertEqual(part["type"], "document")
            self.assertEqual(part["mime_type"], "application/pdf")
            self.assertGreater(nbytes, 0)

            bad_pdf = Path(td) / "bad.pdf"
            bad_pdf.write_bytes(b"NOT_A_PDF")
            part2, _, status2 = decision_gate._encode_pdf_part(
                bad_pdf, "application/pdf", {"pdf_max_raw_bytes": 1024, "max_inline_payload_bytes": 1024}
            )
            self.assertIsNone(part2)
            self.assertEqual(status2, "invalid_pdf_header")

    def test_read_lane_cursor_state_tracks_pulled_ids(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "cursor.json"
            p.write_text(
                json.dumps(
                    {
                        "last_processed_id": 100,
                        "last_processed_reaction_id": 5,
                        "last_pulled_id": 105,
                        "last_pulled_reaction_id": 7,
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(feishu_inbox_daemon._read_lane_cursor_state(p), (100, 5, 105, 7))

    def test_p2p_fyi_notice_never_silently_ignored_while_group_fyi_stays_ignored(self) -> None:
        class _FakeResp:
            def __init__(self, payload: dict) -> None:
                self._raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")

            def read(self) -> bytes:
                return self._raw

            def __enter__(self) -> "_FakeResp":
                return self

            def __exit__(self, *args) -> None:
                return None

        # 1. Group chat: WAKE (0.59) + fyi_notice -> coerced to IGNORE
        split_fyi = {
            "answers": {
                "action": {"choice": "WAKE", "confidence": 0.59},
                "category": {"choice": "fyi_notice", "confidence": 0.85},
            }
        }
        group_row = {
            "chat_type": 2,
            "chat_id": "9001",
            "chat_name": "Dev Group",
            "sender_name": "Colleague",
            "msg_type_name": "TEXT",
            "content": "Syncing release schedule for next week, FYI.",
        }
        with mock.patch("urllib.request.urlopen", return_value=_FakeResp(split_fyi)):
            res_group = decision_gate._call_decision_model(
                "https://example.invalid/v1", "k", "demo-decision-model", 5.0, group_row, [], []
            )
        self.assertEqual(res_group["action"], "IGNORE")
        self.assertIn("cat_ignore:fyi_notice", res_group["reason"])

        # 2. 1-on-1 P2P DM: WAKE (0.59) + fyi_notice -> MUST WAKE (not swallowed)
        p2p_row = {
            "chat_type": 1,
            "chat_id": "8001",
            "chat_name": "Colleague",
            "sender_name": "Colleague",
            "msg_type_name": "POST",
            "content": "Syncing a card callback bug I hit on Windows, FYI for next release.",
        }
        with mock.patch("urllib.request.urlopen", return_value=_FakeResp(split_fyi)):
            res_p2p_wake = decision_gate._call_decision_model(
                "https://example.invalid/v1", "k", "demo-decision-model", 5.0, p2p_row, [], []
            )
        self.assertEqual(res_p2p_wake["action"], "WAKE")
        self.assertEqual(res_p2p_wake["category"], "fyi_notice")

        # 3. 1-on-1 P2P DM: IGNORE (0.82) + fyi_notice -> safety guard flips to WAKE
        ignore_fyi = {
            "answers": {
                "action": {"choice": "IGNORE", "confidence": 0.82},
                "category": {"choice": "fyi_notice", "confidence": 0.88},
            }
        }
        with mock.patch("urllib.request.urlopen", return_value=_FakeResp(ignore_fyi)):
            res_p2p_flip = decision_gate._call_decision_model(
                "https://example.invalid/v1", "k", "demo-decision-model", 5.0, p2p_row, [], []
            )
        self.assertEqual(res_p2p_flip["action"], "WAKE")
        self.assertIn("p2p_fyi_wake", res_p2p_flip["reason"])

        # 4. 1-on-1 P2P DM: banter / ack_or_thanks still gets ignored
        banter_payload = {
            "answers": {
                "action": {"choice": "WAKE", "confidence": 0.58},
                "category": {"choice": "banter", "confidence": 0.90},
            }
        }
        with mock.patch("urllib.request.urlopen", return_value=_FakeResp(banter_payload)):
            res_p2p_banter = decision_gate._call_decision_model(
                "https://example.invalid/v1", "k", "demo-decision-model", 5.0, p2p_row, [], []
            )
        self.assertEqual(res_p2p_banter["action"], "IGNORE")
        self.assertEqual(res_p2p_banter["category"], "banter")

        # 5. Chat completions fallback path: P2P fyi_notice flips to WAKE, group stays IGNORE
        cc_payload = {
            "choices": [
                {
                    "message": {
                        "content": json.dumps(
                            {"action": "IGNORE", "category": "fyi_notice", "route_hint": "", "reason": "单向同步"},
                            ensure_ascii=False,
                        )
                    }
                }
            ]
        }
        with mock.patch("urllib.request.urlopen", return_value=_FakeResp(cc_payload)):
            res_cc_p2p = decision_gate._call_decision_model(
                "https://example.invalid/v1", "k", "gpt-4o-mini", 5.0, p2p_row, [], []
            )
        self.assertEqual(res_cc_p2p["action"], "WAKE")
        self.assertIn("p2p_fyi_wake", res_cc_p2p["reason"])

        with mock.patch("urllib.request.urlopen", return_value=_FakeResp(cc_payload)):
            res_cc_group = decision_gate._call_decision_model(
                "https://example.invalid/v1", "k", "gpt-4o-mini", 5.0, group_row, [], []
            )
        self.assertEqual(res_cc_group["action"], "IGNORE")


if __name__ == "__main__":
    unittest.main()
