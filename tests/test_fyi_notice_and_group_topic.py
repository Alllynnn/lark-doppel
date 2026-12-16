#!/usr/bin/env python3
"""Unit tests for default group topic threading, card mention normalization, PDF encoding, and unpulled retry."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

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


if __name__ == "__main__":
    unittest.main()
