#!/usr/bin/env python3
"""Unit tests for tiered L0/L1 fast-path, 48h active thread radar, and master rotation helpers."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import fast_l0_responder  # noqa: E402
import master_rotation  # noqa: E402
import router_health_report  # noqa: E402
import router_state  # noqa: E402


class TestTieredFastPath(unittest.TestCase):
    def test_fast_answer_candidate_classification(self) -> None:
        # Simple question with no media and no bound thread -> True
        ev_simple = {"content": "下周例会时间一般定在周几？", "has_media": False}
        self.assertTrue(router_state._is_fast_answer_candidate(ev_simple, bound=None))

        # Media attachment -> False (must go L2)
        ev_media = {"content": "帮我看下这个报错截图", "has_media": True}
        self.assertFalse(router_state._is_fast_answer_candidate(ev_media, bound=None))

        # Code/SSH/deploy task -> False (must go L2)
        ev_code = {"content": "帮我改代码并 ssh 重启一下服务", "has_media": False}
        self.assertFalse(router_state._is_fast_answer_candidate(ev_code, bound=None))

        # Already bound to a worker thread -> False
        self.assertFalse(
            router_state._is_fast_answer_candidate(ev_simple, bound={"thread_id": "t-123"})
        )

    def test_memory_and_task_card_summaries(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            mem = Path(td) / "MEMORY.md"
            mem.write_text("# Memory\n- Prefer concise Chinese replies.\n", encoding="utf-8")
            self.assertIn("Prefer concise Chinese replies.", router_state._load_memory_md_summary(mem))

            cards = Path(td) / "task-cards.md"
            cards.write_text(
                "## T-001 Demo Task\n- status: open\n- owner: Alice\n",
                encoding="utf-8",
            )
            summary = router_state._load_open_task_cards_summary(cards, limit=5)
            self.assertIsInstance(summary, dict)
            self.assertIn("open_count", summary)

    def test_l0_and_rotation_modules_importable(self) -> None:
        self.assertTrue(callable(fast_l0_responder.try_handle_event))
        self.assertTrue(callable(master_rotation.rotate_if_needed))
        self.assertTrue(callable(router_health_report.main))


if __name__ == "__main__":
    unittest.main()
