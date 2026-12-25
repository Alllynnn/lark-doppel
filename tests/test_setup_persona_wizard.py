#!/usr/bin/env python3
"""Unit tests for setup.py personalization & autonomy wizard and AGENTS.md rendering."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import setup as setup_mod  # noqa: E402


class TestSetupPersonaWizard(unittest.TestCase):
    def test_non_interactive_turbo_and_last_two_chars_renders_config_and_agents_md(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            agents_out = Path(td) / "workspace" / "AGENTS.md"
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "setup.py"),
                    "--non-interactive",
                    "--state-dir",
                    str(state_dir),
                    "--owner-name",
                    "TestOwner",
                    "--bot-name",
                    "TestBot",
                    "--autonomy-mode",
                    "turbo",
                    "--colleague-address-style",
                    "last_two_chars",
                    "--owner-address-style",
                    "boss",
                    "--reply-tone",
                    "warm_polite",
                    "--no-group-reply-in-thread",
                    "--lead-ack-policy",
                    "silent",
                    "--quiet-hours",
                    "22:30-08:30",
                    "--model-speed-profile",
                    "fast_economy",
                    "--agents-md-out",
                    str(agents_out),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr + proc.stdout)

            cfg = json.loads((state_dir / "config.json").read_text(encoding="utf-8"))
            self.assertEqual(cfg["persona"]["autonomy_mode"], "turbo")
            self.assertEqual(cfg["persona"]["colleague_address_style"], "last_two_chars")
            self.assertEqual(cfg["persona"]["owner_address_style"], "boss")
            self.assertEqual(cfg["persona"]["quiet_hours"], "22:30-08:30")
            self.assertTrue(cfg["permissions"]["auto_reply_feishu"])
            self.assertEqual(cfg["permissions"]["reply_flow"], "direct_reply_via_feishu_reply_wrapper")
            self.assertFalse(cfg["permissions"]["reply_threading_policy"]["default_group_reply_in_thread"])
            self.assertFalse(cfg["interactive_cards"]["auto_decision_actions_enabled"])

            self.assertTrue(agents_out.is_file())
            md = agents_out.read_text(encoding="utf-8")
            self.assertIn("`turbo`", md)
            self.assertIn("`last_two_chars`", md)
            self.assertIn("`boss`", md)
            self.assertIn("22:30-08:30", md)
            self.assertIn("TestOwner", md)
            self.assertIn("TestBot", md)

    def test_strict_default_tightens_external_replies_and_keeps_auto_decision_actions_enabled(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "setup.py"),
                    "--non-interactive",
                    "--state-dir",
                    str(state_dir),
                    "--owner-name",
                    "Alice",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr + proc.stdout)
            cfg = json.loads((state_dir / "config.json").read_text(encoding="utf-8"))
            self.assertEqual(cfg["persona"]["autonomy_mode"], "strict")
            self.assertFalse(cfg["permissions"]["auto_reply_feishu"])
            self.assertEqual(cfg["permissions"]["reply_flow"], "confirm_before_send")
            self.assertTrue(cfg["interactive_cards"]["auto_decision_actions_enabled"])
            agents_path = state_dir / "AGENTS.md"
            self.assertTrue(agents_path.is_file())
            md = agents_path.read_text(encoding="utf-8")
            self.assertIn("`strict`", md)
            self.assertIn("auto_reply_feishu=false", md)

    def test_explicit_balanced_mode_enables_auto_reply_and_keeps_decision_actions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "setup.py"),
                    "--non-interactive",
                    "--state-dir",
                    str(state_dir),
                    "--owner-name",
                    "Alice",
                    "--autonomy-mode",
                    "balanced",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr + proc.stdout)
            cfg = json.loads((state_dir / "config.json").read_text(encoding="utf-8"))
            self.assertEqual(cfg["persona"]["autonomy_mode"], "balanced")
            self.assertTrue(cfg["permissions"]["auto_reply_feishu"])
            self.assertEqual(cfg["permissions"]["reply_flow"], "direct_reply_via_feishu_reply_wrapper")
            self.assertTrue(cfg["interactive_cards"]["auto_decision_actions_enabled"])
            self.assertTrue((state_dir / "AGENTS.md").is_file())

    def test_render_personalized_agents_md_handles_custom_style(self) -> None:
        rendered = setup_mod.render_personalized_agents_md(
            "# Header\n\n---\n\nBody <OWNER_NAME> <BOT_NAME>",
            repo_dir=Path("/tmp/repo"),
            owner_name="Alex",
            bot_name="MiniBot",
            owner_bot_chat_id="1001",
            persona={"autonomy_mode": "strict", "colleague_address_style": "英文名"},
        )
        self.assertIn("`strict`", rendered)
        self.assertIn("自定义：英文名", rendered)
        self.assertIn("Body Alex MiniBot", rendered)


if __name__ == "__main__":
    unittest.main()
