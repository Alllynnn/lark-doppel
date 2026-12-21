import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import setup as setup_mod  # noqa: E402


class TestSetupWizardImprovements(unittest.TestCase):
    def test_detect_agent_runtimes_finds_t3_dir(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / ".t3").mkdir()
            with mock.patch("shutil.which", return_value=None):
                info = setup_mod.detect_agent_runtimes(home_dir=home)
            self.assertTrue(info["t3_detected"])
            self.assertEqual(info["t3_dir"], str(home / ".t3"))
            self.assertEqual(info["recommended_mode"], "mode_a_t3_orchestration")

    def test_detect_agent_runtimes_without_t3(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with mock.patch("shutil.which", return_value=None):
                info = setup_mod.detect_agent_runtimes(home_dir=home)
            self.assertFalse(info["t3_detected"])
            self.assertEqual(info["recommended_mode"], "mode_a_install_t3_or_custom_webhook")

    def test_non_interactive_setup_writes_owner_bot_dm_and_warns_empty_gate_key(self):
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            fake_larkx = Path(td) / "LarkAgentX"
            fake_larkx.mkdir()
            buf = io.StringIO()
            argv = [
                "setup.py",
                "--non-interactive",
                "--state-dir",
                str(state_dir),
                "--owner-name",
                "TestOwner",
                "--bot-name",
                "TestBot",
                "--owner-bot-chat-id",
                "7000000000000000001",
                "--owner-open-id",
                "ou_testowner123",
                "--larkx-dir",
                str(fake_larkx),
            ]
            with mock.patch.object(sys, "argv", argv), mock.patch.dict("os.environ", {"GATE_API_KEY": ""}, clear=False):
                with redirect_stdout(buf):
                    rc = setup_mod.main()
            self.assertEqual(rc, 0)
            cfg = json.loads((state_dir / "config.json").read_text(encoding="utf-8"))
            self.assertEqual(cfg["owner_bot_dm"]["chat_id"], "7000000000000000001")
            self.assertEqual(cfg["owner_bot_dm"]["owner_open_id"], "ou_testowner123")
            self.assertEqual(cfg["owner_bot_dm"]["bot_name"], "TestBot")
            self.assertIn("GATE_API_KEY is empty", buf.getvalue())

    def test_doctor_warns_loudly_on_empty_gate_key_when_enabled(self):
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            cfg_path = state_dir / "config.json"
            env_path = state_dir / ".env"
            cfg_path.write_text(
                json.dumps(
                    {
                        "listener": {"webhook_config_file": str(state_dir / "webhook.json")},
                        "decision_gate": {"enabled": True},
                        "owner_bot_dm": {},
                    }
                ),
                encoding="utf-8",
            )
            env_path.write_text("GATE_API_KEY=\n", encoding="utf-8")
            buf = io.StringIO()
            with mock.patch.dict("os.environ", {"GATE_API_KEY": "", "OPENAI_API_KEY": ""}, clear=False):
                with redirect_stdout(buf):
                    setup_mod.run_doctor(state_dir, cfg_path, env_path)
            out = buf.getvalue()
            self.assertIn("EMPTY while decision_gate.enabled=true", out)
            self.assertIn("Built-in Owner Bot DM approval channel", out)


if __name__ == "__main__":
    unittest.main()
