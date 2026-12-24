"""State directory selection for agents launched without a shared shell."""

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import avatar_paths  # noqa: E402


class StateDirectoryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.repo = Path(tmp.name)
        self.dotenv = self.repo / ".env"
        for patcher in (
            mock.patch.object(avatar_paths, "REPO_ROOT", self.repo),
            mock.patch.dict(os.environ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        os.environ.pop("FEISHU_AVATAR_STATE_DIR", None)
        os.environ.pop("FEISHU_AVATAR_CONFIG", None)

    def test_process_override_wins(self):
        self.dotenv.write_text("FEISHU_AVATAR_STATE_DIR=other\n", encoding="utf-8")
        override = self.repo / "override"
        os.environ["FEISHU_AVATAR_STATE_DIR"] = str(override)
        self.assertEqual(avatar_paths.get_state_dir(), override)

    def test_repo_dotenv_without_inherited_environment(self):
        state = self.repo / "运行 data"
        state.mkdir()
        config = state / "config.json"
        config.write_text("{}", encoding="utf-8")
        self.dotenv.write_text(f'FEISHU_AVATAR_STATE_DIR="{state}"\n', encoding="utf-8")
        self.assertEqual(avatar_paths.get_state_dir(), state)
        self.assertEqual(avatar_paths.get_config_path(), config)
        self.assertNotIn("FEISHU_AVATAR_STATE_DIR", os.environ)

    def test_relative_dotenv_path_is_anchored_to_repo(self):
        os.environ["FEISHU_AVATAR_STATE_DIR"] = "  "
        self.dotenv.write_text("FEISHU_AVATAR_STATE_DIR=./state\n", encoding="utf-8")
        self.assertEqual(avatar_paths.get_state_dir(), self.repo / "state")

    def test_dotenv_expands_home(self):
        self.dotenv.write_text("FEISHU_AVATAR_STATE_DIR=~/avatar\n", encoding="utf-8")
        self.assertEqual(avatar_paths.get_state_dir(), Path.home() / "avatar")

    def test_missing_or_blank_keeps_home_default(self):
        default = Path.home() / avatar_paths.DEFAULT_STATE_DIR_REL
        self.assertEqual(avatar_paths.get_state_dir(), default)
        self.dotenv.write_text("FEISHU_AVATAR_STATE_DIR=  \n", encoding="utf-8")
        self.assertEqual(avatar_paths.get_state_dir(), default)
