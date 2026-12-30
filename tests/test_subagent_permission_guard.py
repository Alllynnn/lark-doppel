#!/usr/bin/env python3
"""Unit tests for subagent full-access permission guardrail in router_state."""

from __future__ import annotations

import io
import json
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_DIR = REPO_ROOT / "scripts"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import router_state  # noqa: E402


class TestSubagentPermissionGuard(unittest.TestCase):
    def test_ensure_subagent_permission_guard_idempotent(self) -> None:
        base = "请核查服务状态。"
        once = router_state._ensure_subagent_permission_guard(base)
        self.assertIn(router_state.SUBAGENT_PERMISSION_GUARD_MARKER, once)
        self.assertIn("full-access", once)
        self.assertIn("auto-accept-edits", once)
        twice = router_state._ensure_subagent_permission_guard(once)
        self.assertEqual(once, twice)
        self.assertEqual(router_state._ensure_subagent_permission_guard("   "), "")

    def test_format_bound_topic_dispatch_message_includes_guardrail_and_numbering(self) -> None:
        owner_dm_ev = {
            "id": 100,
            "msg_id": "1000000000000000099",
            "chat_id": "1000000000000000001",
            "chat_name": "AvatarBot",
            "sender_name": "OwnerUser",
            "time": "2026-12-30 14:58:28",
            "content": "查一下状态",
            "has_media": True,
            "gate": {"category": "owner_ai_summon"},
            "reply_identity": "bot",
            "auto_reply_allowed": True,
            "bound": {
                "source": "owner_dm_reply_chain",
                "thread_id": "mcp:test-thread-1",
                "delegation_policy": "长耗时任务请拆分执行",
            },
        }
        prompt = router_state._format_bound_topic_dispatch_message("mcp:test-thread-1", [owner_dm_ev])
        self.assertIn(f"5. {router_state.SUBAGENT_PERMISSION_GUARD_MARKER}", prompt)
        self.assertIn("严禁传入窄权限", prompt)
        self.assertIn("6. 本条含图片/文件附件", prompt)
        self.assertIn("7. 【专线主控防阻塞规则】长耗时任务请拆分执行", prompt)

        group_auto_ev = {
            "id": 101,
            "msg_id": "1000000000000000100",
            "chat_id": "1000000000000000002",
            "chat_name": "Project Group",
            "sender_name": "ColleagueA",
            "time": "2026-12-30 15:00:00",
            "content": "帮忙看下接口报错",
            "gate": {"category": "topic_followup"},
            "reply_identity": "user",
            "auto_reply_allowed": True,
            "bound": {
                "source": "topic_binding",
                "thread_id": "mcp:test-thread-2",
            },
        }
        group_prompt = router_state._format_bound_topic_dispatch_message(
            "mcp:test-thread-2",
            [group_auto_ev],
            cfg={"permissions": {"auto_reply_feishu": True}},
        )
        self.assertIn(f"4. {router_state.SUBAGENT_PERMISSION_GUARD_MARKER}", group_prompt)

        strict_ev = dict(group_auto_ev)
        strict_ev.pop("auto_reply_allowed", None)
        strict_prompt = router_state._format_bound_topic_dispatch_message(
            "mcp:test-thread-3",
            [strict_ev],
            cfg={"permissions": {"auto_reply_feishu": False}},
        )
        self.assertIn(f"5. {router_state.SUBAGENT_PERMISSION_GUARD_MARKER}", strict_prompt)

    def test_cli_launch_defaults_full_access_and_injects_guardrail(self) -> None:
        captured = {}

        class _FakeProc:
            returncode = 0
            stdout = json.dumps(
                {
                    "structuredContent": {
                        "thread": {
                            "threadId": "mcp:test-launched-1",
                            "projectId": "proj-1",
                            "link": "[t](t3-thread://v2/env/mcp:test-launched-1)",
                        }
                    }
                }
            )
            stderr = ""

        def _fake_run(cmd, **kwargs):
            captured["cmd"] = cmd
            captured["payload"] = json.loads(cmd[-1])
            return _FakeProc()

        argv = [
            "router_state.py",
            "launch",
            "--project-id",
            "proj-1",
            "--title",
            "测试线程",
            "--prompt",
            "请帮我查一下日志",
        ]
        buf = io.StringIO()
        with mock.patch.object(sys, "argv", argv):
            with mock.patch.dict("os.environ", {"T3_ACP_MCP_NODE": "/usr/local/bin/t3", "T3_ACP_MCP_ENTRYPOINT": ""}):
                with mock.patch.object(router_state, "resolve_active_provider", return_value="antigravity"):
                    with mock.patch.object(router_state.subprocess, "run", side_effect=_fake_run):
                        with redirect_stdout(buf):
                            rc = router_state.main()

        self.assertEqual(rc, 0)
        self.assertEqual(captured["payload"]["runtimeMode"], "full-access")
        self.assertIn(router_state.SUBAGENT_PERMISSION_GUARD_MARKER, captured["payload"]["message"])

    def test_cli_launch_respects_no_delegation_guard(self) -> None:
        captured = {}

        class _FakeProc:
            returncode = 0
            stdout = json.dumps({"structuredContent": {"thread": {"threadId": "mcp:test-2", "projectId": "proj-1"}}})
            stderr = ""

        def _fake_run(cmd, **kwargs):
            captured["payload"] = json.loads(cmd[-1])
            return _FakeProc()

        argv = [
            "router_state.py",
            "launch",
            "--project-id",
            "proj-1",
            "--title",
            "测试线程2",
            "--prompt",
            "纯内容",
            "--no-delegation-guard",
        ]
        buf = io.StringIO()
        with mock.patch.object(sys, "argv", argv):
            with mock.patch.dict("os.environ", {"T3_ACP_MCP_NODE": "/usr/local/bin/t3", "T3_ACP_MCP_ENTRYPOINT": ""}):
                with mock.patch.object(router_state, "resolve_active_provider", return_value="antigravity"):
                    with mock.patch.object(router_state.subprocess, "run", side_effect=_fake_run):
                        with redirect_stdout(buf):
                            rc = router_state.main()

        self.assertEqual(rc, 0)
        self.assertEqual(captured["payload"]["message"], "纯内容")


if __name__ == "__main__":
    unittest.main()
