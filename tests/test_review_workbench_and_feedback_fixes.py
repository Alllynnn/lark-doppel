#!/usr/bin/env python3
"""Unit tests for community feedback P0/P1 fixes and Review Mode Persistent Workbench Card."""

from __future__ import annotations

import argparse
import io
import json
import sqlite3
import subprocess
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

import card_action_handler  # noqa: E402
import decision_gate  # noqa: E402
import feishu_inbox_daemon  # noqa: E402
import feishu_reply  # noqa: E402
import larkx_watch  # noqa: E402
import platform_compat  # noqa: E402
import review_workbench  # noqa: E402
import setup as setup_mod  # noqa: E402


class _FakeCompletedProcess:
    def __init__(self, returncode: int = 0, stdout: str = "", stderr: str = "") -> None:
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class TestFeedbackP0P1Fixes(unittest.TestCase):
    def test_health_check_disabled_skips_not_running_check_for_docker_larkx(self) -> None:
        """P0-1: health_check.enabled=False must return healthy even when host has 0 larkx procs."""
        res_disabled = feishu_inbox_daemon._assess_listener_health(
            procs=[],
            health_path=None,
            log_path=None,
            now=1_700_000_000.0,
            health_cfg={"enabled": False},
        )
        self.assertTrue(res_disabled["healthy"])
        self.assertEqual(res_disabled["action"], "ok")
        self.assertEqual(res_disabled["reason"], "health_check_disabled")

        res_enabled = feishu_inbox_daemon._assess_listener_health(
            procs=[],
            health_path=None,
            log_path=None,
            now=1_700_000_000.0,
            health_cfg={"enabled": True},
        )
        self.assertFalse(res_enabled["healthy"])
        self.assertEqual(res_enabled["action"], "start")
        self.assertEqual(res_enabled["reason"], "not_running")

    def test_post_webhook_signature_header_and_legacy_alias_compat(self) -> None:
        """P0-2: _post_webhook uses signature_header and transparently falls back to legacy alias."""
        captured_headers: list[dict] = []

        class _Resp:
            status = 200

            def read(self) -> bytes:
                return b"ok"

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def _fake_urlopen(req, timeout=20.0):
            captured_headers.append(dict(req.header_items()))
            return _Resp()

        with mock.patch("urllib.request.urlopen", side_effect=_fake_urlopen):
            ok1, st1, _ = feishu_inbox_daemon._post_webhook(
                {
                    "webhook_url": "http://127.0.0.1:9999/hook",
                    "secret": "s3cr3t",
                    "signature_header": "X-Webhook-Signature",
                    "signature_prefix": "sha256=",
                },
                {"hello": "world"},
            )
            self.assertTrue(ok1)
            self.assertEqual(st1, 200)
            self.assertTrue(any(k.lower() == "x-webhook-signature" for k in captured_headers[-1]))

            # Legacy alias header_signature_name should also work without silent mismatch
            with mock.patch.object(feishu_inbox_daemon, "_log") as log_mock:
                ok2, st2, _ = feishu_inbox_daemon._post_webhook(
                    {
                        "webhook_url": "http://127.0.0.1:9999/hook",
                        "secret": "s3cr3t",
                        "header_signature_name": "X-Webhook-Signature",
                    },
                    {"hello": "legacy"},
                )
                self.assertTrue(ok2)
                self.assertEqual(st2, 200)
                self.assertTrue(any(k.lower() == "x-webhook-signature" for k in captured_headers[-1]))
                self.assertTrue(
                    any("header_signature_name" in str(c) for c in log_mock.call_args_list)
                )

    def test_setup_writes_signature_header_and_doctor_warns_legacy_key(self) -> None:
        """P0-2: setup.py writes signature_header and --doctor flags legacy header_signature_name."""
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            argv = [
                "setup.py",
                "--non-interactive",
                "--state-dir",
                str(state_dir),
                "--owner-name",
                "TestOwner",
                "--owner-bot-chat-id",
                "7000000001",
                "--owner-open-id",
                "ou_testowner",
                "--autonomy-mode",
                "strict",
            ]
            with mock.patch.object(sys, "argv", argv):
                buf = io.StringIO()
                with redirect_stdout(buf):
                    rc = setup_mod.main()
            self.assertEqual(rc, 0)

            wh = json.loads((state_dir / "webhook.json").read_text(encoding="utf-8"))
            self.assertEqual(wh.get("signature_header"), "X-Webhook-Signature")
            self.assertEqual(wh.get("signature_prefix"), "sha256=")
            self.assertNotIn("header_signature_name", wh)

            cfg = json.loads((state_dir / "config.json").read_text(encoding="utf-8"))
            self.assertTrue(cfg["interactive_cards"]["review_workbench"]["enabled"])
            self.assertEqual(cfg["interactive_cards"]["review_workbench"]["refresh_strategy"], "bump_on_new")
            self.assertTrue(cfg["interactive_cards"]["dedup_by_source_thread"])

            # Now mutate webhook.json to legacy key and confirm doctor warns
            (state_dir / "webhook.json").write_text(
                json.dumps(
                    {
                        "webhook_url": "http://127.0.0.1:8787/hook",
                        "secret": "real-secret-123",
                        "header_signature_name": "X-Webhook-Signature",
                    }
                ),
                encoding="utf-8",
            )
            doc_buf = io.StringIO()
            with redirect_stdout(doc_buf):
                setup_mod.run_doctor(state_dir, state_dir / "config.json", state_dir / ".env")
            doc_out = doc_buf.getvalue()
            self.assertIn("legacy key 'header_signature_name'", doc_out)
            self.assertIn("Review Mode Persistent Workbench Card", doc_out)

    def test_setup_disables_workbench_by_default_in_turbo_and_respects_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            s_turbo = Path(td) / "turbo"
            with mock.patch.object(
                sys,
                "argv",
                [
                    "setup.py",
                    "--non-interactive",
                    "--state-dir",
                    str(s_turbo),
                    "--autonomy-mode",
                    "turbo",
                ],
            ):
                with redirect_stdout(io.StringIO()):
                    self.assertEqual(setup_mod.main(), 0)
            cfg_t = json.loads((s_turbo / "config.json").read_text(encoding="utf-8"))
            self.assertFalse(cfg_t["interactive_cards"]["review_workbench"]["enabled"])

            s_strict_off = Path(td) / "strict_off"
            with mock.patch.object(
                sys,
                "argv",
                [
                    "setup.py",
                    "--non-interactive",
                    "--state-dir",
                    str(s_strict_off),
                    "--autonomy-mode",
                    "strict",
                    "--no-review-workbench",
                ],
            ):
                with redirect_stdout(io.StringIO()):
                    self.assertEqual(setup_mod.main(), 0)
            cfg_so = json.loads((s_strict_off / "config.json").read_text(encoding="utf-8"))
            self.assertFalse(cfg_so["interactive_cards"]["review_workbench"]["enabled"])

    def test_multimodal_lark_cli_fallback_when_larkx_download_fails(self) -> None:
        """P1-3: Docker-managed LarkAgentX host falls back to lark-cli resource download."""
        with tempfile.TemporaryDirectory() as td:
            out_dir = Path(td) / "media"
            db_path = Path(td) / "messages.db"
            con = sqlite3.connect(str(db_path))
            con.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, msg_id TEXT, content_data TEXT)")
            con.execute(
                "INSERT INTO messages (id, msg_id, content_data) VALUES (?, ?, ?)",
                (1, "om_abc123", json.dumps({"image_key": "img_v3_testkey"})),
            )
            con.commit()
            con.close()

            def _fake_run(cmd, **kwargs):
                out_idx = cmd.index("--output") + 1
                dest = Path(cmd[out_idx])
                dest.write_bytes(b"\x89PNG\r\n\x1a\nfakeimagebytes")
                return _FakeCompletedProcess(0, json.dumps({"ok": True, "data": {"path": str(dest)}}))

            with (
                mock.patch.object(larkx_watch, "run_larkx_py", return_value=(1, "", "ModuleNotFoundError: larkx")),
                mock.patch.object(platform_compat, "find_lark_cli", return_value="/usr/local/bin/lark-cli"),
                mock.patch.object(decision_gate.subprocess, "run", side_effect=_fake_run),
            ):
                files, reason = decision_gate._download_media_for_gate(
                    {"id": 1, "msg_id": "om_abc123"},
                    db_path=db_path,
                    out_dir=out_dir,
                    max_files=2,
                    max_bytes=5_000_000,
                    timeout_secs=5.0,
                )
            self.assertEqual(reason, "ok_lark_cli_fallback")
            self.assertEqual(len(files), 1)
            self.assertEqual(files[0]["source"], "lark_cli")
            self.assertTrue(Path(files[0]["path"]).is_file())

    def test_windows_orphan_lark_cli_consumer_detection_and_cleanup(self) -> None:
        """P1-5: Orphan lark-cli event consume processes on Windows are detected and terminated."""
        self.assertTrue(
            platform_compat._matches_lark_cli_consumer_cmdline(
                'C:\\Users\\u\\AppData\\Roaming\\npm\\lark-cli.exe event consume card.action.trigger --as bot',
                "card.action.trigger",
            )
        )
        self.assertFalse(
            platform_compat._matches_lark_cli_consumer_cmdline(
                "python.exe feishu_inbox_daemon.py",
                "card.action.trigger",
            )
        )

        fake_cim = json.dumps(
            [
                {
                    "ProcessId": 4101,
                    "ParentProcessId": 9991,
                    "CommandLine": "lark-cli.exe event consume card.action.trigger --as bot",
                },
                {
                    "ProcessId": 4102,
                    "ParentProcessId": 9992,
                    "CommandLine": "lark-cli.exe event consume card.action.trigger --as bot",
                },
                {
                    "ProcessId": 4103,
                    "ParentProcessId": 9993,
                    "CommandLine": "lark-cli.exe event consume im.message.receive_v1 --as bot",
                },
            ]
        )

        def _fake_alive(pid: int) -> bool:
            return pid == 9992  # 9991 is dead (orphan!), 9992 is alive (keep!)

        killed_pids: list[int] = []

        def _fake_term(pid: int, *, force: bool = False, timeout: float = 3.0) -> bool:
            killed_pids.append(pid)
            return True

        with (
            mock.patch.object(platform_compat, "IS_WINDOWS", True),
            mock.patch.object(platform_compat.subprocess, "run", return_value=_FakeCompletedProcess(0, fake_cim)),
            mock.patch.object(platform_compat, "is_pid_alive", side_effect=_fake_alive),
            mock.patch.object(platform_compat, "terminate_pid", side_effect=_fake_term),
        ):
            res = platform_compat.cleanup_orphan_lark_cli_consumers("card.action.trigger")
        self.assertEqual(res, [4101])
        self.assertEqual(killed_pids, [4101])

    def test_plain_name_mention_opt_in(self) -> None:
        self.assertFalse(larkx_watch._is_mentioned("麻烦明远帮忙看下接口", ["明远"], False))
        self.assertTrue(
            larkx_watch._is_mentioned("麻烦明远帮忙看下接口", ["明远"], False, allow_plain_name=True)
        )
        self.assertFalse(
            larkx_watch._is_mentioned("alexx should not match", ["alex"], False, allow_plain_name=True)
        )
        self.assertTrue(
            larkx_watch._is_mentioned("hey alex please check", ["alex"], False, allow_plain_name=True)
        )


class TestReviewWorkbenchAndCustomSink(unittest.TestCase):
    def _make_cfg(self, td: str, *, workbench_enabled: bool = True, strategy: str = "bump_on_new") -> dict:
        state_dir = Path(td)
        return {
            "owner_bot_dm": {
                "chat_id": "1000000000000000001",
                "chat_ids": ["1000000000000000001"],
                "oc_chat_id": "oc_owner_dm",
                "owner_open_id": "ou_owner_1",
                "bot_name": "AvatarBot",
            },
            "interactive_cards": {
                "in_place_patch_enabled": True,
                "auto_decision_actions_enabled": True,
                "dedup_by_source_thread": {
                    "enabled": True,
                    "state_file": str(state_dir / "active-decision-cards.json"),
                },
                "review_workbench": {
                    "enabled": workbench_enabled,
                    "refresh_strategy": strategy,
                    "max_items_per_tab": 4,
                    "max_history": 10,
                    "state_file": str(state_dir / "review-workbench.json"),
                },
                "authorized_open_ids": ["ou_owner_1"],
            },
            "permissions": {
                "auto_reply_feishu": False,
                "reply_flow": "confirm_before_send",
                "approval_mode": "card_button_only",
                "approval_tokens_file": str(state_dir / "approval-tokens.json"),
            },
            "pmo_collaboration": {
                "dispatch_log_file": str(state_dir / "dispatch-log.jsonl"),
            },
        }

    def test_workbench_upsert_dedup_card_node_limit_and_bump_vs_patch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td, workbench_enabled=True, strategy="bump_on_new")
            st_path = Path(td) / "review-workbench.json"

            # 1. Insert new reply item
            st1, it1, new1 = review_workbench.upsert_item(
                st_path,
                title="回复草稿确认 · 张老师",
                body="张老师，已查实该接口超时是 Redis 连接池耗尽所致。",
                source_thread="mcp:worker-1",
                chat_id="1000000000000000001",
                target_chat_id="7100001",
                target_reply_to="msg_101",
                target_identity="user",
            )
            self.assertTrue(new1)
            self.assertEqual(it1["kind"], "reply")
            self.assertEqual(st1["active_tab"], "replies")

            # 2. Same target_chat_id + target_reply_to deduplicates in-place
            st2, it2, new2 = review_workbench.upsert_item(
                st_path,
                title="回复草稿确认 · 张老师（修订）",
                body="张老师，已查实并扩容 Redis 连接池。",
                source_thread="mcp:worker-1",
                chat_id="1000000000000000001",
                target_chat_id="7100001",
                target_reply_to="msg_101",
                target_identity="user",
            )
            self.assertFalse(new2)
            self.assertEqual(it2["item_id"], it1["item_id"])
            self.assertEqual(len(st2["items"]), 1)
            self.assertEqual(it2["update_count"], 2)

            # 3. Overflow check: insert 8 more items and verify card stays well under 200 nodes
            for i in range(8):
                st2, _, _ = review_workbench.upsert_item(
                    st_path,
                    title=f"回复草稿 #{i}",
                    body=f"草稿正文 {i}",
                    source_thread=f"mcp:worker-extra-{i}",
                    chat_id="1000000000000000001",
                    target_chat_id=f"720000{i}",
                    target_reply_to=f"msg_{i}",
                )
            card = review_workbench.build_workbench_card(st2, cfg_data=cfg)
            self.assertEqual(card["schema"], "2.0")
            self.assertLess(len(card["body"]["elements"]), 50)
            self.assertIn("另有 5 条待处理项", json.dumps(card, ensure_ascii=False))

            # 4. Sync behavior: initial send -> dedup patch -> bump_on_new archives old & sends new
            calls: list[list[str]] = []

            def _fake_run(cmd, **kwargs):
                calls.append(list(cmd))
                if "+messages-send" in cmd:
                    mid = f"om_wb_{len(calls)}"
                    return _FakeCompletedProcess(0, json.dumps({"data": {"message_id": mid}}))
                return _FakeCompletedProcess(0, json.dumps({"ok": True}))

            res_init = review_workbench.sync_workbench_card(
                cfg, st2, owner_open_id="ou_owner_1", lark_cli="lark-cli", is_new_item=True, run_fn=_fake_run
            )
            self.assertTrue(res_init["ok"])
            self.assertEqual(res_init["mode"], "review_workbench_send")
            first_mid = res_init["message_id"]
            self.assertTrue(first_mid.startswith("om_wb_"))

            st_loaded = review_workbench.load_state(st_path)
            res_dedup = review_workbench.sync_workbench_card(
                cfg, st_loaded, owner_open_id="ou_owner_1", lark_cli="lark-cli", is_new_item=False, run_fn=_fake_run
            )
            self.assertEqual(res_dedup["mode"], "review_workbench_patch")
            self.assertIn("patch", calls[-1])

            res_bump = review_workbench.sync_workbench_card(
                cfg,
                st_loaded,
                owner_open_id="ou_owner_1",
                lark_cli="lark-cli",
                is_new_item=True,
                new_item_summary="新来信",
                run_fn=_fake_run,
            )
            self.assertEqual(res_bump["mode"], "review_workbench_bump")
            self.assertEqual(res_bump["archived_message_id"], first_mid)
            self.assertNotEqual(res_bump["message_id"], first_mid)

    def test_owner_takeover_preserves_other_topics(self) -> None:
        for event, expected in [
            ({"msg_id": "A"}, ["B"]),
            ({"msg_id": "child", "root_id": "A"}, ["B"]),
            ({}, ["B", "A"]),
        ]:
            with self.subTest(event=event), tempfile.TemporaryDirectory() as td:
                cfg = self._make_cfg(td)
                path = Path(td) / "review-workbench.json"
                for key in ("A", "B"):
                    review_workbench.upsert_item(
                        path, title=key, body="draft", kind="reply",
                        source_thread="mcp:worker-" + key,
                        target_chat_id="same-group", target_reply_to=key,
                    )
                with mock.patch.object(feishu_inbox_daemon.router_state,
                                       "check_event_live_chat_guard", return_value={"blocked": True}):
                    kept = feishu_inbox_daemon._filter_events_for_flush(
                        [{"chat_id": "same-group", **event}], lane_name="test",
                        cfg=mock.Mock(), gate_cfg_live=cfg,
                        bot_info={"bot_numeric_ids": set(), "bot_names": set()},
                        flush_ai_sent_ids=set(), lcg_enabled=True, lcg_window_secs=180,
                        log_fn=lambda _: None,
                    )
                self.assertEqual(kept, [])
                remaining = review_workbench.load_state(path)["items"]
                self.assertEqual([i["target_reply_to"] for i in remaining], expected)

    def test_snapshot_feedback(self) -> None:
        def values(node):
            if isinstance(node, list):
                for child in node:
                    yield from values(child)
            if isinstance(node, dict):
                if "wb_action" in node:
                    yield node
                for child in node.values():
                    yield from values(child)

        for case, opinion, expected in [
            ("stable", "#2 revise", ["mcp:worker-A"]),
            ("insert", "#2 revise", ["mcp:worker-A"]),
            ("range", "#9 revise", []),
            ("zero", "#0 revise", []),
            ("incomplete", "#2", []),
            ("changed", "#2 revise", []),
            ("closed", "#2 revise", []),
            ("disabled", "#2 revise", []),
            ("plain", "revise", ["mcp:worker-B"]),
            ("old_button", "", []),
        ]:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as td:
                cfg = self._make_cfg(td, strategy="in_place_only")
                path = Path(td) / "review-workbench.json"

                def add(key, body="draft", allow=True):
                    return review_workbench.upsert_item(
                        path, title=key, body=body, kind="reply",
                        source_thread="mcp:worker-" + key, target_chat_id="chat-" + key,
                        target_reply_to="msg-" + key, allow_custom_reply=allow,
                    )

                _, a, _ = add("A", allow=case != "disabled")
                state, b, _ = add("B")
                card = review_workbench.build_workbench_card(state, cfg_data=cfg)
                if case == "old_button":
                    val = next(v for v in values(card) if v.get("action") == "reject")
                    add("B", "replacement")
                else:
                    val = next(v for v in values(card) if v["wb_action"] == "item_custom_opinion")
                    if case == "insert":
                        add("C")
                    if case == "changed":
                        add("A", "replacement")
                    if case == "closed":
                        review_workbench.resolve_item(path, a["item_id"], status="resolved")
                before = review_workbench.load_state(path)["items"]
                event = {
                    "event_id": "demo-" + case, "message_id": "demo-card",
                    "operator_open_id": cfg["owner_bot_dm"]["owner_open_id"],
                    "action_value": val, "form_value": {"custom_opinion": opinion},
                }
                calls = []
                def send(tid, _body):
                    calls.append(tid)
                    return True, {}, ""
                result = card_action_handler.handle_card_action_event(
                    event, cfg, send_fn=send, update_card_fn=lambda *args: (True, "mock")
                )
                self.assertEqual(calls, expected)
                if not expected:
                    self.assertEqual(result["action"], "rejected")
                    self.assertEqual(review_workbench.load_state(path)["items"], before)

    def test_workbench_card_flat_string_values_and_stale_refresh_ux(self) -> None:
        def iter_action_values(node):
            if isinstance(node, list):
                for child in node:
                    yield from iter_action_values(child)
            elif isinstance(node, dict):
                if "wb_action" in node:
                    yield node
                for child in node.values():
                    yield from iter_action_values(child)

        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td, workbench_enabled=True, strategy="bump_on_new")
            path = Path(td) / "review-workbench.json"
            state, it_a, _ = review_workbench.upsert_item(
                path,
                title="草稿 A",
                body="初版正文",
                kind="reply",
                source_thread="mcp:worker-A",
                target_chat_id="chat-A",
                target_reply_to="",
            )
            review_workbench.record_card_message_id(path, "om_active_card", chat_id="1000000000000000001")
            state = review_workbench.load_state(path)

            # 1. All button/form `value` fields must remain flat strings for Feishu Card 2.0 real-device safety
            card = review_workbench.build_workbench_card(state, cfg_data=cfg)
            action_vals = list(iter_action_values(card))
            self.assertTrue(action_vals)
            for av in action_vals:
                for k, v in av.items():
                    self.assertIsInstance(v, str, f"Card 2.0 button.value[{k!r}] must be str, got {type(v)}")

            # 2. Empty/whitespace reply_targets must NOT accidentally supersede items with empty target_reply_to
            _, cleared_blank = review_workbench.supersede_items_for_chat(
                path, "chat-A", reply_targets=("", "   ")
            )
            self.assertEqual(cleared_blank, [])

            # 3. Rewrite draft A (update_count 1 -> 2), then click old approve button on ACTIVE card -> auto-refreshes with notice
            approve_val = next(v for v in action_vals if v.get("action") == "approve")
            self.assertEqual(approve_val["wb_revision"], "1")
            review_workbench.upsert_item(
                path,
                title="草稿 A",
                body="修订版正文",
                kind="reply",
                source_thread="mcp:worker-A",
                target_chat_id="chat-A",
                target_reply_to="",
            )
            dispatched: list[str] = []
            refreshed: list[tuple[str, str, str]] = []

            def _send(tid, _body):
                dispatched.append(tid)
                return True, {}, ""

            def _upd(_tok, mid, body_json, title):
                refreshed.append((mid, title, body_json))
                return True, "mock_refresh"

            res_active_stale = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev-stale-active",
                    "message_id": "om_active_card",
                    "operator_open_id": cfg["owner_bot_dm"]["owner_open_id"],
                    "action_value": approve_val,
                },
                cfg,
                send_fn=_send,
                update_card_fn=_upd,
            )
            self.assertFalse(res_active_stale["ok"])
            self.assertEqual(res_active_stale["reason"], "stale_workbench_item")
            self.assertTrue(res_active_stale["card_refreshed"])
            self.assertEqual(dispatched, [])
            self.assertEqual(len(refreshed), 1)
            self.assertEqual(refreshed[0][0], "om_active_card")
            self.assertIn("草稿已更新或条目已变更", refreshed[0][2])

            # 4. Clicking an OLD archived card (message_id != card_message_id) must reject WITHOUT resurrecting the old card
            res_old_card = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev-stale-archived",
                    "message_id": "om_archived_old_card",
                    "operator_open_id": cfg["owner_bot_dm"]["owner_open_id"],
                    "action_value": approve_val,
                },
                cfg,
                send_fn=_send,
                update_card_fn=_upd,
            )
            self.assertFalse(res_old_card["ok"])
            self.assertEqual(res_old_card["reason"], "stale_workbench_item")
            self.assertTrue(res_old_card.get("stale_card_message"))
            self.assertNotIn("card_refreshed", res_old_card)
            self.assertEqual(len(refreshed), 1)

            # 5. Legacy pre-upgrade card missing wb_shown on active card is rejected and auto-refreshed to new schema
            legacy_form_val = {
                "wb_action": "item_custom_opinion",
                "wb_item_id": it_a["item_id"],
                "wb_tab": "replies",
                "action": "custom_opinion",
            }
            res_legacy = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev-legacy-card",
                    "message_id": "om_active_card",
                    "operator_open_id": cfg["owner_bot_dm"]["owner_open_id"],
                    "action_value": legacy_form_val,
                    "form_value": {"custom_opinion": "改一下措辞"},
                },
                cfg,
                send_fn=_send,
                update_card_fn=_upd,
            )
            self.assertFalse(res_legacy["ok"])
            self.assertEqual(res_legacy["reason"], "missing_or_stale_workbench_selection")
            self.assertTrue(res_legacy["card_refreshed"])
            self.assertEqual(len(refreshed), 2)
            self.assertIn("wb_shown", refreshed[1][2])


    def test_workbench_card_callbacks_tab_switch_approve_token_and_targeted_custom_opinion(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td, workbench_enabled=True, strategy="in_place_only")
            st_path = Path(td) / "review-workbench.json"

            review_workbench.upsert_item(
                st_path,
                title="草稿一 · 李老师",
                body="李老师，明天上午发版。",
                source_thread="mcp:worker-li",
                chat_id="1000000000000000001",
                target_chat_id="7300001",
                target_reply_to="msg_li_1",
                target_identity="user",
            )
            st, it_wang, _ = review_workbench.upsert_item(
                st_path,
                title="草稿二 · 王老师",
                body="王老师，测试环境已就绪。",
                source_thread="mcp:worker-wang",
                chat_id="1000000000000000001",
                target_chat_id="7300002",
                target_reply_to="msg_wang_1",
                target_identity="user",
            )
            review_workbench.record_card_message_id(st_path, "om_wb_live", chat_id="1000000000000000001")

            dispatched: list[tuple[str, str]] = []
            patched_cards: list[tuple[str, str, str]] = []

            def _send(tid: str, msg: str):
                dispatched.append((tid, msg))
                return True, {"runId": "run-1"}, ""

            def _upd(_tok: str, mid: str, body: str, title: str):
                patched_cards.append((mid, title, body))
                return True, "test_patch"

            # 1. Tab switch must NOT wake any T3 worker thread!
            ev_tab = {
                "event_id": "ev-tab-1",
                "operator_open_id": "ou_owner_1",
                "message_id": "om_wb_live",
                "action_value": {"wb_action": "switch_tab", "wb_tab": "decisions", "chat_id": "1000000000000000001"},
            }
            res_tab = card_action_handler.handle_card_action_event(
                ev_tab, cfg, send_fn=_send, update_card_fn=_upd
            )
            self.assertTrue(res_tab["ok"])
            self.assertEqual(res_tab["action"], "workbench_switch_tab")
            self.assertEqual(res_tab["tab"], "decisions")
            self.assertEqual(len(dispatched), 0)
            self.assertEqual(len(patched_cards), 1)

            # 2. Approve item #1 (王老师, newest at index 0) -> issues approval_token + removes only 王老师
            ev_approve = {
                "event_id": "ev-approve-wang",
                "operator_open_id": "ou_owner_1",
                "message_id": "om_wb_live",
                "chat_id": "oc_owner_dm",
                "action_value": {
                    "wb_action": "item_action",
                    "wb_item_id": it_wang["item_id"],
                    "wb_revision": it_wang["update_count"],
                    "wb_tab": "replies",
                    "action": "approve",
                    "label": "✅ 确认发送",
                    "prompt": "确认发送该回复",
                    "source_thread": "mcp:worker-wang",
                    "chat_id": "1000000000000000001",
                    "target_chat_id": "7300002",
                    "target_reply_to": "msg_wang_1",
                    "target_identity": "user",
                },
            }
            res_app = card_action_handler.handle_card_action_event(
                ev_approve, cfg, send_fn=_send, update_card_fn=_upd
            )
            self.assertTrue(res_app["ok"])
            self.assertEqual(res_app["target_thread"], "mcp:worker-wang")
            self.assertTrue(res_app.get("approval_token"))
            self.assertIn("--approval-token", dispatched[-1][1])

            st_after = review_workbench.load_state(st_path)
            self.assertEqual(len(st_after["items"]), 1)
            self.assertEqual(st_after["items"][0]["source_thread"], "mcp:worker-li")
            self.assertEqual(len(st_after["history"]), 1)

            # 3. Targeted custom opinion `#1 改成后天上午` targets remaining #1 (李老师)
            ev_custom = {
                "event_id": "ev-custom-li",
                "operator_open_id": "ou_owner_1",
                "message_id": "om_wb_live",
                "chat_id": "oc_owner_dm",
                "form_value": {"custom_opinion": "#1 改成后天上午发版"},
                "action_value": {
                    "wb_action": "item_custom_opinion",
                    "wb_item_id": "stale-or-default",
                    "wb_shown": [[st_after["items"][0]["item_id"], st_after["items"][0]["update_count"]]],
                    "wb_tab": "replies",
                    "action": "custom_opinion",
                    "label": "提交修改意见",
                    "source_thread": "mcp:worker-other",
                    "chat_id": "1000000000000000001",
                },
            }
            res_cust = card_action_handler.handle_card_action_event(
                ev_custom, cfg, send_fn=_send, update_card_fn=_upd
            )
            self.assertTrue(res_cust["ok"])
            self.assertEqual(res_cust["target_thread"], "mcp:worker-li")
            self.assertIn("改成后天上午发版", dispatched[-1][1])
            self.assertEqual(len(review_workbench.load_state(st_path)["items"]), 0)

    def test_owner_activity_supersedes_pending_reply_drafts(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td, workbench_enabled=True)
            st_path = Path(td) / "review-workbench.json"
            review_workbench.upsert_item(
                st_path,
                title="草稿 · 赵老师",
                body="好的，稍等",
                source_thread="mcp:w-zhao",
                target_chat_id="7400001",
                target_reply_to="msg_z_1",
            )
            review_workbench.upsert_item(
                st_path,
                title="黄灯决策 · 合并 PR",
                body="是否合并 PR #42",
                source_thread="mcp:w-pr",
                kind="decision",
            )
            review_workbench.record_card_message_id(st_path, "om_wb_1", chat_id="1000000000000000001")

            patch_calls = []

            def _fake_run(cmd, **kwargs):
                patch_calls.append(cmd)
                return _FakeCompletedProcess(0, '{"ok": true}')

            cleared = review_workbench.maybe_supersede_for_owner_activity(
                cfg, "7400001", reason="owner_reaction_OK", lark_cli="lark-cli", run_fn=_fake_run
            )
            self.assertEqual(len(cleared), 1)
            self.assertEqual(len(patch_calls), 1)
            st = review_workbench.load_state(st_path)
            self.assertEqual(len(st["items"]), 1)
            self.assertEqual(st["items"][0]["kind"], "decision")
            self.assertEqual(st["history"][0]["status"], "superseded")

    def test_standalone_card_dedup_by_source_thread_in_non_workbench_mode(self) -> None:
        """P1-4: Turbo/standalone mode patches active card in-place for same (chat_id, source_thread)."""
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td, workbench_enabled=False)
            bot_dm = cfg["owner_bot_dm"]

            def _make_args(title: str) -> argparse.Namespace:
                return argparse.Namespace(
                    chat_id=bot_dm["chat_id"],
                    reply_to=None,
                    root=None,
                    quote=None,
                    at=[],
                    no_auto_at=False,
                    no_topic=False,
                    title=title,
                    decision_id=None,
                    decision_options=None,
                    no_custom_reply=False,
                    no_custom_input=False,
                    progress_stage="",
                    progress_steps="",
                    actions="批准=approve|primary,暂缓=defer|default",
                    no_auto_actions=False,
                    update_message_id="",
                    card_style="default",
                    card_footer="",
                    format="auto",
                    source_thread="mcp:worker-dedup",
                    summary="",
                    kind="decision",
                    no_log=True,
                    confirmed=False,
                    approval_token="",
                    target_chat_id="",
                    target_reply_to="",
                    target_identity="",
                    execute=True,
                )

            cmds_called: list[list[str]] = []

            def _fake_run(cmd, **kwargs):
                cmds_called.append(list(cmd))
                if "+messages-send" in cmd:
                    return _FakeCompletedProcess(0, json.dumps({"data": {"message_id": "om_dedup_1"}}))
                return _FakeCompletedProcess(0, json.dumps({"ok": True}))

            with (
                mock.patch.object(feishu_reply, "_check_card_target", return_value=True),
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"),
                mock.patch.object(feishu_reply.subprocess, "run", side_effect=_fake_run),
            ):
                with redirect_stdout(io.StringIO()):
                    rc1 = feishu_reply._send_owner_bot_dm(bot_dm, "第一次请示", "请示1", _make_args("请示1"), cfg)
                    rc2 = feishu_reply._send_owner_bot_dm(bot_dm, "第二次合并请示", "请示2", _make_args("请示2"), cfg)
            self.assertEqual(rc1, 0)
            self.assertEqual(rc2, 0)
            self.assertIn("+messages-send", cmds_called[0])
            self.assertIn("patch", cmds_called[1])
            self.assertIn("om_dedup_1", cmds_called[1])

            # Clearing active card allows next decision to send a fresh card
            review_workbench.clear_active_decision_card(
                cfg, chat_id=bot_dm["chat_id"], source_thread="mcp:worker-dedup"
            )
            self.assertIsNone(
                review_workbench.lookup_active_decision_card(cfg, bot_dm["chat_id"], "mcp:worker-dedup")
            )

    def test_feishu_reply_routes_proactive_drafts_into_review_workbench_end_to_end(self) -> None:
        """End-to-end: feishu_reply._send_owner_bot_dm routes proactive drafts into 3-Tab workbench."""
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td, workbench_enabled=True, strategy="bump_on_new")
            bot_dm = cfg["owner_bot_dm"]
            args = argparse.Namespace(
                chat_id=bot_dm["chat_id"],
                reply_to=None,
                root=None,
                quote=None,
                at=[],
                no_auto_at=False,
                no_topic=False,
                title="回复草稿确认 · 陈同事",
                decision_id=None,
                decision_options=None,
                no_custom_reply=False,
                no_custom_input=False,
                progress_stage="",
                progress_steps="",
                actions="确认发送=approve_reply|primary,放弃=reject|danger",
                no_auto_actions=False,
                update_message_id="",
                card_style="default",
                card_footer="",
                format="auto",
                source_thread="mcp:worker-chen",
                summary="",
                kind="draft_confirm",
                no_log=False,
                confirmed=False,
                approval_token="",
                target_chat_id="1000000000000000002",
                target_reply_to="1000000000000000003",
                target_identity="user",
                execute=True,
            )

            cmds: list[list[str]] = []

            def _fake_run(cmd, **kwargs):
                cmds.append(list(cmd))
                if "+messages-send" in cmd:
                    return _FakeCompletedProcess(0, json.dumps({"data": {"message_id": "om_wb_e2e_1"}}))
                return _FakeCompletedProcess(0, json.dumps({"ok": True}))

            buf = io.StringIO()
            with (
                mock.patch.object(feishu_reply, "_check_card_target", return_value=True),
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="lark-cli"),
                mock.patch.object(review_workbench.subprocess, "run", side_effect=_fake_run),
            ):
                with redirect_stdout(buf):
                    rc = feishu_reply._send_owner_bot_dm(bot_dm, "陈同事，收到反馈包！", args.title, args, cfg)
            self.assertEqual(rc, 0)
            out = json.loads(buf.getvalue().strip())
            self.assertTrue(out["ok"])
            self.assertEqual(out["mode"], "review_workbench_send")
            self.assertEqual(out["item_kind"], "reply")
            self.assertEqual(out["msg_id"], "om_wb_e2e_1")
            st = review_workbench.load_state(Path(td) / "review-workbench.json")
            self.assertEqual(st["card_message_id"], "om_wb_e2e_1")
            self.assertEqual(len(st["items"]), 1)
            self.assertEqual(st["items"][0]["target_chat_id"], "1000000000000000002")

    def test_custom_sink_hook_and_fail_open_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td, workbench_enabled=False)
            cfg["owner_bot_dm"]["custom_sink"] = {
                "enabled": True,
                "command": ["python3", "/opt/fake_sink.py"],
                "timeout_secs": 5,
                "include_notices": True,
            }
            handled, res = review_workbench.invoke_custom_sink(
                cfg,
                {"kind": "decision", "title": "测试", "text": "正文", "is_notice": False},
                run_fn=lambda cmd, **kw: _FakeCompletedProcess(0, json.dumps({"ok": True, "tab": "decision"})),
            )
            self.assertTrue(handled)
            self.assertEqual(res["mode"], "owner_bot_dm_custom_sink")
            self.assertEqual(res["tab"], "decision")

            # Fail-open on error
            handled_fail, _ = review_workbench.invoke_custom_sink(
                cfg,
                {"kind": "decision", "title": "测试", "text": "正文", "is_notice": False},
                run_fn=lambda cmd, **kw: _FakeCompletedProcess(1, "", "boom"),
            )
            self.assertFalse(handled_fail)


if __name__ == "__main__":
    unittest.main()
