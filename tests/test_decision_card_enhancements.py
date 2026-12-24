#!/usr/bin/env python3
"""Unit tests for decision card mobile layout, custom opinion form, and auto-decision fallback."""

from __future__ import annotations

import argparse
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import card_action_handler  # noqa: E402
import feishu_reply  # noqa: E402


class TestDecisionCardEnhancements(unittest.TestCase):
    def test_explicit_decision_suppresses_fallback_buttons_and_second_form(self) -> None:
        for decision_id, options in (("d1", None), (None, "选项 A,选项 B,我亲自回"), ("d2", "甲,乙")):
            with self.subTest(decision_id=decision_id, options=options):
                args = argparse.Namespace(
                    source_thread="worker", decision_id=decision_id, decision_options=options,
                    execute=False, format="auto", kind="direct_reply",
                )
                actions, reason = feishu_reply._infer_auto_decision_actions("请您拍板", "发布请示", args, {})
                self.assertEqual((actions, reason), ("", "explicit_decision"))
                card = json.loads(feishu_reply._build_bot_card_json(
                    "请您拍板", "发布请示", decision_id=decision_id,
                    decision_options=feishu_reply._parse_decision_options(options),
                    actions_raw=actions, source_thread=args.source_thread,
                ))
                elements = card["body"]["elements"]
                self.assertEqual(sum(el["tag"] == "form" for el in elements), 1)
                self.assertNotIn("同意执行", str(elements))
                self.assertIn("提交意见", str(elements))

    def test_mixed_controls_and_non_worker_targets_fail_before_send_or_patch(self) -> None:
        cfg = {"master_thread_id": "configured-master"}
        for tid, actions in (("worker", "批准=approve"), ("", ""), ("main-router", ""), ("configured-master", "")):
            args = argparse.Namespace(source_thread=tid, actions=actions, decision_id="d1", execute=True)
            with (
                self.subTest(tid=tid),
                mock.patch.object(sys, "stderr", new_callable=io.StringIO),
                mock.patch.object(feishu_reply.router_state, "t3_cli_thread_show") as show,
                mock.patch.object(feishu_reply, "_find_lark_cli") as cli,
            ):
                self.assertEqual(feishu_reply._send_owner_bot_dm({}, "请确认", "发布请示", args, cfg), 1)
                self.assertEqual(feishu_reply._patch_bot_card("om_1", "请确认", "发布请示", args, cfg), 1)
                show.assert_not_called()
                cli.assert_not_called()

    def test_live_controls_require_a_resolvable_worker_but_previews_and_reports_are_offline(self) -> None:
        args = argparse.Namespace(source_thread="worker", execute=False)
        with (
            mock.patch.object(feishu_reply.router_state, "t3_cli_thread_show") as show,
            mock.patch.object(sys, "stderr", new_callable=io.StringIO),
        ):
            self.assertTrue(feishu_reply._check_card_target(args, {}, "批准=approve"))
            args.execute = True
            self.assertTrue(feishu_reply._check_card_target(args, {}, ""))
            show.assert_not_called()
            show.return_value = (False, {}, "not found")
            self.assertFalse(feishu_reply._check_card_target(args, {}, "批准=approve"))
            args.decision_options = "甲,乙"
            for thread in ({}, {"threadId": "other"}, {"threadId": "worker", "archived": True},
                           {"threadId": "worker", "readOnly": True}):
                show.return_value = (True, {"thread": thread}, "")
                self.assertFalse(feishu_reply._check_card_target(args, {}, ""))
            show.return_value = (True, {"thread": {"threadId": "worker"}}, "")
            self.assertTrue(feishu_reply._check_card_target(args, {}, ""))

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

    def test_confirmed_card_preserves_full_card_body_without_truncation(self) -> None:
        long_body = "\n".join(
            [
                "### 1. 变更核查",
                "- 完整保留原文测试：" + "详细说明内容" * 60,
                "",
                "### 2. 验证结果",
                "- 全部 158 项单元测试通过，尾部标识 `FULL_CONTENT_TAIL_OK` 必须完整保留。",
            ]
        )
        with tempfile.TemporaryDirectory() as td:
            log_path = Path(td) / "dispatch.jsonl"
            log_path.write_text(
                json.dumps(
                    {
                        "sent_msg_id": "om_full_card_1",
                        "card_title": "PR #4 Review 请示",
                        "card_brief": "截断摘要...",
                        "card_body": long_body,
                    },
                    ensure_ascii=False,
                )
                + "\n",
                encoding="utf-8",
            )
            cfg = {
                "owner_bot_dm": {"owner_open_id": "ou_owner_1", "chat_id": "1001"},
                "interactive_cards": {"authorized_open_ids": ["ou_owner_1"]},
                "pmo_collaboration": {"dispatch_log_file": str(log_path)},
            }
            updated = []
            res = card_action_handler.handle_card_action_event(
                {
                    "event_id": "ev-full-body-1",
                    "operator_id": "ou_owner_1",
                    "message_id": "om_full_card_1",
                    "token": "tok_full_1",
                    "action": {
                        "value": {
                            "action": "approve",
                            "label": "同意执行",
                            "source_thread": "mcp:worker-full",
                            "card_title": "PR #4 Review 请示",
                            "card_summary": "截断摘要...",
                        }
                    },
                },
                cfg,
                send_fn=lambda tid, msg: (True, {"runId": "r-full"}, ""),
                update_card_fn=lambda tok, mid, body, title: (updated.append((title, body)) or (True, "ok")),
            )
            self.assertTrue(res["ok"])
            self.assertEqual(len(updated), 1)
            self.assertIn(long_body, updated[0][1])
            self.assertIn("FULL_CONTENT_TAIL_OK", updated[0][1])
            self.assertNotIn("**原内容简要**：", updated[0][1])
            self.assertIn("**审批记录**：", updated[0][1])

        huge = ("超长卡片正文内容用于验证字节上限裁剪逻辑。\n") * 600
        trimmed = card_action_handler._truncate_utf8_markdown(huge, max_bytes=22000)
        self.assertLessEqual(len(trimmed.encode("utf-8")), 22000)
        self.assertIn("已按飞书卡片体积上限截断", trimmed)

    def test_card_action_handler_supports_avatar_decision_choice_and_custom_reply_payloads(self) -> None:
        cfg = {
            "owner_bot_dm": {"owner_open_id": "ou_owner_1", "chat_id": "1001"},
            "interactive_cards": {"authorized_open_ids": ["ou_owner_1"]},
        }
        dispatched = []
        updated = []

        # 1) Choice button payload from --decision-options (`kind=avatar_decision`, `choice=...`)
        ev_choice = {
            "event_id": "ev-choice-1",
            "operator": {"open_id": "ou_owner_1"},
            "context": {"open_message_id": "om_card_choice_1", "open_chat_id": "oc_dm_1"},
            "token": "tok_choice_1",
            "action": {
                "value": {
                    "kind": "avatar_decision",
                    "decision_id": "dec_901",
                    "choice": "我亲自回复",
                    "source_thread": "mcp:worker-901",
                }
            },
        }
        res_choice = card_action_handler.handle_card_action_event(
            ev_choice,
            cfg,
            send_fn=lambda tid, msg: (dispatched.append((tid, msg)) or (True, {"runId": "r-choice"}, "")),
            update_card_fn=lambda tok, mid, body, title: (updated.append((tok, mid, title, body)) or (True, "ok")),
        )
        self.assertTrue(res_choice["ok"])
        self.assertEqual(res_choice["label"], "我亲自回复")
        self.assertEqual(res_choice["choice"], "我亲自回复")
        self.assertEqual(res_choice["decision_id"], "dec_901")
        self.assertIn("我亲自回复", dispatched[0][1])
        self.assertIn("dec_901", dispatched[0][1])
        self.assertEqual(updated[0][1], "om_card_choice_1")
        self.assertIn("我亲自回复", updated[0][2])

        # 2) Custom reply form payload (`kind=avatar_decision_custom`, `form_value.custom_reply`)
        ev_custom = {
            "event_id": "ev-custom-reply-1",
            "operator": {"open_id": "ou_owner_1"},
            "context": {"open_message_id": "om_card_choice_2", "open_chat_id": "oc_dm_1"},
            "token": "tok_choice_2",
            "action": {
                "value": {
                    "kind": "avatar_decision_custom",
                    "decision_id": "dec_902",
                    "source_thread": "mcp:worker-902",
                },
                "form_value": {"custom_reply": "先暂缓合并，等我晚点看下 diff"},
            },
        }
        res_custom = card_action_handler.handle_card_action_event(
            ev_custom,
            cfg,
            send_fn=lambda tid, msg: (dispatched.append((tid, msg)) or (True, {"runId": "r-custom"}, "")),
            update_card_fn=lambda tok, mid, body, title: (updated.append((tok, mid, title, body)) or (True, "ok")),
        )
        self.assertTrue(res_custom["ok"])
        self.assertEqual(res_custom["custom_opinion"], "先暂缓合并，等我晚点看下 diff")
        self.assertIn("先暂缓合并，等我晚点看下 diff", dispatched[1][1])
        self.assertIn("已提交意见", updated[1][2])

        # 3) Empty custom reply is rejected without dispatching
        ev_empty_custom = {
            "event_id": "ev-custom-empty-1",
            "operator_id": "ou_owner_1",
            "message_id": "om_card_choice_3",
            "token": "tok_choice_3",
            "action_value": json.dumps(
                {
                    "kind": "avatar_decision_custom",
                    "decision_id": "dec_903",
                    "source_thread": "mcp:worker-903",
                },
                ensure_ascii=False,
            ),
            "form_value": json.dumps({"custom_reply": "   "}),
        }
        res_empty = card_action_handler.handle_card_action_event(
            ev_empty_custom,
            cfg,
            send_fn=lambda tid, msg: (dispatched.append((tid, msg)) or (True, {"runId": "r-empty"}, "")),
            update_card_fn=lambda tok, mid, body, title: (updated.append((tok, mid, title, body)) or (True, "ok")),
        )
        self.assertFalse(res_empty["ok"])
        self.assertEqual(res_empty["reason"], "empty_custom_opinion")
        self.assertEqual(len(dispatched), 2)

    def test_supervise_consume_loop_reconnects_locks_and_restores_signals(self) -> None:
        import signal

        calls = {"n": 0}
        logs: list[str] = []
        sleeps: list[float] = []
        orig_sigint = signal.getsignal(signal.SIGINT)

        def _fake_consume(_cfg_path, *, log_fn=None, stop_state=None):
            calls["n"] += 1
            if calls["n"] == 1:
                return 1
            if stop_state is not None:
                stop_state["stopped_by_signal"] = True
            return 0

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            lock_path = td_path / "card-action-handler.lock"
            rc = card_action_handler.supervise_consume_loop(
                td_path / "config.json",
                lock_file=lock_path,
                min_backoff=0.2,
                max_backoff=0.4,
                consume_fn=_fake_consume,
                sleep_fn=sleeps.append,
                log_fn=logs.append,
            )
            self.assertEqual(rc, 0)
            self.assertEqual(calls["n"], 2)
            self.assertEqual(sleeps, [0.2])
            self.assertTrue(any("reconnecting" in line for line in logs))
            self.assertTrue(any("stopped by signal" in line for line in logs))
            self.assertEqual(signal.getsignal(signal.SIGINT), orig_sigint)

            # Single-instance lock prevents a second overlapping supervisor from running
            import platform_compat

            second_logs: list[str] = []
            with open(lock_path, "a+", encoding="utf-8") as held_fh:
                with platform_compat.file_lock(held_fh, exclusive=True, non_blocking=True):
                    rc2 = card_action_handler.supervise_consume_loop(
                        td_path / "config.json",
                        lock_file=lock_path,
                        consume_fn=lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("should not run")),
                        log_fn=second_logs.append,
                    )
            self.assertEqual(rc2, 0)
            self.assertTrue(any("already running" in line for line in second_logs))

    def test_consume_loop_utf8_kwargs_and_auto_reconnect_backoff(self) -> None:
        class _FakeProc:
            def __init__(self, lines: list[str], rc: int = 0) -> None:
                self.stdin = io.StringIO()
                self.stdout = io.StringIO("".join(lines))
                self.stderr = io.StringIO("[event] ready\n")
                self._rc = rc
                self.pid = 4321

            def wait(self, timeout=None):
                return self._rc

            def poll(self):
                return self._rc

            def terminate(self):
                pass

        seen_kwargs: list[dict] = []
        sleeps: list[float] = []
        logs: list[str] = []
        handled: list[str] = []

        ev1 = json.dumps(
            {
                "event_id": "ev-rec-1",
                "operator_id": "ou_owner_1",
                "action_value": json.dumps({"kind": "avatar_decision", "choice": "批准", "source_thread": "mcp:w1"}),
            },
            ensure_ascii=False,
        ) + "\n"
        ev2 = json.dumps(
            {
                "event_id": "ev-rec-2",
                "operator_id": "ou_owner_1",
                "action_value": json.dumps({"kind": "avatar_decision", "choice": "暂缓", "source_thread": "mcp:w2"}),
            },
            ensure_ascii=False,
        ) + "\n"

        procs = [_FakeProc([ev1], rc=1), _FakeProc([ev2], rc=0)]

        def _fake_popen(cmd, **kwargs):
            seen_kwargs.append({"cmd": cmd, **kwargs})
            return procs.pop(0)

        def _fake_sleep(delay: float) -> None:
            sleeps.append(delay)
            if len(sleeps) >= 2:
                raise KeyboardInterrupt()

        with tempfile.TemporaryDirectory() as td:
            cfg_file = Path(td) / "config.json"
            cfg_file.write_text("{}", encoding="utf-8")
            with (
                mock.patch.object(feishu_reply, "_find_lark_cli", return_value="/usr/local/bin/lark-cli"),
                mock.patch.object(
                    card_action_handler,
                    "handle_card_action_event",
                    side_effect=lambda ev, cfg, seen_event_ids=None: (
                        handled.append(str(ev.get("event_id") or "")) or {"ok": True}
                    ),
                ),
            ):
                rc = card_action_handler.consume_loop(
                    cfg_file,
                    popen_fn=_fake_popen,
                    log_fn=logs.append,
                    reconnect=True,
                    reconnect_delay=1.5,
                    max_reconnect_delay=6.0,
                    sleep_fn=_fake_sleep,
                )

        self.assertEqual(rc, 0)
        self.assertEqual(handled, ["ev-rec-1", "ev-rec-2"])
        self.assertEqual(len(seen_kwargs), 2)
        self.assertEqual(seen_kwargs[0].get("encoding"), "utf-8")
        self.assertEqual(seen_kwargs[0].get("errors"), "replace")
        self.assertEqual((seen_kwargs[0].get("env") or {}).get("PYTHONUTF8"), "1")
        self.assertEqual(sleeps, [1.5, 3.0])
        self.assertTrue(any("reconnecting in 1.5s" in line for line in logs))

    def test_register_windows_task_registers_card_callback_listener(self) -> None:
        task_ps1 = (Path(__file__).resolve().parent.parent / "deploy" / "register-windows-task.ps1").read_text(
            encoding="utf-8"
        )
        self.assertIn("FeishuAIAvatarCardCallback", task_ps1)
        self.assertIn("card_action_handler.py", task_ps1)
        self.assertIn("--consume --reconnect", task_ps1)
        self.assertIn("card-action.log", task_ps1)
        self.assertIn("-SkipCardCallback", task_ps1)
        self.assertNotIn("Write-Error", task_ps1)


if __name__ == "__main__":
    unittest.main()
