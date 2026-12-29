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

            def _capture_with_collapsible(
                tok: str,
                mid: str,
                body: str,
                title: str,
                *,
                collapsible_body: str = "",
                collapsible_title: str = "",
            ):
                updated.append((title, body, collapsible_body, collapsible_title))
                return True, "ok"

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
                update_card_fn=_capture_with_collapsible,
            )
            self.assertTrue(res["ok"])
            self.assertTrue(res["collapsible_panel"])
            self.assertEqual(len(updated), 1)
            upd_title, upd_body, coll_body, coll_title = updated[0]
            self.assertTrue(upd_body.startswith("**审批记录**："))
            self.assertIn("完整保留原文测试", upd_body)
            self.assertNotIn("FULL_CONTENT_TAIL_OK", upd_body)
            self.assertNotIn("**原内容简要**：", upd_body)
            self.assertIn(long_body, coll_body)
            self.assertIn("FULL_CONTENT_TAIL_OK", coll_body)
            self.assertIn("展开查看完整原始内容", coll_title)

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
                    side_effect=lambda ev, cfg, seen_event_ids=None, config_path=None, submit_direct=None, submit_progress=None: (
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

    def test_decided_card_collapsible_panel_schema_and_markdown_safety(self) -> None:
        import subprocess

        long_md = "\n".join(
            [
                "### 背景与排查结论",
                "- 核心问题 A：旧版已决策卡片把正文硬截成 220 字且无法展开。",
                "- 核心问题 B：新版直接塞入 1,800 字全文导致消息流过长。",
                "- 改造目标：顶部保留决策结论 + 一半简要内容，下方折叠面板默认收起、点开看全文。",
                "",
                "```python",
                "def check_schema():",
                "    return {'schema': '2.0', 'tag': 'collapsible_panel', 'expanded': False}",
                "```",
                "",
                "### 风险与回滚",
                "- 风险可控：仅影响点击决策按钮后的原地刷新卡片。",
                "- 完整尾段标记：TAIL_EXPAND_VERIFIED_2026",
            ]
        )
        spec = card_action_handler._build_confirmed_card_spec(
            card_title="决策卡片折叠展开改造请示",
            card_summary="简要",
            card_body=long_md,
            label="同意执行",
            action_code="approve",
            prompt_text="同意执行",
            now_str="2026-12-25 22:40:00",
        )
        self.assertTrue(spec["collapsible_body"])
        self.assertIn("TAIL_EXPAND_VERIFIED_2026", spec["collapsible_body"])
        self.assertNotIn("TAIL_EXPAND_VERIFIED_2026", spec["body"])
        self.assertEqual(spec["body"].count("```") % 2, 0)

        captured_req: list[dict] = []

        def _fake_update_run(cmd, input="", **kwargs):
            captured_req.append(json.loads(input))
            return subprocess.CompletedProcess(cmd, 0, stdout='{"code": 0, "msg": "ok"}', stderr="")

        with (
            mock.patch.object(feishu_reply, "_find_lark_cli", return_value="/usr/local/bin/lark-cli"),
            mock.patch.object(card_action_handler.subprocess, "run", side_effect=_fake_update_run),
        ):
            ok, via = card_action_handler._default_update_card(
                "tok_panel_1",
                "om_panel_1",
                spec["body"],
                spec["title"],
                collapsible_body=spec["collapsible_body"],
                collapsible_title=spec["collapsible_title"],
            )
        self.assertTrue(ok)
        self.assertEqual(via, "card_update_token")
        card = captured_req[0]["card"]
        self.assertEqual(card["schema"], "2.0")
        panels = [e for e in card["body"]["elements"] if e.get("tag") == "collapsible_panel"]
        self.assertEqual(len(panels), 1)
        panel = panels[0]
        self.assertIs(panel["expanded"], False)
        self.assertEqual(panel["header"]["title"]["tag"], "markdown")
        self.assertIn("展开查看完整原始内容", panel["header"]["title"]["content"])
        self.assertEqual(panel["header"]["icon"]["tag"], "standard_icon")
        self.assertEqual(panel["header"]["icon_position"], "right")
        self.assertEqual(panel["header"]["icon_expanded_angle"], -180)
        self.assertEqual(panel["border"]["color"], "grey")
        self.assertEqual(panel["elements"][0]["tag"], "markdown")
        self.assertIn("TAIL_EXPAND_VERIFIED_2026", panel["elements"][0]["content"])

        # Short card_body stays unfolded (no redundant collapsible_panel)
        short_spec = card_action_handler._build_confirmed_card_spec(
            card_title="短请示",
            card_summary="",
            card_body="已完成核查，申请立即重启服务。",
            label="同意执行",
            action_code="approve",
            prompt_text="同意执行",
            now_str="2026-12-25 22:41:00",
        )
        self.assertEqual(short_spec["collapsible_body"], "")
        self.assertIn("已完成核查，申请立即重启服务。", short_spec["body"])
        short_card = json.loads(
            feishu_reply._build_bot_card_json(
                short_spec["body"],
                short_spec["title"],
                collapsible_body=short_spec["collapsible_body"],
            )
        )
        self.assertEqual([e for e in short_card["body"]["elements"] if e.get("tag") == "collapsible_panel"], [])

        # Markdown edge cases: fenced code block & unbroken single long line
        fenced_md = "\n".join(
            [
                "```bash",
                *[f"echo line-{i} " + "x" * 35 for i in range(12)],
                "```",
                "末尾总结说明：FENCE_TAIL_OK",
            ]
        )
        prev_fenced, folded_fenced = card_action_handler._extract_half_preview_markdown(fenced_md)
        self.assertTrue(folded_fenced)
        self.assertEqual(prev_fenced.count("```") % 2, 0)

        single_long = "这是一段没有换行的超长请示说明。" * 30
        prev_single, folded_single = card_action_handler._extract_half_preview_markdown(single_long)
        self.assertTrue(folded_single)
        self.assertTrue(prev_single.endswith("…"))
        self.assertLess(len(prev_single), len(single_long) * 0.7)

        # Oversized 26KB card stays safely under Feishu 30KB interactive card JSON limit
        huge_md = "\n".join([f"- 第 {i} 条核查记录：详细说明内容用于压测飞书卡片体积限制。" for i in range(450)])
        huge_spec = card_action_handler._build_confirmed_card_spec(
            card_title="超长请示压测",
            card_summary="",
            card_body=huge_md,
            label="同意执行",
            action_code="approve",
            prompt_text="同意执行",
            now_str="2026-12-25 22:42:00",
        )
        huge_card_json = feishu_reply._build_bot_card_json(
            huge_spec["body"],
            huge_spec["title"],
            progress_stage="已确认",
            progress_steps="待确认,已确认,执行中",
            collapsible_body=huge_spec["collapsible_body"],
            collapsible_title=huge_spec["collapsible_title"],
            collapsible_expanded=False,
        )
        self.assertLess(len(huge_card_json.encode("utf-8")), 28000)
        parsed_huge = json.loads(huge_card_json)
        self.assertEqual(len([e for e in parsed_huge["body"]["elements"] if e.get("tag") == "collapsible_panel"]), 1)

        # Multi-chunk backward scan finds dispatch log records older than 1 chunk
        with tempfile.TemporaryDirectory() as td:
            big_log = Path(td) / "dispatch.jsonl"
            target_rec = json.dumps(
                {
                    "sent_msg_id": "om_older_than_1mb",
                    "card_title": "历史请示卡片",
                    "card_brief": "历史摘要",
                    "card_body": "这是更早之前的完整请示正文内容。",
                },
                ensure_ascii=False,
            )
            filler = json.dumps({"sent_msg_id": "om_pad", "summary": "x" * 200}, ensure_ascii=False)
            big_log.write_text(target_rec + "\n" + (filler + "\n") * 80, encoding="utf-8")
            ct, cb, cbody = card_action_handler._lookup_dispatch_card_record(
                "om_older_than_1mb",
                {"pmo_collaboration": {"dispatch_log_file": str(big_log)}},
                chunk_size=1024,
                max_scan_bytes=1024 * 64,
            )
            self.assertEqual(ct, "历史请示卡片")
            self.assertEqual(cb, "历史摘要")
            self.assertEqual(cbody, "这是更早之前的完整请示正文内容。")

        # Digest card style also supports collapsible_panel cleanly
        digest_card = json.loads(
            feishu_reply._build_bot_card_json(
                "### 今日概要\n- 完成两项改造",
                "日报汇总",
                card_style="digest",
                collapsible_body="这里是折叠在日报下方的完整原始明细。",
                collapsible_title="展开查看完整明细",
            )
        )
        digest_panels = [e for e in digest_card["body"]["elements"] if e.get("tag") == "collapsible_panel"]
        self.assertEqual(len(digest_panels), 1)
        self.assertIs(digest_panels[0]["expanded"], False)

    def test_parse_card_actions_preserves_thousands_and_label_commas(self) -> None:
        raw_thousands = (
            "✅ 补充 +1,000 积分并通知同事=add1000|primary,"
            "✅ 补充 +2,000 积分并通知同事=add2000|default,"
            "⏸️ 暂不处理=cancel|danger"
        )
        parsed = feishu_reply._parse_card_actions(raw_thousands)
        self.assertEqual(len(parsed), 3)
        self.assertEqual(parsed[0]["label"], "✅ 补充 +1,000 积分并通知同事")
        self.assertEqual(parsed[0]["action"], "add1000")
        self.assertEqual(parsed[0]["type"], "primary")
        self.assertEqual(parsed[1]["label"], "✅ 补充 +2,000 积分并通知同事")
        self.assertEqual(parsed[1]["action"], "add2000")
        self.assertEqual(parsed[1]["type"], "default")
        self.assertEqual(parsed[2]["label"], "⏸️ 暂不处理")
        self.assertEqual(parsed[2]["action"], "cancel")
        self.assertEqual(parsed[2]["type"], "danger")

        raw_prose = (
            "同意，补充 +1,000,000 积分（含灰度, 核验; 回读）=add_big|primary,"
            "暂缓，明天再看=defer|default,"
            "拒绝=reject|danger"
        )
        parsed_prose = feishu_reply._parse_card_actions(raw_prose)
        self.assertEqual(len(parsed_prose), 3)
        self.assertEqual(parsed_prose[0]["label"], "同意，补充 +1,000,000 积分（含灰度, 核验; 回读）")
        self.assertEqual(parsed_prose[0]["action"], "add_big")
        self.assertEqual(parsed_prose[1]["label"], "暂缓，明天再看")
        self.assertEqual(parsed_prose[1]["action"], "defer")
        self.assertEqual(parsed_prose[2]["label"], "拒绝")
        self.assertEqual(parsed_prose[2]["action"], "reject")

        parsed_plain = feishu_reply._parse_card_actions("补充 +1,000,补充 +2,000,暂不处理\\,改天")
        self.assertEqual(
            [p["label"] for p in parsed_plain],
            ["补充 +1,000", "补充 +2,000", "暂不处理,改天"],
        )

        parsed_special = feishu_reply._parse_card_actions(
            "设置 timeout=30=set_timeout|primary,方案 A | B"
        )
        self.assertEqual(len(parsed_special), 2)
        self.assertEqual(parsed_special[0]["label"], "设置 timeout=30")
        self.assertEqual(parsed_special[0]["action"], "set_timeout")
        self.assertEqual(parsed_special[0]["type"], "primary")
        self.assertEqual(parsed_special[1]["label"], "方案 A | B")
        self.assertEqual(parsed_special[1]["type"], "default")

        parsed_pipe_only = feishu_reply._parse_card_actions("方案 A | B,方案 C | D")
        self.assertEqual([p["label"] for p in parsed_pipe_only], ["方案 A | B", "方案 C | D"])
        self.assertEqual([p["type"] for p in parsed_pipe_only], ["default", "default"])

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
