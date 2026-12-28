#!/usr/bin/env python3
"""Unit tests for pluggable MemoryProvider and ChannelAdapter interfaces."""

from __future__ import annotations

import io
import json
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import channel_adapter  # noqa: E402
import fast_l0_responder  # noqa: E402
import memory_provider  # noqa: E402
import router_state  # noqa: E402


class _FakeHTTPResp:
    def __init__(self, payload: dict, status: int = 200) -> None:
        self._raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.status = status

    def read(self) -> bytes:
        return self._raw

    def __enter__(self) -> "_FakeHTTPResp":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        return None


class TestMemoryProvider(unittest.TestCase):
    def test_noop_provider_returns_empty(self) -> None:
        p = memory_provider.build_memory_provider({"memory": {"mode": "none"}}, env_vals={})
        self.assertIsInstance(p, memory_provider.NoopMemoryProvider)
        self.assertEqual(p.search("release policy", limit=3), [])
        self.assertTrue(p.health_check()["ok"])

    def test_local_wiki_provider_parses_cli_and_md_fallback(self) -> None:
        sample_stdout = (
            "1 result(s) for release\n"
            "  decisions/release-policy.md rank=-12.34\n"
            "    Release Policy Title\n"
            "    Wait 48 hours before upgrading production.\n"
        )

        def fake_run(cmd, **kwargs):
            return subprocess.CompletedProcess(cmd, 0, stdout=sample_stdout, stderr="")

        with tempfile.TemporaryDirectory() as td:
            fake_bin = Path(td) / "ai-memory"
            fake_bin.write_text("#!/bin/sh\n", encoding="utf-8")
            md = Path(td) / "MEMORY.md"
            md.write_text("# Memory\n- Deployment window is 03:30-05:30.\n", encoding="utf-8")

            p = memory_provider.LocalWikiMemoryProvider(
                binary=str(fake_bin),
                data_dir=Path(td),
                memory_md_path=md,
                include_memory_md_fallback=True,
                runner=fake_run,
            )
            hits = p.search("release", limit=3)
            self.assertEqual(len(hits), 1)
            self.assertEqual(hits[0]["source"], "local-wiki")
            self.assertEqual(hits[0]["path"], "decisions/release-policy.md")
            self.assertIn("48 hours", hits[0]["snippet"])

            # When CLI returns empty, MEMORY.md fallback kicks in
            p_empty = memory_provider.LocalWikiMemoryProvider(
                binary=str(fake_bin),
                data_dir=Path(td),
                memory_md_path=md,
                include_memory_md_fallback=True,
                runner=lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, stdout="0 result(s)\n", stderr=""),
            )
            fb_hits = p_empty.search("Deployment window", limit=3)
            self.assertEqual(len(fb_hits), 1)
            self.assertIn("03:30-05:30", fb_hits[0]["snippet"])

    def test_hindsight_semantic_provider_recall_retain_and_fail_open(self) -> None:
        seen_urls = []

        def fake_opener(req, timeout=2.5):
            seen_urls.append((req.get_method(), req.full_url, req.get_header("Authorization")))
            if req.full_url.endswith("/memories/recall"):
                return _FakeHTTPResp(
                    {
                        "results": [
                            {
                                "id": "m-1",
                                "document_id": "doc-42",
                                "text": "Preferred architecture separates core router from external IM plugins.",
                                "context": "Architecture Decision",
                                "type": "experience",
                                "occurred_start": "2026-12-20T10:00:00Z",
                                "scores": {"rerank": 0.91},
                            }
                        ]
                    }
                )
            if req.full_url.endswith("/memories"):
                return _FakeHTTPResp({"success": True, "items_count": 1})
            if req.full_url.endswith("/health"):
                return _FakeHTTPResp({"status": "ok"})
            raise RuntimeError("unexpected url")

        p = memory_provider.HindsightMemoryProvider(
            base_url="http://127.0.0.1:8888",
            bank_id="demo-bank",
            api_token="test-token-placeholder",
            budget="low",
            http_opener=fake_opener,
        )
        hits = p.search("external IM plugins", limit=3)
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["source"], "semantic")
        self.assertEqual(hits[0]["title"], "Architecture Decision")
        self.assertEqual(hits[0]["path"], "hindsight://demo-bank/doc-42")
        self.assertEqual(seen_urls[0][2], "Bearer test-token-placeholder")

        ret = p.retain("New decision recorded", context="unit-test")
        self.assertTrue(ret["ok"])
        self.assertTrue(p.health_check()["ok"])

        # Fail-open when endpoint is unreachable
        def boom_opener(req, timeout=2.5):
            raise OSError("connection refused")

        p_down = memory_provider.HindsightMemoryProvider(
            base_url="http://127.0.0.1:9999",
            http_opener=boom_opener,
        )
        self.assertEqual(p_down.search("anything", limit=3), [])
        self.assertFalse(p_down.health_check()["ok"])

    def test_distinct_facts_in_one_document(self) -> None:
        def recall(*args, **kwargs):
            return _FakeHTTPResp({"results": [
                {"id": "fact-a", "document_id": "doc", "text": "First deadline"},
                {"id": "fact-b", "document_id": "doc", "text": "New deadline, confirmed"},
                {"id": "fact-a", "document_id": "doc", "text": "First deadline"},
            ]})
        p = memory_provider.HindsightMemoryProvider(
            base_url="https://example.invalid", bank_id="demo", http_opener=recall,
        )
        hybrid = memory_provider.HybridMemoryProvider(memory_provider.NoopMemoryProvider(), p)
        hits = hybrid.search("deadline", limit=3)
        self.assertEqual(len(hits), 2)
        self.assertEqual({h["metadata"]["memory_id"]: h["snippet"] for h in hits},
                         {"fact-a": "First deadline", "fact-b": "New deadline, confirmed"})
        self.assertTrue(all(h["path"].endswith("/doc") for h in hits))

    def test_memory_id_normalization_and_blank_id_fallback(self) -> None:
        def recall(*args, **kwargs):
            return _FakeHTTPResp({"results": [
                {"id": "  fact-1  ", "document_id": "doc-x", "text": "Fact 1"},
                {"id": "fact-1", "document_id": "doc-x", "text": "Fact 1"},
                {"id": "   ", "document_id": "doc-y", "text": "Blank id fallback"},
            ]})
        p = memory_provider.HindsightMemoryProvider(
            base_url="https://example.invalid", bank_id="DemoBank", http_opener=recall,
        )
        hybrid = memory_provider.HybridMemoryProvider(memory_provider.NoopMemoryProvider(), p)
        hits = hybrid.search("fact", limit=5)
        self.assertEqual(len(hits), 2)
        by_path = {h["path"]: h for h in hits}
        self.assertEqual(by_path["hindsight://DemoBank/doc-x"]["metadata"].get("memory_id"), "fact-1")
        self.assertNotIn("memory_id", by_path["hindsight://DemoBank/doc-y"].get("metadata") or {})


    def test_hybrid_provider_rrf_fusion_and_partial_degradation(self) -> None:
        class _StaticProvider(memory_provider.MemoryProvider):
            def __init__(self, mode_name: str, items: list[dict], fail: bool = False) -> None:
                self.mode = mode_name
                self._items = items
                self._fail = fail

            def search(self, query: str, *, limit: int = 3, timeout: float = 1.5) -> list[dict]:
                if self._fail:
                    raise RuntimeError("backend down")
                return self._items[:limit]

        local_p = _StaticProvider(
            "local-wiki",
            [
                {"source": "local-wiki", "title": "Doc A", "snippet": "Local snippet A", "path": "shared/a.md"},
                {"source": "local-wiki", "title": "Doc B", "snippet": "Local snippet B", "path": "local/b.md"},
            ],
        )
        sem_p = _StaticProvider(
            "semantic",
            [
                {"source": "semantic", "title": "Doc A", "snippet": "Longer semantic snippet A with context", "path": "shared/a.md"},
                {"source": "semantic", "title": "Sem C", "snippet": "Semantic memory C", "path": "hindsight://p/c"},
            ],
        )
        hyb = memory_provider.HybridMemoryProvider(local_p, sem_p)
        fused = hyb.search("query", limit=3)
        self.assertEqual(len(fused), 3)
        # Overlap item shared/a.md must rank first and be tagged hybrid
        self.assertEqual(fused[0]["path"], "shared/a.md")
        self.assertEqual(fused[0]["source"], "hybrid")

        # Partial failure: semantic fails, local still returns cleanly
        hyb_degraded = memory_provider.HybridMemoryProvider(
            local_p,
            _StaticProvider("semantic", [], fail=True),
        )
        res = hyb_degraded.search("query", limit=2)
        self.assertEqual(len(res), 2)
        self.assertEqual(res[0]["source"], "local-wiki")

    def test_fast_l0_memory_search_uses_configured_provider(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            md = Path(td) / "MEMORY.md"
            md.write_text("# Memory\n- Use blue cards for reports.\n", encoding="utf-8")
            fake_provider = mock.Mock()
            fake_provider.mode = "hybrid"
            fake_provider.search.return_value = [
                {"source": "semantic", "title": "Card Style", "snippet": "Blue header preferred", "path": "hindsight://p/1"}
            ]
            with mock.patch.object(memory_provider, "build_memory_provider", return_value=fake_provider):
                res = fast_l0_responder._format_memory_search_reply(
                    "card",
                    memory_md_path=md,
                    ai_memory_data_dir=Path(td),
                    cfg={"memory": {"mode": "hybrid"}},
                )
            self.assertIsNotNone(res)
            title, body = res
            self.assertIn("记忆速查", title)
            self.assertIn("hybrid", body)
            self.assertIn("[语义记忆]", body)


class TestChannelAdapterAndRouterIntegration(unittest.TestCase):
    def _create_mock_ext_db(self, db_path: Path) -> None:
        con = sqlite3.connect(str(db_path))
        con.execute(
            """
            CREATE TABLE inbox_events (
                id INTEGER PRIMARY KEY,
                chat_id TEXT,
                message_id TEXT,
                observed_at TEXT,
                local_time TEXT,
                event_time TEXT,
                is_self INTEGER,
                sender_nickname TEXT,
                user_id TEXT,
                content TEXT
            )
            """
        )
        con.execute(
            "INSERT INTO inbox_events VALUES (10, 'room_001', 'm10', '2026-12-24T01:00:00', '2026-12-24 01:00:00', '', 0, 'Alice', 'u_alice', 'Can you check the API logs?')"
        )
        con.execute(
            "INSERT INTO inbox_events VALUES (11, 'room_001', 'm11', '2026-12-24T01:01:00', '2026-12-24 01:01:00', '', 1, 'Owner', 'u_owner', 'Got it, looking now')"
        )
        con.execute(
            "INSERT INTO inbox_events VALUES (12, 'room_002', 'm12', '2026-12-24T01:02:00', '2026-12-24 01:02:00', '', 0, 'Bob', 'u_bob', 'How do we run tests?')"
        )
        con.commit()
        con.close()

    def test_jsonl_queue_adapter_pull_guard_context_and_ack(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ext_dir = root / "ext-channel"
            ext_dir.mkdir(parents=True)
            db_path = ext_dir / "inbox.db"
            self._create_mock_ext_db(db_path)

            q_file = ext_dir / "inbox-queue.jsonl"
            q_file.write_text(
                "\n".join(
                    [
                        json.dumps(
                            {
                                "id": 10,
                                "source_inbox_id": 10,
                                "chat_id": "room_001",
                                "chat_name": "Alice",
                                "message_type": "private",
                                "message_id": "m10",
                                "user_id": "u_alice",
                                "sender_nickname": "Alice",
                                "is_self": False,
                                "content": "Can you check the API logs?",
                                "queued_at": "2026-12-24T01:00:00",
                            }
                        ),
                        json.dumps(
                            {
                                "id": 12,
                                "source_inbox_id": 12,
                                "chat_id": "room_002",
                                "chat_name": "Bob",
                                "message_type": "private",
                                "message_id": "m12",
                                "user_id": "u_bob",
                                "sender_nickname": "Bob",
                                "is_self": False,
                                "content": "How do we run tests?",
                                "auto_reply_allowed": True,
                                "queued_at": "2026-12-24T01:02:00",
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            adapter = channel_adapter.JsonlQueueChannelAdapter(
                {
                    "name": "wechat",
                    "enabled": True,
                    "kind": "jsonl_queue",
                    "state_dir": str(ext_dir),
                    "context_db_file": str(db_path),
                    "reply_cmd_template": 'wx send "{chat_id}" "<reply>"',
                    "default_auto_reply_allowed": False,
                }
            )
            events = adapter.pull_events(0)
            self.assertEqual(len(events), 2)
            self.assertEqual(events[0]["channel"], "wechat")
            self.assertEqual(events[0]["reply_cmd_hint"], 'wx send "room_001" "<reply>"')
            self.assertFalse(events[0]["auto_reply_allowed"])
            self.assertTrue(events[1]["auto_reply_allowed"])

            # Owner replied manually in room_001 (id=11 > 10), so live_chat_guard blocks event 10
            guard0 = adapter.check_live_chat_guard(events[0])
            self.assertTrue(guard0["blocked"])
            self.assertEqual(guard0["reason"], "owner_manual_reply_in_wechat")

            # If message 11 was recorded in ai_sent.jsonl, it is recognized as AI-sent and NOT blocked
            (ext_dir / "ai_sent.jsonl").write_text(
                json.dumps(
                    {
                        "ts": time.time(),
                        "chat_id": "room_001",
                        "message_id": "m11",
                        "fingerprint": channel_adapter.content_fingerprint("Got it, looking now"),
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            self.assertFalse(adapter.check_live_chat_guard(events[0])["blocked"])

            ctx = adapter.fetch_recent_context(events[0], limit=5)
            self.assertEqual(len(ctx), 1)
            self.assertEqual(ctx[0]["sender"], "Alice")

            # Ack up to id=10 -> id=12 remains
            ack_res = adapter.ack(10)
            self.assertEqual(ack_res["last_processed_id"], 10)
            self.assertEqual(ack_res["remaining_count"], 1)
            self.assertEqual(ack_res["remaining_events"][0]["channel_event_id"], 12)

    def test_router_state_pull_and_ack_merges_external_channel(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            state_dir = root / "state"
            ext_dir = root / "ext-wechat"
            state_dir.mkdir(parents=True)
            ext_dir.mkdir(parents=True)

            (ext_dir / "inbox-queue.jsonl").write_text(
                json.dumps(
                    {
                        "id": 7,
                        "source_inbox_id": 7,
                        "chat_id": "wx_chat_01",
                        "chat_name": "Ops Group",
                        "message_type": "group",
                        "message_id": "wx_m7",
                        "user_id": "u_owner",
                        "sender_nickname": "Owner",
                        "is_self": True,
                        "matched_by": "owner_ai_summon",
                        "content": "ai check backend status",
                        "queued_at": "2026-12-24T02:00:00",
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            cfg_path = root / "config.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "memory": {"mode": "none"},
                        "channels": {
                            "builtin": ["feishu"],
                            "external": [
                                {
                                    "name": "wechat",
                                    "enabled": True,
                                    "kind": "jsonl_queue",
                                    "merge_into_lane": "main_inbox",
                                    "state_dir": str(ext_dir),
                                    "reply_cmd_template": 'wx send "{chat_id}" "<reply>"',
                                }
                            ],
                        },
                        "project_routes": [
                            {"project_id": "proj-backend", "title": "Backend", "keywords": ["backend"]}
                        ],
                    }
                ),
                encoding="utf-8",
            )

            with mock.patch.object(router_state, "STATE_DIR", state_dir), \
                 mock.patch.object(router_state, "BINDINGS_FILE", state_dir / "auto-bindings.json"), \
                 mock.patch.object(router_state, "DISPATCH_LOG_FILE", state_dir / "dispatch-log.jsonl"), \
                 mock.patch.object(router_state, "SPAN_TRACE_FILE", state_dir / "span-trace.jsonl"):
                buf = io.StringIO()
                pull_args = type("Args", (), {"config": str(cfg_path), "lane": "main_inbox"})()
                with redirect_stdout(buf):
                    rc = router_state.cmd_pull(pull_args)
                self.assertEqual(rc, 0)
                pulled = json.loads(buf.getvalue())
                self.assertEqual(pulled["count"], 1)
                self.assertEqual(pulled["memory_provider_mode"], "none")
                self.assertEqual(pulled["external_channels"]["wechat"]["max_event_id"], 7)
                ev = pulled["events"][0]
                self.assertEqual(ev["channel"], "wechat")
                self.assertEqual(ev["project_hint"]["project_id"], "proj-backend")
                self.assertTrue(ev["bot_summon"])

                # Now ack without explicit --channel-cursor -> auto-advances pulled external cursor to 7
                ack_buf = io.StringIO()
                ack_args = type(
                    "Args",
                    (),
                    {
                        "config": str(cfg_path),
                        "lane": "main_inbox",
                        "last_id": 0,
                        "last_reaction_id": None,
                        "last_bot_p2p_id": None,
                        "channel_cursor": [],
                    },
                )()
                with redirect_stdout(ack_buf):
                    rc2 = router_state.cmd_ack(ack_args)
                self.assertEqual(rc2, 0)
                acked = json.loads(ack_buf.getvalue())
                self.assertEqual(acked["external_channels"]["wechat"]["last_processed_id"], 7)
                self.assertEqual(acked["remaining_count"], 0)


if __name__ == "__main__":
    unittest.main()
