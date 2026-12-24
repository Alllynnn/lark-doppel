import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import decision_gate  # noqa: E402
import feishu_reply  # noqa: E402
import router_state  # noqa: E402


class TestContextAndDecisionCard(unittest.TestCase):
    def test_recent_chat_context_sparse_topic_supplements_chat_recent(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "messages.db"
            con = sqlite3.connect(db_path)
            con.execute(
                """
                CREATE TABLE messages (
                    id INTEGER PRIMARY KEY,
                    msg_id TEXT,
                    chat_id TEXT,
                    root_id TEXT,
                    sender_name TEXT,
                    direction TEXT,
                    msg_type_name TEXT,
                    create_time INTEGER,
                    content TEXT
                )
                """
            )
            rows = [
                (1, "m1", "c1", "", "Alice", "in", "TEXT", 1700000001, "earlier group msg 1"),
                (2, "m2", "c1", "", "Bob", "in", "TEXT", 1700000002, "earlier group msg 2"),
                (3, "m3", "c1", "m3", "Alice", "in", "TEXT", 1700000003, "new topic root"),
                (4, "m4", "c1", "m3", "Bob", "in", "TEXT", 1700000004, "topic reply " + ("x" * 380)),
            ]
            con.executemany(
                "INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            con.commit()
            con.close()

            ctx = router_state._fetch_recent_chat_context(
                db_path, "c1", "m3", 4, limit=16, max_chars=400, fallback_chat_limit=6
            )
            self.assertEqual([c["id"] for c in ctx], [1, 2, 3, 4])
            self.assertEqual(ctx[0]["scope"], "chat_recent")
            self.assertEqual(ctx[2]["scope"], "topic")
            self.assertGreater(len(ctx[3]["content"]), 300)
            self.assertLessEqual(len(ctx[3]["content"]), 400)

    def test_decision_card_includes_buttons_and_custom_reply_form(self) -> None:
        raw = feishu_reply._build_bot_card_json(
            "请确认是否合入主干？",
            "审批请求 · 合入主干",
            decision_id="dec_42",
            decision_options=["批准", "暂缓", "驳回"],
            allow_custom_reply=True,
            source_thread="thread-1",
        )
        card = json.loads(raw)
        self.assertEqual(card["schema"], "2.0")
        elements = card["body"]["elements"]
        tags = [e["tag"] for e in elements]
        self.assertEqual(tags, ["markdown", "hr", "column_set", "form"])

        btns = [col["elements"][0] for col in elements[2]["columns"]]
        self.assertEqual([b["text"]["content"] for b in btns], ["批准", "暂缓", "驳回"])
        self.assertEqual([b["type"] for b in btns], ["primary", "default", "danger"])
        self.assertEqual(btns[0]["behaviors"][0]["value"]["decision_id"], "dec_42")
        self.assertEqual(btns[0]["behaviors"][0]["value"]["choice"], "批准")

        form_el = elements[3]
        self.assertEqual(form_el["elements"][0]["tag"], "column_set")
        form_cols = form_el["elements"][0]["columns"]
        self.assertEqual(form_cols[0]["elements"][0]["tag"], "input")
        self.assertEqual(form_cols[0]["elements"][0]["name"], "custom_reply")
        self.assertEqual(form_cols[1]["elements"][0]["form_action_type"], "submit")
        self.assertEqual(form_cols[1]["elements"][0]["text"]["content"], "提交意见")

    def test_decision_card_long_labels_stack_vertically(self) -> None:
        raw = feishu_reply._build_bot_card_json(
            "请选择方案",
            "方案确认",
            decision_id="dec_44",
            decision_options=["合入主干并接回调", "仅合入主干", "暂缓"],
            allow_custom_reply=False,
        )
        card = json.loads(raw)
        tags = [e["tag"] for e in card["body"]["elements"]]
        self.assertEqual(tags, ["markdown", "hr", "button", "button", "button"])
        self.assertEqual(card["body"]["elements"][2]["width"], "fill")

    def test_decision_card_without_custom_reply_omits_form(self) -> None:
        raw = feishu_reply._build_bot_card_json(
            "二选一",
            "快速确认",
            decision_id="dec_43",
            decision_options=["同意", "拒绝"],
            allow_custom_reply=False,
        )
        card = json.loads(raw)
        tags = [e["tag"] for e in card["body"]["elements"]]
        self.assertEqual(tags, ["markdown", "hr", "column_set"])

    def test_gate_missing_api_key_sets_config_warning(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg_path = td_path / "config.json"
            env_path = td_path / "empty.env"
            env_path.write_text("", encoding="utf-8")
            cfg_path.write_text(
                json.dumps(
                    {
                        "listener": {"owner_name": "Owner", "mention_names": ["Owner"]},
                        "decision_gate": {
                            "enabled": True,
                            "env_file": str(env_path),
                            "log_file": str(td_path / "gate.log"),
                        },
                    }
                ),
                encoding="utf-8",
            )
            db_path = td_path / "messages.db"
            con = sqlite3.connect(db_path)
            con.execute(
                """
                CREATE TABLE messages (
                    id INTEGER PRIMARY KEY,
                    msg_id TEXT,
                    chat_id TEXT,
                    root_id TEXT,
                    sender_name TEXT,
                    direction TEXT,
                    msg_type_name TEXT,
                    create_time INTEGER,
                    content TEXT
                )
                """
            )
            con.commit()
            con.close()

            row = {
                "id": 10,
                "msg_id": "m10",
                "chat_id": "p2p_1",
                "chat_type": "P2P",
                "chat_name": "Alice",
                "sender_name": "Alice",
                "direction": "in",
                "msg_type_name": "TEXT",
                "create_time": 9999999999,
                "content": "能帮忙看下这个问题吗",
            }
            old_env = {k: decision_gate.os.environ.pop(k, None) for k in ("GATE_API_KEY", "OPENAI_API_KEY")}
            try:
                decision_gate._NO_API_KEY_WARNED = False
                dec = decision_gate.evaluate_row(row, db_path, config_path=cfg_path, env_path=env_path)
            finally:
                for k, v in old_env.items():
                    if v is not None:
                        decision_gate.os.environ[k] = v
            self.assertEqual(dec["layer"], "fail_open")
            self.assertEqual(dec["category"], "no_api_key")
            self.assertIn("config_warning", dec)

            # When decision_gate.enabled=false, Layer 2 LLM must be skipped cleanly (no no_api_key fail_open)
            cfg_disabled = json.loads(cfg_path.read_text(encoding="utf-8"))
            cfg_disabled["decision_gate"]["enabled"] = False
            cfg_path.write_text(json.dumps(cfg_disabled), encoding="utf-8")
            dec2 = decision_gate.evaluate_row(row, db_path, config_path=cfg_path, env_path=env_path)
            self.assertEqual(dec2["action"], "WAKE")
            self.assertEqual(dec2["layer"], "gate_disabled")
            self.assertEqual(dec2["category"], "disabled")


if __name__ == "__main__":
    unittest.main()
