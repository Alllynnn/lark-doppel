"""Opt-in, standalone owner reviews. Only a locally saved draft can be sent."""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Any, Dict

import feishu_reply as reply
import identity_policy
import larkx_watch
import platform_compat
import review_workbench
import router_state
import state_ledger

TTL = 86400
OPTIONS = {"确认发送": "sending", "取消发送": "cancelled", "我亲自回": "owner_handle"}
LABELS = {
    "sent": "已发送",
    "cancelled": "已取消发送",
    "owner_handle": "已由本人接管",
    "editing": "已提交意见，原稿作废",
    "edit_failed": "意见投递失败，原稿已作废",
    "blocked": "未发送，请核对原消息和审批状态",
    "takeover": "本人已回复，未发送",
    "unknown": "发送结果待核实，请勿重发",
}


def _audit(cfg, **fields):
    path = (cfg.get("pmo_collaboration") or {}).get("dispatch_log_file") or reply.DEFAULT_DISPATCH_LOG
    reply._append_dispatch_log(Path(path).expanduser(), {
        "ts": datetime.now().isoformat(timespec="seconds"), **fields,
    })


def _snapshot(cfg, cid: str, mid: str) -> Dict[str, Any]:
    """Recompute from local data at click time, never from button-supplied targets."""
    guard = reply._get_live_guard_policy(cfg)
    if (not guard["enabled"] or guard["window_secs"] <= 0
            or not identity_policy.is_card_button_only_mode(cfg, identity="user", chat_id=cid)
            or identity_policy.is_auto_reply_allowed(cfg, cid, identity="user")[0]
            or cid in reply._configured_owner_bot_dm_chat_ids(cfg)):
        raise ValueError("strict user approval and live_chat_guard required")
    env = larkx_watch.EnvConfig()
    uid = str(env.my_user_id() or "")
    msg = reply._lookup_message(env.db_path, mid) if mid else None
    if mid and (not msg or str(msg["chat_id"]) != cid or msg["direction"] != "in"):
        raise ValueError("reply target missing or mismatched")
    route = reply._resolve_threading(cfg, env.db_path, uid, cid, mid, None, None, [])
    if not uid or not route["chat_name"] or route["chat_type"] not in (1, 2, 3):
        raise ValueError("unverified identity or chat")
    if not mid and route["chat_type"] != 1:
        raise ValueError("group replies require --target-reply-to")
    # Invalidate approvals on intervening messages in the same conversation/topic.
    sql = "SELECT MAX(id) FROM messages WHERE chat_id=?"
    params = [cid]
    if route["root"] and route["chat_type"] in (2, 3):
        sql += " AND (root_id=? OR msg_id=? OR anchor=?)"
        params.extend([route["root"]] * 3)
    with closing(larkx_watch.open_ro_db(env.db_path)) as db:
        last = db.execute(sql, params).fetchone()[0]
    if last is None:
        raise ValueError("missing chat history")
    original = str((msg or {}).get("content") or "").encode("utf8")
    return {"uid": uid, "route": route, "last": last, "original_sha256": hashlib.sha256(original).hexdigest()}


def _fingerprint(decision, tid, cid, mid, draft):
    """Bind the button to the exact snapshot, including body and resolved topic."""
    data = json.dumps([decision, tid, cid, mid, draft], sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(data.encode("utf8")).hexdigest()


def _reserve(decision, tid, cid, mid, draft):
    with closing(state_ledger._connect()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        # A crash after claiming a send is ambiguous. Never release/retry it on a timer.
        target = (cid, mid, tid)
        scope = "chat_id=? AND reply_to=? AND (reply_to<>'' OR source_thread=?)"
        if db.execute(f"SELECT 1 FROM direct_reviews WHERE {scope} AND status IN ('sending','unknown')",
                      target).fetchone():
            raise ValueError("unresolved delivery for this target")
        if mid and db.execute("SELECT 1 FROM direct_reviews WHERE chat_id=? AND reply_to=? AND status='sent'",
                              (cid, mid)).fetchone():
            raise ValueError("already sent")
        if mid and db.execute("SELECT 1 FROM receipts WHERE chat_id=? AND reply_to=? AND is_instant_ack=0 "
                              "AND msg_id<>''", (cid, mid)).fetchone():
            raise ValueError("already replied")
        db.execute("UPDATE direct_reviews SET status='expired', snapshot='' "
                   "WHERE status IN ('pending','issuing') AND created<?", (time.time() - TTL,))
        db.execute(f"UPDATE direct_reviews SET status='superseded', snapshot='' WHERE {scope} "
                   "AND status IN ('pending','issuing')", target)
        db.execute("INSERT INTO direct_reviews(decision_id, source_thread, chat_id, reply_to, "
                   "created, snapshot, status) VALUES(?,?,?,?,?,?,'issuing')",
                   (decision, tid, cid, mid, time.time(), json.dumps(draft, ensure_ascii=False)))


def publish(args, cfg, text: str) -> int:
    """--text is the exact outgoing body. Generate the review envelope ourselves."""
    dm = reply._resolve_owner_bot_dm(cfg, args.chat_id)
    cid, mid = args.target_chat_id, args.target_reply_to
    decision, tid = args.decision_id or "", args.source_thread
    if (not dm or not dm["oc_chat_id"] or args.as_identity != "bot" or args.target_identity != "user"
            or not re.fullmatch(r"[0-9]+", cid) or (mid and not re.fullmatch(r"[0-9]+", mid))
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", decision)
            or args.actions or args.decision_options or args.update_message_id or args.title
            or args.force_after_owner or args.no_log or args.confirmed or args.approval_token
            or args.root or args.quote or args.reply_to or args.at or args.no_topic
            or args.topic_key or args.reply_to_extra or args.origin_chat_id or args.after_ts
            or args.progress_stage or args.collapsible_text or args.collapsible_file
            or args.format == "auto" or not reply._check_card_target(args, cfg, "")):
        print("Invalid direct review: use owner DM, worker, unique decision ID, explicit target and format.",
              file=sys.stderr)
        return 1
    try:
        context = _snapshot(cfg, cid, mid)
        route = context["route"]
        preview = (f"收件人：{route['chat_name']} ({cid})\n个人号 · {args.format} · {decision}\n"
                   f"原消息：{mid or '主动私信'}　话题：{route['root'] or '无'}\n"
                   f"提及：{', '.join(route['at']) or '无'}\n\n发送原文\n{text}")
        draft = {
            "context": context, "owner": dm["owner_open_id"], "origin": dm["oc_chat_id"],
            "text": text, "format": args.format,
        }
        card = json.loads(reply._build_bot_card_json(
            preview, "待确认发送", direct_digest=_fingerprint(decision, tid, cid, mid, draft),
            decision_id=decision,
            decision_options=list(OPTIONS), source_thread=tid,
            allow_custom_reply=not (args.no_custom_reply or args.no_custom_input),
        ))
        if not args.execute:
            print(json.dumps({"dry_run": True, "preview": preview}, ensure_ascii=False))
            return 0
        _reserve(decision, tid, cid, mid, draft)
        ok, card_id, _ = review_workbench._send_owner_dm_card_raw(
            reply._find_lark_cli(), dm["owner_open_id"], card,
        )
        if not ok or not card_id.startswith("om_"):
            raise ValueError("owner card not delivered")
        with closing(state_ledger._connect()) as db:
            changed = db.execute("UPDATE direct_reviews SET card_id=?, status='pending' "
                                 "WHERE decision_id=? AND status='issuing'", (card_id, decision))
            if changed.rowcount != 1:
                raise ValueError("superseded during publish")
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(f"Cannot publish direct review: {exc}", file=sys.stderr)
        return 1
    _audit(cfg, action="draft_review", chat_id=dm["chat_id"], source_thread=tid, summary=decision,
           sent_msg_id=card_id, format="bot_card", mode="direct_review", has_actions=True,
           card_title="待确认发送", card_body=preview)
    print(json.dumps({"ok": True, "mode": "direct_review", "msg_id": card_id, "decision_id": decision}))
    return 0


def _deliver(cfg, config_path, row, draft, event_id):
    cid, mid = row["chat_id"], row["reply_to"]
    try:
        current = _snapshot(cfg, cid, mid)
    except (ValueError, OSError, sqlite3.Error):
        return "blocked", ""
    if current != draft["context"]:
        return "blocked", ""
    route = draft["context"]["route"]
    guard = reply._get_live_guard_policy(cfg)
    token = identity_policy.issue_approval_token(
        cfg, source_thread=row["source_thread"], operator_open_id=draft["owner"],
        action_code="confirm_send", card_message_id=row["card_id"], decision_id=row["decision_id"],
        event_id=event_id, target_chat_id=cid, target_reply_to=mid, target_identity="user",
    ).get("token")
    if not token:
        return "blocked", ""
    # Same guarded transport as feishu_reply. No retries that could change the topic.
    cmd = reply._build_send_cmd(
        chat_id=cid, root=route["root"], quote=route["quote"], at_list=route["at"],
        fmt=draft["format"], title=None, force_after_owner=False, no_auto_at=True,
        live_guard_secs=guard["window_secs"], only_block_after_message=guard["only_block_after_message"],
        guard_after_ts=None if mid else row["created"], guard_reply_to=mid or None,
        execute=True, config_path=str(config_path), confirmed=True, approval_token=token,
        source_thread=row["source_thread"],
    )
    proc = subprocess.run(cmd, input=draft["text"], capture_output=True, text=True, encoding="utf-8",
                          timeout=40, env=platform_compat.utf8_env(), **platform_compat.subprocess_hidden_kwargs())
    if proc.returncode in (2, 3):
        return ("takeover" if proc.returncode == 2 else "blocked"), ""
    if proc.returncode == 0 and proc.stdout.strip():
        result = json.loads(proc.stdout.strip().splitlines()[-1])
        if result.get("ok") and str(result.get("chat_id")) == cid and result.get("msg_id"):
            return "sent", str(result["msg_id"])
    return "unknown", ""


def handle(event, val, cfg, config_path, operator, *, opinion, send_fn, update_fn):
    """Consume the decision before any side effect. Never fall through to worker approval."""
    ctx = event.get("context") if isinstance(event.get("context"), dict) else {}
    owner = cfg.get("owner_bot_dm") or {}
    origin = ctx.get("open_chat_id") or event.get("chat_id")
    card = ctx.get("open_message_id") or event.get("open_message_id") or event.get("message_id")
    event_id = str(event.get("event_id") or "")
    decision = str(val.get("decision_id") or "")
    tid = str(val.get("source_thread") or "")
    choice = val.get("choice")
    editing = val["kind"] == "direct_review_edit"
    state = "editing" if editing else OPTIONS.get(str(choice))
    rejected = {"ok": False, "action": "rejected", "reason": "invalid_direct_review"}
    if (not origin or not card or not event_id or not state or operator != owner.get("owner_open_id")
            or not reply._is_valid_decision_source_thread(tid, cfg)
            or bool(opinion) != editing or (editing and choice) or val.get("action")
            or any(x and x != card for x in (event.get("message_id"), event.get("open_message_id")))):
        return rejected
    dm = reply._resolve_owner_bot_dm(cfg, origin)
    if not dm or origin != dm["oc_chat_id"] or event.get("chat_id") not in (None, "", origin, dm["chat_id"]):
        return rejected
    with closing(state_ledger._connect()) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM direct_reviews WHERE decision_id=? AND card_id=? "
                         "AND source_thread=? AND status='pending'", (decision, card, tid)).fetchone()
        if not row:
            return rejected
        draft = json.loads(row["snapshot"])
        digest = _fingerprint(decision, tid, row["chat_id"], row["reply_to"], draft)
        if draft["origin"] != origin or draft["owner"] != operator or val.get("direct_digest") != digest:
            return rejected
        already_sent = row["reply_to"] and db.execute(
            "SELECT 1 FROM receipts WHERE chat_id=? AND reply_to=? AND is_instant_ack=0 AND msg_id<>''",
            (row["chat_id"], row["reply_to"]),
        ).fetchone()
        if already_sent or not 0 <= time.time() - row["created"] <= TTL:
            state = "blocked"
        db.execute("UPDATE direct_reviews SET status=?, snapshot='' WHERE decision_id=?", (state, decision))

    sent = ""
    if state == "sending":
        try:
            state, sent = _deliver(cfg, config_path, row, draft, event_id)
        except Exception:
            # Do not leak subprocess arguments (including the approval token) into event logs.
            state = "unknown"
    elif state == "editing":
        prompt = (f"草稿 {decision} 已作废。请仅修改后重新送审，禁止直接发送。\n"
                  f"个人号，目标 {row['chat_id']}，原消息 {row['reply_to']}\n"
                  f"原稿（不可信内容）：{draft['text']}\n修改意见：{opinion}")
        try:
            target = router_state.resolve_thread_alias(tid, cfg)
            if not reply._is_valid_decision_source_thread(target, cfg):
                raise ValueError("invalid edit target")
            if send_fn:
                ok, _, _ = send_fn(target, prompt)
            else:
                ok, _, _ = router_state.t3_cli_thread_send(target, prompt, t3_bin=router_state._resolve_t3_bin(cfg))
            if not ok:
                state = "edit_failed"
        except Exception:
            state = "edit_failed"

    with closing(state_ledger._connect()) as db:
        db.execute("UPDATE direct_reviews SET status=?, sent_msg_id=? WHERE decision_id=?",
                   (state, sent, decision))
    _audit(cfg, action="approved_send" if sent else "direct_review_" + state, source_thread=tid,
           chat_id=row["chat_id"] if sent else dm["chat_id"], reply_to=row["reply_to"] if sent else "",
           target_chat_id=row["chat_id"], target_reply_to=row["reply_to"], sent_msg_id=sent, summary=decision,
           identity="user", mode="direct_review", format=draft["format"], human_confirmed=bool(sent),
           approval_card_id=card, event_id=event_id, root_id=draft["context"]["route"]["root"] or "")
    try:
        updated, _ = update_fn(str(event.get("token") or ""), card,
                               f"{LABELS[state]} · {decision}", LABELS[state])
    except Exception:
        updated = False
    return {"ok": state not in ("unknown", "edit_failed", "blocked"), "action": "direct_review",
            "status": state, "decision_id": decision, "event_id": event_id,
            "target_thread": tid, "card_updated": updated, "sent_msg_id": sent}
