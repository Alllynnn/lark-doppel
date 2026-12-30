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
from functools import partial
from pathlib import Path
from typing import Any, Dict

import feishu_reply as reply
import identity_policy
import larkx_watch
import personal_delivery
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
    if route["root"]:
        sql += " AND (root_id=? OR msg_id=? OR anchor=? OR parent_id=?)"
        params.extend([route["root"]] * 3 + [mid])
    elif route["chat_type"] in (2, 3):
        sql += " AND (msg_id=? OR parent_id=? OR root_id=?)"
        params.extend([mid] * 3)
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
        if personal_delivery.occupied(db, cid, mid, tid):
            raise ValueError("unresolved or completed delivery for this target")
        db.execute("UPDATE direct_reviews SET status='expired', snapshot='' "
                   "WHERE status IN ('pending','issuing','edit_failed') AND created<?", (time.time() - TTL,))
        db.execute("INSERT INTO direct_reviews(decision_id, source_thread, chat_id, reply_to, "
                   "created, snapshot, status) VALUES(?,?,?,?,?,?,'issuing')",
                   (decision, tid, cid, mid, time.time(), json.dumps(draft, ensure_ascii=False)))


def _retire_cards(cards, title):
    if not cards:
        return
    from card_action_handler import _default_update_card

    for card, decision in cards:
        try:
            _default_update_card("", card, f"{title} · {decision}", title)
        except Exception:
            # The durable decision state is authoritative even if the UI patch fails.
            continue


def retire_for_owner(cid, targets):
    """Only invalidate pending cards matching this guarded message or topic."""
    targets = {str(mid) for mid in targets if mid}
    if not cid or not targets:
        return
    cards = []
    with closing(state_ledger._connect()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        rows = db.execute("SELECT card_id, decision_id, reply_to, snapshot FROM direct_reviews "
                          "WHERE chat_id=? AND snapshot<>'' AND status IN ('pending','edit_failed')", (cid,)).fetchall()
        for card, decision, mid, snapshot in rows:
            root = json.loads(snapshot)["context"]["route"]["root"]
            if mid in targets or root in targets:
                db.execute("UPDATE direct_reviews SET status='takeover',snapshot='' WHERE decision_id=?",
                           (decision,))
                cards.append((card, decision))
    _retire_cards(cards, LABELS["takeover"])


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
        try:
            ok, card_id, _ = review_workbench._send_owner_dm_card_raw(
                reply._find_lark_cli(), dm["owner_open_id"], card,
            )
            if not ok or not card_id or not card_id.startswith("om_"):
                raise ValueError("owner card not delivered")
            with closing(state_ledger._connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                if personal_delivery.occupied(db, cid, mid, tid):
                    raise ValueError("target already claimed")
                changed = db.execute("UPDATE direct_reviews SET card_id=?, status='pending' "
                                     "WHERE decision_id=? AND status='issuing'", (card_id, decision))
                if changed.rowcount != 1:
                    raise ValueError("superseded during publish")
                older = (" WHERE chat_id=? AND reply_to=? AND (reply_to<>'' OR source_thread=?) "
                         "AND (status IN ('pending','issuing','edit_failed') "
                         "OR (status='editing' AND snapshot<>'')) "
                         "AND rowid < (SELECT rowid FROM direct_reviews WHERE decision_id=?)")
                params = (cid, mid, tid, decision)
                cards = db.execute("SELECT card_id,decision_id FROM direct_reviews" + older
                                   + " AND card_id IS NOT NULL", params).fetchall()
                db.execute("UPDATE direct_reviews SET status='superseded',snapshot=''" + older, params)
        except Exception:
            with closing(state_ledger._connect()) as db:
                db.execute("UPDATE direct_reviews SET status='failed',snapshot='' "
                           "WHERE decision_id=? AND status='issuing'", (decision,))
            raise
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(f"Cannot publish direct review: {exc}", file=sys.stderr)
        return 1
    _audit(cfg, action="draft_review", chat_id=dm["chat_id"], source_thread=tid, summary=decision,
           sent_msg_id=card_id, format="bot_card", mode="direct_review", has_actions=True,
           card_title="待确认发送", card_body=preview)
    _retire_cards(cards, "已取消，已有新版审稿卡")
    print(json.dumps({"ok": True, "mode": "direct_review", "msg_id": card_id, "decision_id": decision}))
    return 0


def check_transport(args, cfg, text):
    """Re-read policy, identity, target and original context in the actual sending process."""
    cid, mid = str(args.chat_id), args.guard_reply_to or ""
    with closing(state_ledger._connect()) as db:
        row = db.execute("SELECT snapshot,created FROM direct_reviews WHERE decision_id=? "
                         "AND status='sending' AND chat_id=? AND reply_to=? AND source_thread=?",
                         (args.direct_review_id, cid, mid, args.source_thread)).fetchone()
    if not row or not 0 <= time.time() - row[1] <= TTL:
        return False
    draft = json.loads(row[0])
    guard = reply._get_live_guard_policy(cfg)
    route = draft["context"]["route"]
    owner = reply._resolve_owner_bot_dm(cfg, draft["origin"])
    return (owner is not None and args.confirmed and not args.force_after_owner and not args.title and args.no_auto_at
            and args.live_guard_secs == guard["window_secs"]
            and args.guard_any_recent != guard["only_block_after_message"]
            and args.guard_after_ts == (None if mid else row[1])
            and draft["owner"] == owner.get("owner_open_id") and draft["origin"] == owner.get("oc_chat_id")
            and text == draft["text"] and args.format == draft["format"]
            and args.root == route["root"] and args.quote == route["quote"]
            and (args.at or []) == route["at"] and _snapshot(cfg, cid, mid) == draft["context"])


def _deliver(cfg, config_path, row, draft, event_id):
    cid, mid = row["chat_id"], row["reply_to"]
    try:
        route = draft["context"]["route"]
        guard = reply._get_live_guard_policy(cfg)
        block = larkx_watch._check_owner_live_chat_guard(
            larkx_watch.EnvConfig(), cid, route["quote"], route["root"], bool(route["root"]),
            guard["window_secs"], reply_to_msg_id=mid or None,
            only_block_after_message=guard["only_block_after_message"],
            after_ts=None if mid else row["created"], gate_cfg=cfg, strict=True,
        )
        if block is not None:
            return ("takeover" if block.get("aborted") == "live_chat_guard" else "blocked"), ""
        current = _snapshot(cfg, cid, mid)
    except (ValueError, OSError, sqlite3.Error):
        return "blocked", ""
    if current != draft["context"]:
        return "blocked", ""
    token = identity_policy.issue_approval_token(
        cfg, source_thread=row["source_thread"], operator_open_id=draft["owner"],
        action_code="confirm_send", card_message_id=row["card_id"], decision_id=row["decision_id"],
        event_id=event_id, direct_review=True, target_chat_id=cid, target_reply_to=mid, target_identity="user",
    ).get("token")
    if not token:
        return "blocked", ""
    try:
        # Same guarded transport as feishu_reply. No retries that could change the topic.
        cmd = reply._build_send_cmd(
            chat_id=cid, root=route["root"], quote=route["quote"], at_list=route["at"],
            fmt=draft["format"], title=None, force_after_owner=False, no_auto_at=True,
            live_guard_secs=guard["window_secs"], only_block_after_message=guard["only_block_after_message"],
            guard_after_ts=None if mid else row["created"], guard_reply_to=mid or None,
            execute=True, config_path=str(config_path), confirmed=True, approval_token=token,
            source_thread=row["source_thread"],
        )
        cmd.extend(["--direct-review-id", row["decision_id"]])
        proc = subprocess.run(cmd, input=draft["text"], capture_output=True, text=True, encoding="utf-8",
                              timeout=40, env=platform_compat.utf8_env(), **platform_compat.subprocess_hidden_kwargs())
        return personal_delivery.outcome(proc.returncode, proc.stdout, cid, allow_abort=True)
    finally:
        # Covers early guard rejection, timeout, child crash and pre-claim exceptions.
        identity_policy.finalize_approval_token(cfg, token, mark_used=True, used_chat_id=cid, used_identity="user")


def handle(event, val, cfg, config_path, operator, *, opinion, send_fn, update_fn, submit=None,
           submit_progress=None):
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
                         "AND source_thread=? AND snapshot<>'' AND (status='pending' OR (status='edit_failed' AND ?))",
                         (decision, card, tid, editing)).fetchone()
        if not row:
            return rejected
        draft = json.loads(row["snapshot"])
        digest = _fingerprint(decision, tid, row["chat_id"], row["reply_to"], draft)
        if draft["origin"] != origin or draft["owner"] != operator or val.get("direct_digest") != digest:
            return rejected
        if (personal_delivery.occupied(db, row["chat_id"], row["reply_to"], tid)
                or not 0 <= time.time() - row["created"] <= TTL):
            state = "blocked"
        db.execute("UPDATE direct_reviews SET status=?, snapshot=? WHERE decision_id=?",
                   (state, row["snapshot"] if state in ("sending", "editing") else "", decision))
        if state == "sending":
            personal_delivery.log(db, decision, state)

    complete = partial(_complete, cfg, config_path, row, draft, event_id, state, dm["chat_id"],
                       str(event.get("token") or ""), opinion, send_fn, update_fn)
    if submit is not None:
        progress = None
        if state == "sending" and submit_progress is not None:
            # Patch by ID so the callback token remains available for the final result.
            try:
                progress = submit_progress(update_fn, "", card, f"发送中 · {decision}", "发送中")
            except RuntimeError:
                # A rejected UI job must not strand a claimed send.
                pass
        submit(partial(complete, progress=progress))
        return {"ok": True, "action": "direct_review_queued", "status": state,
                "decision_id": decision, "event_id": event_id}
    return complete()


def _complete(cfg, config_path, row, draft, event_id, state, owner_chat, card_token, opinion, send_fn, update_fn,
              *, progress=None):
    decision, tid, card = row["decision_id"], row["source_thread"], row["card_id"]
    sent = ""
    if state == "sending":
        try:
            state, sent = _deliver(cfg, config_path, row, draft, event_id)
        except Exception:
            # Do not leak subprocess arguments (including the approval token) into event logs.
            state = "unknown"
        try:
            if not personal_delivery.finish(decision, state, sent):
                state, sent = "unknown", ""
        except (OSError, sqlite3.Error):
            state, sent = "unknown", ""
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
            changed = db.execute(
                "UPDATE direct_reviews SET status=?,snapshot=? WHERE decision_id=? AND status='editing'",
                (state, row["snapshot"] if state == "edit_failed" else "", decision))
            if not changed.rowcount:
                # A replacement card has already retired this one. Never patch over it.
                return {"ok": False, "action": "direct_review", "status": "superseded",
                        "decision_id": decision, "event_id": event_id}

    _audit(cfg, action="approved_send" if sent else "direct_review_" + state, source_thread=tid,
           chat_id=row["chat_id"] if sent else owner_chat, reply_to=row["reply_to"] if sent else "",
           target_chat_id=row["chat_id"], target_reply_to=row["reply_to"], sent_msg_id=sent, summary=decision,
           identity="user", mode="direct_review", format=draft["format"], human_confirmed=bool(sent),
           approval_card_id=card, event_id=event_id, root_id=draft["context"]["route"]["root"] or "")
    # Never delay the transport or its receipt. Order UI writes so a slow progress
    # patch cannot replace a terminal status, and drop any still-queued patch.
    if progress is not None and not progress.cancel():
        try:
            progress.result()
        except Exception:
            pass
    try:
        if state == "edit_failed":
            # Leave the opinion form available. Only edit retries can claim this card.
            updated = False
        else:
            updated, _ = update_fn(card_token, card, f"{LABELS[state]} · {decision}", LABELS[state])
    except Exception:
        updated = False
    return {"ok": state not in ("unknown", "edit_failed", "blocked"), "action": "direct_review",
            "status": state, "decision_id": decision, "event_id": event_id,
            "target_thread": tid, "card_updated": updated, "sent_msg_id": sent}
