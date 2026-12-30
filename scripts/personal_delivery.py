"""One reservation per personal reply, shared by legacy and standalone reviews."""
from __future__ import annotations

import argparse
import getpass
import json
import re
import sqlite3
import time
import uuid
from contextlib import closing

import state_ledger

# Earliest standalone cards had a fixed 24-hour validity and no claim timestamp.
LEGACY_CARD_LIFETIME = 86400


def occupied(db, cid, mid, tid, exclude=""):
    # Proactive DMs have no original message. Only unresolved attempts in this worker block them.
    if db.execute(
        "SELECT 1 FROM direct_reviews WHERE chat_id=? AND reply_to=? AND decision_id<>? "
        "AND (reply_to<>'' OR source_thread=?) AND (status IN ('sending','delivering','unknown') "
        "OR (reply_to<>'' AND status='sent'))", (cid, mid, exclude, tid),
    ).fetchone():
        return True
    return bool(mid and db.execute(
        "SELECT 1 FROM receipts WHERE chat_id=? AND reply_to=? AND is_instant_ack=0 "
        "AND trim(msg_id)<>''", (cid, mid),
    ).fetchone())


def log(db, decision, status, msg_id="", operator="", reason=""):
    db.execute("INSERT INTO personal_delivery_events(decision_id,ts,status,msg_id,operator,reason) "
               "VALUES(?,?,?,?,?,?)", (decision, time.time(), status, msg_id, operator, reason))


def claim(cid, mid, tid, direct_id=""):
    """Immediately before the transport. The callback already reserved its own direct row."""
    with closing(state_ledger._connect()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        if occupied(db, cid, mid, tid, direct_id):
            return ""
        if direct_id:
            changed = db.execute(
                "UPDATE direct_reviews SET status='delivering' WHERE decision_id=? AND chat_id=? "
                "AND reply_to=? AND source_thread=? AND card_id IS NOT NULL AND status='sending'",
                (direct_id, cid, mid, tid),
            )
            if not changed.rowcount:
                return ""
            decision = direct_id
        else:
            decision = "legacy:" + uuid.uuid4().hex
            db.execute("INSERT INTO direct_reviews(decision_id,source_thread,chat_id,reply_to,"
                       "created,snapshot,status) VALUES(?,?,?,?,?,'','delivering')",
                       (decision, tid, cid, mid, time.time()))
        log(db, decision, "delivering")
        return decision


def message_id(value):
    return str(value) if re.fullmatch(r"[1-9][0-9]*", str(value)) else ""


def outcome(rc, stdout, cid, *, allow_abort=False):
    try:
        obj = json.loads(stdout)
    except (TypeError, ValueError):
        return "unknown", ""
    if isinstance(obj, dict) and str(obj.get("chat_id")) == cid:
        mid = message_id(obj.get("msg_id"))
        if rc == 0 and obj.get("ok") is True and mid and not obj.get("aborted"):
            return "sent", mid
        if allow_abort and obj.get("ok") is False and not obj.get("msg_id"):
            if rc == 2 and obj.get("aborted") == "live_chat_guard":
                return "takeover", ""
            if rc == 3 and obj.get("aborted") in (
                "confirmation_required", "button_approval_required", "duplicate_delivery", "strict_review",
            ):
                return "blocked", ""
    return "unknown", ""


def finish(decision, status, msg_id=""):
    """Retry only SQLite contention. Never repeat a transport or overwrite a resolution."""
    for attempt in range(3):
        try:
            with closing(state_ledger._connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                changed = db.execute(
                    "UPDATE direct_reviews SET status=?, sent_msg_id=?, snapshot='' WHERE decision_id=? "
                    "AND status IN ('sending','delivering')", (status, msg_id, decision))
                if changed.rowcount:
                    log(db, decision, status, msg_id)
                return bool(changed.rowcount)
        except sqlite3.OperationalError as exc:
            if attempt == 2 or not any(k in str(exc).lower() for k in ("busy", "locked")):
                raise
            time.sleep(0.1 * (attempt + 1))


def resolve(decision, status, msg_id, reason, execute=False):
    """Record a human check, never send or re-enable an old card."""
    if (not reason.strip() or status not in ("sent", "not_sent")
            or (status == "sent" and not message_id(msg_id)) or (status == "not_sent" and msg_id)):
        raise ValueError("require a reason and a valid message ID only for sent")
    with closing(state_ledger._connect()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.row_factory = sqlite3.Row
        row = db.execute("SELECT status,chat_id,reply_to,created,card_id,snapshot='' AS empty_snapshot "
                         "FROM direct_reviews WHERE decision_id=?",
                         (decision,)).fetchone()
        if not row or row["status"] not in ("unknown", "sending", "delivering"):
            raise ValueError("no unresolved delivery")
        last = db.execute("SELECT MAX(ts) FROM personal_delivery_events WHERE decision_id=?",
                          (decision,)).fetchone()[0]
        if last is None and row["status"] == "sending" and row["card_id"] and row["empty_snapshot"]:
            # Old callbacks cleared the snapshot on claim. Creation alone cannot
            # date the send, so wait until even the latest valid click has aged.
            last = row["created"] + LEGACY_CARD_LIFETIME
        if row["status"] != "unknown" and (not last or time.time() - last < 180):
            raise ValueError("delivery may still be in progress")
        if execute:
            db.execute("UPDATE direct_reviews SET status=?,sent_msg_id=?,snapshot='' WHERE decision_id=?",
                       (status, msg_id, decision))
            log(db, decision, status, msg_id, getpass.getuser(), reason.strip())
        return dict(decision_id=decision, chat_id=row["chat_id"], reply_to=row["reply_to"], previous=row["status"],
                    outcome=status, msg_id=msg_id, dry_run=not execute)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(required=True, dest="command")
    actions.add_parser("pending")
    check = actions.add_parser("resolve")
    check.add_argument("--decision-id", required=True)
    check.add_argument("--outcome", required=True, choices=("sent", "not_sent"))
    check.add_argument("--message-id", default="")
    check.add_argument("--reason", required=True)
    check.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if args.command == "pending":
        with closing(state_ledger._connect()) as db:
            db.row_factory = sqlite3.Row
            for row in db.execute("SELECT decision_id,chat_id,reply_to,status FROM direct_reviews "
                                  "WHERE status IN ('sending','delivering','unknown')"):
                print(json.dumps(dict(row)))
    else:
        try:
            print(json.dumps(resolve(args.decision_id, args.outcome, args.message_id, args.reason, args.execute)))
        except ValueError as exc:
            parser.error(str(exc))


if __name__ == "__main__":
    main()
