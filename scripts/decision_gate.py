#!/usr/bin/env python3
"""Lightweight LLM decision gatekeeper (OpenAI-compatible / Decisions API) for larkx_watch.py.

Layer 1: Deterministic 0ms rules (system bots -> IGNORE, bound VIP chats -> WAKE, pure emoji -> IGNORE).
Layer 2: Fast LLM gatekeeper call (supports OpenAI-compatible /chat/completions and multimodal
         /decisions endpoints; fail-open on error/timeout/oversize so important messages are never lost).
"""

from __future__ import annotations

import base64
import io
import json
import mimetypes
import os
import re
import secrets
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import identity_policy  # noqa: E402
import platform_compat  # noqa: E402

DEFAULT_BASE_URL = "https://api.openai.com/v1"
DEFAULT_MODEL = "gpt-4o-mini"
DEFAULT_FALLBACK_MODELS: Tuple[str, ...] = ()
DEFAULT_CIRCUIT_BREAKER_SECS = 180.0
DEFAULT_TIMEOUT_SECS = 20.0
DEFAULT_LOG_PATH = str(avatar_paths.get_state_dir() / "gate-decisions.log")
_NO_API_KEY_WARNED = False

_MODEL_CIRCUIT_LOCK = threading.Lock()
_MODEL_CIRCUIT_OPEN_UNTIL: Dict[str, float] = {}

_GROUP_DEGRADED_WORK_HINT_RE = re.compile(
    r"(?:报错|异常|故障|挂了|崩溃|超时|502|503|404|429|bug|修复|排查|求助|部署|上线|发版|"
    r"服务器|怎么办|怎么弄|帮看|帮查|紧急|急|告警|失败|断了|连不上|打不开|卡死|？|\?)",
    re.IGNORECASE,
)


def _clear_model_circuits() -> None:
    """Reset in-memory model circuit breaker state (for tests or manual recovery)."""
    with _MODEL_CIRCUIT_LOCK:
        _MODEL_CIRCUIT_OPEN_UNTIL.clear()


def _is_model_circuit_open(model: str, now: Optional[float] = None) -> bool:
    t = time.monotonic() if now is None else float(now)
    with _MODEL_CIRCUIT_LOCK:
        until = _MODEL_CIRCUIT_OPEN_UNTIL.get(model, 0.0)
        if until <= t:
            _MODEL_CIRCUIT_OPEN_UNTIL.pop(model, None)
            return False
        return True


def _trip_model_circuit(
    model: str,
    cooldown_secs: float = DEFAULT_CIRCUIT_BREAKER_SECS,
    now: Optional[float] = None,
) -> None:
    if not model or cooldown_secs <= 0:
        return
    t = time.monotonic() if now is None else float(now)
    with _MODEL_CIRCUIT_LOCK:
        _MODEL_CIRCUIT_OPEN_UNTIL[model] = max(
            _MODEL_CIRCUIT_OPEN_UNTIL.get(model, 0.0),
            t + float(cooldown_secs),
        )


def _reset_model_circuit(model: str) -> None:
    with _MODEL_CIRCUIT_LOCK:
        _MODEL_CIRCUIT_OPEN_UNTIL.pop(model, None)


def _get_candidate_models(
    primary_model: str,
    gate_cfg: Dict[str, Any],
    env_vals: Optional[Dict[str, str]] = None,
) -> List[str]:
    """Build ordered healthy candidate model list (primary -> fallbacks), short-circuiting open circuits."""
    raw_fb = (
        os.environ.get("GATE_FALLBACK_MODELS")
        or (env_vals or {}).get("GATE_FALLBACK_MODELS")
        or os.environ.get("OPENAI_GATE_FALLBACK_MODELS")
        or (env_vals or {}).get("OPENAI_GATE_FALLBACK_MODELS")
        or gate_cfg.get("fallback_models")
    )
    fb_list: List[str] = []
    if isinstance(raw_fb, str):
        fb_list = [x.strip() for x in raw_fb.split(",") if x.strip()]
    elif isinstance(raw_fb, (list, tuple)):
        fb_list = [str(x).strip() for x in raw_fb if str(x).strip()]
    elif raw_fb is None:
        fb_list = list(DEFAULT_FALLBACK_MODELS)

    ordered: List[str] = []
    for m in [str(primary_model or "").strip(), *fb_list]:
        if m and m not in ordered:
            ordered.append(m)
    if not ordered:
        return [DEFAULT_MODEL]
    now = time.monotonic()
    return [m for m in ordered if not _is_model_circuit_open(m, now)]


def _is_circuit_tripping_error(exc: BaseException) -> bool:
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code in (429, 500, 502, 503, 504)
    return isinstance(exc, (urllib.error.URLError, TimeoutError, OSError))


def _warn_missing_gate_api_key(env_file: Path) -> None:
    global _NO_API_KEY_WARNED
    if _NO_API_KEY_WARNED:
        return
    _NO_API_KEY_WARNED = True
    try:
        sys.stderr.write(
            f"[decision_gate] WARN: GATE_API_KEY/OPENAI_API_KEY not configured (checked env and {env_file}); "
            "LLM filter is bypassed in fail-open mode!\n"
        )
        sys.stderr.flush()
    except Exception:
        pass
DEFAULT_ENV_PATH = str(avatar_paths.get_env_file())
DEFAULT_BINDINGS_FILE = avatar_paths.get_state_dir() / "auto-bindings.json"
DEFAULT_AI_SENT_IDS_FILE = avatar_paths.get_state_dir() / "ai_sent_msg_ids.txt"
DEFAULT_AI_TOPIC_TTL_SECS = 7 * 86400
DEFAULT_BOT_NAME = "AvatarBot"
DEFAULT_BOT_NAMES: Tuple[str, ...] = ()
DEFAULT_BOT_NUMERIC_ID = ""
DEFAULT_BOT_APP_ID = ""
DEFAULT_BOT_OPEN_ID = ""
MEDIA_TYPES = {"IMAGE", "FILE", "AUDIO", "MEDIA", "STICKER"}
P2P_WORK_MEDIA_TYPES = {"IMAGE", "FILE", "MEDIA"}
POST_MEDIA_TAGS = ("[图片]", "[视频]", "[文件]")
AUDIO_FILE_EXTS = {".mp3", ".wav", ".ogg", ".opus", ".m4a", ".flac", ".aac", ".amr"}
IMAGE_FILE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp"}
VIDEO_FILE_EXTS = {".mp4", ".mov", ".m4v", ".webm", ".mkv", ".avi"}
PDF_FILE_EXTS = {".pdf"}

DEFAULT_MULTIMODAL_CFG: Dict[str, Any] = {
    "enabled": False,
    "modalities": ["audio", "image", "video", "pdf"],
    "max_files": 2,
    "download_timeout_secs": 8.0,
    "transcode_timeout_secs": 8.0,
    "image_max_edge": 1024,
    "image_jpeg_quality": 82,
    "image_max_raw_bytes": 15 * 1024 * 1024,
    "audio_max_raw_bytes": 5 * 1024 * 1024,
    "audio_max_duration_secs": 180.0,
    "video_max_raw_bytes": 10 * 1024 * 1024,
    "video_max_duration_secs": 30.0,
    "video_max_edge": 640,
    "video_fps": 1,
    "pdf_max_raw_bytes": 2 * 1024 * 1024,
    "max_inline_payload_bytes": 2 * 1024 * 1024,
    "gate_p2p_media_with_multimodal": True,
    "gate_group_mention_media_with_multimodal": False,
}

_CONTENT_DURATION_RE = re.compile(r"时长\s*([0-9]+(?:\.[0-9]+)?)\s*s", re.IGNORECASE)
_CONTENT_BYTES_RE = re.compile(r"([0-9]+)\s*字节")
_CONTENT_FILENAME_RE = re.compile(r"^\[(?:文件|视频|语音)\]\s*([^\s(（]+)")

DEFAULT_SYSTEM_NAMES = {
    "假勤",
    "账号安全中心",
    "飞书团队",
    "云文档助手",
    "飞书日历",
    "日历助手",
    "多维表格助手",
    "审批",
    "考勤打卡",
    "Pin了",
    "飞书问卷",
    "投票助手",
    "飞书安全",
    "任务助手",
    "日程助手",
    "消息通知",
    "服务台通知",
    "系统通知",
}


def _collect_system_ignore_names(gate_cfg: Optional[Dict[str, Any]]) -> Set[str]:
    """Combine default system notification senders with user-configured ignore lists."""
    names = set(DEFAULT_SYSTEM_NAMES)
    if isinstance(gate_cfg, dict):
        for key in ("system_ignore_names", "ignored_senders", "system_bot_names"):
            raw = gate_cfg.get(key)
            if isinstance(raw, (list, tuple, set)):
                for item in raw:
                    s = str(item or "").strip()
                    if s:
                        names.add(s)
    return names

EMOJI_ONLY_RE = re.compile(r"^(\s*\[表情\]\s*)+$")
_POST_TAG_RE = re.compile(r"\[(?:富文本|图片|视频|文件|语音|表情)\]")
_INBOUND_AI_PREFIX_RE = re.compile(r"^ai[\s，,：:]+", re.IGNORECASE)
_SUMMON_SEP_CLASS = r"[\s，,：:、!！?？~～]"


def _matches_inbound_ai_summon(
    text: str,
    owner_mention_names: List[str],
    bot_mention_names: Optional[List[str]] = None,
) -> bool:
    """Return True if text explicitly summons AI (`ai ...`, `BotName, ...`, or `@OwnerName ai/BotName ...`)."""
    if not text:
        return False
    if _INBOUND_AI_PREFIX_RE.search(text):
        return True
    clean_bots = [str(bn or "").strip() for bn in (bot_mention_names or []) if str(bn or "").strip()]
    for bn in clean_bots:
        if re.search(rf"^{re.escape(bn)}{_SUMMON_SEP_CLASS}+", text, re.IGNORECASE):
            return True
    for nm in owner_mention_names:
        clean_nm = str(nm or "").strip()
        if not clean_nm:
            continue
        pat = re.compile(r"@" + re.escape(clean_nm) + r"[\s，,：:]*ai(?![A-Za-z0-9./_-])", re.IGNORECASE)
        if pat.search(text):
            return True
        for bn in clean_bots:
            bpat = re.compile(
                r"@" + re.escape(clean_nm) + rf"[\s，,：:]*{re.escape(bn)}(?=$|{_SUMMON_SEP_CLASS})",
                re.IGNORECASE,
            )
            if bpat.search(text):
                return True
    return False


_OUTGOING_AI_WORD_RE = re.compile(
    r"(?<![A-Za-z0-9./_-])ai(?![A-Za-z0-9./_-])",
    re.IGNORECASE,
)


def _matches_outgoing_ai_word(text: str, bot_mention_names: Optional[List[str]] = None) -> bool:
    """Return True if an outgoing message invokes AI or starts with a configured bot name trigger word."""
    if not text:
        return False
    if _OUTGOING_AI_WORD_RE.search(text):
        return True
    for bn in (bot_mention_names or []):
        clean_bn = str(bn or "").strip()
        if not clean_bn:
            continue
        if re.search(
            rf"^(?:\[富文本\]\s*)?(?:@\S+\s+)*{re.escape(clean_bn)}{_SUMMON_SEP_CLASS}+",
            text,
            re.IGNORECASE,
        ):
            return True
    return False
_BOT_PROBE_RE = re.compile(
    r"((?:是不是|开了|设了|设置了|挂了|用了)\s*(?:自动回复|机器人)|什么模型|抓聊天记录|是不是\s*ai|9\.11和9\.8)",
    re.IGNORECASE,
)
_SHORT_ACK_RE = re.compile(
    r"^(?:@\S+\s*)*(?:谢谢[啦啊呀了您你]?|多谢|感谢[您你]?|好的?[呀啊啦滴哒]?|好[滴哒]|收到[啦啊]?|ok+|okok|"
    r"行[呀啊]?|可以[呀啊]?|明白[了啦]?|懂了|了解[了啦]?|知道了|嗯+|辛苦[了啦啊]?|牛逼|厉害|哈哈+|笑死|666+|👍+|\[表情\])[\s!！。.~～]*$",
    re.IGNORECASE,
)
_UNSUPPORTED_PLACEHOLDER_PATTERNS = (
    re.compile(
        r"^(?:the|your)?\s*current\s+version\s+(?:doesn['’]t|does\s+not)\s+support\s+viewing\s+this\s+message[\s.!。！]*$",
        re.IGNORECASE,
    ),
    re.compile(
        r"^please\s+(?:upgrade|update)\b.*\bview\s+this\s+message[\s.!。！]*$",
        re.IGNORECASE,
    ),
    re.compile(
        r"^(?:当前版本|该版本|此版本)?(?:暂)?不支持查看(?:此|该|这条)?消息(?:[，,。.\s]*请升级.*)?[\s.!。！]*$",
    ),
)


def is_unsupported_placeholder(text: str) -> bool:
    """Return True when a message body is solely Feishu's client-version downgrade placeholder."""
    raw = str(text or "").strip()
    if not raw:
        return False
    cleaned = re.sub(r"^\s*\[富文本\]\s*", "", raw).strip().strip('"\'“”‘’').strip()
    if not cleaned or len(cleaned) > 160:
        return False
    return any(p.match(cleaned) for p in _UNSUPPORTED_PLACEHOLDER_PATTERNS)


def get_bot_identity(cfg: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Extract normalized bot identity & dedicated bot_group_routes from config with safe defaults."""
    cfg = cfg if isinstance(cfg, dict) else {}
    bi = cfg.get("bot_identity") if isinstance(cfg.get("bot_identity"), dict) else {}
    dm = cfg.get("owner_bot_dm") if isinstance(cfg.get("owner_bot_dm"), dict) else {}

    bot_name = str(bi.get("bot_name") or dm.get("bot_name") or DEFAULT_BOT_NAME).strip() or DEFAULT_BOT_NAME
    bot_numeric_id = str(bi.get("bot_numeric_id") or DEFAULT_BOT_NUMERIC_ID).strip()
    bot_app_id = str(bi.get("bot_app_id") or DEFAULT_BOT_APP_ID).strip()
    bot_open_id = str(bi.get("bot_open_id") or DEFAULT_BOT_OPEN_ID).strip()

    has_configured_bot = bool(bi.get("bot_name") or dm.get("bot_name") or bi.get("mention_names") or DEFAULT_BOT_NAMES)
    bot_names: Set[str] = set(DEFAULT_BOT_NAMES)
    if has_configured_bot:
        bot_names.add(bot_name)
    bot_numeric_ids: Set[str] = {bot_numeric_id} if bot_numeric_id else set()
    mention_names: List[str] = []
    for nm in (bi.get("mention_names") or ([bot_name] if has_configured_bot else [])):
        s = str(nm or "").strip()
        if s and s not in mention_names:
            mention_names.append(s)
        if s:
            bot_names.add(s)
    for fallback_nm in (([bot_name] if has_configured_bot else []) + list(DEFAULT_BOT_NAMES)):
        s = str(fallback_nm or "").strip()
        if s and s not in mention_names:
            mention_names.append(s)
        if s:
            bot_names.add(s)

    bot_route_chat_ids: Set[str] = set()
    group_oc_map: Dict[str, str] = {}
    raw_map = bi.get("group_oc_chat_ids") or {}
    if isinstance(raw_map, dict):
        for k, v in raw_map.items():
            ks, vs = str(k or "").strip(), str(v or "").strip()
            if ks and vs:
                group_oc_map[ks] = vs

    for r in (cfg.get("bot_group_routes") or []):
        if not isinstance(r, dict) or not r.get("enabled", True):
            continue
        cid = str(r.get("chat_id") or "").strip()
        oc_cid = str(r.get("oc_chat_id") or "").strip()
        if cid:
            bot_route_chat_ids.add(cid)
            if oc_cid and cid not in group_oc_map:
                group_oc_map[cid] = oc_cid
        rn = str(r.get("bot_name") or "").strip()
        if rn:
            bot_names.add(rn)
        for rmn in (r.get("mention_names") or []):
            s = str(rmn or "").strip()
            if s:
                bot_names.add(s)
                if s not in mention_names:
                    mention_names.append(s)
        rid = str(r.get("bot_numeric_id") or "").strip()
        if rid:
            bot_numeric_ids.add(rid)

    return {
        "bot_name": bot_name,
        "bot_numeric_id": bot_numeric_id,
        "bot_app_id": bot_app_id,
        "bot_open_id": bot_open_id,
        "bot_names": bot_names,
        "bot_numeric_ids": bot_numeric_ids,
        "bot_mention_names": mention_names,
        "bot_route_chat_ids": bot_route_chat_ids,
        "group_oc_chat_ids": group_oc_map,
    }


def _load_ai_sent_ids(path: Optional[Path] = None) -> Set[str]:
    p = path if path is not None else DEFAULT_AI_SENT_IDS_FILE
    if not p.is_file():
        return set()
    try:
        return {
            ln.strip()
            for ln in p.read_text(encoding="utf-8", errors="replace").splitlines()
            if ln.strip()
        }
    except Exception:
        return set()


def _load_auto_bindings(path: Optional[Path] = None) -> Dict[str, Any]:
    p = path if path is not None else DEFAULT_BINDINGS_FILE
    if not p.is_file():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        b = data.get("bindings") if isinstance(data, dict) else {}
        return b if isinstance(b, dict) else {}
    except Exception:
        return {}


def is_addressed_to_other_human(content: str, allowed_mention_names: List[str]) -> bool:
    """Return True if a message starts by @mentioning another human (not AI, bot, or owner)."""
    cleaned = _POST_TAG_RE.sub(" ", content or "").strip()
    if not cleaned.startswith("@"):
        return False
    first_tok = cleaned.split(None, 1)[0][1:].strip()
    if not first_tok:
        return False
    low = first_tok.lower()
    if low == "ai":
        return False
    for nm in allowed_mention_names:
        if nm and (first_tok == nm or first_tok.startswith(nm)):
            return False
    # Also allow if any allowed mention appears anywhere in the message
    for nm in allowed_mention_names:
        if nm and f"@{nm}" in cleaned:
            return False
    return True


def is_ai_or_bot_active_topic(
    db_path: Path,
    row: Any,
    cfg: Optional[Dict[str, Any]] = None,
    bindings_file: Optional[Path] = None,
    ai_sent_ids: Optional[Set[str]] = None,
    ttl_secs: Optional[int] = None,
) -> Dict[str, Any]:
    """Return topic activity info: {active, source, bot_involved, topic_root}.

    A group topic is considered AI/bot-active if ANY of the following holds:
    1. Its topic_root/anchor/parent is bound in static `topic_thread_bindings` or `auto-bindings.json`.
    2. Bot (configured in `bot_identity`) has posted inside this topic in `messages.db`.
    3. AI personal account has replied inside this topic (`msg_id` in `ai_sent_msg_ids.txt`,
       `sender_name == '我'`, or outgoing POST / long AI reply / AI summon within TTL).
    """
    r = dict(row) if not isinstance(row, dict) else row
    chat_id = str(r.get("chat_id") or "").strip()
    row_id = int(r.get("id") or 0)
    cur_msg_id = str(r.get("msg_id") or "").strip()
    if not chat_id:
        return {"active": False, "source": "", "bot_involved": False, "topic_root": ""}

    cfg_dict = cfg if isinstance(cfg, dict) else {}
    gate_cfg = cfg_dict.get("decision_gate") or {}
    eff_ttl = int(ttl_secs if ttl_secs is not None else (gate_cfg.get("ai_topic_followup_ttl_secs") or DEFAULT_AI_TOPIC_TTL_SECS))
    bot_info = get_bot_identity(cfg_dict)
    bot_ids = bot_info["bot_numeric_ids"]
    bot_names = bot_info["bot_names"]
    bot_mentions = bot_info["bot_mention_names"]

    root_id = str(r.get("root_id") or "").strip()
    parent_id = str(r.get("parent_id") or "").strip()
    anchor = str(r.get("anchor") or "").strip()
    scope = str(r.get("scope") or "").strip().lower()
    pos = int(r.get("position") or 0)
    now_ct = int(r.get("create_time") or 0)
    if now_ct > 10_000_000_000:
        now_ct //= 1000

    con: Optional[sqlite3.Connection] = None
    if db_path.is_file():
        con = sqlite3.connect(platform_compat.sqlite_ro_uri(db_path), uri=True, timeout=3.0)
        con.row_factory = sqlite3.Row
    try:
        if con is not None and row_id > 0 and (not root_id and not parent_id and not scope):
            meta = con.execute(
                "SELECT root_id, parent_id, anchor, scope, position, create_time FROM messages WHERE id = ?",
                (row_id,),
            ).fetchone()
            if meta is not None:
                root_id = str(meta["root_id"] or "").strip()
                parent_id = str(meta["parent_id"] or "").strip()
                if not anchor:
                    anchor = str(meta["anchor"] or "").strip()
                scope = str(meta["scope"] or "").strip().lower()
                pos = int(meta["position"] or 0)
                if now_ct <= 0:
                    now_ct = int(meta["create_time"] or 0)
                    if now_ct > 10_000_000_000:
                        now_ct //= 1000

        ref_ids = [x for x in {root_id, parent_id, anchor} if x and x != cur_msg_id]
        topic_root = root_id or (anchor if anchor and anchor != cur_msg_id else "") or parent_id
        in_topic_or_reply = bool(
            (root_id and root_id != cur_msg_id)
            or (anchor and anchor != cur_msg_id)
            or bool(parent_id and parent_id != cur_msg_id)
            or scope == "topic"
            or pos == -3
        )
        if not in_topic_or_reply or not ref_ids:
            return {"active": False, "source": "", "bot_involved": False, "topic_root": topic_root}

        active = False
        source = ""
        bot_involved = False

        # Check 1: Static topic bindings & auto-bindings.json
        perms = cfg_dict.get("permissions") or {}
        static_topics = perms.get("topic_thread_bindings") or {}
        if isinstance(static_topics, dict):
            for rid in ref_ids:
                if rid in static_topics:
                    active = True
                    source = "static_topic_binding"
                    break

        if not active:
            bpath = bindings_file or Path(
                str((cfg_dict.get("auto_shard_pool") or {}).get("auto_bindings_file") or DEFAULT_BINDINGS_FILE)
            ).expanduser()
            auto_bindings = _load_auto_bindings(bpath)
            now_ref = now_ct if now_ct > 0 else int(time.time())
            for rid in ref_ids:
                bkey = f"topic:{chat_id}:{rid}"
                ent = auto_bindings.get(bkey)
                if isinstance(ent, dict) and ent.get("thread_id"):
                    upd_ts = int(ent.get("updated_ts") or 0)
                    if eff_ttl <= 0 or upd_ts <= 0 or (now_ref - upd_ts) <= eff_ttl:
                        active = True
                        source = "auto_topic_binding"
                        break

        # Check 2: messages.db history in this topic (bot replies, ai_sent_ids, sender=='我', root @bot)
        if con is not None:
            sent_ids = ai_sent_ids if ai_sent_ids is not None else _load_ai_sent_ids()
            placeholders = ",".join("?" for _ in ref_ids)
            params: List[Any] = [chat_id, *ref_ids]
            sql = (
                "SELECT id, msg_id, sender_id, sender_name, direction, msg_type_name, content, create_time "
                f"FROM messages WHERE chat_id = ? AND msg_id IN ({placeholders})"
            )
            if topic_root:
                sql += (
                    " UNION ALL "
                    "SELECT id, msg_id, sender_id, sender_name, direction, msg_type_name, content, create_time "
                    "FROM messages WHERE chat_id = ? AND (root_id = ? OR anchor = ?)"
                )
                params.extend([chat_id, topic_root, topic_root])

            hist_rows = con.execute(sql, params).fetchall()
            for hr in hist_rows:
                hr_id = int(hr["id"] or 0)
                hr_mid = str(hr["msg_id"] or "").strip()
                if (row_id > 0 and hr_id == row_id) or (cur_msg_id and hr_mid == cur_msg_id):
                    continue
                ct = int(hr["create_time"] or 0)
                if ct > 10_000_000_000:
                    ct //= 1000
                if eff_ttl > 0 and now_ct > 0 and ct > 0 and (now_ct - ct) > eff_ttl:
                    continue
                hs_id = str(hr["sender_id"] or "").strip()
                hs_name = str(hr["sender_name"] or "").strip()
                hdir = str(hr["direction"] or "").strip().lower()
                mtype = str(hr["msg_type_name"] or "").upper()
                text = str(hr["content"] or "")

                # Bot explicitly replied in this topic
                if (hs_id and hs_id in bot_ids) or (hs_name and hs_name in bot_names):
                    bot_involved = True
                    if not active:
                        active = True
                        source = "bot_replied_topic"
                    continue

                # Topic message mentioned @BotName
                if any(f"@{nm}" in text for nm in bot_mentions):
                    bot_involved = True
                    if not active:
                        active = True
                        source = "bot_mentioned_topic"

                # AI personal-account reply or explicit owner AI summon inside this topic
                if hdir == "out":
                    if (
                        (hr_mid and hr_mid in sent_ids)
                        or hs_name == "我"
                        or mtype == "POST"
                        or len(text) > 120
                        or _matches_outgoing_ai_word(text, bot_mentions)
                    ):
                        if not active:
                            active = True
                            source = "ai_replied_topic"

        return {
            "active": active,
            "source": source,
            "bot_involved": bot_involved,
            "topic_root": topic_root,
        }
    except Exception:
        return {"active": False, "source": "", "bot_involved": False, "topic_root": ""}
    finally:
        if con is not None:
            con.close()


def _is_ai_topic_followup(
    db_path: Path,
    row: Dict[str, Any],
    cfg: Optional[Dict[str, Any]] = None,
    bindings_file: Optional[Path] = None,
    ai_sent_ids: Optional[Set[str]] = None,
) -> bool:
    """Return True if this inbound message replies inside a topic/quote authored by AI, bot, or bound session."""
    return bool(
        is_ai_or_bot_active_topic(
            db_path,
            row,
            cfg=cfg,
            bindings_file=bindings_file,
            ai_sent_ids=ai_sent_ids,
        ).get("active")
    )


def _load_env_file(path: Path) -> Dict[str, str]:
    vals: Dict[str, str] = {}
    if not path.is_file():
        return vals
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        if k:
            vals[k] = v
    return vals


def _load_gate_config(config_path: Optional[Path]) -> Dict[str, Any]:
    if not config_path or not config_path.is_file():
        return {}
    try:
        return json.loads(config_path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _fetch_recent_context(db_path: Path, chat_id: str, before_id: int, limit: int = 5) -> List[Dict[str, str]]:
    if not db_path.is_file():
        return []
    con = sqlite3.connect(platform_compat.sqlite_ro_uri(db_path), uri=True, timeout=3.0)
    con.row_factory = sqlite3.Row
    try:
        rows = con.execute(
            """
            SELECT id, sender_name, direction, msg_type_name, create_time, content
            FROM messages
            WHERE chat_id = ? AND id <= ?
            ORDER BY id DESC
            LIMIT ?
            """,
            (str(chat_id), int(before_id), int(limit)),
        ).fetchall()
        rows = list(reversed(rows))
        out: List[Dict[str, str]] = []
        for r in rows:
            ts = ""
            try:
                ct = int(r["create_time"] or 0)
                if ct > 10_000_000_000:
                    ct //= 1000
                if ct > 0:
                    ts = datetime.fromtimestamp(ct).strftime("%H:%M:%S")
            except Exception:
                pass
            content = (r["content"] or "").replace("\n", " / ").strip()
            if len(content) > 220:
                content = content[:220] + "…"
            out.append(
                {
                    "id": str(r["id"]),
                    "time": ts,
                    "epoch": str(ct if ct > 0 else 0),
                    "dir": str(r["direction"] or ""),
                    "sender": str(r["sender_name"] or ""),
                    "type": str(r["msg_type_name"] or ""),
                    "content": content,
                }
            )
        return out
    finally:
        con.close()


def _append_log(log_path: Path, record: Dict[str, Any]) -> None:
    try:
        log_path = Path(log_path).expanduser()
        log_path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record, ensure_ascii=False) + "\n"
        if platform_compat.IS_WINDOWS:
            with open(log_path, "a", encoding="utf-8") as f:
                f.write(line)
        else:
            fd = os.open(str(log_path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, "a", encoding="utf-8") as f:
                f.write(line)
            platform_compat.safe_chmod(log_path, 0o600)
    except Exception:
        pass


def _extract_json_obj(text: str) -> Optional[Dict[str, Any]]:
    text = (text or "").strip()
    if not text:
        return None
    # Strip markdown fences if present
    if text.startswith("```"):
        text = re.sub(r"^```[a-zA-Z]*\n?", "", text)
        text = re.sub(r"\n?```$", "", text).strip()
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            return obj
    except Exception:
        pass
    m = re.search(r"\{.*\}", text, re.S)
    if m:
        try:
            obj = json.loads(m.group(0))
            if isinstance(obj, dict):
                return obj
        except Exception:
            pass
    return None


def _get_multimodal_cfg(gate_cfg: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    merged = dict(DEFAULT_MULTIMODAL_CFG)
    raw = (gate_cfg or {}).get("multimodal")
    if isinstance(raw, dict):
        merged.update(raw)
    mods = merged.get("modalities")
    if isinstance(mods, (list, tuple, set)):
        merged["modalities"] = [str(m).strip().lower() for m in mods if str(m).strip()]
    else:
        merged["modalities"] = list(DEFAULT_MULTIMODAL_CFG["modalities"])
    merged["enabled"] = bool(merged.get("enabled", False))
    merged["gate_p2p_media_with_multimodal"] = bool(merged.get("gate_p2p_media_with_multimodal", True))
    merged["gate_group_mention_media_with_multimodal"] = bool(
        merged.get("gate_group_mention_media_with_multimodal", False)
    )
    return merged


def _classify_multimodal_target(row: Dict[str, Any], mm_cfg: Dict[str, Any]) -> str:
    """Return 'audio' | 'image' | 'video' | 'pdf' | '' if row can be evaluated via multimodal Decisions API."""
    if not mm_cfg.get("enabled"):
        return ""
    allowed = set(mm_cfg.get("modalities") or [])
    mtype_name = str(row.get("msg_type_name") or "").strip().upper()
    mtype_raw = str(row.get("msg_type") or "").strip()
    content = str(row.get("content") or "")

    if (mtype_name == "AUDIO" or mtype_raw == "7") and "audio" in allowed:
        return "audio"
    if (mtype_name == "IMAGE" or mtype_raw == "5") and "image" in allowed:
        return "image"
    if (mtype_name == "MEDIA" or mtype_raw == "15") and "video" in allowed:
        return "video"
    if (mtype_name == "POST" or mtype_raw == "2") and "image" in allowed:
        # POST downloader extracts inline img_* keys only; skip if POST also references [文件]/[视频]
        if "[图片]" in content and "[文件]" not in content and "[视频]" not in content:
            return "image"
        return ""
    if mtype_name == "FILE" or mtype_raw == "3":
        m = _CONTENT_FILENAME_RE.match(content.strip())
        fname = m.group(1) if m else ""
        raw_cd = row.get("content_data")
        cdata: Dict[str, Any] = {}
        if isinstance(raw_cd, dict):
            cdata = raw_cd
        elif isinstance(raw_cd, str) and raw_cd.strip():
            try:
                parsed = json.loads(raw_cd)
                if isinstance(parsed, dict):
                    cdata = parsed
            except Exception:
                pass
        if not fname and cdata.get("name"):
            fname = str(cdata.get("name") or "")
        mime = str(cdata.get("mime") or "").split(";")[0].strip().lower()
        ext = Path(fname).suffix.lower() if fname else ""
        if ext in AUDIO_FILE_EXTS and "audio" in allowed:
            return "audio"
        if ext in IMAGE_FILE_EXTS and "image" in allowed:
            return "image"
        if ext in VIDEO_FILE_EXTS and "video" in allowed:
            return "video"
        if (ext in PDF_FILE_EXTS or mime == "application/pdf" or "(application/pdf" in content.lower()) and "pdf" in allowed:
            return "pdf"
    return ""


def _fetch_media_metadata(db_path: Path, row: Dict[str, Any]) -> Dict[str, Any]:
    """Read size/duration/name/mime from messages.db content_data or fallback regex on content."""
    meta: Dict[str, Any] = {"size_bytes": 0, "duration_secs": 0.0, "name": "", "mime": ""}
    cdata: Dict[str, Any] = {}
    raw_cd = row.get("content_data")
    if isinstance(raw_cd, dict):
        cdata = raw_cd
    elif isinstance(raw_cd, str) and raw_cd.strip():
        try:
            parsed = json.loads(raw_cd)
            if isinstance(parsed, dict):
                cdata = parsed
        except Exception:
            pass

    if not cdata and db_path and db_path.is_file():
        row_id = int(row.get("id") or 0)
        msg_id = str(row.get("msg_id") or "").strip()
        con: Optional[sqlite3.Connection] = None
        try:
            con = sqlite3.connect(platform_compat.sqlite_ro_uri(db_path), uri=True, timeout=3.0)
            con.row_factory = sqlite3.Row
            rec = None
            if row_id > 0:
                rec = con.execute("SELECT content_data FROM messages WHERE id = ? LIMIT 1", (row_id,)).fetchone()
            elif msg_id:
                rec = con.execute(
                    "SELECT content_data FROM messages WHERE msg_id = ? ORDER BY id DESC LIMIT 1",
                    (msg_id,),
                ).fetchone()
            if rec is not None and rec["content_data"]:
                parsed = json.loads(rec["content_data"])
                if isinstance(parsed, dict):
                    cdata = parsed
        except Exception:
            pass
        finally:
            if con is not None:
                con.close()

    if cdata:
        try:
            meta["size_bytes"] = int(cdata.get("size") or 0)
        except Exception:
            pass
        try:
            dur = float(cdata.get("duration") or 0)
            if dur > 0:
                meta["duration_secs"] = dur / 1000.0 if dur > 3600 else dur
        except Exception:
            pass
        meta["name"] = str(cdata.get("name") or "")
        meta["mime"] = str(cdata.get("mime") or "")

    content = str(row.get("content") or "")
    if meta["size_bytes"] <= 0:
        mb = _CONTENT_BYTES_RE.search(content)
        if mb:
            try:
                meta["size_bytes"] = int(mb.group(1))
            except Exception:
                pass
    if meta["duration_secs"] <= 0.0:
        md = _CONTENT_DURATION_RE.search(content)
        if md:
            try:
                meta["duration_secs"] = float(md.group(1))
            except Exception:
                pass
    if not meta["name"]:
        mf = _CONTENT_FILENAME_RE.match(content.strip())
        if mf:
            meta["name"] = mf.group(1)
    return meta


def _media_env() -> Dict[str, str]:
    allowed = {"PATH", "SYSTEMROOT", "WINDIR", "TMPDIR", "TMP", "TEMP", "LANG", "LC_ALL"}
    return {k: v for k, v in os.environ.items() if k.upper() in allowed}


def _checked_media_path(path: Path, directory: Path, max_bytes: int) -> Optional[Path]:
    """Only a regular, non-linked download directly inside the private staging directory."""
    try:
        if path.parent.resolve(strict=True) != directory.resolve(strict=True):
            return None
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not 0 < info.st_size <= max_bytes:
            return None
        if path.resolve(strict=True).parent != directory.resolve(strict=True):
            return None
        return path
    except (OSError, RuntimeError, ValueError):
        return None


def _supported_media_header(path: Path, modality: str) -> bool:
    # Never let ffmpeg auto-detect a playlist or other indirection as an attachment.
    with path.open("rb") as stream:
        head = stream.read(16)
    if modality == "video":
        return head[4:8] == b"ftyp" or head.startswith((b"\x1aE\xdf\xa3", b"FLV")) or head[8:12] == b"AVI "
    if modality == "audio":
        return (head.startswith((b"OggS", b"ID3", b"fLaC", b"#!AMR", b"\x1aE\xdf\xa3"))
                or head[4:8] == b"ftyp" or head[8:12] == b"WAVE"
                or (len(head) > 1 and head[0] == 0xFF and head[1] & 0xE0 == 0xE0))
    return True  # Native image/PDF decoders validate their own formats.


def _probe_media_duration_secs(path: Path, timeout_secs: float = 4.0) -> float:
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        return 0.0
    try:
        proc = subprocess.run(
            [
                ffprobe,
                "-v",
                "error",
                "-protocol_whitelist", "file",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                str(path),
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=_media_env(),
            timeout=timeout_secs,
            **platform_compat.subprocess_hidden_kwargs(),
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return max(0.0, float(proc.stdout.strip()))
    except Exception:
        pass
    return 0.0


def _encode_image_part(path: Path, content_type: str, mm_cfg: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], int, str]:
    max_raw = int(mm_cfg.get("image_max_raw_bytes") or (15 * 1024 * 1024))
    max_edge = int(mm_cfg.get("image_max_edge") or 1024)
    quality = int(mm_cfg.get("image_jpeg_quality") or 82)
    max_payload = int(mm_cfg.get("max_inline_payload_bytes") or (2 * 1024 * 1024))

    raw_size = path.stat().st_size
    if raw_size <= 0:
        return None, 0, "empty_image"
    if raw_size > max_raw:
        return None, 0, f"image_over_raw_limit({raw_size})"

    try:
        from PIL import Image, ImageOps  # type: ignore[import-untyped]

        with Image.open(path) as im:
            im = ImageOps.exif_transpose(im)
            if getattr(im, "is_animated", False):
                im.seek(0)
            if im.mode in ("RGBA", "LA", "P"):
                rgba = im.convert("RGBA")
                bg = Image.new("RGB", rgba.size, (255, 255, 255))
                bg.paste(rgba, mask=rgba.split()[-1])
                im = bg
            elif im.mode != "RGB":
                im = im.convert("RGB")
            if max(im.size) > max_edge:
                im.thumbnail((max_edge, max_edge), Image.Resampling.LANCZOS)
            buf = io.BytesIO()
            im.save(buf, format="JPEG", quality=quality, optimize=True)
            data_bytes = buf.getvalue()
        if len(data_bytes) > max_payload:
            return None, 0, f"image_encoded_too_large({len(data_bytes)})"
        return (
            {
                "type": "image",
                "mime_type": "image/jpeg",
                "data": base64.b64encode(data_bytes).decode("ascii"),
            },
            len(data_bytes),
            "ok",
        )
    except Exception:
        base_ct = (content_type or "").split(";")[0].strip().lower()
        if base_ct not in ("image/jpeg", "image/png", "image/webp"):
            guessed = (mimetypes.guess_type(path.name)[0] or "").lower()
            base_ct = guessed if guessed in ("image/jpeg", "image/png", "image/webp") else ""
        if not base_ct or raw_size > max_payload:
            return None, 0, "image_decode_failed"
        data_bytes = path.read_bytes()
        return (
            {
                "type": "image",
                "mime_type": base_ct,
                "data": base64.b64encode(data_bytes).decode("ascii"),
            },
            len(data_bytes),
            "ok_raw",
        )


def _encode_audio_part(
    path: Path, content_type: str, mm_cfg: Dict[str, Any], tmp_dir: Path
) -> Tuple[Optional[Dict[str, Any]], int, str]:
    max_raw = int(mm_cfg.get("audio_max_raw_bytes") or (5 * 1024 * 1024))
    max_dur = float(mm_cfg.get("audio_max_duration_secs") or 180.0)
    max_payload = int(mm_cfg.get("max_inline_payload_bytes") or (2 * 1024 * 1024))
    tc_timeout = float(mm_cfg.get("transcode_timeout_secs") or 8.0)

    raw_size = path.stat().st_size
    if raw_size <= 0:
        return None, 0, "empty_audio"
    if raw_size > max_raw:
        return None, 0, f"audio_over_raw_limit({raw_size})"

    probed_dur = _probe_media_duration_secs(path, timeout_secs=min(4.0, tc_timeout))
    if probed_dur > max_dur:
        return None, 0, f"audio_over_duration({probed_dur:.1f}s>{max_dur:.0f}s)"

    head = path.read_bytes()[:16]
    # Fast path: genuine Ogg (Opus/Vorbis) or MP3 <= 1MB passes directly without transcode
    fast_limit = min(max_payload, 1024 * 1024)
    if raw_size <= fast_limit:
        if head.startswith(b"OggS"):
            data_bytes = path.read_bytes()
            return (
                {
                    "type": "audio",
                    "mime_type": "audio/ogg",
                    "data": base64.b64encode(data_bytes).decode("ascii"),
                },
                len(data_bytes),
                "ok_ogg",
            )
        if head.startswith(b"ID3") or (len(head) >= 2 and head[0] == 0xFF and (head[1] & 0xE0) == 0xE0):
            data_bytes = path.read_bytes()
            return (
                {
                    "type": "audio",
                    "mime_type": "audio/mpeg",
                    "data": base64.b64encode(data_bytes).decode("ascii"),
                },
                len(data_bytes),
                "ok_mp3",
            )

    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        return None, 0, "ffmpeg_missing"

    out_mp3 = tmp_dir / f"gate-{secrets.token_hex(12)}.mp3"
    try:
        proc = subprocess.run(
            [
                ffmpeg,
                "-y",
                "-loglevel",
                "error",
                "-protocol_whitelist", "file",
                "-i",
                str(path),
                "-t",
                str(int(max_dur)),
                "-vn",
                "-ar",
                "16000",
                "-ac",
                "1",
                "-b:a",
                "32k",
                str(out_mp3),
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=_media_env(),
            timeout=tc_timeout,
            **platform_compat.subprocess_hidden_kwargs(),
        )
        if proc.returncode != 0 or not out_mp3.is_file() or out_mp3.stat().st_size <= 0:
            return None, 0, "audio_transcode_failed"
        data_bytes = out_mp3.read_bytes()
        if len(data_bytes) > max_payload:
            return None, 0, f"audio_encoded_too_large({len(data_bytes)})"
        return (
            {
                "type": "audio",
                "mime_type": "audio/mpeg",
                "data": base64.b64encode(data_bytes).decode("ascii"),
            },
            len(data_bytes),
            "ok_transcoded_mp3",
        )
    except subprocess.TimeoutExpired:
        return None, 0, "audio_transcode_timeout"
    except Exception as e:
        return None, 0, f"audio_transcode_err:{type(e).__name__}"


def _encode_video_part(
    path: Path, content_type: str, mm_cfg: Dict[str, Any], tmp_dir: Path
) -> Tuple[Optional[Dict[str, Any]], int, str]:
    max_raw = int(mm_cfg.get("video_max_raw_bytes") or (10 * 1024 * 1024))
    max_dur = float(mm_cfg.get("video_max_duration_secs") or 30.0)
    max_edge = int(mm_cfg.get("video_max_edge") or 640)
    fps = max(1, int(mm_cfg.get("video_fps") or 1))
    max_payload = int(mm_cfg.get("max_inline_payload_bytes") or (2 * 1024 * 1024))
    tc_timeout = float(mm_cfg.get("transcode_timeout_secs") or 8.0)

    raw_size = path.stat().st_size
    if raw_size <= 0:
        return None, 0, "empty_video"
    if raw_size > max_raw:
        return None, 0, f"video_over_raw_limit({raw_size})"

    probed_dur = _probe_media_duration_secs(path, timeout_secs=min(4.0, tc_timeout))
    if probed_dur > max_dur:
        return None, 0, f"video_over_duration({probed_dur:.1f}s>{max_dur:.0f}s)"

    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        return None, 0, "ffmpeg_missing"

    out_mp4 = tmp_dir / f"gate-{secrets.token_hex(12)}.mp4"
    vf = f"scale='min({max_edge},iw)':-2,fps={fps}"
    try:
        proc = subprocess.run(
            [
                ffmpeg,
                "-y",
                "-loglevel",
                "error",
                "-protocol_whitelist", "file",
                "-i",
                str(path),
                "-t",
                str(int(max_dur)),
                "-vf",
                vf,
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-crf",
                "32",
                "-pix_fmt",
                "yuv420p",
                "-c:a",
                "aac",
                "-ac",
                "1",
                "-ar",
                "16000",
                "-b:a",
                "24k",
                "-movflags",
                "+faststart",
                str(out_mp4),
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=_media_env(),
            timeout=tc_timeout,
            **platform_compat.subprocess_hidden_kwargs(),
        )
        if proc.returncode != 0 or not out_mp4.is_file() or out_mp4.stat().st_size <= 0:
            return None, 0, "video_transcode_failed"
        data_bytes = out_mp4.read_bytes()
        if len(data_bytes) > max_payload:
            return None, 0, f"video_encoded_too_large({len(data_bytes)})"
        return (
            {
                "type": "video",
                "mime_type": "video/mp4",
                "data": base64.b64encode(data_bytes).decode("ascii"),
            },
            len(data_bytes),
            "ok_transcoded_mp4",
        )
    except subprocess.TimeoutExpired:
        return None, 0, "video_transcode_timeout"
    except Exception as e:
        return None, 0, f"video_transcode_err:{type(e).__name__}"


def _encode_pdf_part(
    path: Path, content_type: str, mm_cfg: Dict[str, Any]
) -> Tuple[Optional[Dict[str, Any]], int, str]:
    max_raw = int(mm_cfg.get("pdf_max_raw_bytes") or (2 * 1024 * 1024))
    max_payload = int(mm_cfg.get("max_inline_payload_bytes") or (2 * 1024 * 1024))
    effective_limit = min(max_raw, max_payload)

    raw_size = path.stat().st_size
    if raw_size <= 0:
        return None, 0, "empty_pdf"
    if raw_size > effective_limit:
        return None, 0, f"pdf_over_limit({raw_size}>{effective_limit})"

    data_bytes = path.read_bytes()
    if not data_bytes.startswith(b"%PDF-"):
        return None, 0, "invalid_pdf_header"

    return (
        {
            "type": "document",
            "mime_type": "application/pdf",
            "data": base64.b64encode(data_bytes).decode("ascii"),
        },
        len(data_bytes),
        "ok_pdf",
    )


def _extract_media_resource_keys(row: Dict[str, Any], db_path: Path) -> List[Tuple[str, str]]:
    """Extract `(resource_key, resource_type)` pairs from row or DB `content_data` for `lark-cli` fallback."""
    cdata: Dict[str, Any] = {}
    raw_cd = row.get("content_data")
    if isinstance(raw_cd, dict):
        cdata = raw_cd
    elif isinstance(raw_cd, str) and raw_cd.strip():
        try:
            parsed = json.loads(raw_cd)
            if isinstance(parsed, dict):
                cdata = parsed
        except Exception:
            pass

    if not cdata and db_path and db_path.is_file():
        row_id = int(row.get("id") or 0)
        msg_id = str(row.get("msg_id") or "").strip()
        con: Optional[sqlite3.Connection] = None
        try:
            con = sqlite3.connect(platform_compat.sqlite_ro_uri(db_path), uri=True, timeout=3.0)
            con.row_factory = sqlite3.Row
            rec = None
            if row_id > 0:
                rec = con.execute("SELECT content_data FROM messages WHERE id = ? LIMIT 1", (row_id,)).fetchone()
            elif msg_id:
                rec = con.execute(
                    "SELECT content_data FROM messages WHERE msg_id = ? ORDER BY id DESC LIMIT 1",
                    (msg_id,),
                ).fetchone()
            if rec is not None and rec["content_data"]:
                parsed = json.loads(str(rec["content_data"]))
                if isinstance(parsed, dict):
                    cdata = parsed
        except Exception:
            pass
        finally:
            if con is not None:
                con.close()

    out: List[Tuple[str, str]] = []
    seen: set = set()

    def _add(k: Any, rtype: str) -> None:
        ks = str(k or "").strip()
        if not ks or ks in seen:
            return
        seen.add(ks)
        eff_type = "image" if (rtype == "image" or ks.startswith("img_")) else "file"
        out.append((ks, eff_type))

    for img_k in ("image_key", "origin_key", "key"):
        v = cdata.get(img_k)
        if isinstance(v, str) and v.strip():
            _add(v, "image" if (img_k != "key" or v.strip().startswith("img_")) else "file")
    for fk in ("file_key", "media_key", "audio_key"):
        v = cdata.get(fk)
        if isinstance(v, str) and v.strip():
            _add(v, "file")
    imgs = cdata.get("images")
    if isinstance(imgs, list):
        for item in imgs:
            if isinstance(item, str):
                _add(item, "image")
            elif isinstance(item, dict):
                _add(item.get("image_key") or item.get("key") or item.get("origin_key"), "image")
    return out


def _resolve_om_message_id_for_fallback(row: Dict[str, Any]) -> str:
    """Resolve an `om_*` OpenAPI message_id from the row or local `om-id-cache.json`."""
    mid = str(row.get("msg_id") or "").strip()
    if mid.startswith("om_"):
        return mid
    om_explicit = str(row.get("om_message_id") or row.get("open_message_id") or "").strip()
    if om_explicit.startswith("om_"):
        return om_explicit
    if not mid:
        return ""
    try:
        cache_path = avatar_paths.get_state_dir() / "om-id-cache.json"
        if cache_path.is_file():
            data = json.loads(cache_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                cand = str(data.get(mid) or "").strip()
                if cand.startswith("om_"):
                    return cand
    except Exception:
        pass
    return ""


def _download_media_via_lark_cli(
    row: Dict[str, Any],
    db_path: Path,
    out_dir: Path,
    max_files: int,
    max_bytes: int,
    timeout_secs: float,
) -> Tuple[List[Dict[str, Any]], str]:
    """Fallback media downloader using official `lark-cli im +messages-resources-download`.

    Useful in Docker-managed `LarkAgentX` setups where the host lacks `larkx` Python deps.
    """
    lark_cli = platform_compat.find_lark_cli()
    if not lark_cli:
        return [], "lark_cli_unavailable"
    om_id = _resolve_om_message_id_for_fallback(row)
    if not om_id:
        return [], "lark_cli_missing_om_id"
    keys = _extract_media_resource_keys(row, db_path)
    if not keys:
        return [], "lark_cli_missing_file_key"

    out_dir.mkdir(parents=True, exist_ok=True)
    files: List[Dict[str, Any]] = []
    limit = max(1, int(max_files or 2))
    per_timeout = max(2, int(timeout_secs))

    for idx, (fkey, rtype) in enumerate(keys[:limit], 1):
        ext = ".png" if rtype == "image" else ".bin"
        dest = out_dir / f"gate_cli_{idx}{ext}"
        cmd = [
            lark_cli,
            "im",
            "+messages-resources-download",
            "--as",
            "user",
            "--message-id",
            om_id,
            "--file-key",
            fkey,
            "--type",
            rtype,
            "--output",
            str(dest),
            "--format",
            "json",
        ]
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=platform_compat.utf8_env(),
                timeout=per_timeout,
                **platform_compat.subprocess_hidden_kwargs(),
            )
        except subprocess.TimeoutExpired:
            continue
        except Exception:
            continue
        if proc.returncode != 0:
            continue
        actual_path = dest
        if not actual_path.is_file():
            try:
                parsed = json.loads((proc.stdout or "").strip())
                data_obj = parsed.get("data") if isinstance(parsed, dict) else parsed
                if isinstance(data_obj, dict):
                    p_str = str(data_obj.get("path") or data_obj.get("output") or "").strip()
                    if p_str:
                        actual_path = Path(p_str)
            except Exception:
                pass
        actual_path = _checked_media_path(actual_path, out_dir, max_bytes)
        if actual_path is None:
            continue
        size = actual_path.stat().st_size
        ct = "image/png" if rtype == "image" else "application/octet-stream"
        files.append({"path": str(actual_path), "content_type": ct, "bytes": size, "source": "lark_cli"})

    if files:
        return files, "ok_lark_cli_fallback"
    return [], "lark_cli_download_failed"


def _download_media_for_gate(
    row: Dict[str, Any],
    db_path: Path,
    out_dir: Path,
    max_files: int,
    max_bytes: int,
    timeout_secs: float,
    larkx_cfg: Any = None,
) -> Tuple[List[Dict[str, Any]], str]:
    """Download up to `max_files` attachments for `row` using larkx_watch.DOWNLOAD_MEDIA_PY,
    falling back to official `lark-cli im +messages-resources-download` when host `larkx` fails."""
    script_dir = str(Path(__file__).resolve().parent)
    if script_dir not in sys.path:
        sys.path.insert(0, script_dir)
    import larkx_watch  # noqa: E402

    cfg_obj = larkx_cfg if larkx_cfg is not None else larkx_watch.EnvConfig()
    payload: Dict[str, Any] = {
        "db_path": str(db_path),
        "out_dir": str(out_dir),
        "prefix": "gate_",
        "max_files": int(max_files),
        "max_bytes": int(max_bytes),
    }
    row_id = int(row.get("id") or 0)
    msg_id = str(row.get("msg_id") or "").strip()
    if row_id > 0:
        payload["db_id"] = row_id
    elif msg_id:
        payload["msg_id"] = msg_id
    else:
        return [], "missing_row_and_msg_id"

    primary_err = ""
    try:
        rc, out, err = larkx_watch.run_larkx_py(
            cfg_obj,
            larkx_watch.DOWNLOAD_MEDIA_PY,
            payload=payload,
            timeout=max(2, int(timeout_secs)),
        )
    except subprocess.TimeoutExpired:
        rc, out, err = -1, "", ""
        primary_err = "download_timeout"
    except Exception as e:
        rc, out, err = -1, "", ""
        primary_err = f"download_err:{type(e).__name__}"

    if rc == 0:
        try:
            data = json.loads((out or "").strip())
            files = data.get("files") if isinstance(data, dict) else None
            if isinstance(files, list) and files:
                valid = [f for f in files[:max_files] if isinstance(f, dict) and
                         _checked_media_path(Path(str(f.get("path") or "")), out_dir, max_bytes)]
                return (valid, "ok") if valid else ([], "unsafe_media_file")
            primary_err = "download_empty"
        except Exception:
            primary_err = "download_parse_error"
    elif not primary_err:
        detail = ""
        try:
            d = json.loads((out or "").strip())
            detail = str(d.get("error") or "")
        except Exception:
            detail = (err or out or "").strip()[:120]
        primary_err = f"download_failed:{detail or rc}"

    fb_files, fb_reason = _download_media_via_lark_cli(
        row, db_path, out_dir, max_files, max_bytes, timeout_secs
    )
    if fb_files:
        return fb_files, fb_reason
    return [], primary_err


def _prepare_multimodal_parts(
    row: Dict[str, Any],
    db_path: Path,
    target_modality: str,
    mm_cfg: Dict[str, Any],
    larkx_cfg: Any = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """Pre-check limits, download & compress/transcode media into Gemini Decisions `input` parts."""
    t0 = time.monotonic()
    meta: Dict[str, Any] = {
        "attempted": True,
        "ok": False,
        "modality": target_modality,
        "files": 0,
        "payload_bytes": 0,
        "prep_ms": 0,
        "reason": "",
    }
    media_meta = _fetch_media_metadata(db_path, row)
    size_b = int(media_meta.get("size_bytes") or 0)
    dur_s = float(media_meta.get("duration_secs") or 0.0)

    if target_modality == "audio":
        max_raw = int(mm_cfg.get("audio_max_raw_bytes") or (5 * 1024 * 1024))
        max_dur = float(mm_cfg.get("audio_max_duration_secs") or 180.0)
        if size_b > max_raw:
            meta["reason"] = f"audio_size_over_limit({size_b}>{max_raw})"
            meta["prep_ms"] = int((time.monotonic() - t0) * 1000)
            return [], meta
        if dur_s > max_dur:
            meta["reason"] = f"audio_duration_over_limit({dur_s:.1f}s>{max_dur:.0f}s)"
            meta["prep_ms"] = int((time.monotonic() - t0) * 1000)
            return [], meta
    elif target_modality == "video":
        max_raw = int(mm_cfg.get("video_max_raw_bytes") or (10 * 1024 * 1024))
        max_dur = float(mm_cfg.get("video_max_duration_secs") or 30.0)
        if size_b > max_raw:
            meta["reason"] = f"video_size_over_limit({size_b}>{max_raw})"
            meta["prep_ms"] = int((time.monotonic() - t0) * 1000)
            return [], meta
        if dur_s > max_dur:
            meta["reason"] = f"video_duration_over_limit({dur_s:.1f}s>{max_dur:.0f}s)"
            meta["prep_ms"] = int((time.monotonic() - t0) * 1000)
            return [], meta
    elif target_modality == "image":
        max_raw = int(mm_cfg.get("image_max_raw_bytes") or (15 * 1024 * 1024))
        if size_b > max_raw:
            meta["reason"] = f"image_size_over_limit({size_b}>{max_raw})"
            meta["prep_ms"] = int((time.monotonic() - t0) * 1000)
            return [], meta
    elif target_modality == "pdf":
        max_raw = int(mm_cfg.get("pdf_max_raw_bytes") or (2 * 1024 * 1024))
        max_payload_pre = int(mm_cfg.get("max_inline_payload_bytes") or (2 * 1024 * 1024))
        eff_pdf_limit = min(max_raw, max_payload_pre)
        if size_b > eff_pdf_limit:
            meta["reason"] = f"pdf_size_over_limit({size_b}>{eff_pdf_limit})"
            meta["prep_ms"] = int((time.monotonic() - t0) * 1000)
            return [], meta
        max_raw = eff_pdf_limit
    else:
        meta["reason"] = f"unsupported_modality({target_modality})"
        meta["prep_ms"] = int((time.monotonic() - t0) * 1000)
        return [], meta

    max_files = max(1, int(mm_cfg.get("max_files") or 2))
    dl_timeout = float(mm_cfg.get("download_timeout_secs") or 8.0)
    max_payload = int(mm_cfg.get("max_inline_payload_bytes") or (2 * 1024 * 1024))

    tmp_dir = Path(tempfile.mkdtemp(prefix="gate-mm-"))
    try:
        files, dl_status = _download_media_for_gate(
            row=row,
            db_path=db_path,
            out_dir=tmp_dir,
            max_files=max_files,
            max_bytes=max_raw,
            timeout_secs=dl_timeout,
            larkx_cfg=larkx_cfg,
        )
        if dl_status not in ("ok", "ok_lark_cli_fallback") or not files:
            meta["reason"] = dl_status
            meta["prep_ms"] = int((time.monotonic() - t0) * 1000)
            return [], meta

        parts: List[Dict[str, Any]] = []
        total_bytes = 0
        last_err = ""
        for item in files[:max_files]:
            if not isinstance(item, dict):
                last_err = "unsafe_media_file"
                continue
            fpath = _checked_media_path(Path(str(item.get("path") or "")), tmp_dir, max_raw)
            if fpath is None or not _supported_media_header(fpath, target_modality):
                last_err = "unsafe_media_file"
                continue
            ct = str(item.get("content_type") or "")
            if target_modality == "image":
                part, nbytes, status = _encode_image_part(fpath, ct, mm_cfg)
            elif target_modality == "audio":
                part, nbytes, status = _encode_audio_part(fpath, ct, mm_cfg, tmp_dir)
            elif target_modality == "pdf":
                part, nbytes, status = _encode_pdf_part(fpath, ct, mm_cfg)
            else:
                part, nbytes, status = _encode_video_part(fpath, ct, mm_cfg, tmp_dir)
            if part is None:
                last_err = status
                continue
            if total_bytes + nbytes > max_payload:
                if not parts:
                    last_err = f"payload_over_limit({nbytes}>{max_payload})"
                break
            parts.append(part)
            total_bytes += nbytes

        if not parts:
            meta["reason"] = last_err or "no_encoded_parts"
            meta["prep_ms"] = int((time.monotonic() - t0) * 1000)
            return [], meta

        meta["ok"] = True
        meta["files"] = len(parts)
        meta["payload_bytes"] = total_bytes
        meta["reason"] = "ok"
        meta["prep_ms"] = int((time.monotonic() - t0) * 1000)
        return parts, meta
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def _call_decisions_api(
    base_url: str,
    api_key: str,
    model: str,
    timeout_secs: float,
    user_prompt: str,
    media_parts: Optional[List[Dict[str, Any]]] = None,
    is_p2p: bool = False,
) -> Dict[str, Any]:
    has_media_parts = bool(media_parts)
    if has_media_parts:
        input_payload: Any = [{"type": "text", "text": user_prompt}, *list(media_parts or [])]
        action_instructions = (
            "你是飞书消息总控的前置多模态门控决策器。请综合文本上下文与附带的真实图片/语音/视频/PDF文档内容，"
            "判断这条飞书消息是否需要唤醒主AI助手处理工作任务。"
            "区分需要我方回复/排查/执行的真实公司业务或技术请求（WAKE）与单向通知/知会/公告或私人闲聊/日常生活分享/表情娱乐/工具好奇（IGNORE）。"
        )
        wake_criteria = (
            "明确的公司工作问题、技术报错、线上系统/平台故障；"
            "图片/录屏中出现软件界面、代码、终端报错、弹窗异常、工单/表格/文档/设计稿或需要处理的工作截图；"
            "PDF文档中涉及公司业务方案、技术文档、接口规范、故障报告、合同/报价/招标、数据报表或需审核跟进的工作材料；"
            "语音/视频口述中汇报故障、安排任务、请教技术方案、提需求或催办工作；"
            "群聊中明确@我提问、求助或催办工作、需要我方答复或执行的排期确认提问/验收反馈/代码修复/生产部署/服务器运维或正式权限申请；"
            "一对一P2P私聊中同事主动同步工作进展、问题反馈、bug排查记录或改进建议；"
            "同事认真请教技术方案、系统架构、开发工具/自动化配置、飞书/AI工程实践或工作流实现方法；"
            "明确催促或要求 AI 回复/跟进的消息"
        )
        ignore_criteria = (
            "纯表情、纯致谢或结单确认（如谢谢/好了/收到/OK/可以了）；"
            "群聊中的单向通知、知会、公告、排期公示、上线通告、功能演示播报或纯进度同步（仅限群聊：即使@了多人或提及排期/项目名，只要正文没有提问、没有报错求助、也没有明确要求我方立刻排查、回复或执行具体任务）；"
            "纯私人闲聊、开玩笑、情绪感叹、玩笑式试探是不是机器人（如卧槽/牛逼/你给我设自动回复了吗/9.11和9.8哪个大）；"
            "与公司工作无关的生活照、美食/风景/宠物/自拍/搞笑梗图/娱乐短视频、个人消费账单/行程单/广告宣传PDF，或语音里纯聊吃饭聚会/生活琐事；"
            "个人信用卡付款、转账、充会员、生活琐事等纯非工作交流；"
            "官方系统通知/打卡/审批/安全提醒/机器人卡片；"
            "纯线下当面事务或上下文显示主人本人刚在3分钟内亲自实时私聊且当前并无明确业务故障、技术请教或工作任务"
        )
    else:
        input_payload = user_prompt
        action_instructions = (
            "你是飞书消息总控的前置门控决策器。判断这条飞书消息是否需要唤醒主AI助手处理工作任务。"
            "区分需要我方回复/排查/执行的真实公司业务或技术请求（WAKE）与单向通知/知会/公告或私人闲聊/日常聊天/工具好奇（IGNORE）。"
        )
        wake_criteria = (
            "明确的公司工作问题、技术报错、线上系统/平台故障、含报错截图/日志的工作求助、"
            "群聊中明确@我提问、求助或催办工作、需要我方答复或执行的排期确认提问/验收反馈/代码修复/生产部署/服务器运维或正式权限申请；"
            "一对一P2P私聊中同事主动同步工作进展、问题反馈、bug排查记录或改进建议；"
            "同事认真请教技术方案、系统架构、开发工具/自动化配置、飞书/AI工程实践或工作流实现方法；"
            "明确催促或要求 AI 回复/跟进的消息"
        )
        ignore_criteria = (
            "纯表情、纯致谢或结单确认（如谢谢/好了/收到/OK/可以了）；"
            "群聊中的单向通知、知会、公告、排期公示、上线通告或纯进度同步（仅限群聊：即使@了多人或提及排期/项目名，只要正文没有提问、没有报错求助、也没有明确要求我方立刻排查、回复或执行具体任务）；"
            "纯私人闲聊、开玩笑、情绪感叹、玩笑式试探是不是机器人（如卧槽/牛逼/你给我设自动回复了吗/9.11和9.8哪个大）；"
            "个人信用卡付款、转账、充会员、生活琐事等纯非工作交流；"
            "官方系统通知/打卡/审批/安全提醒/机器人卡片；"
            "纯线下当面事务或上下文显示主人本人刚在3分钟内亲自实时私聊且当前并无明确业务故障、技术请教或工作任务"
        )

    body = json.dumps(
        {
            "model": model,
            "input": input_payload,
            "questions": {
                "action": {
                    "type": "choice",
                    "instructions": action_instructions,
                    "criteria": {
                        "WAKE": wake_criteria,
                        "IGNORE": ignore_criteria,
                    },
                },
                "category": {
                    "type": "choice",
                    "instructions": "综合文本与附带的多媒体（如有图片/语音/视频），对这条飞书消息进行意图分类。",
                    "criteria": {
                        "work_issue": "公司业务系统或代码的技术报错、故障、线上异常、报错截图/录屏、语音报障或工作求助",
                        "work_request": "需要我方回复、排查或立刻执行的明确工作任务、需求提问、排期确认提问、验收反馈、生产部署、服务器运维、正式权限工单，或同事认真请教技术架构/工程方案/工具配置",
                        "fyi_notice": "群聊中的纯通知、知会、公告或单向同步类工作消息（如排期公示/预计顺序、上线通告、功能演示播报、进度知会、会议纪要/文档分享等）：即使@了多人或提及排期，但正文没有提问、没有报错求助、也没有要求我方立刻排查、回复或执行任务",
                        "banter": "闲聊、情绪感叹、开玩笑、娱乐梗图/短视频、玩笑式试探自动回复/机器人",
                        "ack_or_thanks": "纯表情、纯致谢、结单确认（如谢谢/好的/收到/OK/可以了）",
                        "offline_personal": "纯线下当面事务、生活照/聚餐美食/语音聊私事、个人信用卡/付款/转账或私人生活交流",
                        "system_noise": "官方系统通知/打卡/审批/安全提醒/自动回复卡片",
                    },
                },
            },
        },
        ensure_ascii=False,
    ).encode("utf-8")

    url = base_url.rstrip("/") + "/decisions"
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
            "User-Agent": "larkx-decision-gate/1.0",
        },
        method="POST",
    )
    # Use shorter per-attempt timeout with 1 retry so occasional WAA Worker reload
    # automatically fails over to the other healthy upstream worker.
    attempt_cap = 12.0 if has_media_parts else 8.0
    attempt_timeout = min(float(timeout_secs), attempt_cap)
    t0 = time.monotonic()
    last_err: Optional[Exception] = None
    raw = ""
    for attempt in range(2):
        try:
            with urllib.request.urlopen(req, timeout=attempt_timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
            last_err = None
            break
        except urllib.error.HTTPError as e:
            last_err = e
            # Never retry 429 rate limits on the same model — trip circuit & fail over immediately
            if e.code == 429 or attempt > 0:
                raise
            continue
        except (urllib.error.URLError, TimeoutError) as e:
            last_err = e
            if attempt == 0:
                continue
            raise
    if last_err is not None:
        raise last_err
    elapsed_ms = int((time.monotonic() - t0) * 1000)

    data = json.loads(raw)
    answers = data.get("answers") or {}
    action_ans = answers.get("action") or {}
    cat_ans = answers.get("category") or {}
    action = str(action_ans.get("choice") or "").upper()
    category = str(cat_ans.get("choice") or "")
    conf_raw = action_ans.get("confidence")
    confidence = float(conf_raw) if conf_raw is not None else None
    mm_tag = "[mm]" if has_media_parts else ""

    if action not in ("WAKE", "IGNORE"):
        return {
            "action": "WAKE",
            "category": "parse_fallback",
            "route_hint": "",
            "reason": f"decisions{mm_tag}_parse_fallback({elapsed_ms}ms)",
            "elapsed_ms": elapsed_ms,
        }

    # If category is clearly non-work noise/banter/personal (or group fyi_notice) and action wasn't high-confidence WAKE, respect IGNORE.
    # Important: fyi_notice silent suppression applies ONLY to group/topic chats, NEVER to 1-on-1 P2P DMs,
    # where a colleague proactively syncing a bug/feedback/update should always be acknowledged.
    non_work_cats = {"banter", "ack_or_thanks", "offline_personal", "system_noise"}
    if not is_p2p:
        non_work_cats.add("fyi_notice")
    if (not is_p2p) and action == "WAKE" and category == "fyi_notice" and (confidence is None or confidence < 0.85):
        conf_str = f"{confidence:.2f}" if confidence is not None else "n/a"
        return {
            "action": "IGNORE",
            "category": category,
            "route_hint": "",
            "confidence": confidence,
            "reason": f"decisions{mm_tag}_cat_ignore:{category}({conf_str},{elapsed_ms}ms)",
            "elapsed_ms": elapsed_ms,
        }
    if action == "WAKE" and category in non_work_cats and confidence is not None and confidence < 0.70:
        return {
            "action": "IGNORE",
            "category": category,
            "route_hint": "",
            "confidence": confidence,
            "reason": f"decisions{mm_tag}_cat_ignore:{category}({confidence:.2f},{elapsed_ms}ms)",
            "elapsed_ms": elapsed_ms,
        }

    # Safety guard: 1-on-1 P2P work sync / feedback classified as fyi_notice should never be silently swallowed.
    if is_p2p and action == "IGNORE" and category == "fyi_notice":
        conf_str = f"{confidence:.2f}" if confidence is not None else "n/a"
        return {
            "action": "WAKE",
            "category": category,
            "route_hint": "",
            "confidence": confidence,
            "reason": f"decisions{mm_tag}_p2p_fyi_wake:{category}({conf_str},{elapsed_ms}ms)",
            "elapsed_ms": elapsed_ms,
        }

    # Safety guard: whenever category is work_issue/work_request, NEVER silently swallow it
    # even on high-confidence IGNORE (e.g. 0.85+); live_chat_guard handles active human chats downstream.
    work_cats = {"work_issue", "work_request"}
    if action == "IGNORE" and category in work_cats:
        conf_str = f"{confidence:.2f}" if confidence is not None else "n/a"
        return {
            "action": "WAKE",
            "category": category,
            "route_hint": "",
            "confidence": confidence,
            "reason": f"decisions{mm_tag}_work_cat_wake:{category}({conf_str},{elapsed_ms}ms)",
            "elapsed_ms": elapsed_ms,
        }

    # Safety guard: multimodal IGNORE requires higher confidence (>= 0.70) to avoid missing real screenshots/voice notes
    if has_media_parts and action == "IGNORE" and confidence is not None and confidence < 0.70:
        return {
            "action": "WAKE",
            "category": category or "mm_low_conf_fallback",
            "route_hint": "",
            "confidence": confidence,
            "reason": f"decisions[mm]_low_conf_wake({confidence:.2f},{elapsed_ms}ms)",
            "elapsed_ms": elapsed_ms,
        }

    # Safety guard: very low-confidence IGNORE fails open to WAKE unless category is clearly non-work
    if action == "IGNORE" and confidence is not None and confidence < 0.55 and category not in non_work_cats:
        return {
            "action": "WAKE",
            "category": category or "low_conf_fallback",
            "route_hint": "",
            "confidence": confidence,
            "reason": f"decisions_low_conf_wake({confidence:.2f},{elapsed_ms}ms)",
            "elapsed_ms": elapsed_ms,
        }

    conf_str = f"{confidence:.2f}" if confidence is not None else "n/a"
    return {
        "action": action,
        "category": category,
        "route_hint": "",
        "confidence": confidence,
        "reason": f"decisions{mm_tag}:{category or action}({conf_str},{elapsed_ms}ms)",
        "elapsed_ms": elapsed_ms,
    }


def _call_decision_model(
    base_url: str,
    api_key: str,
    model: str,
    timeout_secs: float,
    row: Dict[str, Any],
    context_msgs: List[Dict[str, str]],
    project_titles: List[str],
    media_parts: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    ctype_label = {1: "P2P私聊", 2: "群聊(@我)", 3: "话题群(@我)"}.get(int(row.get("chat_type") or 0), "未知会话")
    ctx_lines = [
        f"- [{c['time']}] {c['sender']}({c['dir']},{c['type']}): {c['content']}"
        for c in context_msgs
    ]
    row_ct = int(row.get("create_time") or 0)
    if row_ct > 10_000_000_000:
        row_ct //= 1000
    now_ref = row_ct if row_ct > 0 else int(time.time())
    recent_human_reply = any(
        c.get("dir") == "out"
        and int(c.get("epoch") or 0) > 0
        and 0 <= (now_ref - int(c.get("epoch") or 0)) <= 180
        and len(c.get("content") or "") <= 50
        for c in context_msgs
    )
    human_chat_hint = (
        "是（主人本人在最近3分钟内刚发过简短回复，极可能是正在进行的真人私人聊天；若当前消息无明确公司业务故障或正式任务请判 IGNORE）"
        if recent_human_reply
        else "否"
    )
    mm_hint = ""
    if media_parts:
        mm_types = sorted({str(p.get("type") or "") for p in media_parts if p.get("type")})
        mm_hint = f"\n附带真实多媒体内容：是（{','.join(mm_types)}，共{len(media_parts)}份，请直接查看/收听附带媒体内容做出判断）"
    user_prompt = (
        f"会话类型：{ctype_label}\n"
        f"会话名称：{row.get('chat_name') or row.get('chat_id')}\n"
        f"发送者：{row.get('sender_name') or ''}\n"
        f"消息类型：{row.get('msg_type_name') or ''}\n"
        f"近期真人热聊信号：{human_chat_hint}{mm_hint}\n"
        f"当前消息：{(row.get('content') or '')[:600]}\n\n"
        f"该会话最近上下文（含当前消息）：\n" + "\n".join(ctx_lines)
    )

    is_p2p = str(row.get("chat_type") or "").strip().upper() in ("1", "P2P")
    if "decision" in (model or "").lower():
        return _call_decisions_api(
            base_url=base_url,
            api_key=api_key,
            model=model,
            timeout_secs=timeout_secs,
            user_prompt=user_prompt,
            media_parts=media_parts,
            is_p2p=is_p2p,
        )

    system_prompt = (
        "你是飞书消息总控的前置门控决策器。任务：判断一条新收到的飞书消息是否需要唤醒主 AI 助手处理。\n"
        "严格输出一行 JSON，不要任何额外解释：\n"
        '{"action":"WAKE"|"IGNORE","category":"work_issue|work_request|fyi_notice|banter|ack_or_thanks|offline_personal|system_noise","route_hint":"项目名或空","reason":"15字内中文理由"}\n\n'
        "判定标准：\n"
        "1. 选 WAKE 的情况（宁可误放行，绝不漏掉工作）：\n"
        "   - 任何技术报错、软件/平台故障、线上异常、需要排查或协助解决的工作问题；\n"
        "   - 任何包含报错截图/文件/日志附件的工作求助（IMAGE/FILE/POST 且非纯表情）；\n"
        "   - 群聊中明确 @我 提问、催办、要方案或请求排查；\n"
        "   - 需要我方回复或执行的明确工作任务、排期确认提问、权限/账号/部署/API/模型咨询，以及同事认真请教技术架构/工具配置/工程方案或催办 AI 跟进。\n"
        "2. 选 IGNORE 的情况：\n"
        "   - 群聊中的纯通知、知会、公告、排期公示、上线通告或单向进度同步（仅限群聊：如「当前排期预计为：1. XX 2. YY」「已上线，各位知悉」，即使@了多人，只要正文没有提问、没有报错求助、也没有要求我方立刻排查/回复/执行任务）；\n"
        "   - 纯表情、纯致谢/结单确认（如「谢谢」「谢谢啦」「得行啦」「好了」「收到」「OK」「现在好了哈哈哈哈」）；\n"
        "   - 明显闲聊、开玩笑、测试是不是机器人（如「9.11和9.8哪个大」「你用的什么模型」「哈哈哈哈哈」「牛逼」）；\n"
        "   - 官方系统通知/打卡/安全提醒卡片；\n"
        "   - 纯线下当面事务且不需要 AI 查代码/查系统（尤其是上下文里主人本人刚才已经亲自在回复聊天的私聊，如「我到会议室了」「对啊」「怎么样了」「中午吃啥」）。\n"
        f"可选业务项目参考：{', '.join(project_titles) if project_titles else '无'}。"
    )

    body = json.dumps(
        {
            "model": model,
            "temperature": 0,
            "max_tokens": 180,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        },
        ensure_ascii=False,
    ).encode("utf-8")

    url = base_url.rstrip("/") + "/chat/completions"
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
            "User-Agent": "larkx-decision-gate/1.0",
        },
        method="POST",
    )
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=timeout_secs) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
    elapsed_ms = int((time.monotonic() - t0) * 1000)

    data = json.loads(raw)
    msg = ((data.get("choices") or [{}])[0]).get("message") or {}
    content = msg.get("content") or ""
    parsed = _extract_json_obj(content)
    if not parsed or str(parsed.get("action") or "").upper() not in ("WAKE", "IGNORE"):
        return {
            "action": "WAKE",
            "category": "parse_fallback",
            "route_hint": "",
            "reason": f"gate_parse_fallback({elapsed_ms}ms)",
            "elapsed_ms": elapsed_ms,
        }
    parsed_action = str(parsed["action"]).upper()
    parsed_category = str(parsed.get("category") or "")
    parsed_reason = str(parsed.get("reason") or "")
    if parsed_action == "IGNORE" and parsed_category in {"work_issue", "work_request"}:
        parsed_action = "WAKE"
        parsed_reason = f"work_cat_wake:{parsed_category}({parsed_reason})"
    elif is_p2p and parsed_action == "IGNORE" and parsed_category == "fyi_notice":
        parsed_action = "WAKE"
        parsed_reason = f"p2p_fyi_wake:{parsed_category}({parsed_reason})"
    return {
        "action": parsed_action,
        "category": parsed_category,
        "route_hint": str(parsed.get("route_hint") or ""),
        "reason": parsed_reason,
        "elapsed_ms": elapsed_ms,
    }


def _collect_offline_direct_catchup_chats(cfg: Dict[str, Any]) -> Dict[str, str]:
    """Return {chat_id: label} for bound core direct-lane chats eligible for offline catch-up."""
    out: Dict[str, str] = {}
    bindings = cfg.get("chat_thread_bindings")
    if isinstance(bindings, dict):
        for cid, meta in bindings.items():
            cs = str(cid or "").strip()
            if cs:
                label = str((meta or {}).get("chat_name") or (meta or {}).get("thread_id") or cs) if isinstance(meta, dict) else cs
                out[cs] = label
    routes = cfg.get("direct_webhook_routes")
    if isinstance(routes, list):
        for rt in routes:
            if not isinstance(rt, dict) or not rt.get("enabled", True):
                continue
            rname = str(rt.get("chat_name") or rt.get("name") or "").strip()
            for cid in (rt.get("chat_ids") or []):
                cs = str(cid or "").strip()
                if cs and cs not in out:
                    out[cs] = rname or cs
    return out


def _has_subsequent_outgoing_reply(
    db_path: Path,
    chat_id: str,
    create_time_sec: int,
    *,
    root_id: str = "",
    chat_type: Any = None,
    bot_numeric_ids: Optional[Set[str]] = None,
) -> bool:
    """Return True if our account or bot already sent a newer message in the same chat/topic."""
    if not db_path or not Path(db_path).is_file() or not chat_id or create_time_sec <= 0:
        return False
    con = None
    try:
        con = sqlite3.connect(platform_compat.sqlite_ro_uri(Path(db_path)), uri=True, timeout=2.0)
        is_group = str(chat_type or "").upper() in ("2", "GROUP")
        ct_ms = create_time_sec * 1000
        bot_ids = [str(x).strip() for x in (bot_numeric_ids or set()) if str(x).strip()]
        sender_clause = "direction = 'out'"
        params: List[Any] = [chat_id]
        if bot_ids:
            placeholders = ",".join("?" for _ in bot_ids)
            sender_clause = f"(direction = 'out' OR sender_id IN ({placeholders}))"
            params.extend(bot_ids)
        time_clause = (
            "((create_time < 10000000000 AND create_time > ?) OR (create_time >= 10000000000 AND create_time > ?))"
        )
        params.extend([create_time_sec, ct_ms])
        sql = f"SELECT 1 FROM messages WHERE chat_id = ? AND {sender_clause} AND {time_clause}"
        if is_group and root_id:
            sql += " AND (root_id = ? OR msg_id = ?)"
            params.extend([root_id, root_id])
        sql += " LIMIT 1"
        row = con.execute(sql, params).fetchone()
        return row is not None
    except Exception:
        return False
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass


def evaluate_row(
    row: Any,
    db_path: Path,
    config_path: Optional[Path] = None,
    env_path: Optional[Path] = None,
    larkx_cfg: Any = None,
) -> Dict[str, Any]:
    """Return decision dict: {action: 'WAKE'|'IGNORE', layer: 'rule'|'llm'|'fail_open', ...}."""
    r = dict(row)
    cfg = _load_gate_config(config_path)
    gate_cfg = cfg.get("decision_gate") or {}
    log_path = Path(gate_cfg.get("log_file") or DEFAULT_LOG_PATH).expanduser()

    chat_id = str(r.get("chat_id") or "")
    chat_name = str(r.get("chat_name") or "").strip()
    sender_id = str(r.get("sender_id") or "").strip()
    sender_name = str(r.get("sender_name") or "").strip()
    msg_type_name = str(r.get("msg_type_name") or "").upper()
    content = str(r.get("content") or "").strip()
    bot_info = get_bot_identity(cfg)

    # Layer 1A-1: Strict anti-loop for bot's own messages
    if (sender_id and sender_id in bot_info["bot_numeric_ids"]) or (
        sender_name and sender_name in bot_info["bot_names"]
    ):
        dec = {
            "action": "IGNORE",
            "layer": "rule",
            "category": "bot_self_echo",
            "route_hint": "",
            "reason": "机器人自身消息防循环跳过",
        }
        _log_decision(log_path, r, dec)
        return dec

    # Layer 1A: Deterministic system bot / ignored chats
    sys_ids = {str(x) for x in (gate_cfg.get("system_ignore_chat_ids") or [])}
    sys_names = _collect_system_ignore_names(gate_cfg)
    if chat_id in sys_ids or chat_name in sys_names or sender_name in sys_names:
        dec = {
            "action": "IGNORE",
            "layer": "rule",
            "category": "system_noise",
            "route_hint": "",
            "reason": "系统通知机器人静默跳过",
        }
        _log_decision(log_path, r, dec)
        return dec

    # Layer 1A-0: Ignore old backfilled history rows (>1h old), EXCEPT bound core direct-lane chats
    # within the offline recovery catch-up window (default <=24h) when no subsequent reply exists.
    try:
        ct = int(r.get("create_time") or 0)
        if ct > 10_000_000_000:
            ct //= 1000
        listener_cfg = cfg.get("listener") if isinstance(cfg.get("listener"), dict) else {}
        catchup_cfg = (
            listener_cfg.get("offline_direct_catchup")
            if isinstance(listener_cfg.get("offline_direct_catchup"), dict)
            else {}
        )
        min_age_secs = max(60, int(catchup_cfg.get("min_age_secs") or 3600))
        age_secs = (time.time() - ct) if ct > 0 else 0.0
        if ct > 0 and age_secs > min_age_secs:
            catchup_enabled = bool(catchup_cfg.get("enabled", True))
            catchup_max_age = max(min_age_secs, int(catchup_cfg.get("max_age_secs") or 86400))
            direct_catchup_chats = _collect_offline_direct_catchup_chats(cfg) if catchup_enabled else {}
            if catchup_enabled and chat_id in direct_catchup_chats and age_secs <= catchup_max_age:
                skip_replied = bool(catchup_cfg.get("skip_if_already_replied", True))
                already_replied = (
                    _has_subsequent_outgoing_reply(
                        db_path,
                        chat_id,
                        ct,
                        root_id=str(r.get("root_id") or "").strip(),
                        chat_type=r.get("chat_type"),
                        bot_numeric_ids=bot_info["bot_numeric_ids"],
                    )
                    if skip_replied
                    else False
                )
                if not already_replied:
                    dec = {
                        "action": "WAKE",
                        "layer": "rule",
                        "category": "offline_direct_catchup",
                        "route_hint": direct_catchup_chats[chat_id],
                        "reason": "核心专线离线期间补录未读消息保护放行",
                        "offline_catchup": True,
                        "offline_age_secs": int(age_secs),
                    }
                    _log_decision(log_path, r, dec)
                    return dec
                dec = {
                    "action": "IGNORE",
                    "layer": "rule",
                    "category": "history_backfill",
                    "route_hint": "",
                    "reason": "历史回填消息静默跳过(后续已有回复)",
                }
                _log_decision(log_path, r, dec)
                return dec
            dec = {
                "action": "IGNORE",
                "layer": "rule",
                "category": "history_backfill",
                "route_hint": "",
                "reason": "历史回填消息静默跳过",
            }
            _log_decision(log_path, r, dec)
            return dec
    except Exception:
        pass

    # Layer 1B: Bound VIP threads always bypass LLM gate for 0ms latency
    bindings = cfg.get("chat_thread_bindings") or {}
    if chat_id in bindings:
        b = bindings[chat_id] or {}
        dec = {
            "action": "WAKE",
            "layer": "rule",
            "category": "bound_chat",
            "route_hint": str(b.get("chat_name") or b.get("thread_id") or ""),
            "reason": "已绑定专线直接放行",
        }
        _log_decision(log_path, r, dec)
        return dec

    # Layer 1B-2: Unsupported-version placeholder messages MUST NEVER be sent to the LLM gate
    # (which misclassifies English/Chinese downgrade placeholders as ack_or_thanks) — always WAKE.
    if is_unsupported_placeholder(content):
        dec = {
            "action": "WAKE",
            "layer": "rule",
            "category": "unsupported_message_fallback",
            "route_hint": "",
            "reason": "检测到不支持查看占位消息，跳过LLM门控直接放行防误杀",
        }
        _log_decision(log_path, r, dec)
        return dec

    # Layer 1C: Pure emoji text message -> IGNORE
    if msg_type_name == "TEXT" and EMOJI_ONLY_RE.match(content):
        dec = {
            "action": "IGNORE",
            "layer": "rule",
            "category": "ack_or_thanks",
            "route_hint": "",
            "reason": "纯表情消息静默跳过",
        }
        _log_decision(log_path, r, dec)
        return dec

    # Layer 1D: Explicit inbound `@BotName`, `@OwnerName ai ...` / `ai, ...` (including POST image/video captions)
    # or non-ack follow-up inside an AI/bot-replied topic
    clean_content = _POST_TAG_RE.sub(" ", content).strip()
    has_media_payload = (
        msg_type_name in MEDIA_TYPES
        or (msg_type_name == "POST" and any(tag in content for tag in POST_MEDIA_TAGS))
    )
    listener_mentions = [str(x) for x in ((cfg.get("listener") or {}).get("mention_names") or []) if x]
    allowed_topic_mentions = list(dict.fromkeys([*listener_mentions, *bot_info["bot_mention_names"]]))
    mention_info = identity_policy.classify_mentions(
        content,
        listener_mentions,
        bot_info["bot_mention_names"],
        cfg=cfg,
    )
    is_explicit_owner_mention = bool(mention_info["has_owner_mention"])
    is_explicit_bot_mention = (
        chat_id not in bot_info["bot_route_chat_ids"]
        and bool(mention_info["has_bot_mention"])
    )

    if (
        mention_info["mention_target"] == "both"
        and mention_info["preferred_identity"] == "user"
        and not _SHORT_ACK_RE.match(clean_content)
        and not _BOT_PROBE_RE.search(clean_content)
    ):
        if clean_content or has_media_payload:
            dec = {
                "action": "WAKE",
                "layer": "rule",
                "category": "inbound_owner_priority_mention",
                "route_hint": "",
                "mention_target": "both",
                "preferred_identity": "user",
                "reason": "同时@本人与机器人，按优先级走个人审批通道",
            }
            _log_decision(log_path, r, dec)
            return dec

    if is_explicit_bot_mention and not _SHORT_ACK_RE.match(clean_content) and not _BOT_PROBE_RE.search(clean_content):
        if clean_content or has_media_payload:
            dec = {
                "action": "WAKE",
                "layer": "rule",
                "category": "inbound_bot_summon",
                "route_hint": "",
                "mention_target": mention_info["mention_target"],
                "preferred_identity": "bot",
                "reason": "明确@机器人提问放行",
            }
            _log_decision(log_path, r, dec)
            return dec

    if clean_content and not _SHORT_ACK_RE.match(clean_content) and not _BOT_PROBE_RE.search(clean_content):
        if _matches_inbound_ai_summon(clean_content, listener_mentions, bot_info["bot_mention_names"]):
            dec = {
                "action": "WAKE",
                "layer": "rule",
                "category": "inbound_ai_summon",
                "route_hint": "",
                "reason": "明确点名AI提问放行",
            }
            _log_decision(log_path, r, dec)
            return dec

    topic_info = is_ai_or_bot_active_topic(db_path, r, cfg=cfg)
    if topic_info.get("active"):
        if not has_media_payload and clean_content and _SHORT_ACK_RE.match(clean_content) and not is_explicit_bot_mention and not is_explicit_owner_mention:
            dec = {
                "action": "IGNORE",
                "layer": "rule",
                "category": "ack_or_thanks",
                "route_hint": "",
                "reason": "AI话题内纯致谢/简短确认静默跳过",
            }
            _log_decision(log_path, r, dec)
            return dec
        if (clean_content or has_media_payload) and not _BOT_PROBE_RE.search(clean_content):
            if not is_addressed_to_other_human(content, allowed_topic_mentions):
                dec = {
                    "action": "WAKE",
                    "layer": "rule",
                    "category": "ai_topic_followup",
                    "route_hint": "",
                    "reason": f"AI/机器人回复话题内追问放行({topic_info.get('source', '')})",
                }
                _log_decision(log_path, r, dec)
                return dec

    # Layer 1E: P2P inbound image/video/file/audio attachments (excluding stickers & bot probes)
    # When multimodal gating is enabled, P2P AUDIO/IMAGE/MEDIA/POST(inline-image-only) flow into
    # Layer 2 so Gemini Decisions inspects the actual media; regular FILE attachments (logs/docs/
    # audio stems) and POST with [文件]/[视频] still WAKE at Layer 1E for 0ms safety.
    mm_cfg = _get_multimodal_cfg(gate_cfg)
    mm_target = _classify_multimodal_target(r, mm_cfg) if mm_cfg.get("enabled") else ""

    raw_chat_type = str(r.get("chat_type") or "").strip().upper()
    is_p2p_chat = raw_chat_type in ("1", "P2P")
    is_group_chat = raw_chat_type in ("2", "3", "GROUP", "TOPIC")
    is_post_msg = msg_type_name == "POST" or str(r.get("msg_type") or "") == "2"
    is_audio_msg = msg_type_name == "AUDIO" or str(r.get("msg_type") or "") == "7"
    is_file_msg = msg_type_name == "FILE" or str(r.get("msg_type") or "") == "3"
    has_work_media = (
        msg_type_name in P2P_WORK_MEDIA_TYPES
        or (is_post_msg and any(tag in content for tag in POST_MEDIA_TAGS))
    )
    media_type_label = msg_type_name or ("POST" if is_post_msg else "")

    p2p_handled_by_multimodal = bool(
        mm_cfg.get("enabled")
        and mm_cfg.get("gate_p2p_media_with_multimodal")
        and (
            (not is_file_msg and mm_target in ("image", "video", "audio"))
            or (is_file_msg and mm_target == "pdf")
        )
    )
    if is_p2p_chat and is_audio_msg and not p2p_handled_by_multimodal:
        dec = {
            "action": "WAKE",
            "layer": "rule",
            "category": "p2p_audio_fallback",
            "route_hint": "",
            "reason": "私聊语音消息(未启用多模态门控)直接放行防盲猜",
        }
        _log_decision(log_path, r, dec)
        return dec

    if is_p2p_chat and has_work_media and not _BOT_PROBE_RE.search(clean_content) and not p2p_handled_by_multimodal:
        dec = {
            "action": "WAKE",
            "layer": "rule",
            "category": "p2p_media_attachment",
            "route_hint": "",
            "reason": f"私聊含图片/视频/文件附件直接放行({media_type_label})",
        }
        _log_decision(log_path, r, dec)
        return dec

    # Layer 1E-2: Group explicit @owner rich-text/media attachments (excluding pure short acks & bot probes)
    # Kept as 0ms Layer 1 WAKE by default (can optionally route into multimodal via config).
    group_handled_by_multimodal = bool(
        mm_cfg.get("enabled")
        and mm_cfg.get("gate_group_mention_media_with_multimodal")
        and (
            (not is_file_msg and mm_target in ("image", "video", "audio"))
            or (is_file_msg and mm_target == "pdf")
        )
    )
    if (
        is_group_chat
        and is_explicit_owner_mention
        and has_work_media
        and not _SHORT_ACK_RE.match(clean_content)
        and not _BOT_PROBE_RE.search(clean_content)
        and not group_handled_by_multimodal
    ):
        dec = {
            "action": "WAKE",
            "layer": "rule",
            "category": "group_mention_media",
            "route_hint": "",
            "reason": f"群聊@我含图片/视频/文件附件直接放行({media_type_label})",
        }
        _log_decision(log_path, r, dec)
        return dec

    # Layer 2: LLM decision model (OpenAI-compatible /chat/completions or /decisions API)
    if not gate_cfg.get("enabled", True):
        dec = {
            "action": "WAKE",
            "layer": "gate_disabled",
            "category": "disabled",
            "route_hint": "",
            "reason": "decision_gate.enabled=false，跳过LLM门控直接放行",
        }
        _log_decision(log_path, r, dec)
        return dec

    resolved_env = env_path or Path(gate_cfg.get("env_file") or DEFAULT_ENV_PATH).expanduser()
    env_vals = _load_env_file(resolved_env)
    api_key = (
        os.environ.get("GATE_API_KEY")
        or env_vals.get("GATE_API_KEY")
        or os.environ.get("OPENAI_API_KEY")
        or env_vals.get("OPENAI_API_KEY")
        or ""
    )
    base_url = (
        os.environ.get("GATE_BASE_URL")
        or env_vals.get("GATE_BASE_URL")
        or os.environ.get("OPENAI_BASE_URL")
        or env_vals.get("OPENAI_BASE_URL")
        or gate_cfg.get("base_url")
        or DEFAULT_BASE_URL
    )
    model = (
        os.environ.get("GATE_MODEL")
        or env_vals.get("GATE_MODEL")
        or gate_cfg.get("model")
        or DEFAULT_MODEL
    )
    timeout_secs = float(gate_cfg.get("timeout_secs") or DEFAULT_TIMEOUT_SECS)

    if not api_key:
        _warn_missing_gate_api_key(resolved_env)
        dec = {
            "action": "WAKE",
            "layer": "fail_open",
            "category": "no_api_key",
            "route_hint": "",
            "reason": "未配置门控Key，fail-open放行",
            "config_warning": f"missing GATE_API_KEY/OPENAI_API_KEY in env or {resolved_env}",
        }
        _log_decision(log_path, r, dec)
        return dec

    media_parts: Optional[List[Dict[str, Any]]] = None
    mm_meta: Optional[Dict[str, Any]] = None
    if mm_cfg.get("enabled") and mm_target:
        if "decision" not in (model or "").lower():
            dec = {
                "action": "WAKE",
                "layer": "fail_open",
                "category": f"multimodal_fallback_{mm_target}",
                "route_hint": "",
                "reason": f"多模态({mm_target})兜底放行:非decisions模型",
            }
            _log_decision(log_path, r, dec)
            return dec

        parts, mm_meta = _prepare_multimodal_parts(
            row=r,
            db_path=db_path,
            target_modality=mm_target,
            mm_cfg=mm_cfg,
            larkx_cfg=larkx_cfg,
        )
        if not parts:
            # Never blind-guess on placeholder media text when download/transcode fails or exceeds limits.
            dec = {
                "action": "WAKE",
                "layer": "fail_open",
                "category": f"multimodal_fallback_{mm_target}",
                "route_hint": "",
                "reason": f"多模态({mm_target})兜底放行:{mm_meta.get('reason', 'prep_failed')}",
                "multimodal": mm_meta,
            }
            _log_decision(log_path, r, dec)
            return dec
        media_parts = parts

    context_msgs = _fetch_recent_context(db_path, chat_id, int(r.get("id") or 0), limit=5)
    project_titles = [str(p.get("title") or "") for p in (cfg.get("project_routes") or []) if p.get("title")]

    candidate_models = _get_candidate_models(str(model), gate_cfg, env_vals)
    cb_secs = float(gate_cfg.get("circuit_breaker_secs") or DEFAULT_CIRCUIT_BREAKER_SECS)
    total_budget_secs = float(gate_cfg.get("total_budget_secs") or (20.0 if media_parts else 14.0))
    loop_t0 = time.monotonic()
    last_err: Optional[Exception] = None
    tried_models: List[str] = []
    call_kwargs: Dict[str, Any] = {}
    if media_parts:
        call_kwargs["media_parts"] = media_parts

    for cand_model in candidate_models:
        remaining_budget = total_budget_secs - (time.monotonic() - loop_t0)
        if tried_models and remaining_budget <= 1.0:
            last_err = TimeoutError(f"gate_total_budget_exhausted({total_budget_secs}s)")
            break
        eff_timeout = min(timeout_secs, max(2.0, remaining_budget))
        tried_models.append(cand_model)
        try:
            llm_res = _call_decision_model(
                base_url=base_url,
                api_key=api_key,
                model=cand_model,
                timeout_secs=eff_timeout,
                row=r,
                context_msgs=context_msgs,
                project_titles=project_titles,
                **call_kwargs,
            )
            _reset_model_circuit(cand_model)
            llm_res["layer"] = "llm"
            llm_res["model"] = cand_model
            if cand_model != str(model):
                llm_res["failover_from"] = str(model)
                llm_res["reason"] = f"[failover:{cand_model}]{llm_res.get('reason') or ''}"
            if mm_meta is not None:
                llm_res["multimodal"] = mm_meta
            _log_decision(log_path, r, llm_res)
            return llm_res
        except (urllib.error.URLError, TimeoutError, Exception) as e:
            last_err = e
            if _is_circuit_tripping_error(e):
                _trip_model_circuit(cand_model, cooldown_secs=cb_secs)
            continue

    if not candidate_models and last_err is None:
        err_name = "AllModelsCircuitOpen"
    else:
        err_name = type(last_err).__name__ if last_err is not None else "UnknownError"
    is_p2p_row = str(r.get("chat_type") or "").strip().upper() in ("1", "P2P")
    has_at_mention = "@" in content or bool(r.get("mentioned_me")) or bool(r.get("is_mention"))
    group_degraded_filter = bool(gate_cfg.get("degraded_group_noise_filter", True))
    if (
        group_degraded_filter
        and not is_p2p_row
        and not has_at_mention
        and not media_parts
        and not _GROUP_DEGRADED_WORK_HINT_RE.search(content)
    ):
        dec = {
            "action": "IGNORE",
            "layer": "fail_open",
            "category": "fail_open_group_noise_suppressed",
            "route_hint": "",
            "tried_models": tried_models,
            "reason": f"门控全通道异常({err_name})，非@群聊无故障词降级静默",
        }
    else:
        dec = {
            "action": "WAKE",
            "layer": "fail_open",
            "category": "llm_error",
            "route_hint": "",
            "tried_models": tried_models,
            "reason": f"门控异常fail-open:{err_name}",
        }
    if mm_meta is not None:
        dec["multimodal"] = mm_meta
    _log_decision(log_path, r, dec)
    return dec


def _log_decision(log_path: Path, row: Dict[str, Any], dec: Dict[str, Any]) -> None:
    _append_log(
        log_path,
        {
            "ts": datetime.now().isoformat(timespec="seconds"),
            "id": row.get("id"),
            "msg_id": row.get("msg_id"),
            "chat_id": row.get("chat_id"),
            "action": dec.get("action"),
            "layer": dec.get("layer"),
            "category": dec.get("category"),
            "elapsed_ms": dec.get("elapsed_ms"),
        },
    )


DEFAULT_REACTION_STRONG_EMOJIS: Set[str] = {
    "QUESTION",
    "CONFUSED",
    "CROSS",
    "CROSSMARK",
    "NO",
    "DENY",
    "ERROR",
    "WARN",
    "SOS",
    "URGENT",
}

DEFAULT_REACTION_OWNER_APPROVAL_EMOJIS: Set[str] = {
    "DONE",
    "OK",
    "THUMBSUP",
    "YES",
    "APPROVE",
    "CHECK",
    "CHECKMARK",
    "CROSS",
    "CROSSMARK",
    "NO",
    "DENY",
    "QUESTION",
    "CONFUSED",
    "SOS",
    "URGENT",
}

DEFAULT_REACTION_CONFIRM_EMOJIS: Set[str] = {
    "OK",
    "DONE",
    "THUMBSUP",
    "YES",
    "APPROVE",
    "CHECK",
    "CHECKMARK",
    "GET",
    "RECEIVED",
    "ROGER",
    "ONIT",
    "JIAYI",
    "PLUSONE",
}

DEFAULT_REACTION_OWNER_COLLEAGUE_EXTRA_EMOJIS: Set[str] = {
    "CLAP",
    "APPLAUSE",
    "GET",
    "ONIT",
    "RECEIVED",
    "ROGER",
}

DEFAULT_REACTION_WEAK_EMOJIS: Set[str] = {
    "GET",
    "YES",
    "OK",
    "DONE",
    "THUMBSUP",
    "JIAYI",
    "PLUSONE",
    "ONIT",
    "CHECK",
    "CHECKMARK",
    "APPROVE",
    "RECEIVED",
    "ROGER",
    "SMILE",
    "LAUGH",
    "CHUCKLE",
    "LOL",
    "HAHA",
    "HEART",
    "CLAP",
    "APPLAUSE",
    "ROSE",
    "FIRE",
    "PARTY",
    "MUSCLE",
    "THANKS",
    "BLUSH",
    "WINK",
    "COOL",
    "SMIRK",
    "TUSHE",
    "FINGERHEART",
}


def get_reaction_watch_config(cfg: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    raw = (cfg or {}).get("reaction_watch") if isinstance(cfg, dict) else None
    raw = raw if isinstance(raw, dict) else {}
    raw_strong = raw.get("strong_emojis")
    strong_src = raw_strong if isinstance(raw_strong, list) else DEFAULT_REACTION_STRONG_EMOJIS
    strong = {
        str(x).strip().upper()
        for x in strong_src
        if str(x).strip()
    }
    raw_owner = raw.get("owner_approval_emojis")
    owner_src = raw_owner if isinstance(raw_owner, list) else DEFAULT_REACTION_OWNER_APPROVAL_EMOJIS
    owner_approval = {
        str(x).strip().upper()
        for x in owner_src
        if str(x).strip()
    }
    raw_weak = raw.get("weak_emojis")
    weak_src = raw_weak if isinstance(raw_weak, list) else DEFAULT_REACTION_WEAK_EMOJIS
    weak = {
        str(x).strip().upper()
        for x in weak_src
        if str(x).strip()
    }
    fb_raw = raw.get("fallback_poll") if isinstance(raw.get("fallback_poll"), dict) else {}
    llm_raw = raw.get("llm_confirm_gate") if isinstance(raw.get("llm_confirm_gate"), dict) else {}
    raw_confirm = llm_raw.get("confirm_emojis")
    confirm_src = raw_confirm if isinstance(raw_confirm, list) else DEFAULT_REACTION_CONFIRM_EMOJIS
    confirm_emojis = {
        str(x).strip().upper()
        for x in confirm_src
        if str(x).strip()
    }
    raw_owner_colleague = raw.get("owner_colleague_emojis")
    if isinstance(raw_owner_colleague, list):
        owner_colleague_emojis = {
            str(x).strip().upper()
            for x in raw_owner_colleague
            if str(x).strip()
        }
    else:
        owner_colleague_emojis = (
            owner_approval
            | strong
            | confirm_emojis
            | DEFAULT_REACTION_OWNER_COLLEAGUE_EXTRA_EMOJIS
        )
    return {
        "enabled": bool(raw.get("enabled", True)),
        "strong_emojis": strong,
        "owner_approval_emojis": owner_approval,
        "owner_colleague_emojis": owner_colleague_emojis,
        "weak_emojis": weak,
        "notify_on_remove": bool(raw.get("notify_on_remove", False)),
        "owner_bot_dm_approvals_enabled": bool(raw.get("owner_bot_dm_approvals_enabled", True)),
        "owner_colleague_reactions_enabled": bool(raw.get("owner_colleague_reactions_enabled", True)),
        "group_only_on_our_messages_or_active_topics": bool(
            raw.get("group_only_on_our_messages_or_active_topics", True)
        ),
        "max_event_age_secs": max(60, int(raw.get("max_event_age_secs") or 3600)),
        "fallback_poll": {
            "enabled": bool(fb_raw.get("enabled", True)),
            "interval_secs": max(30.0, float(fb_raw.get("interval_secs") or 90.0)),
            "lookback_secs": max(300, int(fb_raw.get("lookback_secs") or 86400)),
            "max_messages_per_run": max(1, min(100, int(fb_raw.get("max_messages_per_run") or 30))),
            "error_backoff_max_secs": max(60.0, float(fb_raw.get("error_backoff_max_secs") or 600.0)),
        },
        "llm_confirm_gate": {
            "enabled": bool(llm_raw.get("enabled", False)),
            "confirm_emojis": confirm_emojis,
            "min_confidence": max(0.0, min(1.0, float(llm_raw.get("min_confidence", 0.65)))),
            "timeout_secs": max(2.0, min(30.0, float(llm_raw.get("timeout_secs", 10.0)))),
            "context_limit": max(0, min(10, int(llm_raw.get("context_limit", 4)))),
        },
    }


def _call_reaction_decision_model(
    base_url: str,
    api_key: str,
    model: str,
    timeout_secs: float,
    row: Dict[str, Any],
    context_msgs: List[Dict[str, str]],
    *,
    min_confidence: float = 0.65,
) -> Dict[str, Any]:
    """Use the fast decision model to judge whether a colleague's confirmation emoji
    (OK/DONE/THUMBSUP/...) requires waking the AI to proceed or clarify, versus being
    a passive ack/read receipt.
    """
    ctype_label = {1: "P2P私聊", 2: "群聊", 3: "话题群"}.get(int(row.get("chat_type") or 0), "未知会话")
    target_content = str(row.get("target_content") or "").strip()[:1000]
    ctx_lines = [
        f"- [{c['time']}] {c['sender']}({c['dir']},{c['type']}): {c['content']}"
        for c in (context_msgs or [])
    ]
    ctx_block = ("\n\n该会话近期上下文：\n" + "\n".join(ctx_lines)) if ctx_lines else ""
    user_prompt = (
        f"事件类型：飞书消息表情回应（Reaction）\n"
        f"会话类型：{ctype_label}\n"
        f"会话名称：{row.get('chat_name') or row.get('chat_id') or ''}\n"
        f"回应人（同事）：{row.get('operator_name') or row.get('operator_id') or ''}\n"
        f"贴上的表情：{row.get('emoji_type') or ''}\n"
        f"被回应的我方原消息：\n{target_content or '(无正文)'}"
        f"{ctx_block}"
    )

    action_instructions = (
        "你是飞书消息总控的表情回应(Reaction)门控决策器。"
        "当同事对我方（主人/AI助手）发出的消息贴了确认类表情（如 OK / 点赞 / 勾选 / DONE / YES / 收到）时，"
        "请结合原消息内容与近期对话上下文，判断这个表情是否意味着『需要唤醒 AI 继续推进后续流程，或原问题存在二选一/待明确事项需要跟进』（WAKE），"
        "还是仅仅表示『知道了/已阅/感谢/对话自然结束，不需要 AI 再回复或执行任何动作』（IGNORE）。"
    )
    wake_criteria = (
        "我方原消息正在等待对方确认/拍板/审批/验收，对方点 OK/点赞/勾选 表示同意或验收通过，后续还有明确的下一步动作需要我方继续推进（如发版、合入代码、关单、执行脚本、通知他人）；"
        "或者我方原消息提出了需要明确答复的二选一/多选一/具体参数确认问题，对方只点了一个 OK/点赞 导致语义不明确，需要我方追问澄清才能继续推进"
    )
    ignore_criteria = (
        "我方原消息是操作教程、答疑解答、进度播报、上线通告、资料分享、排查结论或已完成事项的汇报，并没有在等对方确认后继续执行下一步，对方点 OK/点赞/收到 只是礼貌已阅、致谢或对话自然结束；"
        "或者我方只是给对方布置了由对方去做的任务，对方点 OK/OnIt/收到 表示对方接单去做了，当前不需要我方立刻回复或再操作"
    )

    if "decision" in (model or "").lower():
        body = json.dumps(
            {
                "model": model,
                "input": user_prompt,
                "questions": {
                    "action": {
                        "type": "choice",
                        "instructions": action_instructions,
                        "criteria": {
                            "WAKE": wake_criteria,
                            "IGNORE": ignore_criteria,
                        },
                    },
                    "category": {
                        "type": "choice",
                        "instructions": "对同事贴上该确认类表情的业务意图进行分类。",
                        "criteria": {
                            "confirm_to_proceed": "我方原消息在等对方确认/验收/答复以便继续推进下一步，对方贴此表情（含明确同意或二选一需追问澄清）需要唤醒 AI 继续推进",
                            "passive_ack": "我方原消息是答疑/教程/播报/结论或布置给对方的任务，对方贴此表情仅表示知道了/已阅/收到/致谢，无需 AI 动作",
                        },
                    },
                },
            },
            ensure_ascii=False,
        ).encode("utf-8")
        url = base_url.rstrip("/") + "/decisions"
        req = urllib.request.Request(
            url,
            data=body,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {api_key}",
                "User-Agent": "larkx-decision-gate/1.0",
            },
            method="POST",
        )
        attempt_timeout = min(float(timeout_secs), 8.0)
        t0 = time.monotonic()
        last_err: Optional[Exception] = None
        raw = ""
        for attempt in range(2):
            try:
                with urllib.request.urlopen(req, timeout=attempt_timeout) as resp:
                    raw = resp.read().decode("utf-8", errors="replace")
                last_err = None
                break
            except (urllib.error.URLError, TimeoutError) as e:
                last_err = e
                if attempt == 0:
                    continue
                raise
        if last_err is not None:
            raise last_err
        elapsed_ms = int((time.monotonic() - t0) * 1000)
        data = json.loads(raw)
        answers = data.get("answers") or {}
        action_ans = answers.get("action") or {}
        cat_ans = answers.get("category") or {}
        action = str(action_ans.get("choice") or "").upper()
        category = str(cat_ans.get("choice") or "")
        conf_raw = action_ans.get("confidence")
        confidence = float(conf_raw) if conf_raw is not None else None
        conf_str = f"{confidence:.2f}" if confidence is not None else "n/a"

        if action != "WAKE":
            return {
                "action": "IGNORE",
                "category": "reaction_llm_passive_ack",
                "confidence": confidence,
                "reason": f"reaction_decisions:{category or 'IGNORE'}({conf_str},{elapsed_ms}ms)",
                "elapsed_ms": elapsed_ms,
            }
        if category == "passive_ack":
            return {
                "action": "IGNORE",
                "category": "reaction_llm_passive_ack",
                "confidence": confidence,
                "reason": f"reaction_decisions_cat_ignore:{category}({conf_str},{elapsed_ms}ms)",
                "elapsed_ms": elapsed_ms,
            }
        if confidence is not None and confidence < float(min_confidence):
            return {
                "action": "IGNORE",
                "category": "reaction_llm_low_conf_ignore",
                "confidence": confidence,
                "reason": f"reaction_decisions_low_conf_ignore({conf_str}<{min_confidence:.2f},{elapsed_ms}ms)",
                "elapsed_ms": elapsed_ms,
            }
        return {
            "action": "WAKE",
            "category": category or "confirm_to_proceed",
            "confidence": confidence,
            "reason": f"reaction_decisions:{category or 'confirm_to_proceed'}({conf_str},{elapsed_ms}ms)",
            "elapsed_ms": elapsed_ms,
        }

    # Fallback for standard chat/completions models
    system_prompt = (
        f"{action_instructions}\n"
        '严格输出一行 JSON：{"action":"WAKE"|"IGNORE","category":"confirm_to_proceed|passive_ack","reason":"15字内中文理由"}\n'
        f"WAKE 标准：{wake_criteria}\n"
        f"IGNORE 标准：{ignore_criteria}"
    )
    body = json.dumps(
        {
            "model": model,
            "temperature": 0,
            "max_tokens": 120,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        },
        ensure_ascii=False,
    ).encode("utf-8")
    url = base_url.rstrip("/") + "/chat/completions"
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
            "User-Agent": "larkx-decision-gate/1.0",
        },
        method="POST",
    )
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=timeout_secs) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
    elapsed_ms = int((time.monotonic() - t0) * 1000)
    data = json.loads(raw)
    msg = ((data.get("choices") or [{}])[0]).get("message") or {}
    parsed = _extract_json_obj(msg.get("content") or "")
    if not parsed or str(parsed.get("action") or "").upper() != "WAKE" or str(parsed.get("category") or "") == "passive_ack":
        return {
            "action": "IGNORE",
            "category": "reaction_llm_passive_ack",
            "reason": f"reaction_chat:{(parsed or {}).get('reason') or 'passive_ack'}({elapsed_ms}ms)",
            "elapsed_ms": elapsed_ms,
        }
    return {
        "action": "WAKE",
        "category": str(parsed.get("category") or "confirm_to_proceed"),
        "reason": f"reaction_chat:{parsed.get('reason') or 'confirm_to_proceed'}({elapsed_ms}ms)",
        "elapsed_ms": elapsed_ms,
    }


def _collect_owner_reaction_monitored_chats(cfg_dict: Dict[str, Any]) -> Set[str]:
    """Collect chat_ids of dedicated/monitored direct lanes for high-SNR owner colleague reactions."""
    chats: Set[str] = set()
    for key in ("direct_webhook_routes", "direct_lanes", "route_rules"):
        routes = cfg_dict.get(key)
        if isinstance(routes, list):
            for r in routes:
                if not isinstance(r, dict) or not r.get("enabled", True):
                    continue
                for cid in (r.get("chat_ids") or []):
                    cs = str(cid).strip()
                    if cs:
                        chats.add(cs)
                single_cid = str(r.get("chat_id") or "").strip()
                if single_cid:
                    chats.add(single_cid)
        elif isinstance(routes, dict):
            for r in routes.values():
                if isinstance(r, dict) and r.get("enabled", True):
                    for cid in (r.get("chat_ids") or []):
                        cs = str(cid).strip()
                        if cs:
                            chats.add(cs)
                    single_cid = str(r.get("chat_id") or "").strip()
                    if single_cid:
                        chats.add(single_cid)
    static_chats = cfg_dict.get("chat_thread_bindings")
    if isinstance(static_chats, dict):
        for cid in static_chats.keys():
            cs = str(cid).strip()
            if cs:
                chats.add(cs)
    listener = cfg_dict.get("listener") if isinstance(cfg_dict.get("listener"), dict) else {}
    for cid in (listener.get("always_watch_chat_ids") or []):
        cs = str(cid).strip()
        if cs:
            chats.add(cs)
    rw_raw = cfg_dict.get("reaction_watch") if isinstance(cfg_dict.get("reaction_watch"), dict) else {}
    for cid in (rw_raw.get("owner_watch_chat_ids") or []):
        cs = str(cid).strip()
        if cs:
            chats.add(cs)
    return chats


def _collect_owner_mention_names(cfg_dict: Dict[str, Any], op_name: str = "") -> List[str]:
    names: List[str] = []

    def _add(val: Any) -> None:
        s = str(val or "").strip()
        if s and s not in ("我", "YourName") and not s.isdigit() and s not in names:
            names.append(s)

    listener = cfg_dict.get("listener") if isinstance(cfg_dict.get("listener"), dict) else {}
    for nm in (listener.get("mention_names") or []):
        _add(nm)
    _add(listener.get("owner_name"))
    rw_raw = cfg_dict.get("reaction_watch") if isinstance(cfg_dict.get("reaction_watch"), dict) else {}
    for nm in (rw_raw.get("owner_mention_names") or []):
        _add(nm)
    dg_raw = cfg_dict.get("decision_gate") if isinstance(cfg_dict.get("decision_gate"), dict) else {}
    for nm in (dg_raw.get("owner_mention_names") or []):
        _add(nm)
    _add(op_name)
    return names


def evaluate_reaction_row(
    row: Any,
    db_path: Path,
    *,
    config_path: Optional[Path] = None,
    env_path: Optional[Path] = None,
    cfg: Optional[Dict[str, Any]] = None,
    my_uid: str = "",
    ai_sent_ids: Optional[Set[str]] = None,
    bindings_file: Optional[Path] = None,
    now_ts: Optional[float] = None,
) -> Dict[str, Any]:
    """Two-layer filter for message_reactions events (Layer-1 0ms rules + optional Layer-2
    decision model for colleague confirmation emojis such as OK/DONE/THUMBSUP on our messages).
    """
    r = dict(row) if not isinstance(row, dict) else dict(row)
    cfg_dict = cfg if isinstance(cfg, dict) else (_load_gate_config(config_path) if config_path else {})
    rw_cfg = get_reaction_watch_config(cfg_dict)
    gate_cfg = cfg_dict.get("decision_gate") if isinstance(cfg_dict.get("decision_gate"), dict) else {}
    log_path = Path(str(gate_cfg.get("log_file") or DEFAULT_LOG_PATH)).expanduser()

    def _finish(dec: Dict[str, Any]) -> Dict[str, Any]:
        _log_decision(
            log_path,
            {
                "id": f"react:{r.get('id')}",
                "msg_id": r.get("msg_id"),
                "chat_id": r.get("chat_id"),
                "chat_name": r.get("chat_name"),
                "sender_name": r.get("operator_name") or r.get("operator_id"),
                "content": f"[REACTION:{r.get('action')}:{r.get('emoji_type')}] {str(r.get('target_content') or '')[:60]}",
            },
            dec,
        )
        return dec

    if not rw_cfg["enabled"]:
        return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_disabled", "route_hint": "", "reason": "表情监听开关关闭"})

    action = str(r.get("action") or "add").strip().lower()
    if action != "add" and not rw_cfg["notify_on_remove"]:
        return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_remove", "route_hint": "", "reason": "忽略表情撤回事件"})

    now = float(now_ts if now_ts is not None else time.time())
    action_time = int(r.get("action_time") or 0)
    if action_time > 10_000_000_000:
        action_time //= 1000
    if action_time > 0 and (now - action_time) > rw_cfg["max_event_age_secs"]:
        return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_stale", "route_hint": "", "reason": f"历史表情超时({int(now - action_time)}s)"})

    emoji_raw = str(r.get("emoji_type") or "").strip()
    emoji_up = emoji_raw.upper()
    if not emoji_up:
        return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_empty", "route_hint": "", "reason": "空表情类型"})

    chat_id = str(r.get("chat_id") or "").strip()
    chat_name = str(r.get("chat_name") or "").strip()
    chat_type = int(r.get("chat_type") or 0)
    op_id = str(r.get("operator_id") or "").strip()
    op_name = str(r.get("operator_name") or "").strip()
    msg_id = str(r.get("msg_id") or "").strip()
    target_dir = str(r.get("target_direction") or "").strip().lower()
    target_sender_id = str(r.get("target_sender_id") or "").strip()
    target_sender_name = str(r.get("target_sender_name") or "").strip()

    bot_info = get_bot_identity(cfg_dict)
    bot_ids = bot_info["bot_numeric_ids"]
    bot_names = bot_info["bot_names"]
    bot_route_chats = bot_info["bot_route_chat_ids"]
    sent_ids = ai_sent_ids if ai_sent_ids is not None else _load_ai_sent_ids()

    dm_cfg = cfg_dict.get("owner_bot_dm") if isinstance(cfg_dict.get("owner_bot_dm"), dict) else {}
    owner_dm_chats: Set[str] = set()
    for x in (dm_cfg.get("chat_ids") or []):
        if str(x).strip():
            owner_dm_chats.add(str(x).strip())

    # Ignore reactions added by our own bot (anti-loop)
    if (op_id and op_id in bot_ids) or (op_name and op_name in bot_names):
        return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_bot_self", "route_hint": "", "reason": "忽略机器人自身表情"})

    # Ignore system notification chats
    sys_ids = {str(x) for x in (gate_cfg.get("system_ignore_chat_ids") or []) if str(x).strip()}
    sys_names = _collect_system_ignore_names(gate_cfg)
    if (chat_id and chat_id in sys_ids) or (chat_name and chat_name in sys_names):
        return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_system_chat", "route_hint": "", "reason": f"系统通知会话({chat_name or chat_id})"})

    # Ignore dedicated bot_group_routes to prevent cross-lane duplication
    if chat_id and chat_id in bot_route_chats:
        return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_bot_route_excluded", "route_hint": "", "reason": "独立机器人专线群由专线自行处理"})

    llm_cfg = rw_cfg["llm_confirm_gate"]
    is_strong = emoji_up in rw_cfg["strong_emojis"]
    is_owner_approval = emoji_up in rw_cfg["owner_approval_emojis"]
    is_weak = emoji_up in rw_cfg["weak_emojis"]
    is_confirm_llm_candidate = bool(llm_cfg["enabled"] and (emoji_up in llm_cfg["confirm_emojis"]))
    is_owner = bool(my_uid and op_id == str(my_uid))
    target_is_bot_msg = bool(
        (target_sender_id and target_sender_id in bot_ids)
        or (target_sender_name and target_sender_name in bot_names)
    )
    target_is_our_msg = bool(
        target_dir == "out"
        or (my_uid and target_sender_id == str(my_uid))
        or (msg_id and msg_id in sent_ids)
        or target_is_bot_msg
    )

    def _is_reaction_in_active_topic() -> bool:
        eff_topic_root = str(r.get("root_id") or r.get("anchor") or msg_id or "").strip()
        topic_row = {
            "id": 0,
            "msg_id": f"react:{r.get('id')}",
            "chat_id": chat_id,
            "root_id": eff_topic_root,
            "parent_id": str(r.get("parent_id") or msg_id or ""),
            "anchor": str(r.get("anchor") or eff_topic_root),
            "scope": str(r.get("scope") or "topic"),
            "position": int(r.get("position") or 0),
            "create_time": action_time or int(r.get("target_create_time") or 0),
        }
        tinfo = is_ai_or_bot_active_topic(
            db_path,
            topic_row,
            cfg=cfg_dict,
            bindings_file=bindings_file,
            ai_sent_ids=sent_ids,
        )
        return bool(tinfo.get("active"))

    def _is_p2p_ai_active_chat() -> bool:
        """Return True only when this P2P chat has active AI collaboration/monitoring
        (active topic, active binding in bindings_file, or recent AI/bot messages in DB).
        Prevents unrelated personal P2P chats where the owner clicks OK from waking AI.
        """
        if not chat_id:
            return False
        if _is_reaction_in_active_topic():
            return True
        eff_ttl = int(gate_cfg.get("ai_topic_followup_ttl_secs") or DEFAULT_AI_TOPIC_TTL_SECS)
        now_ref = action_time if action_time > 0 else int(now)

        # Check active bindings_file entries for this P2P chat
        bpath = bindings_file or Path(
            str((cfg_dict.get("auto_shard_pool") or {}).get("auto_bindings_file") or DEFAULT_BINDINGS_FILE)
        ).expanduser()
        auto_bindings = _load_auto_bindings(bpath)
        for bkey, ent in auto_bindings.items():
            if not isinstance(ent, dict) or not ent.get("thread_id"):
                continue
            ent_cid = str(ent.get("chat_id") or "").strip()
            key_matches = (
                bkey in (chat_id, f"chat:{chat_id}", f"p2p:{chat_id}")
                or bkey.startswith(f"topic:{chat_id}:")
                or ent_cid == chat_id
            )
            if not key_matches:
                continue
            upd_ts = int(ent.get("updated_ts") or 0)
            if eff_ttl <= 0 or upd_ts <= 0 or (now_ref - upd_ts) <= eff_ttl:
                return True

        # Check recent messages in this P2P chat for AI-sent (ai_sent_ids / sender_name=='我') or bot replies
        if db_path.is_file():
            con: Optional[sqlite3.Connection] = None
            try:
                con = sqlite3.connect(platform_compat.sqlite_ro_uri(db_path), uri=True, timeout=3.0)
                con.row_factory = sqlite3.Row
                hist = con.execute(
                    "SELECT msg_id, sender_id, sender_name, direction, create_time "
                    "FROM messages WHERE chat_id = ? ORDER BY id DESC LIMIT 30",
                    (chat_id,),
                ).fetchall()
                for hr in hist:
                    ct = int(hr["create_time"] or 0)
                    if ct > 10_000_000_000:
                        ct //= 1000
                    if eff_ttl > 0 and now_ref > 0 and ct > 0 and (now_ref - ct) > eff_ttl:
                        continue
                    hr_mid = str(hr["msg_id"] or "").strip()
                    hs_id = str(hr["sender_id"] or "").strip()
                    hs_name = str(hr["sender_name"] or "").strip()
                    hdir = str(hr["direction"] or "").strip().lower()
                    if (
                        (hr_mid and hr_mid in sent_ids)
                        or (hdir == "out" and hs_name == "我")
                        or (hs_id and hs_id in bot_ids)
                        or (hs_name and hs_name in bot_names)
                    ):
                        return True
            except Exception:
                pass
            finally:
                if con is not None:
                    con.close()
        return False

    # Case 1: Owner reacts to bot DM or bot-authored message -> quick approval (unless card_button_only)!
    if is_owner:
        if (chat_id in owner_dm_chats or target_is_bot_msg) and is_owner_approval:
            if identity_policy.is_card_button_only_mode(cfg_dict):
                return _finish({
                    "action": "IGNORE",
                    "layer": "reaction_rule",
                    "category": "reaction_button_only_mode",
                    "route_hint": "",
                    "reason": f"严格仅按钮审批模式已启用，忽略主人快捷审批表情({emoji_raw})",
                })
            if rw_cfg["owner_bot_dm_approvals_enabled"]:
                return _finish({
                    "action": "WAKE",
                    "layer": "reaction_rule",
                    "category": "owner_reaction_approval",
                    "route_hint": "",
                    "reason": f"主人对机器人消息贴快捷审批表情({emoji_raw})",
                })

        # Case 1b: Owner reacts with confirmation/signal emoji to a colleague's message in high-SNR scope
        target_is_colleague_msg = bool(
            not target_is_our_msg
            and (target_dir == "in" or (target_dir == "" and bool(target_sender_id)))
        )
        is_owner_colleague_signal = bool(
            is_owner_approval
            or is_strong
            or (emoji_up in llm_cfg["confirm_emojis"])
            or (emoji_up in rw_cfg["owner_colleague_emojis"])
        )
        if (
            rw_cfg["owner_colleague_reactions_enabled"]
            and action == "add"
            and target_is_colleague_msg
            and is_owner_colleague_signal
            and chat_id not in owner_dm_chats
        ):
            monitored_chats = _collect_owner_reaction_monitored_chats(cfg_dict)
            target_content_raw = str(r.get("target_content") or "")
            owner_mention_names = _collect_owner_mention_names(cfg_dict, op_name=op_name)
            in_monitored_chat = bool(chat_id and chat_id in monitored_chats)
            in_p2p_inbound = bool(
                chat_type == 1
                and not in_monitored_chat
                and _is_p2p_ai_active_chat()
            )
            mentions_owner_in_group = bool(
                chat_type in (2, 3)
                and target_content_raw
                and (
                    any(f"@{nm}" in target_content_raw for nm in owner_mention_names)
                    or (my_uid and f"@{my_uid}" in target_content_raw)
                )
            )
            in_active_group_topic = bool(
                chat_type in (2, 3)
                and not in_monitored_chat
                and not mentions_owner_in_group
                and _is_reaction_in_active_topic()
            )
            if in_monitored_chat or in_p2p_inbound or mentions_owner_in_group or in_active_group_topic:
                return _finish({
                    "action": "WAKE",
                    "layer": "reaction_rule",
                    "category": "owner_colleague_reaction",
                    "route_hint": "",
                    "reason": f"主人对同事消息贴表态表情({emoji_raw})",
                })

        return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_owner_self", "route_hint": "", "reason": f"忽略主人本人在普通会话贴表情({emoji_raw})"})

    # From here on, operator is an external colleague.
    if not is_strong and not is_confirm_llm_candidate:
        reason = f"纯确认/弱情绪表情静默留库({emoji_raw})" if is_weak else f"非关键信号表情静默留库({emoji_raw})"
        return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_weak_emoji", "route_hint": "", "reason": reason})

    # Scope gate (0ms) BEFORE any LLM call so unrelated chats/messages never incur API latency.
    scope_kind = ""
    if chat_type == 1:
        if not target_is_our_msg:
            return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_p2p_not_our_msg", "route_hint": "", "reason": "私聊对方给自己消息贴表情"})
        scope_kind = "p2p"
    elif chat_type in (2, 3):
        if rw_cfg["group_only_on_our_messages_or_active_topics"]:
            in_active_topic = False
            if not target_is_our_msg:
                in_active_topic = _is_reaction_in_active_topic()
            if not target_is_our_msg and not in_active_topic:
                return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_group_unrelated", "route_hint": "", "reason": "群聊无关消息表情静默留库"})
        scope_kind = "group"
    else:
        return _finish({"action": "IGNORE", "layer": "reaction_rule", "category": "reaction_unknown_chat", "route_hint": "", "reason": f"未知会话类型({chat_type})"})

    # Layer-1 strong emoji -> immediate 0ms WAKE
    if is_strong:
        if scope_kind == "p2p":
            return _finish({
                "action": "WAKE",
                "layer": "reaction_rule",
                "category": "p2p_reaction_signal",
                "route_hint": "",
                "reason": f"私聊对方对我方消息贴强信号表情({emoji_raw})",
            })
        return _finish({
            "action": "WAKE",
            "layer": "reaction_rule",
            "category": "group_reaction_signal",
            "route_hint": "",
            "reason": f"群聊我方/活跃话题消息收到强信号表情({emoji_raw})",
        })

    # Layer-2: Colleague confirmation emoji (e.g. OK / DONE / THUMBSUP) -> judge via decision model
    target_content = str(r.get("target_content") or "").strip()
    if not target_content:
        return _finish({
            "action": "IGNORE",
            "layer": "reaction_rule",
            "category": "reaction_confirm_no_target_text",
            "route_hint": "",
            "reason": f"确认类表情无原消息文本，静默留库({emoji_raw})",
        })

    if not bool(gate_cfg.get("enabled", True)):
        return _finish({
            "action": "IGNORE",
            "layer": "reaction_rule",
            "category": "reaction_weak_emoji",
            "route_hint": "",
            "reason": f"决策门控未开启，确认类表情静默留库({emoji_raw})",
        })

    resolved_env = env_path or Path(gate_cfg.get("env_file") or DEFAULT_ENV_PATH).expanduser()
    env_vals = _load_env_file(resolved_env)
    api_key = (
        os.environ.get("GATE_API_KEY")
        or env_vals.get("GATE_API_KEY")
        or os.environ.get("OPENAI_API_KEY")
        or env_vals.get("OPENAI_API_KEY")
        or ""
    )
    if not api_key:
        return _finish({
            "action": "IGNORE",
            "layer": "reaction_rule",
            "category": "reaction_llm_unavailable",
            "route_hint": "",
            "reason": f"缺少决策模型凭证，确认类表情静默留库({emoji_raw})",
        })

    base_url = (
        os.environ.get("GATE_BASE_URL")
        or env_vals.get("GATE_BASE_URL")
        or os.environ.get("OPENAI_BASE_URL")
        or env_vals.get("OPENAI_BASE_URL")
        or gate_cfg.get("base_url")
        or DEFAULT_BASE_URL
    )
    model = (
        os.environ.get("GATE_MODEL")
        or env_vals.get("GATE_MODEL")
        or os.environ.get("DECISION_GATE_MODEL")
        or env_vals.get("DECISION_GATE_MODEL")
        or gate_cfg.get("model")
        or DEFAULT_MODEL
    )
    ctx_limit = int(llm_cfg["context_limit"])
    context_msgs: List[Dict[str, str]] = []
    target_row_id = int(r.get("target_msg_row_id") or 0)
    if ctx_limit > 0 and chat_id and target_row_id > 0:
        try:
            context_msgs = _fetch_recent_context(db_path, chat_id, target_row_id, limit=ctx_limit)
        except Exception:
            context_msgs = []

    candidate_models = _get_candidate_models(str(model), gate_cfg, env_vals)
    cb_secs = float(gate_cfg.get("circuit_breaker_secs") or DEFAULT_CIRCUIT_BREAKER_SECS)
    llm_res: Optional[Dict[str, Any]] = None
    used_model = str(model)
    last_err: Optional[Exception] = None
    for cand_model in candidate_models:
        try:
            llm_res = _call_reaction_decision_model(
                base_url=str(base_url),
                api_key=str(api_key),
                model=cand_model,
                timeout_secs=float(llm_cfg["timeout_secs"]),
                row=r,
                context_msgs=context_msgs,
                min_confidence=float(llm_cfg["min_confidence"]),
            )
            _reset_model_circuit(cand_model)
            used_model = cand_model
            break
        except Exception as e:
            last_err = e
            if _is_circuit_tripping_error(e):
                _trip_model_circuit(cand_model, cooldown_secs=cb_secs)
            continue

    if llm_res is None:
        return _finish({
            "action": "IGNORE",
            "layer": "reaction_llm",
            "category": "reaction_llm_error_ignore",
            "route_hint": "",
            "reason": f"确认表情决策模型异常降级忽略({emoji_raw}): {str(last_err)[:80]}",
        })

    fo_tag = f"[failover:{used_model}]" if used_model != str(model) else ""
    if str(llm_res.get("action") or "").upper() == "WAKE":
        wake_cat = "p2p_reaction_confirm" if scope_kind == "p2p" else "group_reaction_confirm"
        return _finish({
            "action": "WAKE",
            "layer": "reaction_llm",
            "category": wake_cat,
            "route_hint": "",
            "model": used_model,
            "confidence": llm_res.get("confidence"),
            "reason": f"{fo_tag}{llm_res.get('reason') or 'confirm_to_proceed'}[{emoji_raw}]",
        })

    return _finish({
        "action": "IGNORE",
        "layer": "reaction_llm",
        "category": str(llm_res.get("category") or "reaction_llm_passive_ack"),
        "route_hint": "",
        "model": used_model,
        "confidence": llm_res.get("confidence"),
        "reason": f"{fo_tag}{llm_res.get('reason') or 'passive_ack'}[{emoji_raw}]",
    })


def main() -> int:
    import argparse

    platform_compat.ensure_utf8_stdio()

    parser = argparse.ArgumentParser(
        description="Two-layer Feishu AI Avatar decision gatekeeper (0ms rules + optional LLM/multimodal gate)."
    )
    parser.add_argument("--config", default=str(avatar_paths.get_config_path()), help="Path to config.json")
    parser.add_argument("--env-file", default=None, help="Optional .env file with GATE_API_KEY")
    parser.add_argument("--db", default="", help="Optional path to SQLite messages.db")
    parser.add_argument("--text", default="", help="Sample message text to test against Layer 1/2 rules")
    parser.add_argument("--chat-id", default="1000000000000000001", help="Sample chat_id")
    parser.add_argument("--chat-type", type=int, default=1, choices=[1, 2, 3], help="1=P2P, 2=GROUP, 3=TOPIC_GROUP")
    parser.add_argument("--sender", default="Colleague", help="Sample sender name")
    args = parser.parse_args()

    if not args.text:
        parser.print_help()
        return 0

    row = {
        "id": 1,
        "msg_id": "dry_run_msg_1",
        "chat_id": args.chat_id,
        "chat_name": args.sender if args.chat_type == 1 else "Sample Group",
        "chat_type": args.chat_type,
        "sender_id": "sample_sender",
        "sender_name": args.sender,
        "msg_type": 4,
        "msg_type_name": "TEXT",
        "content": args.text,
        "create_time": int(time.time()),
        "direction": "in",
    }
    db_path = Path(args.db).expanduser() if args.db else Path("/nonexistent/messages.db")
    dec = evaluate_row(
        row,
        db_path=db_path,
        config_path=Path(args.config).expanduser(),
        env_path=Path(args.env_file).expanduser() if args.env_file else None,
    )
    print(json.dumps(dec, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
