#!/usr/bin/env python3
"""Unified dual-identity routing, decoupled approval policy, and strict button-only approval receipts.

Provides a single source of truth shared across:
- `decision_gate.py` (mention precedence & button-only reaction gating)
- `feishu_inbox_daemon.py` (identity-aware lane selection & instant ACK gating)
- `router_state.py` (event enrichment, topic binding isolation, short-confirm gating)
- `feishu_reply.py` (post-identity confirmation gate, fallback protection, token verification)
- `larkx_watch.py` (personal-account send confirmation & token verification)
- `card_action_handler.py` (issuing single-use button-click approval tokens)
- `bot_p2p_watcher.py` (colleague bot P2P identity policy hints)
- `setup.py` (doctor diagnostics & configuration checks)

All defaults are strictly fail-closed and 100% backward-compatible with legacy
`permissions.auto_reply_feishu` / `permissions.auto_reply_allowlist_chat_ids`.
"""

from __future__ import annotations

import json
import math
import os
import re
import secrets
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import avatar_paths
import platform_compat

APPROVAL_MODE_STANDARD = "standard"
APPROVAL_MODE_BUTTON_ONLY = "card_button_only"

AUTONOMY_MODE_STRICT = "strict"
AUTONOMY_MODE_BALANCED = "balanced"
AUTONOMY_MODE_TURBO = "turbo"

POLICY_CONFIRM = "confirm_before_send"
POLICY_AUTO = "auto_reply"

DEFAULT_APPROVAL_TOKEN_TTL_SECS = 3600
MAX_STORED_APPROVAL_TOKENS = 200


def _perms_dict(cfg: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not isinstance(cfg, dict):
        return {}
    perms = cfg.get("permissions")
    return perms if isinstance(perms, dict) else {}


def _normalize_identity(identity: Optional[str], default: str = "user") -> str:
    raw = str(identity or "").strip().lower()
    if raw in ("bot", "assistant", "bot_assistant"):
        return "bot"
    if raw in ("user", "personal", "owner", "human"):
        return "user"
    return default


def _normalize_approval_policy(raw: Any, default: str = POLICY_CONFIRM) -> str:
    s = str(raw or "").strip().lower()
    if s in (POLICY_AUTO, "auto", "direct", "allow", "autonomous"):
        return POLICY_AUTO
    if s in (POLICY_CONFIRM, "confirm", "strict", "manual", "button_only", "card_button_only"):
        return POLICY_CONFIRM
    return default


def _clean_str_list(values: Any) -> List[str]:
    if not isinstance(values, (list, tuple, set)):
        return []
    out: List[str] = []
    seen: Set[str] = set()
    for v in values:
        if type(v) not in (str, int):
            continue
        s = str(v or "").strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def _normalize_autonomy_mode(raw: Any, default: str = "") -> str:
    s = str(raw or "").strip().lower()
    if s in (AUTONOMY_MODE_TURBO, "full_auto", "autonomous"):
        return AUTONOMY_MODE_TURBO
    if s in (AUTONOMY_MODE_BALANCED, "auto", "normal"):
        return AUTONOMY_MODE_BALANCED
    if s in (AUTONOMY_MODE_STRICT, "confirm", "manual", "strong_approval"):
        return AUTONOMY_MODE_STRICT
    return default


def _normalize_approval_mode_opt(raw: Any) -> str:
    s = str(raw or "").strip().lower()
    if s in ("card_button_only", "button_only", "strict_button_only", "buttons_only"):
        return APPROVAL_MODE_BUTTON_ONLY
    if s in ("standard", "default", "normal"):
        return APPROVAL_MODE_STANDARD
    return ""


def _policy_from_autonomy_mode(autonomy_mode: str) -> str:
    if autonomy_mode in (AUTONOMY_MODE_BALANCED, AUTONOMY_MODE_TURBO):
        return POLICY_AUTO
    return POLICY_CONFIRM


def get_approval_mode(
    cfg: Optional[Dict[str, Any]],
    *,
    identity: Optional[str] = None,
    chat_id: str = "",
) -> str:
    """Return normalized approval mode: `'standard'` or `'card_button_only'`.

    When `identity` (`'user'` or `'bot'`) is provided and `identity_routing.enabled` is true,
    per-chat override -> per-identity `approval_mode` -> top-level `permissions.approval_mode`.
    """
    perms = _perms_dict(cfg)
    top_mode = _normalize_approval_mode_opt(perms.get("approval_mode")) or APPROVAL_MODE_STANDARD

    if identity is not None:
        ir = get_identity_routing_config(cfg)
        if ir["enabled"]:
            ident = _normalize_identity(identity, default="user")
            id_cfg = ir["identities"][ident]
            cid = str(chat_id or "").strip()
            if cid:
                aliases = _equivalent_chat_ids(cfg, cid)
                ov_modes = [
                    str((id_cfg["chat_overrides"].get(a) or {}).get("approval_mode") or "").strip()
                    for a in aliases
                    if a in id_cfg["chat_overrides"]
                ]
                if APPROVAL_MODE_BUTTON_ONLY in ov_modes:
                    return APPROVAL_MODE_BUTTON_ONLY
                if APPROVAL_MODE_STANDARD in ov_modes:
                    return APPROVAL_MODE_STANDARD
            id_mode = str(id_cfg.get("approval_mode") or "").strip()
            if id_mode:
                return id_mode
    return top_mode


def is_card_button_only_mode(
    cfg: Optional[Dict[str, Any]],
    *,
    identity: Optional[str] = None,
    chat_id: str = "",
) -> bool:
    if identity is not None:
        return get_approval_mode(cfg, identity=identity, chat_id=chat_id) == APPROVAL_MODE_BUTTON_ONLY
    if get_approval_mode(cfg) == APPROVAL_MODE_BUTTON_ONLY:
        return True
    ir = get_identity_routing_config(cfg)
    if ir["enabled"]:
        u_cfg = ir["identities"]["user"]
        b_cfg = ir["identities"]["bot"]
        # When user requires card_button_only and bot does not use standard confirmation cards,
        # disable ambiguous text/emoji approval shortcuts in owner_bot_dm.
        if (
            u_cfg.get("approval_mode") == APPROVAL_MODE_BUTTON_ONLY
            and u_cfg.get("approval_policy") == POLICY_CONFIRM
            and (
                b_cfg.get("approval_policy") == POLICY_AUTO
                or b_cfg.get("approval_mode") == APPROVAL_MODE_BUTTON_ONLY
            )
        ):
            return True
        if (
            b_cfg.get("approval_mode") == APPROVAL_MODE_BUTTON_ONLY
            and b_cfg.get("approval_policy") == POLICY_CONFIRM
            and u_cfg.get("approval_policy") == POLICY_AUTO
        ):
            return True
    return False


def is_any_card_button_only_mode(cfg: Optional[Dict[str, Any]]) -> bool:
    """Return True if global or any identity profile enables strict `card_button_only` approval."""
    if get_approval_mode(cfg) == APPROVAL_MODE_BUTTON_ONLY:
        return True
    ir = get_identity_routing_config(cfg)
    if not ir["enabled"]:
        return False
    for ident in ("user", "bot"):
        id_cfg = ir["identities"][ident]
        if id_cfg.get("approval_mode") == APPROVAL_MODE_BUTTON_ONLY:
            return True
        for ov in (id_cfg.get("chat_overrides") or {}).values():
            if isinstance(ov, dict) and ov.get("approval_mode") == APPROVAL_MODE_BUTTON_ONLY:
                return True
    return False


def _normalize_chat_overrides(raw_overrides: Any) -> Dict[str, Dict[str, Any]]:
    if not isinstance(raw_overrides, dict):
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    for cid_raw, entry in raw_overrides.items():
        cid = str(cid_raw or "").strip()
        if not cid:
            continue
        if isinstance(entry, str):
            auto_m = _normalize_autonomy_mode(entry, default="")
            pol = _normalize_approval_policy(entry, default="")
            if auto_m and not pol:
                pol = _policy_from_autonomy_mode(auto_m)
            norm_s: Dict[str, Any] = {}
            if auto_m:
                norm_s["autonomy_mode"] = auto_m
            if pol:
                norm_s["approval_policy"] = pol
            if norm_s:
                out[cid] = norm_s
        elif isinstance(entry, dict):
            norm: Dict[str, Any] = {}
            auto_m = _normalize_autonomy_mode(entry.get("autonomy_mode"), default="")
            if auto_m:
                norm["autonomy_mode"] = auto_m
            if entry.get("approval_policy") is not None:
                pol = _normalize_approval_policy(entry.get("approval_policy"), default="")
                if pol:
                    norm["approval_policy"] = pol
            elif auto_m:
                norm["approval_policy"] = _policy_from_autonomy_mode(auto_m)
            amode = _normalize_approval_mode_opt(entry.get("approval_mode"))
            if amode:
                norm["approval_mode"] = amode
            for key in ("execution_channel", "lane", "master_thread_id", "target_thread_id", "target_project_id"):
                val = str(entry.get(key) or "").strip()
                if val:
                    norm[key] = val
            if norm:
                out[cid] = norm
    return out


def _normalize_identity_profile(raw_id: Any, *, default_channel: str) -> Dict[str, Any]:
    d = raw_id if isinstance(raw_id, dict) else {}
    raw_auto = _normalize_autonomy_mode(d.get("autonomy_mode"), default="")
    raw_pol = _normalize_approval_policy(d.get("approval_policy"), default="") if d.get("approval_policy") is not None else ""

    if raw_pol:
        eff_policy = raw_pol
        eff_autonomy = raw_auto or (AUTONOMY_MODE_BALANCED if eff_policy == POLICY_AUTO else AUTONOMY_MODE_STRICT)
    elif raw_auto:
        eff_autonomy = raw_auto
        eff_policy = _policy_from_autonomy_mode(eff_autonomy)
    else:
        eff_autonomy = AUTONOMY_MODE_STRICT
        eff_policy = POLICY_CONFIRM

    return {
        "autonomy_mode": eff_autonomy,
        "approval_policy": eff_policy,
        "approval_mode": _normalize_approval_mode_opt(d.get("approval_mode")),
        "auto_reply_allowlist_chat_ids": _clean_str_list(d.get("auto_reply_allowlist_chat_ids")),
        "execution_channel": str(d.get("execution_channel") or default_channel).strip() or default_channel,
        "master_thread_id": str(d.get("master_thread_id") or "").strip(),
        "lane": str(d.get("lane") or "").strip(),
        "target_thread_id": str(d.get("target_thread_id") or "").strip(),
        "target_project_id": str(d.get("target_project_id") or "").strip(),
        "chat_overrides": _normalize_chat_overrides(d.get("chat_overrides")),
    }


def get_identity_routing_config(cfg: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Return normalized `permissions.identity_routing` configuration with safe defaults."""
    perms = _perms_dict(cfg)
    raw = perms.get("identity_routing") if isinstance(perms.get("identity_routing"), dict) else {}
    enabled = raw.get("enabled") is True

    raw_prec = str(raw.get("both_mentions_precedence") or "user").strip().lower()
    both_prec = "bot" if raw_prec == "bot" else "user"

    allow_bot_fallback = raw.get("allow_bot_fallback_to_user") is True
    isolate_bot_topics = bool(raw.get("isolate_bot_topic_bindings", True))

    raw_identities = raw.get("identities") if isinstance(raw.get("identities"), dict) else {}
    user_cfg = _normalize_identity_profile(raw_identities.get("user"), default_channel="personal")
    bot_cfg = _normalize_identity_profile(raw_identities.get("bot"), default_channel="bot_assistant")

    return {
        "enabled": enabled,
        "both_mentions_precedence": both_prec,
        "allow_bot_fallback_to_user": allow_bot_fallback,
        "isolate_bot_topic_bindings": isolate_bot_topics,
        "identities": {
            "user": user_cfg,
            "bot": bot_cfg,
        },
    }


def _owner_dm_chat_ids_from_cfg(cfg: Optional[Dict[str, Any]]) -> Set[str]:
    if not isinstance(cfg, dict):
        return set()
    dm = cfg.get("owner_bot_dm")
    if not isinstance(dm, dict):
        return set()
    out: Set[str] = set()
    for x in (dm.get("chat_ids") or []):
        s = str(x or "").strip()
        if s:
            out.add(s)
    for key in ("chat_id", "oc_chat_id"):
        s = str(dm.get(key) or "").strip()
        if s:
            out.add(s)
    if isinstance(dm.get("oc_chat_ids"), dict):
        for k, v in dm["oc_chat_ids"].items():
            ks, vs = str(k or "").strip(), str(v or "").strip()
            if ks:
                out.add(ks)
            if vs:
                out.add(vs)
    return out


def _equivalent_chat_ids(cfg: Optional[Dict[str, Any]], chat_id: str) -> List[str]:
    """Return all known aliases for `chat_id` (numeric chat_id <-> oc_* chat_id) so overrides cannot be bypassed."""
    cid = str(chat_id or "").strip()
    if not cid:
        return []
    aliases: Set[str] = {cid}
    if not isinstance(cfg, dict):
        return [cid]

    pairs: List[Tuple[str, str]] = []
    bi = cfg.get("bot_identity")
    if isinstance(bi, dict):
        raw_map = bi.get("group_oc_chat_ids")
        if isinstance(raw_map, dict):
            for k, v in raw_map.items():
                ks, vs = str(k or "").strip(), str(v or "").strip()
                if ks and vs:
                    pairs.append((ks, vs))
    for r in (cfg.get("bot_group_routes") or []):
        if isinstance(r, dict):
            ks = str(r.get("chat_id") or "").strip()
            vs = str(r.get("oc_chat_id") or "").strip()
            if ks and vs:
                pairs.append((ks, vs))
    dm = cfg.get("owner_bot_dm")
    if isinstance(dm, dict):
        dm_oc = str(dm.get("oc_chat_id") or "").strip()
        if dm_oc:
            for x in (dm.get("chat_ids") or []):
                ks = str(x or "").strip()
                if ks:
                    pairs.append((ks, dm_oc))
            dm_cid = str(dm.get("chat_id") or "").strip()
            if dm_cid:
                pairs.append((dm_cid, dm_oc))
        if isinstance(dm.get("oc_chat_ids"), dict):
            for k, v in dm["oc_chat_ids"].items():
                ks, vs = str(k or "").strip(), str(v or "").strip()
                if ks and vs:
                    pairs.append((ks, vs))

    changed = True
    while changed:
        changed = False
        for a, b in pairs:
            if a in aliases and b not in aliases:
                aliases.add(b)
                changed = True
            elif b in aliases and a not in aliases:
                aliases.add(a)
                changed = True
    # Keep original cid first for deterministic ordering
    ordered = [cid] + sorted(aliases - {cid})
    return ordered


def classify_mentions(
    content: str,
    owner_mention_names: Iterable[str],
    bot_mention_names: Iterable[str],
    cfg: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Classify `@Owner` vs `@Bot` mentions and apply `both_mentions_precedence` (default `'user'`).

    Matches configured mention names longest-first (consuming matched spans) and enforces ASCII
    identifier boundaries so `@AlexBot` or `@小明AI助手` never false-matches `@Alex` or `@小明`.
    """
    text = str(content or "")
    owner_names = _clean_str_list(list(owner_mention_names or []))
    owner_set = set(owner_names)
    bot_names = [nm for nm in _clean_str_list(list(bot_mention_names or [])) if nm not in owner_set]

    candidates: List[Tuple[str, str]] = (
        [(nm, "owner") for nm in owner_names]
        + [(nm, "bot") for nm in bot_names]
    )
    # Longest name first so `@OwnerBot` / `@小明AI助手` consumes its span before `@Owner` / `@小明`
    candidates.sort(key=lambda item: (-len(item[0]), 0 if item[1] == "owner" else 1))

    has_owner = False
    has_bot = False
    occupied: List[Tuple[int, int]] = []

    def _overlaps(start: int, end: int) -> bool:
        return any(not (end <= s or start >= e) for s, e in occupied)

    for nm, role in candidates:
        is_ascii_tail = bool(nm) and bool(re.match(r"[A-Za-z0-9_]$", nm[-1]))
        pattern = rf"@{re.escape(nm)}" + (r"(?![A-Za-z0-9_])" if is_ascii_tail else "")
        for m in re.finditer(pattern, text):
            st, ed = m.span()
            if _overlaps(st, ed):
                continue
            occupied.append((st, ed))
            if role == "owner":
                has_owner = True
            else:
                has_bot = True

    ir = get_identity_routing_config(cfg)
    both_prec = ir["both_mentions_precedence"]

    if has_owner and has_bot:
        mention_target = "both"
        preferred_identity = both_prec
    elif has_owner:
        mention_target = "owner"
        preferred_identity = "user"
    elif has_bot:
        mention_target = "bot"
        preferred_identity = "bot"
    else:
        mention_target = "none"
        preferred_identity = ""

    return {
        "has_owner_mention": has_owner,
        "has_bot_mention": has_bot,
        "mention_target": mention_target,
        "preferred_identity": preferred_identity,
        "both_mentions_precedence": both_prec,
    }


def resolve_execution_channel(
    cfg: Optional[Dict[str, Any]],
    chat_id: str,
    identity: str = "user",
    *,
    is_owner_dm: bool = False,
    owner_dm_chat_ids: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    """Resolve decoupled execution channel metadata (`execution_channel`, `lane`, `target_thread_id`) for `(chat_id, identity)`.

    Owner Bot DM (`owner_bot_dm`) never inherits external `identities.bot` lane/target_thread_id routing.
    """
    ident = _normalize_identity(identity, default="user")
    cid = str(chat_id or "").strip()
    owner_chats = set(owner_dm_chat_ids) if owner_dm_chat_ids is not None else _owner_dm_chat_ids_from_cfg(cfg)
    aliases = _equivalent_chat_ids(cfg, cid)
    if is_owner_dm or any(a in owner_chats for a in aliases):
        return {
            "enabled": False,
            "identity": "bot",
            "autonomy_mode": _normalize_autonomy_mode(
                ((cfg.get("persona") if isinstance(cfg, dict) and isinstance(cfg.get("persona"), dict) else {}) or {}).get("autonomy_mode"),
                default=AUTONOMY_MODE_STRICT,
            ),
            "approval_policy": POLICY_AUTO,
            "approval_mode": get_approval_mode(cfg),
            "execution_channel": "owner_dm",
            "master_thread_id": str((cfg or {}).get("master_thread_id") or "").strip() if isinstance(cfg, dict) else "",
            "lane": "",
            "target_thread_id": "",
            "target_project_id": "",
            "isolate_topic_binding": False,
        }

    ir = get_identity_routing_config(cfg)
    id_cfg = ir["identities"][ident]
    ov: Dict[str, Any] = {}
    for a in aliases:
        cand = id_cfg["chat_overrides"].get(a)
        if isinstance(cand, dict):
            ov = cand
            break

    top_master = str((cfg or {}).get("master_thread_id") or "").strip() if isinstance(cfg, dict) else ""
    persona_autonomy = _normalize_autonomy_mode(
        ((cfg.get("persona") if isinstance(cfg, dict) and isinstance(cfg.get("persona"), dict) else {}) or {}).get("autonomy_mode"),
        default=AUTONOMY_MODE_STRICT,
    )
    default_channel = "bot_assistant" if ident == "bot" else "personal"
    execution_channel = str(ov.get("execution_channel") or id_cfg.get("execution_channel") or default_channel)
    lane = str(ov.get("lane") or id_cfg.get("lane") or "").strip()
    explicit_master = str(ov.get("master_thread_id") or id_cfg.get("master_thread_id") or "").strip()
    effective_master = explicit_master or (top_master if ident == "user" else "")
    explicit_target = str(ov.get("target_thread_id") or id_cfg.get("target_thread_id") or "").strip()
    # When an identity sets its own dedicated smart-reply master_thread_id (distinct from global dispatcher master),
    # use it as the target controller thread if no finer target_thread_id was specified.
    if explicit_target:
        effective_target = explicit_target
    elif explicit_master and explicit_master != top_master:
        effective_target = explicit_master
    else:
        effective_target = ""
    target_project_id = str(ov.get("target_project_id") or id_cfg.get("target_project_id") or "").strip()

    eff_autonomy = str(ov.get("autonomy_mode") or id_cfg.get("autonomy_mode") or persona_autonomy) if ir["enabled"] else persona_autonomy
    eff_policy = str(ov.get("approval_policy") or id_cfg.get("approval_policy") or POLICY_CONFIRM) if ir["enabled"] else (
        POLICY_AUTO if is_auto_reply_allowed(cfg, cid, identity=ident)[0] else POLICY_CONFIRM
    )
    eff_approval_mode = get_approval_mode(cfg, identity=ident, chat_id=cid)

    return {
        "enabled": ir["enabled"],
        "identity": ident,
        "autonomy_mode": eff_autonomy,
        "approval_policy": eff_policy,
        "approval_mode": eff_approval_mode,
        "execution_channel": execution_channel,
        "master_thread_id": effective_master if ir["enabled"] else top_master,
        "lane": lane if ir["enabled"] else "",
        "target_thread_id": effective_target if ir["enabled"] else "",
        "target_project_id": target_project_id if ir["enabled"] else "",
        "isolate_topic_binding": bool(ir["enabled"] and ir["isolate_bot_topic_bindings"] and ident == "bot"),
    }


def is_auto_reply_allowed(
    cfg: Optional[Dict[str, Any]],
    chat_id: str,
    *,
    identity: str = "user",
    is_owner_dm: bool = False,
    owner_dm_chat_ids: Optional[Set[str]] = None,
) -> Tuple[bool, str]:
    """Return `(allowed, reason)` for automatic external Feishu replies under decoupled identity policy.

    Precedence:
    1. Owner Bot DM (`is_owner_dm` or any alias in `owner_dm_chat_ids`) -> always allowed (`owner_bot_dm`).
    2. When `permissions.identity_routing.enabled == True`:
       a. `identities[identity].chat_overrides` across all chat_id/oc_* aliases (`confirm_before_send`
          always wins fail-closed over `auto_reply` if aliases disagree)
       b. Any alias in `identities[identity].auto_reply_allowlist_chat_ids`
       c. `identities[identity].approval_policy` (`auto_reply` vs `confirm_before_send`, default fail-closed)
       Note: Legacy chat-level `auto_reply_allowlist_chat_ids` and global `auto_reply_feishu` do NOT
       override identity-scoped policy when `identity_routing.enabled` is true, so the same group
       can enforce `user = confirm_before_send` while permitting `bot = auto_reply`.
    3. When `permissions.identity_routing.enabled == False` (legacy default):
       a. Any alias in `permissions.auto_reply_allowlist_chat_ids`
       b. `permissions.auto_reply_feishu is True`
       c. Otherwise `(False, "confirmation_required_by_default")`.
    """
    cid = str(chat_id or "").strip()
    aliases = _equivalent_chat_ids(cfg, cid)
    if is_owner_dm or (owner_dm_chat_ids and any(a in owner_dm_chat_ids for a in aliases)):
        return True, "owner_bot_dm"

    if not cid or not _normalize_identity(identity, default=""):
        return False, "invalid_reply_scope"
    routing = _perms_dict(cfg).get("identity_routing", {})
    if not isinstance(routing, dict) or not isinstance(routing.get("enabled", False), bool):
        return False, "invalid_identity_routing"
    ir = get_identity_routing_config(cfg)
    if ir["enabled"]:
        ident = _normalize_identity(identity, default="user")
        id_cfg = ir["identities"][ident]
        override_policies = [
            str((id_cfg["chat_overrides"].get(a) or {}).get("approval_policy") or "").strip().lower()
            for a in aliases
            if a in id_cfg["chat_overrides"]
        ]
        if POLICY_CONFIRM in override_policies:
            return False, f"identity_{ident}_chat_override_confirm"
        if POLICY_AUTO in override_policies:
            return True, f"identity_{ident}_chat_override_allow"

        allow_set = set(id_cfg["auto_reply_allowlist_chat_ids"])
        if any(a in allow_set for a in aliases):
            return True, f"identity_{ident}_allowlist"

        if id_cfg["approval_policy"] == POLICY_AUTO:
            return True, f"identity_{ident}_auto_reply"
        return False, f"identity_{ident}_confirm_before_send"

    perms = _perms_dict(cfg)
    allowlist = set(_clean_str_list(perms.get("auto_reply_allowlist_chat_ids")))
    if any(a in allowlist for a in aliases):
        return True, "allowlist"
    if perms.get("auto_reply_feishu") is True:
        return True, "auto_reply_feishu_enabled"
    return False, "confirmation_required_by_default"


def build_reply_policy_summary(cfg: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Return normalized top-level reply policy metadata for `router_state pull` and diagnostics."""
    perms = _perms_dict(cfg)
    auto_reply_enabled = perms.get("auto_reply_feishu") is True
    allowlist = sorted(_clean_str_list(perms.get("auto_reply_allowlist_chat_ids")))
    default_flow = "direct_reply_via_feishu_reply_wrapper" if auto_reply_enabled else POLICY_CONFIRM
    reply_flow = str(perms.get("reply_flow") or default_flow).strip() or default_flow
    approval_mode = get_approval_mode(cfg)
    ir = get_identity_routing_config(cfg)

    return {
        "auto_reply_feishu": auto_reply_enabled,
        "reply_flow": reply_flow,
        "confirmation_required_by_default": not auto_reply_enabled,
        "auto_reply_allowlist_chat_ids": allowlist,
        "approval_mode": approval_mode,
        "card_button_only": approval_mode == APPROVAL_MODE_BUTTON_ONLY,
        "identity_routing": {
            "enabled": ir["enabled"],
            "both_mentions_precedence": ir["both_mentions_precedence"],
            "allow_bot_fallback_to_user": ir["allow_bot_fallback_to_user"],
            "isolate_bot_topic_bindings": ir["isolate_bot_topic_bindings"],
            "user_autonomy_mode": ir["identities"]["user"]["autonomy_mode"],
            "bot_autonomy_mode": ir["identities"]["bot"]["autonomy_mode"],
            "user_approval_policy": ir["identities"]["user"]["approval_policy"],
            "bot_approval_policy": ir["identities"]["bot"]["approval_policy"],
            "user_approval_mode": ir["identities"]["user"]["approval_mode"] or approval_mode,
            "bot_approval_mode": ir["identities"]["bot"]["approval_mode"] or approval_mode,
            "user_master_thread_id": ir["identities"]["user"]["master_thread_id"],
            "bot_master_thread_id": ir["identities"]["bot"]["master_thread_id"],
            "user_allowlist_chat_ids": ir["identities"]["user"]["auto_reply_allowlist_chat_ids"],
            "bot_allowlist_chat_ids": ir["identities"]["bot"]["auto_reply_allowlist_chat_ids"],
        },
    }


# ---------------------------------------------------------------------------
# Strict button-only single-use approval tokens
# ---------------------------------------------------------------------------

def get_approval_tokens_path(cfg: Optional[Dict[str, Any]] = None) -> Path:
    perms = _perms_dict(cfg)
    raw = str(perms.get("approval_tokens_file") or "").strip()
    if raw:
        return Path(raw).expanduser()
    return avatar_paths.get_state_dir() / "approval-tokens.json"


def _approval_tokens_lock_path(store_path: Path) -> Path:
    return store_path.parent / f"{store_path.name}.lock"


def _load_token_store(store_path: Path) -> Dict[str, Dict[str, Any]]:
    if not store_path.is_file():
        return {}
    try:
        data = json.loads(store_path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    tokens = data.get("tokens") if isinstance(data, dict) else None
    return dict(tokens) if isinstance(tokens, dict) else {}


def _save_token_store_atomic(store_path: Path, tokens: Dict[str, Dict[str, Any]]) -> None:
    store_path.parent.mkdir(parents=True, exist_ok=True)
    now_ts = time.time()
    # Prune stale tokens (expired > 1h ago or used > 24h ago) and cap total count
    pruned: Dict[str, Dict[str, Any]] = {}
    for tok, rec in tokens.items():
        if not isinstance(rec, dict):
            continue
        exp = float(rec.get("expires_at") or 0.0)
        used = bool(rec.get("used"))
        used_at = float(rec.get("used_at") or rec.get("issued_at") or 0.0)
        if used and (now_ts - used_at) > 86400:
            continue
        if (not used) and exp > 0 and (now_ts - exp) > 3600:
            continue
        pruned[tok] = rec

    if len(pruned) > MAX_STORED_APPROVAL_TOKENS:
        ordered = sorted(
            pruned.items(),
            key=lambda kv: float((kv[1] or {}).get("issued_at") or 0.0),
            reverse=True,
        )
        pruned = dict(ordered[:MAX_STORED_APPROVAL_TOKENS])

    payload = {
        "updated_at": datetime.now().isoformat(timespec="seconds"),
        "tokens": pruned,
    }
    tmp_path = store_path.parent / f".{store_path.name}.tmp.{os.getpid()}"
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    try:
        os.chmod(tmp_path, 0o600)
    except OSError:
        pass
    os.replace(tmp_path, store_path)
    try:
        os.chmod(store_path, 0o600)
    except OSError:
        pass


def issue_approval_token(
    cfg: Optional[Dict[str, Any]],
    *,
    source_thread: str,
    operator_open_id: str,
    action_code: str,
    card_message_id: str = "",
    decision_id: str = "",
    event_id: str = "",
    target_chat_id: str = "",
    target_reply_to: str = "",
    target_identity: str = "",
    direct_review: bool = False,
    ttl_secs: Optional[int] = None,
) -> Dict[str, Any]:
    """Mint and persist a single-use approval receipt token after verified card-button click."""
    perms = _perms_dict(cfg)
    raw_ttl = ttl_secs if ttl_secs is not None else perms.get("approval_token_ttl_secs")
    try:
        eff_ttl = max(60, min(86400, int(raw_ttl or DEFAULT_APPROVAL_TOKEN_TTL_SECS)))
    except Exception:
        eff_ttl = DEFAULT_APPROVAL_TOKEN_TTL_SECS

    now_ts = time.time()
    token = f"apr_{secrets.token_urlsafe(24)}"
    rec: Dict[str, Any] = {
        "token": token,
        "direct_review": direct_review,
        "issued_at": now_ts,
        "issued_at_iso": datetime.now().isoformat(timespec="seconds"),
        "expires_at": now_ts + eff_ttl,
        "used": False,
        "claimed_by": "",
        "claimed_at": 0.0,
        "source_thread": str(source_thread or "").strip(),
        "operator_open_id": str(operator_open_id or "").strip(),
        "action_code": str(action_code or "").strip(),
        "card_message_id": str(card_message_id or "").strip(),
        "decision_id": str(decision_id or "").strip(),
        "event_id": str(event_id or "").strip(),
        "target_chat_id": str(target_chat_id or "").strip(),
        "target_reply_to": str(target_reply_to or "").strip(),
        "target_identity": _normalize_identity(target_identity, default="") if str(target_identity or "").strip() else "",
    }

    store_path = get_approval_tokens_path(cfg)
    store_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = _approval_tokens_lock_path(store_path)
    cmid = rec["card_message_id"]
    sthread = rec["source_thread"]
    with open(lock_path, "a+", encoding="utf-8") as lf:
        with platform_compat.file_lock(lf, exclusive=True):
            tokens = _load_token_store(store_path)
            # Prevent rapid double-clicks on the same approval card from minting multiple spendable tokens
            if cmid:
                for existing in tokens.values():
                    if not isinstance(existing, dict):
                        continue
                    if (
                        str(existing.get("card_message_id") or "").strip() == cmid
                        and str(existing.get("source_thread") or "").strip() == sthread
                    ):
                        return {"token": "", "duplicate_card_token": True}
            tokens[token] = rec
            _save_token_store_atomic(store_path, tokens)
    return rec


def verify_approval_token(
    cfg: Optional[Dict[str, Any]],
    token: str,
    *,
    chat_id: str = "",
    identity: str = "",
    source_thread: str = "",
    reply_to: str = "",
    direct_review_id: str = "",
    claim: bool = False,
    consume: bool = False,
    claim_id: str = "",
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    """Verify (and optionally claim or consume) a button-click approval token.

    Returns `(ok, reason, record_copy)`.
    - `claim=True` atomically marks the token in-flight under `claim_id` (prevents concurrent
      double-send while allowing clean release on gateway 502 retry).
    - `consume=True` permanently marks the token as `used=True`.
    """
    tok = str(token or "").strip()
    if not tok:
        return False, "missing_approval_token", None

    store_path = get_approval_tokens_path(cfg)
    if not store_path.is_file():
        return False, "invalid_approval_token", None

    lock_path = _approval_tokens_lock_path(store_path)
    store_path.parent.mkdir(parents=True, exist_ok=True)
    now_ts = time.time()
    eff_claim_id = str(claim_id or "").strip() or (uuid.uuid4().hex if claim else "")

    with open(lock_path, "a+", encoding="utf-8") as lf:
        with platform_compat.file_lock(lf, exclusive=True):
            tokens = _load_token_store(store_path)
            rec = tokens.get(tok)
            if not isinstance(rec, dict):
                return False, "invalid_approval_token", None

            if bool(rec.get("used")):
                return False, "approval_token_already_used", dict(rec)

            exp = rec.get("expires_at")
            if type(exp) not in (float, int) or not math.isfinite(exp) or now_ts >= exp:
                return False, "expired_approval_token", dict(rec)

            # Check in-flight claim (stale claims > 120s auto-expire)
            existing_claim = str(rec.get("claimed_by") or "").strip()
            claimed_at = float(rec.get("claimed_at") or 0.0)
            if existing_claim and (now_ts - claimed_at) < 120.0:
                if not eff_claim_id or existing_claim != eff_claim_id:
                    return False, "approval_token_in_flight", dict(rec)

            # Older unscoped cards may record a click but cannot authorize arbitrary sends.
            if not all(isinstance(rec.get(k), str) and rec[k].strip() for k in (
                "target_chat_id", "target_identity", "operator_open_id", "source_thread"
            )):
                return False, "approval_token_missing_scope", dict(rec)
            bound_chat = str(rec.get("target_chat_id") or "").strip()
            req_chat = str(chat_id or "").strip()
            if bound_chat and bound_chat != req_chat:
                return False, "approval_token_chat_mismatch", dict(rec)

            bound_ident = str(rec.get("target_identity") or "").strip()
            req_ident = _normalize_identity(identity, default="") if str(identity or "").strip() else ""
            if bound_ident and bound_ident != req_ident:
                return False, "approval_token_identity_mismatch", dict(rec)

            bound_thread = str(rec.get("source_thread") or "").strip()
            req_thread = str(source_thread or "").strip()
            if bound_thread and bound_thread != req_thread:
                return False, "approval_token_thread_mismatch", dict(rec)

            bound_reply = str(rec.get("target_reply_to") or "").strip()
            req_reply = str(reply_to or "").strip()
            if bound_reply != req_reply:
                return False, "approval_token_reply_to_mismatch", dict(rec)

            if (bool(rec.get("direct_review")) != bool(direct_review_id)
                    or (direct_review_id and rec.get("decision_id") != direct_review_id)):
                return False, "approval_token_decision_mismatch", dict(rec)

            # A direct claim is terminal even if the transport is killed before it returns.
            if consume or (claim and direct_review_id):
                rec["used"] = True
                rec["used_at"] = now_ts
                rec["used_at_iso"] = datetime.now().isoformat(timespec="seconds")
                rec["claimed_by"] = ""
                rec["claimed_at"] = 0.0
                if req_chat:
                    rec["used_chat_id"] = req_chat
                if req_ident:
                    rec["used_identity"] = req_ident
                tokens[tok] = rec
                _save_token_store_atomic(store_path, tokens)
            elif claim:
                rec["claimed_by"] = eff_claim_id
                rec["claimed_at"] = now_ts
                tokens[tok] = rec
                _save_token_store_atomic(store_path, tokens)

            out = dict(rec)
            if eff_claim_id:
                out["_claim_id"] = eff_claim_id
            return True, "approval_token_verified", out


def finalize_approval_token(
    cfg: Optional[Dict[str, Any]],
    token: str,
    *,
    claim_id: str = "",
    mark_used: bool = True,
    release: bool = False,
    used_chat_id: str = "",
    used_identity: str = "",
) -> bool:
    """Complete (`mark_used=True`) or release (`release=True`, e.g. on 502 retry) a claimed token."""
    tok = str(token or "").strip()
    if not tok:
        return False
    store_path = get_approval_tokens_path(cfg)
    if not store_path.is_file():
        return False

    lock_path = _approval_tokens_lock_path(store_path)
    now_ts = time.time()
    with open(lock_path, "a+", encoding="utf-8") as lf:
        with platform_compat.file_lock(lf, exclusive=True):
            tokens = _load_token_store(store_path)
            rec = tokens.get(tok)
            if not isinstance(rec, dict):
                return False
            existing_claim = str(rec.get("claimed_by") or "").strip()
            if claim_id and existing_claim and existing_claim != claim_id:
                return False
            if release:
                rec["claimed_by"] = ""
                rec["claimed_at"] = 0.0
            elif mark_used:
                rec["used"] = True
                rec["used_at"] = now_ts
                rec["used_at_iso"] = datetime.now().isoformat(timespec="seconds")
                rec["claimed_by"] = ""
                rec["claimed_at"] = 0.0
                if used_chat_id:
                    rec["used_chat_id"] = str(used_chat_id).strip()
                if used_identity:
                    rec["used_identity"] = _normalize_identity(used_identity, default="")
            tokens[tok] = rec
            _save_token_store_atomic(store_path, tokens)
            return True
