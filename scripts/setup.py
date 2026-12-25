#!/usr/bin/env python3
"""Interactive initialization wizard and environment doctor for Feishu AI Avatar.

Generates parameterized local configuration under `~/.config/feishu-ai-avatar/`
(never modifies tracked files in the repository):
- `config.json`      : Multi-lane inbox, decision gate, live_chat_guard, bot identity
- `.env`             : Local paths & optional LLM gatekeeper API key (chmod 600)
- `webhook.json`     : Webhook endpoint + HMAC-SHA256 secret (chmod 600)
- LaunchAgent plist  : Optional macOS background service under `~/Library/LaunchAgents/`
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import secrets
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402
import platform_compat  # noqa: E402


def _prompt(label: str, default: str = "", secret: bool = False) -> str:
    suffix = f" [{default}]" if default and not secret else (" [***]" if default and secret else "")
    prompt_str = f"{label}{suffix}: "
    try:
        if secret:
            import getpass

            val = getpass.getpass(prompt_str)
        else:
            val = input(prompt_str)
    except EOFError:
        return default
    val = val.strip()
    return val if val else default


def _prompt_bool(label: str, default: bool = False) -> bool:
    hint = "Y/n" if default else "y/N"
    ans = _prompt(f"{label} ({hint})", "y" if default else "n").lower()
    if ans in ("y", "yes", "1", "true"):
        return True
    if ans in ("n", "no", "0", "false"):
        return False
    return default


def _prompt_choice(label: str, options: List[tuple[str, str]], default_key: str) -> str:
    """Prompt user to pick one option by 1-based number or key (Enter for default)."""
    print(label)
    default_idx = 1
    for idx, (key, desc) in enumerate(options, 1):
        mark = " (default)" if key == default_key else ""
        if key == default_key:
            default_idx = idx
        print(f"     {idx}) {desc}{mark}")
    raw = input(f"   Choose [1-{len(options)} / key, default {default_idx}]: ").strip()
    if not raw:
        return default_key
    if raw.isdigit():
        n = int(raw)
        if 1 <= n <= len(options):
            return options[n - 1][0]
    for key, _ in options:
        if raw.lower() == key.lower():
            return key
    return raw


AUTONOMY_MODE_DESC: Dict[str, str] = {
    "strict": "Strict 谨慎模式（默认推荐）：只读查证与回复起草自动完成；凡对外回复同事/群聊消息均先发草稿/决策卡待主人确认后再发（auto_reply_feishu=false），改码/建单亦受确认约束",
    "balanced": "Balanced 平衡模式：绿灯只读答疑可直接自动回复（auto_reply_feishu=true），黄灯（合 PR/发版/改排期/群公告）干完 95% 弹决策卡等拍板，红灯锁死",
    "turbo": "Turbo 自动模式：只读查证 + 常规改码/建单/群回复直接执行并事后汇报（auto_reply_feishu=true），仅红灯高危操作强拦截",
}

COLLEAGUE_ADDRESS_DESC: Dict[str, str] = {
    "surname_teacher": "姓 + 老师（如 张三 → 张老师）",
    "last_two_chars": "名字后两字（如 ABB → BB，两字名用全名）",
    "full_name": "直呼全名",
}

OWNER_ADDRESS_DESC: Dict[str, str] = {
    "surname_teacher": "姓 + 老师",
    "boss": "老板",
    "first_name": "直呼名字",
}

REPLY_TONE_DESC: Dict[str, str] = {
    "concise_direct": "精炼直接（先给结论，再附关键依据）",
    "warm_polite": "温和礼貌（带自然寒暄与过渡）",
}

LEAD_ACK_DESC: Dict[str, str] = {
    "heavy_only": "仅预计耗时 >30s 的复杂排查/改码任务发 1 句自然确认，短问答静默直出最终结果",
    "silent": "全部静默执行，直接输出最终结果",
}

SPEED_PROFILE_DESC: Dict[str, str] = {
    "smart_split": "智能分流（轻问答用低档快回，代码/排障用高档深想）",
    "fast_economy": "省钱极速（优先低思考档位快速响应）",
    "deep_quality": "全量深度（默认高思考档位，追求极致准确）",
}


def render_personalized_agents_md(
    template_text: str,
    *,
    repo_dir: Path,
    owner_name: str,
    bot_name: str,
    owner_bot_chat_id: str,
    persona: Dict[str, Any],
) -> str:
    """Render `AGENTS.template.md` with workspace variables and personalized persona rules."""
    autonomy = str(persona.get("autonomy_mode") or "strict").strip().lower()
    colleague_style = str(persona.get("colleague_address_style") or "surname_teacher").strip()
    owner_style = str(persona.get("owner_address_style") or "surname_teacher").strip()
    tone = str(persona.get("reply_tone") or "concise_direct").strip()
    in_thread = bool(persona.get("group_reply_in_thread", True))
    lead_ack = str(persona.get("lead_ack_policy") or "heavy_only").strip()
    quiet_hours = str(persona.get("quiet_hours") or "").strip()
    speed_profile = str(persona.get("model_speed_profile") or "smart_split").strip()
    reply_policy_desc = (
        "收紧确认模式（`auto_reply_feishu=false` / `confirm_before_send`）：对外回复同事或群聊前必须先向主人私密机器人通道发草稿决策卡，待主人确认后再带 `--confirmed --execute` 发送（白名单会话除外）"
        if autonomy == "strict"
        else "已显式开启绿灯直发（`auto_reply_feishu=true`）：经核实的常规答疑可直发原会话，黄灯高影响变更仍须弹决策卡确认"
    )

    persona_block = "\n".join(
        [
            "## 个性化协作偏好（由 `scripts/setup.py` 自动生成）",
            "",
            f"- **执行自治模式**：`{autonomy}` — {AUTONOMY_MODE_DESC.get(autonomy, autonomy)}",
            f"- **对外回复消息策略**：{reply_policy_desc}",
            f"- **称呼同事方式**：`{colleague_style}` — {COLLEAGUE_ADDRESS_DESC.get(colleague_style, f'自定义：{colleague_style}')}",
            f"- **称呼主人方式**：`{owner_style}` — {OWNER_ADDRESS_DESC.get(owner_style, f'自定义：{owner_style}')}",
            f"- **回复语气与篇幅**：`{tone}` — {REPLY_TONE_DESC.get(tone, tone)}",
            f"- **群聊防刷屏**：{'默认全部进话题回复（不刷群主界面）' if in_thread else '允许直接回复群主界面'}",
            f"- **先导确认策略**：`{lead_ack}` — {LEAD_ACK_DESC.get(lead_ack, lead_ack)}",
            f"- **免打扰时段**：{quiet_hours if quiet_hours else '未启用（全天候按规则响应）'}",
            f"- **响应速度与深度档位**：`{speed_profile}` — {SPEED_PROFILE_DESC.get(speed_profile, speed_profile)}",
            "",
            "---",
            "",
        ]
    )

    rendered = (
        template_text.replace("<REPO_DIR>", str(repo_dir))
        .replace("<OWNER_NAME>", owner_name or "YourName")
        .replace("<BOT_NAME>", bot_name or "AvatarBot")
        .replace("<OWNER_BOT_DM_CHAT_ID>", owner_bot_chat_id or "<OWNER_BOT_DM_CHAT_ID>")
    )
    if "\n---\n" in rendered:
        head, rest = rendered.split("\n---\n", 1)
        return f"{head}\n---\n\n{persona_block}{rest.lstrip()}"
    return f"{persona_block}{rendered}"


def _write_secure(path: Path, content: str, mode: int = 0o600) -> None:
    platform_compat.atomic_write_text(path, content, mode=mode)


_MAX_INSPECT_BYTES = 512 * 1024
_AUTOMATION_KEYWORD_RE = re.compile(r"(lark|feishu|飞书)", re.IGNORECASE)
_AUTOMATION_ALLOWED_KEYS = frozenset({"name", "status", "prompt", "command", "enabled"})
_AUTOMATION_SECRET_KEY_TOKENS = ("secret", "token", "key", "password", "cookie", "auth")
_AUTOMATION_PAUSED_VALUES = frozenset({"paused", "disabled", "inactive"})
_AUTOMATION_ACTIVE_VALUES = frozenset({"active", "enabled", "running"})


def _strip_toml_scalar(raw_val: str) -> str:
    """Extract a simple TOML scalar string/bool value without evaluating expressions."""
    val = raw_val.strip()
    if not val:
        return ""
    if val[0] in ('"', "'"):
        q = val[0]
        if len(val) >= 6 and val[:3] == q * 3:
            end = val.find(q * 3, 3)
            return val[3:end] if end != -1 else val[3:]
        end = val.find(q, 1)
        return val[1:end] if end != -1 else val[1:]
    # Unquoted scalar: strip inline comment
    if "#" in val:
        val = val.split("#", 1)[0]
    return val.strip()


def _unclosed_multiline_delim(raw_val: str) -> Optional[str]:
    """Return triple-quote delimiter if `raw_val` opens a multi-line TOML string not closed on the same line."""
    v = raw_val.lstrip()
    for delim in ('"""', "'''"):
        if v.startswith(delim):
            rest = v[3:]
            if delim not in rest:
                return delim
            return None
    return None


def _read_text_bounded(path: Path, max_bytes: int = _MAX_INSPECT_BYTES) -> str:
    try:
        if not path.is_file():
            return ""
        with open(path, "rb") as f:
            raw = f.read(max_bytes)
        return raw.decode("utf-8", errors="replace")
    except OSError:
        return ""


def _locate_larkx_package_dir(larkx_dir: Union[Path, str]) -> Optional[Path]:
    """Locate the read-only `larkx` package directory without importing or executing code."""
    base = Path(larkx_dir).expanduser()
    if not base.exists():
        return None
    direct_candidates = [
        base / "larkx",
        base / "src" / "larkx",
        base / ".venv" / "Lib" / "site-packages" / "larkx",
        base / "venv" / "Lib" / "site-packages" / "larkx",
    ]
    for cand in direct_candidates:
        if cand.is_dir():
            return cand
    for venv_name in (".venv", "venv"):
        lib_dir = base / venv_name / "lib"
        if lib_dir.is_dir():
            for py_dir in sorted(lib_dir.glob("python*")):
                cand = py_dir / "site-packages" / "larkx"
                if cand.is_dir():
                    return cand
    return None


def detect_larkx_capabilities(larkx_dir: Union[Path, str]) -> Dict[str, Any]:
    """Read-only inspection of a local LarkAgentX checkout/venv to distinguish upstream vs enhanced builds.

    Never imports or executes any code from `larkx_dir`.
    """
    pkg_dir = _locate_larkx_package_dir(larkx_dir)
    if pkg_dir is None:
        return {
            "found": False,
            "package_dir": "",
            "tier": "unknown",
            "listener_health": False,
            "incremental_backfill": False,
            "reaction_watch_fallback": False,
            "refetch_by_ids": False,
        }

    client_txt = _read_text_bounded(pkg_dir / "client.py")
    storage_txt = _read_text_bounded(pkg_dir / "storage.py")
    health_sources = [
        _read_text_bounded(pkg_dir / name)
        for name in ("cli.py", "ws.py", "listener.py", "health.py")
    ]
    health_blob = "\n".join(health_sources)

    has_listener_health = "listener_health" in health_blob
    has_incremental_backfill = bool(
        re.search(r"\bdef\s+pull_active_feed\b", client_txt)
        and re.search(r"\bdef\s+get_chats_info\b", client_txt)
    )
    has_reaction_fallback = bool(
        re.search(r"\bdef\s+pull_reactions\b", client_txt)
        and re.search(r"\bdef\s+save_reaction\b", storage_txt)
    )
    has_refetch_by_ids = bool(re.search(r"\bdef\s+pull_messages_by_ids\b", client_txt))

    is_enhanced = any((has_listener_health, has_incremental_backfill, has_reaction_fallback))
    return {
        "found": True,
        "package_dir": str(pkg_dir),
        "tier": "enhanced" if is_enhanced else "standard",
        "listener_health": has_listener_health,
        "incremental_backfill": has_incremental_backfill,
        "reaction_watch_fallback": has_reaction_fallback,
        "refetch_by_ids": has_refetch_by_ids,
    }


def detect_agent_runtimes(home_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Read-only probe of installed coding agent runtimes (T3 Code / Claude Code / Codex).

    Helps setup and `--doctor` recommend Mode A (T3 Code full orchestration) instead of
    silently falling back to ad-hoc stateless draft scripts.
    """
    home = Path(home_dir).expanduser() if home_dir is not None else Path.home()
    t3_dir = home / ".t3"
    t3_bin = shutil.which("t3") or ""
    claude_bin = shutil.which("claude") or ""
    codex_bin = shutil.which("codex") or ""
    has_t3 = t3_dir.is_dir() or bool(t3_bin)
    return {
        "t3_detected": has_t3,
        "t3_dir": str(t3_dir) if t3_dir.is_dir() else "",
        "t3_bin": t3_bin,
        "claude_bin": claude_bin,
        "codex_bin": codex_bin,
        "recommended_mode": "mode_a_t3_orchestration" if has_t3 else "mode_a_install_t3_or_custom_webhook",
    }


def detect_conflicting_automations(home_dir: Optional[Path] = None) -> List[Dict[str, Any]]:
    """Scan `~/.codex/automations` strictly for `automation.toml` files without reading secrets.

    - Only opens files named `automation.toml` (ignores sibling `.toml` files such as `secrets.toml`).
    - Streams the entire file line-by-line (no 32 KiB truncation) so trailing `status = "PAUSED"`
      is always parsed accurately.
    - Skips any key whose name suggests credentials (`secret`, `token`, `key`, `password`, `cookie`, `auth`),
      inspecting only `name`, `status`, `prompt`, `command`, and `enabled`.
    - Returns a list of dicts: `{"path": Path, "name": str, "status": "active" | "unknown"}`.
      Entries explicitly marked `PAUSED` / `DISABLED` / `INACTIVE` or `enabled = false` are excluded.
    """
    home = Path(home_dir).expanduser() if home_dir is not None else Path.home()
    auto_root = home / ".codex" / "automations"
    if not auto_root.is_dir():
        return []

    candidates: List[Dict[str, Any]] = []
    seen: set[Path] = set()
    for pat in ("automation.toml", "*/automation.toml"):
        for path in sorted(auto_root.glob(pat)):
            if not path.is_file() or path in seen:
                continue
            seen.add(path)
            parent_match = bool(
                path.parent != auto_root and _AUTOMATION_KEYWORD_RE.search(path.parent.name)
            )
            keyword_matched = parent_match
            parsed_name = ""
            status_state = "unknown"
            multiline_delim: Optional[str] = None
            multiline_key: Optional[str] = None

            try:
                with open(path, "r", encoding="utf-8", errors="replace") as f:
                    for raw_line in f:
                        if multiline_delim is not None:
                            closing_idx = raw_line.find(multiline_delim)
                            chunk = raw_line[:closing_idx] if closing_idx != -1 else raw_line
                            if multiline_key in ("name", "prompt", "command") and _AUTOMATION_KEYWORD_RE.search(chunk):
                                keyword_matched = True
                            if closing_idx != -1:
                                multiline_delim = None
                                multiline_key = None
                            continue

                        stripped = raw_line.strip()
                        if not stripped or stripped.startswith("#") or stripped.startswith("["):
                            continue
                        if "=" not in stripped:
                            continue
                        raw_key, raw_val = stripped.split("=", 1)
                        key = raw_key.strip().strip('"').strip("'").lower()
                        unclosed = _unclosed_multiline_delim(raw_val)

                        # Never inspect values of keys that may contain credentials
                        if any(tok in key for tok in _AUTOMATION_SECRET_KEY_TOKENS):
                            if unclosed is not None:
                                multiline_delim = unclosed
                                multiline_key = None
                            continue

                        if key not in _AUTOMATION_ALLOWED_KEYS:
                            if unclosed is not None:
                                multiline_delim = unclosed
                                multiline_key = None
                            continue

                        if unclosed is not None:
                            multiline_delim = unclosed
                            multiline_key = key
                            first_chunk = raw_val.lstrip()[3:]
                            if key in ("name", "prompt", "command") and _AUTOMATION_KEYWORD_RE.search(first_chunk):
                                keyword_matched = True
                            continue

                        scalar = _strip_toml_scalar(raw_val)
                        if key == "status":
                            low_st = scalar.lower()
                            if low_st in _AUTOMATION_PAUSED_VALUES:
                                status_state = "paused"
                            elif low_st in _AUTOMATION_ACTIVE_VALUES:
                                status_state = "active"
                        elif key == "enabled":
                            low_en = scalar.lower()
                            if low_en == "false":
                                status_state = "paused"
                            elif low_en == "true" and status_state != "paused":
                                status_state = "active"
                        elif key == "name":
                            if scalar:
                                parsed_name = scalar
                            if _AUTOMATION_KEYWORD_RE.search(scalar):
                                keyword_matched = True
                        elif key in ("prompt", "command"):
                            if _AUTOMATION_KEYWORD_RE.search(scalar):
                                keyword_matched = True
            except OSError:
                continue

            if status_state == "paused":
                continue
            if keyword_matched:
                candidates.append(
                    {
                        "path": path,
                        "name": parsed_name or path.parent.name,
                        "status": status_state,
                    }
                )
    return candidates


def render_launchagent_plist(
    *,
    label: str,
    python_bin: str,
    repo_dir: Path,
    user_home: Path,
    config_path: Path,
    state_dir: Path,
    larkx_dir: Path,
    log_path: Path,
) -> str:
    template_path = REPO_ROOT / "deploy" / "com.feishu-ai-avatar.daemon.plist.template"
    raw = template_path.read_text(encoding="utf-8")
    replacements = {
        "__LAUNCHD_LABEL__": label,
        "__PYTHON_BIN__": python_bin,
        "__REPO_DIR__": str(repo_dir.resolve()),
        "__USER_HOME__": str(user_home.resolve()),
        "__CONFIG_PATH__": str(config_path.resolve()),
        "__STATE_DIR__": str(state_dir.resolve()),
        "__LARKX_DIR__": str(larkx_dir.resolve()),
        "__LOG_PATH__": str(log_path),
    }
    for k, v in replacements.items():
        raw = raw.replace(k, v)
    return raw


def run_doctor(state_dir: Path, config_path: Path, env_path: Path) -> int:
    print("=== Feishu AI Avatar Doctor ===\n")
    ok_all = True

    def check(name: str, passed: bool, detail: str, warn_only: bool = False) -> None:
        nonlocal ok_all
        tag = "OK  " if passed else ("WARN" if warn_only else "FAIL")
        if not passed and not warn_only:
            ok_all = False
        print(f"[{tag}] {name}: {detail}")

    py_cmd = "python" if platform_compat.IS_WINDOWS else "python3"
    py_ver = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    check("Python >= 3.10", sys.version_info >= (3, 10), f"{py_ver} ({sys.executable})")

    if platform_compat.IS_WINDOWS:
        pythonw = platform_compat.find_pythonw(sys.executable)
        has_pythonw = pythonw.name.lower() == "pythonw.exe" and pythonw.is_file()
        check(
            "Windows pythonw.exe (windowless background daemon)",
            has_pythonw,
            str(pythonw) if has_pythonw else f"Not found next to {sys.executable} (will fall back to python.exe)",
            warn_only=True,
        )
        is_admin = platform_compat.is_windows_admin()
        check(
            "Windows privilege level (standard user recommended)",
            not is_admin,
            "Standard user (recommended)"
            if not is_admin
            else "Running as Administrator — switch to a standard (non-admin) PowerShell window to avoid elevated orphan listener processes that standard CIM cannot inspect or stop",
            warn_only=True,
        )

    cfg_exists = config_path.is_file()
    cfg_data: Dict[str, Any] = {}
    if cfg_exists:
        try:
            cfg_data = json.loads(config_path.read_text(encoding="utf-8"))
            check("Config JSON", True, str(config_path))
        except Exception as e:
            check("Config JSON", False, f"Invalid JSON at {config_path}: {e}")
    else:
        check("Config JSON", False, f"Missing {config_path} — run `{py_cmd} scripts/setup.py`")

    env_exists = env_path.is_file()
    env_vals = avatar_paths.load_dotenv_file(env_path) if env_exists else {}
    check(".env file", env_exists, str(env_path) if env_exists else f"Not found at {env_path}", warn_only=True)

    larkx_dir = avatar_paths.get_larkx_dir(env_vals.get("LARKX_DIR"))
    larkx_venv = platform_compat.find_existing_venv_python(larkx_dir)
    has_larkx_venv = larkx_venv is not None
    check(
        "LarkAgentX checkout",
        has_larkx_venv,
        f"{larkx_dir} ({larkx_venv})" if has_larkx_venv else f"Not found at {larkx_dir} (set LARKX_DIR)",
        warn_only=True,
    )
    lx_caps = detect_larkx_capabilities(larkx_dir)
    if lx_caps["found"]:
        tier_label = (
            "enhanced (custom extensions detected)"
            if lx_caps["tier"] == "enhanced"
            else "standard upstream (e.g. larkx 2.1.0)"
        )
        cap_flags = [
            f"health={'yes' if lx_caps['listener_health'] else 'no'}",
            f"backfill={'yes' if lx_caps['incremental_backfill'] else 'no'}",
            f"reaction_poll={'yes' if lx_caps['reaction_watch_fallback'] else 'no'}",
        ]
        check(
            "LarkAgentX capability tier",
            True,
            f"{tier_label} [{', '.join(cap_flags)}] ({lx_caps['package_dir']})",
            warn_only=True,
        )
        bf_enabled = bool(((cfg_data.get("listener") or {}).get("incremental_backfill") or {}).get("enabled", False))
        rf_enabled = bool(((cfg_data.get("reaction_watch") or {}).get("fallback_poll") or {}).get("enabled", False))
        mismatch_items: List[str] = []
        if bf_enabled and not lx_caps["incremental_backfill"]:
            mismatch_items.append("listener.incremental_backfill.enabled=true")
        if rf_enabled and not lx_caps["reaction_watch_fallback"]:
            mismatch_items.append("reaction_watch.fallback_poll.enabled=true")
        if mismatch_items:
            check(
                "LarkAgentX config compatibility",
                False,
                f"Enabled features require enhanced larkx: {', '.join(mismatch_items)} — set to false for standard upstream larkx",
                warn_only=True,
            )
    else:
        check(
            "LarkAgentX capability tier",
            False,
            f"Unable to locate larkx package under {larkx_dir}",
            warn_only=True,
        )
    larkx_env_file = larkx_dir / ".env"
    if larkx_env_file.is_file():
        lx_env = avatar_paths.load_dotenv_file(larkx_env_file)
        safe_backend = lx_env.get("LARKX_AGENT_BACKEND", "").lower() == "none"
        safe_mark_read = lx_env.get("LARKX_MARK_READ", "").lower() == "false"
        check(
            "LarkAgentX receive-only safety",
            safe_backend and safe_mark_read,
            "LARKX_AGENT_BACKEND=none & LARKX_MARK_READ=false"
            if (safe_backend and safe_mark_read)
            else f"Expected LARKX_AGENT_BACKEND=none and LARKX_MARK_READ=false in {larkx_env_file}",
            warn_only=True,
        )

    wh_raw = ((cfg_data.get("listener") or {}).get("webhook_config_file")) or str(state_dir / "webhook.json")
    wh_path = Path(str(wh_raw)).expanduser()
    if not wh_path.is_file():
        check("Webhook config", False, f"Missing {wh_path}", warn_only=True)
    else:
        wh_ok = True
        wh_notes: List[str] = []
        try:
            wh_data = json.loads(wh_path.read_text(encoding="utf-8"))
            if not isinstance(wh_data, dict):
                wh_ok = False
                wh_notes.append("invalid JSON object")
            else:
                wh_url = str(wh_data.get("webhook_url") or "").strip()
                wh_sec = str(wh_data.get("secret") or "").strip()
                wh_hdr = str(wh_data.get("signature_header") or "").strip()
                wh_legacy_hdr = str(wh_data.get("header_signature_name") or "").strip()
                if not wh_url:
                    wh_ok = False
                    wh_notes.append("missing webhook_url")
                if not wh_sec or "replace-with-your" in wh_sec:
                    wh_ok = False
                    wh_notes.append("missing/placeholder secret")
                if not wh_hdr and wh_legacy_hdr:
                    wh_ok = False
                    wh_notes.append(
                        "uses legacy key 'header_signature_name' instead of 'signature_header' "
                        "(rename to 'signature_header' to prevent 401 mismatches)"
                    )
                elif not wh_hdr:
                    wh_notes.append("signature_header omitted (defaults to x-feishu-inbox-sig)")
        except Exception as exc:
            wh_ok = False
            wh_notes.append(f"parse error: {exc}")
        wh_detail = f"{wh_path}" + (f" ({'; '.join(wh_notes)})" if wh_notes else " (valid)")
        check("Webhook config", wh_ok, wh_detail, warn_only=True)

    ic_cfg = cfg_data.get("interactive_cards") or {} if cfg_exists else {}
    wb_cfg = ic_cfg.get("review_workbench") if isinstance(ic_cfg.get("review_workbench"), dict) else {}
    wb_enabled = bool(wb_cfg.get("enabled", False))
    wb_strat = str(wb_cfg.get("refresh_strategy") or "bump_on_new")
    wb_detail = (
        f"ENABLED (3-Tab persistent card, refresh_strategy={wb_strat})"
        if wb_enabled
        else "disabled (standalone decision cards; recommended ON for strict review mode)"
    )
    check("Review Mode Persistent Workbench Card", True, wb_detail, warn_only=True)

    runtimes = detect_agent_runtimes()
    if runtimes["t3_detected"]:
        t3_loc = runtimes["t3_bin"] or runtimes["t3_dir"]
        check(
            "Agent runtime (T3 Code recommended)",
            True,
            f"T3 Code detected ({t3_loc}) — recommended Mode A (Webhook Scheduled Task with freshSession: true)",
            warn_only=True,
        )
    else:
        found_alts = [n for n, p in (("claude", runtimes["claude_bin"]), ("codex", runtimes["codex_bin"])) if p]
        alt_note = f"Found {', '.join(found_alts)}" if found_alts else "None detected in PATH"
        check(
            "Agent runtime (T3 Code recommended)",
            False,
            f"T3 Code not detected ({alt_note}) — install T3 Code for full multi-thread orchestration (Mode A), or wire webhook.json to your custom agent",
            warn_only=True,
        )

    lark_cli = platform_compat.find_lark_cli()
    check("Official lark-cli (optional bot/API engine)", bool(lark_cli), lark_cli or "Not in PATH (optional; needed for built-in owner_bot_dm cards)", warn_only=True)

    ffmpeg = shutil.which("ffmpeg")
    ffmpeg_hint = "Not in PATH (install via `winget install Gyan.FFmpeg` for multimodal audio/video gating)" if platform_compat.IS_WINDOWS else "Not in PATH (optional; needed for multimodal audio/video gating)"
    check("ffmpeg (optional multimodal audio/video gate)", bool(ffmpeg), ffmpeg or ffmpeg_hint, warn_only=True)

    try:
        import PIL  # noqa: F401

        pil_ok = True
    except Exception:
        pil_ok = False
    check("Pillow (optional multimodal image gate)", pil_ok, "Installed" if pil_ok else "Not installed (optional)", warn_only=True)

    gate_enabled = bool((cfg_data.get("decision_gate") or {}).get("enabled", True)) if cfg_exists else True
    gate_key = os.environ.get("GATE_API_KEY") or env_vals.get("GATE_API_KEY") or os.environ.get("OPENAI_API_KEY") or ""
    if gate_key:
        gate_detail = "Configured"
        gate_ok = True
    elif not gate_enabled:
        gate_detail = "Disabled in config.json (decision_gate.enabled=false; Layer-1 deterministic rules only)"
        gate_ok = True
    else:
        gate_detail = (
            f"EMPTY while decision_gate.enabled=true — ALL non-noise messages will bypass LLM gating via fail-open! "
            f"Set GATE_API_KEY in {env_path} or explicitly set decision_gate.enabled=false"
        )
        gate_ok = False
    check(
        "Layer-2 LLM Gate API Key",
        gate_ok,
        gate_detail,
        warn_only=True,
    )

    perms_cfg = cfg_data.get("permissions") or {} if cfg_exists else {}
    auto_reply_enabled = perms_cfg.get("auto_reply_feishu") is True
    allowlist_cnt = len([x for x in (perms_cfg.get("auto_reply_allowlist_chat_ids") or []) if str(x).strip()])
    persona_cfg = cfg_data.get("persona") or {} if cfg_exists else {}
    autonomy_mode = str(persona_cfg.get("autonomy_mode") or "strict").strip().lower()

    owner_bot = cfg_data.get("owner_bot_dm") or {} if cfg_exists else {}
    owner_bot_ids = [str(x).strip() for x in (owner_bot.get("chat_ids") or []) if str(x).strip()]
    if str(owner_bot.get("chat_id") or "").strip():
        owner_bot_ids.insert(0, str(owner_bot["chat_id"]).strip())
    has_owner_chat = bool(owner_bot_ids)
    has_owner_open_id = bool(str(owner_bot.get("owner_open_id") or "").strip())
    has_owner_bot = has_owner_chat and has_owner_open_id
    if has_owner_bot:
        owner_bot_detail = f"Configured (chat_id={owner_bot_ids[0]}, bot={owner_bot.get('bot_name', '')})"
    elif has_owner_chat and not has_owner_open_id:
        owner_bot_detail = (
            f"INCOMPLETE: chat_id={owner_bot_ids[0]} is set, but owner_open_id (ou_...) is missing — "
            "feishu_reply.py will reject bot DM pushes with OWNER_OPEN_ID_MISSING until owner_open_id is configured!"
        )
    elif not auto_reply_enabled:
        owner_bot_detail = (
            "NOT CONFIGURED (recommended in default confirm_before_send mode so draft reply approval cards "
            "can reach you in Feishu; configure both --owner-bot-chat-id and --owner-open-id via setup.py)"
        )
    else:
        owner_bot_detail = "Not configured (optional; configure owner_bot_dm via setup.py to receive approval cards)"
    check(
        "Built-in Owner Bot DM approval channel",
        has_owner_bot,
        owner_bot_detail,
        warn_only=True,
    )

    import identity_policy  # noqa: WPS433

    approval_mode = identity_policy.get_approval_mode(cfg_data if cfg_exists else {})
    ir_cfg = identity_policy.get_identity_routing_config(cfg_data if cfg_exists else {})
    policy_consistent = not (
        (autonomy_mode == "strict" and auto_reply_enabled)
        or (autonomy_mode in ("balanced", "turbo") and not auto_reply_enabled)
    )
    policy_detail = (
        f"confirm_before_send (auto_reply_feishu=false, human confirmation required before external sends; allowlist={allowlist_cnt}, approval_mode={approval_mode})"
        if not auto_reply_enabled
        else f"auto_reply_feishu=true (direct external replies enabled; reply_flow={perms_cfg.get('reply_flow', 'direct_reply_via_feishu_reply_wrapper')}, approval_mode={approval_mode})"
    )
    if ir_cfg["enabled"]:
        u_id = ir_cfg["identities"]["user"]
        b_id = ir_cfg["identities"]["bot"]
        u_am = u_id["approval_mode"] or approval_mode
        b_am = b_id["approval_mode"] or approval_mode
        policy_detail += (
            f" | dual_identity=ON (user={u_id['autonomy_mode']}/{u_id['approval_policy']}/{u_am}"
            + (f" master={u_id['master_thread_id']}" if u_id["master_thread_id"] else "")
            + f", bot={b_id['autonomy_mode']}/{b_id['approval_policy']}/{b_am}"
            + (f" master={b_id['master_thread_id']}" if b_id["master_thread_id"] else "")
            + f", both_mentions_precedence={ir_cfg['both_mentions_precedence']})"
        )
    if cfg_exists and not policy_consistent:
        policy_detail += f" — WARNING: persona.autonomy_mode='{autonomy_mode}' disagrees with permissions.auto_reply_feishu={auto_reply_enabled}"
    check(
        "External reply policy",
        policy_consistent,
        policy_detail,
        warn_only=True,
    )
    if identity_policy.is_any_card_button_only_mode(cfg_data if cfg_exists else {}):
        ic_cfg = cfg_data.get("interactive_cards") if isinstance(cfg_data.get("interactive_cards"), dict) else {}
        cb_enabled = bool(ic_cfg.get("callback_bus_enabled", False))
        btn_ready = has_owner_bot and cb_enabled
        btn_detail = (
            "Strict card_button_only mode active (owner_bot_dm + callback_bus_enabled ready; text/emoji confirm shortcuts disabled)"
            if btn_ready
            else "Strict card_button_only mode active, but requires both owner_bot_dm and interactive_cards.callback_bus_enabled=true (card_callback_daemon.py) to issue button approval tokens!"
        )
        check(
            "Strict button-only approval readiness",
            btn_ready,
            btn_detail,
            warn_only=True,
        )

    try:
        import memory_provider  # noqa: WPS433

        mp = memory_provider.build_memory_provider(cfg_data if cfg_exists else {})
        mp_h = mp.health_check(timeout=1.5)
        check(
            f"MemoryProvider plugin ({mp.mode})",
            bool(mp_h.get("ok")),
            str(mp_h.get("detail") or mp.mode),
            warn_only=True,
        )
    except Exception as exc:
        check("MemoryProvider plugin", False, f"load error: {exc}", warn_only=True)

    try:
        import channel_adapter  # noqa: WPS433

        ext_adapters = channel_adapter.load_external_channel_adapters(cfg_data if cfg_exists else {})
        if ext_adapters:
            for ad in ext_adapters:
                ah = ad.health_check()
                check(
                    f"External ChannelAdapter ({ad.channel_name})",
                    bool(ah.get("ok")),
                    f"lane={ad.merge_into_lane}, queue={'ok' if ah.get('queue_exists') else 'missing'}",
                    warn_only=True,
                )
        else:
            check(
                "External ChannelAdapter plugins",
                True,
                "Feishu built-in active; 0 external channel plugins enabled (optional via channels.external)",
                warn_only=True,
            )
    except Exception as exc:
        check("External ChannelAdapter plugins", False, f"load error: {exc}", warn_only=True)

    legacy_automations = detect_conflicting_automations()
    if legacy_automations:
        formatted = []
        for entry in legacy_automations[:5]:
            p = entry["path"] if isinstance(entry, dict) else entry
            st = entry.get("status", "unknown") if isinstance(entry, dict) else "unknown"
            label = f"{p.parent.name}/{p.name}" if p.parent.name != "automations" else p.name
            formatted.append(f"{label}(status={st})")
        sample_names = ", ".join(formatted)
        check(
            "Conflicting legacy polling automations",
            False,
            f"Found {len(legacy_automations)} candidate(s) under ~/.codex/automations ({sample_names}) — disable/pause old scheduled Feishu polling before enabling the real-time daemon to avoid duplicate replies",
            warn_only=True,
        )
    else:
        check(
            "Conflicting legacy polling automations",
            True,
            "None detected under ~/.codex/automations",
            warn_only=True,
        )

    print("")
    if ok_all:
        print("Doctor summary: Core setup looks healthy.")
        return 0
    print(f"Doctor summary: Fix FAIL items above and re-run `{py_cmd} scripts/setup.py --doctor`.")
    return 1


def main() -> int:
    platform_compat.ensure_utf8_stdio()
    parser = argparse.ArgumentParser(description="Interactive setup wizard & doctor for Feishu AI Avatar")
    parser.add_argument("--state-dir", default=str(avatar_paths.get_state_dir()), help="Target state/config directory")
    parser.add_argument("--non-interactive", action="store_true", help="Use defaults/flags without interactive prompts")
    parser.add_argument("--owner-name", default="", help="Your Feishu display name for @mention detection")
    parser.add_argument("--bot-name", default="AvatarBot", help="Optional Feishu bot display name")
    parser.add_argument("--owner-bot-chat-id", default="", help="Optional Feishu P2P chat_id with your self-built bot (for built-in card approvals)")
    parser.add_argument("--owner-open-id", default="", help="Optional owner Feishu open_id (ou_...) for built-in owner_bot_dm cards")
    parser.add_argument("--larkx-dir", default="", help="Path to local LarkAgentX checkout")
    parser.add_argument("--webhook-url", default="http://127.0.0.1:8787/webhook/feishu-inbox", help="Agent webhook URL")
    parser.add_argument("--gate-base-url", default="https://api.openai.com/v1", help="Layer-2 LLM gate base URL")
    parser.add_argument("--gate-model", default="gpt-4o-mini", help="Layer-2 LLM gate model")
    parser.add_argument("--gate-api-key", default="", help="Optional Layer-2 LLM gate API key (prefer env GATE_API_KEY in scripts)")
    parser.add_argument("--install-launchagent", action="store_true", help="Render macOS LaunchAgent plist")
    parser.add_argument("--autonomy-mode", default="strict", choices=["strict", "balanced", "turbo"], help="Execution & reply autonomy mode: strict (default, confirm external replies) / balanced / turbo")
    parser.add_argument("--approval-mode", default="standard", choices=["standard", "card_button_only"], help="Approval strictness: standard (default) or card_button_only (requires verified interactive card-button click token)")
    parser.add_argument("--enable-identity-routing", action="store_true", help="Enable decoupled dual-identity routing (separate autonomy, approval, and master controller for personal user vs bot)")
    parser.add_argument("--user-autonomy-mode", default="", choices=["", "strict", "balanced", "turbo"], help="Optional per-identity autonomy mode for personal user replies (default: inherit --autonomy-mode)")
    parser.add_argument("--bot-autonomy-mode", default="", choices=["", "strict", "balanced", "turbo"], help="Optional per-identity autonomy mode for bot replies (default: inherit --autonomy-mode)")
    parser.add_argument("--user-approval-mode", default="", choices=["", "standard", "card_button_only"], help="Optional per-identity approval strictness for personal user replies (default: inherit --approval-mode)")
    parser.add_argument("--bot-approval-mode", default="", choices=["", "standard", "card_button_only"], help="Optional per-identity approval strictness for bot replies (default: inherit --approval-mode)")
    parser.add_argument("--user-master-thread-id", default="", help="Optional dedicated smart-reply master thread ID for personal user identity")
    parser.add_argument("--bot-master-thread-id", default="", help="Optional dedicated smart-reply master thread ID for bot identity")
    parser.add_argument("--colleague-address-style", default="surname_teacher", help="How AI addresses colleagues (surname_teacher / last_two_chars / full_name / custom)")
    parser.add_argument("--owner-address-style", default="surname_teacher", help="How AI addresses owner (surname_teacher / boss / first_name / custom)")
    parser.add_argument("--reply-tone", default="concise_direct", choices=["concise_direct", "warm_polite"], help="Reply tone preference")
    parser.add_argument("--no-group-reply-in-thread", action="store_true", help="Allow group replies in main stream instead of topic threads")
    parser.add_argument("--lead-ack-policy", default="heavy_only", choices=["heavy_only", "silent"], help="Lead acknowledgement policy")
    parser.add_argument("--quiet-hours", default="", help="Optional quiet hours window, e.g. 22:00-08:30")
    parser.add_argument("--model-speed-profile", default="smart_split", choices=["smart_split", "fast_economy", "deep_quality"], help="Model speed vs depth preference")
    parser.add_argument("--review-workbench", dest="review_workbench", action="store_true", default=None, help="Enable persistent 3-Tab Review Workbench Card in owner_bot_dm (default: auto-ON for strict review mode, OFF for balanced/turbo)")
    parser.add_argument("--no-review-workbench", dest="review_workbench", action="store_false", help="Disable persistent 3-Tab Review Workbench Card (use standalone approval cards)")
    parser.add_argument("--workbench-refresh-strategy", default="bump_on_new", choices=["bump_on_new", "in_place_only"], help="Review Workbench Card refresh strategy: bump_on_new (default, preserves Feishu unread red dot) or in_place_only")
    parser.add_argument("--agents-md-out", default="", help="Optional path to render personalized AGENTS.md (default: <state_dir>/AGENTS.md)")
    parser.add_argument("--force", action="store_true", help="Overwrite existing config.json / webhook.json / .env / AGENTS.md")
    parser.add_argument("--doctor", action="store_true", help="Run environment diagnostics only")
    args = parser.parse_args()

    state_dir = Path(args.state_dir).expanduser()
    config_path = state_dir / "config.json"
    env_path = state_dir / ".env"
    webhook_path = state_dir / "webhook.json"

    if args.doctor:
        return run_doctor(state_dir, config_path, env_path)

    print("=== Feishu AI Avatar Setup Wizard ===")
    print(f"State directory: {state_dir}\n")

    default_owner = args.owner_name or os.environ.get("FEISHU_AVATAR_OWNER_NAME") or "YourName"
    default_larkx = args.larkx_dir or str(avatar_paths.get_larkx_dir())
    default_bot = args.bot_name or "AvatarBot"

    if args.non_interactive:
        owner_name = default_owner
        mention_names = [owner_name]
        bot_name = default_bot
        owner_bot_chat_id = args.owner_bot_chat_id.strip()
        owner_open_id = args.owner_open_id.strip()
        larkx_dir = Path(default_larkx).expanduser()
        webhook_url = args.webhook_url
        webhook_secret = secrets.token_hex(24)
        gate_base_url = args.gate_base_url
        gate_model = args.gate_model
        gate_api_key = args.gate_api_key or os.environ.get("GATE_API_KEY", "")
        install_la = args.install_launchagent and (not platform_compat.IS_WINDOWS) and platform.system() == "Darwin"
        persona: Dict[str, Any] = {
            "autonomy_mode": args.autonomy_mode,
            "colleague_address_style": args.colleague_address_style,
            "owner_address_style": args.owner_address_style,
            "reply_tone": args.reply_tone,
            "group_reply_in_thread": not bool(args.no_group_reply_in_thread),
            "lead_ack_policy": args.lead_ack_policy,
            "quiet_hours": args.quiet_hours.strip(),
            "model_speed_profile": args.model_speed_profile,
        }
    else:
        runtimes = detect_agent_runtimes()
        if runtimes["t3_detected"]:
            print(f"[INFO] Detected T3 Code ({runtimes['t3_bin'] or runtimes['t3_dir']}). Recommended: Mode A (T3 Code Webhook Scheduled Task with freshSession: true).\n")
        owner_name = _prompt("1. Your Feishu display name (for group @mention matching)", default_owner)
        extra_mentions = _prompt("   Additional @mention aliases (comma-separated, optional)", "")
        mention_names: List[str] = [owner_name]
        for x in extra_mentions.split(","):
            s = x.strip()
            if s and s not in mention_names:
                mention_names.append(s)

        bot_name = _prompt("2. Feishu Bot display name (optional, for built-in dual-identity & approval cards)", default_bot)
        owner_bot_chat_id = _prompt("   Owner <-> Bot P2P chat_id (recommended for default draft approval cards)", args.owner_bot_chat_id)
        if owner_bot_chat_id:
            owner_open_id = _prompt(
                "   Owner Feishu open_id (ou_..., REQUIRED together with chat_id for bot DM cards)",
                args.owner_open_id,
            )
        else:
            owner_open_id = _prompt("   Owner Feishu open_id (ou_..., optional if chat_id is empty)", args.owner_open_id)
        larkx_dir = Path(_prompt("3. Local LarkAgentX directory", default_larkx)).expanduser()
        webhook_url = _prompt(
            "4. Agent wakeup Webhook URL (T3 Code Scheduled Task / local bridge / custom HTTP)",
            args.webhook_url,
        )
        webhook_secret = _prompt("   Webhook HMAC-SHA256 secret (Enter to auto-generate)", "") or secrets.token_hex(24)
        gate_base_url = _prompt("5. Layer-2 LLM Gate Base URL (any OpenAI-compatible /v1 endpoint)", args.gate_base_url)
        gate_model = _prompt("   Layer-2 LLM Gate Model", args.gate_model)
        gate_api_key = _prompt("   Layer-2 LLM Gate API Key (leave empty ONLY if you accept fail-open mode)", "", secret=True)
        install_la = (
            _prompt_bool("6. Generate macOS LaunchAgent plist for background daemon?", default=False)
            if (not platform_compat.IS_WINDOWS and platform.system() == "Darwin")
            else False
        )
        print("\n--- 7. Personalization & Autonomy Preferences (press Enter for recommended defaults) ---")
        autonomy_mode = _prompt_choice(
            "   7a. Execution & external reply autonomy mode:",
            [
                ("strict", "Strict (recommended default) — confirm external replies via draft/approval card before sending"),
                ("balanced", "Balanced — green-light Q&A auto-replies directly, yellow pauses with approval card, red locked"),
                ("turbo", "Turbo — auto-execute green + routine tasks & replies, block red-light only"),
            ],
            args.autonomy_mode,
        )
        colleague_address_style = _prompt_choice(
            "   7b. How should AI address colleagues?",
            [
                ("surname_teacher", "Surname + 老师 (e.g. 张老师)"),
                ("last_two_chars", "Last two characters of given name (e.g. ABB -> BB)"),
                ("full_name", "Full display name"),
                ("custom", "Custom style (type on next line)"),
            ],
            args.colleague_address_style,
        )
        if colleague_address_style == "custom":
            colleague_address_style = _prompt("      Custom colleague address style", "surname_teacher")
        owner_address_style = _prompt_choice(
            "   7c. How should AI address you (the owner)?",
            [
                ("surname_teacher", "Surname + 老师"),
                ("boss", "老板"),
                ("first_name", "First/given name directly"),
                ("custom", "Custom style (type on next line)"),
            ],
            args.owner_address_style,
        )
        if owner_address_style == "custom":
            owner_address_style = _prompt("      Custom owner address style", "surname_teacher")
        reply_tone = _prompt_choice(
            "   7d. Reply tone & conciseness:",
            [
                ("concise_direct", "Concise & direct (conclusion first)"),
                ("warm_polite", "Warm & polite (with brief greeting)"),
            ],
            args.reply_tone,
        )
        group_reply_in_thread = _prompt_bool("   7e. Keep group replies inside topic threads by default?", default=True)
        lead_ack_policy = _prompt_choice(
            "   7f. Lead acknowledgement before heavy tasks:",
            [
                ("heavy_only", "Only for heavy >30s investigations (recommended)"),
                ("silent", "Always silent until final answer is ready"),
            ],
            args.lead_ack_policy,
        )
        quiet_hours = _prompt("   7g. Optional quiet hours (e.g. 22:00-08:30, Enter to disable)", args.quiet_hours)
        model_speed_profile = _prompt_choice(
            "   7h. Model speed vs reasoning depth:",
            [
                ("smart_split", "Smart split (fast for Q&A, deep for code/debug)"),
                ("fast_economy", "Fast & economical (prefer low reasoning)"),
                ("deep_quality", "Deep quality (prefer high reasoning)"),
            ],
            args.model_speed_profile,
        )
        persona = {
            "autonomy_mode": autonomy_mode,
            "colleague_address_style": colleague_address_style,
            "owner_address_style": owner_address_style,
            "reply_tone": reply_tone,
            "group_reply_in_thread": group_reply_in_thread,
            "lead_ack_policy": lead_ack_policy,
            "quiet_hours": quiet_hours.strip(),
            "model_speed_profile": model_speed_profile,
        }

    state_dir.mkdir(parents=True, exist_ok=True)

    # 1. Generate config.json
    if config_path.is_file() and not args.force:
        print(f"[SKIP] {config_path} already exists (pass --force to overwrite).")
    else:
        example_path = REPO_ROOT / "config" / "feishu-inbox-config.example.json"
        cfg = json.loads(example_path.read_text(encoding="utf-8"))
        log_path = (
            Path.home() / "Library" / "Logs" / "feishu-ai-avatar-daemon.log"
            if (not platform_compat.IS_WINDOWS and platform.system() == "Darwin")
            else state_dir / "daemon.log"
        )
        cfg["listener"]["owner_name"] = owner_name
        cfg["listener"]["mention_names"] = mention_names
        cfg["listener"]["webhook_config_file"] = str(webhook_path)
        cfg["listener"]["state_file"] = str(state_dir / "cursor.json")
        cfg["listener"]["push_state_file"] = str(state_dir / "lane-push-state.json")
        cfg["listener"]["log_file"] = str(log_path)
        lx_caps = detect_larkx_capabilities(larkx_dir)
        cfg["listener"]["incremental_backfill"]["enabled"] = bool(lx_caps["incremental_backfill"])
        cfg["reaction_watch"]["fallback_poll"]["enabled"] = bool(lx_caps["reaction_watch_fallback"])
        cfg["decision_gate"]["base_url"] = gate_base_url
        cfg["decision_gate"]["model"] = gate_model
        cfg["decision_gate"]["env_file"] = str(env_path)
        cfg["decision_gate"]["log_file"] = str(state_dir / "gate-decisions.log")
        cfg["owner_bot_dm"]["bot_name"] = bot_name
        if owner_bot_chat_id:
            cfg["owner_bot_dm"]["chat_id"] = owner_bot_chat_id
            existing_ids = [str(x).strip() for x in (cfg["owner_bot_dm"].get("chat_ids") or []) if str(x).strip()]
            if owner_bot_chat_id not in existing_ids:
                existing_ids.append(owner_bot_chat_id)
            cfg["owner_bot_dm"]["chat_ids"] = existing_ids
        if owner_open_id:
            cfg["owner_bot_dm"]["owner_open_id"] = owner_open_id
        cfg["bot_identity"]["bot_name"] = bot_name
        cfg["bot_identity"]["mention_names"] = [bot_name]
        cfg["auto_shard_pool"]["auto_bindings_file"] = str(state_dir / "auto-bindings.json")
        cfg["pmo_collaboration"]["dispatch_log_file"] = str(state_dir / "dispatch-log.jsonl")
        cfg["persona"] = persona
        auto_reply_enabled = str(persona["autonomy_mode"]).lower() != "strict"
        perms_out = cfg.setdefault("permissions", {})
        perms_out["auto_reply_feishu"] = auto_reply_enabled
        perms_out["reply_flow"] = (
            "direct_reply_via_feishu_reply_wrapper" if auto_reply_enabled else "confirm_before_send"
        )
        perms_out["approval_mode"] = str(getattr(args, "approval_mode", "") or "standard").strip() or "standard"
        u_auto = str(getattr(args, "user_autonomy_mode", "") or "").strip()
        b_auto = str(getattr(args, "bot_autonomy_mode", "") or "").strip()
        u_amode = str(getattr(args, "user_approval_mode", "") or "").strip()
        b_amode = str(getattr(args, "bot_approval_mode", "") or "").strip()
        u_master = str(getattr(args, "user_master_thread_id", "") or "").strip()
        b_master = str(getattr(args, "bot_master_thread_id", "") or "").strip()
        enable_ir = bool(
            getattr(args, "enable_identity_routing", False)
            or u_auto
            or b_auto
            or u_amode
            or b_amode
            or u_master
            or b_master
        )
        eff_u_auto = u_auto or str(persona["autonomy_mode"]).lower()
        eff_b_auto = b_auto or str(persona["autonomy_mode"]).lower()
        ir_out = perms_out.setdefault("identity_routing", {})
        ir_out["enabled"] = enable_ir
        ir_out.setdefault("both_mentions_precedence", "user")
        ir_out.setdefault("allow_bot_fallback_to_user", False)
        ir_out.setdefault("isolate_bot_topic_bindings", True)
        ids_out = ir_out.setdefault("identities", {})
        u_out = ids_out.setdefault("user", {})
        u_out["autonomy_mode"] = eff_u_auto
        u_out["approval_policy"] = "auto_reply" if eff_u_auto in ("balanced", "turbo") else "confirm_before_send"
        if u_amode:
            u_out["approval_mode"] = u_amode
        if u_master:
            u_out["master_thread_id"] = u_master
        b_out = ids_out.setdefault("bot", {})
        b_out["autonomy_mode"] = eff_b_auto
        b_out["approval_policy"] = "auto_reply" if eff_b_auto in ("balanced", "turbo") else "confirm_before_send"
        if b_amode:
            b_out["approval_mode"] = b_amode
        if b_master:
            b_out["master_thread_id"] = b_master
        perms_out.setdefault("reply_threading_policy", {})["default_group_reply_in_thread"] = bool(
            persona["group_reply_in_thread"]
        )
        ic_out = cfg.setdefault("interactive_cards", {})
        ic_out["auto_decision_actions_enabled"] = str(persona["autonomy_mode"]).lower() != "turbo"
        ic_out["dedup_by_source_thread"] = True
        wb_default_on = str(persona["autonomy_mode"]).lower() == "strict"
        wb_enabled = wb_default_on if getattr(args, "review_workbench", None) is None else bool(args.review_workbench)
        wb_out = ic_out.setdefault("review_workbench", {})
        wb_out["enabled"] = wb_enabled
        wb_out["refresh_strategy"] = str(getattr(args, "workbench_refresh_strategy", "") or "bump_on_new")
        wb_out.setdefault("max_items_per_tab", 6)
        wb_out.setdefault("max_history", 15)
        wb_out.setdefault("include_notices", False)
        wb_out.setdefault("auto_supersede_on_owner_activity", True)
        config_path.write_text(json.dumps(cfg, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(
            f"[OK]   Wrote {config_path} "
            f"(larkx tier={lx_caps['tier']}, incremental_backfill={lx_caps['incremental_backfill']}, "
            f"reaction_fallback_poll={lx_caps['reaction_watch_fallback']})"
        )
        if bool(owner_bot_chat_id) != bool(owner_open_id):
            print(
                "[WARN] owner_bot_dm is incomplete: both --owner-bot-chat-id and --owner-open-id (ou_...) "
                "must be configured together so feishu_reply.py can deliver draft approval cards."
            )

    # 2. Generate .env (chmod 600)
    if env_path.is_file() and not args.force:
        print(f"[SKIP] {env_path} already exists (pass --force to overwrite).")
    else:
        env_lines = [
            f"LARKX_DIR={larkx_dir}",
            f"FEISHU_AVATAR_CONFIG={config_path}",
            f"FEISHU_AVATAR_STATE_DIR={state_dir}",
            f"FEISHU_AVATAR_DISPATCH_LOG={state_dir / 'dispatch-log.jsonl'}",
            f"FEISHU_AVATAR_OWNER_NAME={owner_name}",
            f"GATE_BASE_URL={gate_base_url}",
            f"GATE_MODEL={gate_model}",
            f"GATE_API_KEY={gate_api_key}",
        ]
        _write_secure(env_path, "\n".join(env_lines) + "\n", mode=0o600)
        print(f"[OK]   Wrote {env_path} (mode 600)")
        if not gate_api_key:
            print(
                f"[WARN] GATE_API_KEY is empty in {env_path}! "
                "With decision_gate.enabled=true, all non-noise messages will bypass Layer-2 LLM gating via fail-open. "
                "Add GATE_API_KEY later or set decision_gate.enabled=false in config.json."
            )

    # 3. Generate webhook.json (chmod 600)
    if webhook_path.is_file() and not args.force:
        print(f"[SKIP] {webhook_path} already exists (pass --force to overwrite).")
    else:
        wh_obj = {
            "webhook_url": webhook_url,
            "secret": webhook_secret,
            "signature_header": "X-Webhook-Signature",
            "signature_prefix": "sha256=",
        }
        _write_secure(webhook_path, json.dumps(wh_obj, ensure_ascii=False, indent=2) + "\n", mode=0o600)
        print(f"[OK]   Wrote {webhook_path} (mode 600)")

    # 3b. Render personalized AGENTS.md from templates/AGENTS.template.md
    agents_md_path = Path(args.agents_md_out).expanduser() if args.agents_md_out else (state_dir / "AGENTS.md")
    template_path = REPO_ROOT / "templates" / "AGENTS.template.md"
    if template_path.is_file():
        if agents_md_path.is_file() and not args.force:
            print(f"[SKIP] {agents_md_path} already exists (pass --force to overwrite).")
        else:
            agents_md_path.parent.mkdir(parents=True, exist_ok=True)
            rendered_agents = render_personalized_agents_md(
                template_path.read_text(encoding="utf-8"),
                repo_dir=REPO_ROOT,
                owner_name=owner_name,
                bot_name=bot_name,
                owner_bot_chat_id=owner_bot_chat_id,
                persona=persona,
            )
            agents_md_path.write_text(rendered_agents, encoding="utf-8")
            print(f"[OK]   Rendered personalized {agents_md_path} (autonomy={persona['autonomy_mode']}, colleague={persona['colleague_address_style']})")

    # 4. Optional macOS LaunchAgent plist / Windows Task Scheduler guidance
    if platform_compat.IS_WINDOWS:
        if args.install_launchagent:
            print("[SKIP] macOS LaunchAgent plist is not applicable on Windows.")
        print(
            "[INFO] Windows background daemon: register a windowless Task Scheduler job with:\n"
            "       powershell -ExecutionPolicy Bypass -File deploy/register-windows-task.ps1 -Install\n"
            "       (or: powershell -ExecutionPolicy Bypass -File scripts/install.ps1 -RegisterTask)"
        )
    elif install_la:
        label = "com.feishu-ai-avatar.daemon"
        plist_dest = Path.home() / "Library" / "LaunchAgents" / f"{label}.plist"
        log_dest = Path.home() / "Library" / "Logs" / "feishu-ai-avatar-daemon.log"
        plist_content = render_launchagent_plist(
            label=label,
            python_bin=sys.executable,
            repo_dir=REPO_ROOT,
            user_home=Path.home(),
            config_path=config_path,
            state_dir=state_dir,
            larkx_dir=larkx_dir,
            log_path=log_dest,
        )
        plist_dest.parent.mkdir(parents=True, exist_ok=True)
        plist_dest.write_text(plist_content, encoding="utf-8")
        print(f"[OK]   Wrote LaunchAgent plist: {plist_dest}")
        print(f"       Load it with: launchctl bootstrap gui/$(id -u) {plist_dest}")

    py_cmd = "python" if platform_compat.IS_WINDOWS else "python3"
    print("\nNext steps:")
    print(f"  1. Review {config_path} (add project_routes / bot_identity / force_topic_chat_ids).")
    print("  2. Copy templates/AGENTS.template.md into your agent workspace as AGENTS.md.")
    print(f"  3. Run `{py_cmd} scripts/setup.py --doctor` to verify everything is green.")
    if platform_compat.IS_WINDOWS:
        print(f"  4. Start in foreground: `{py_cmd} scripts/feishu_inbox_daemon.py`")
        print("     Or register windowless auto-start task: `powershell -ExecutionPolicy Bypass -File deploy/register-windows-task.ps1 -Install`")
    else:
        print(f"  4. Start the daemon: `{py_cmd} scripts/feishu_inbox_daemon.py` (or load the macOS LaunchAgent).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
