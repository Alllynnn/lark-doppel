#!/usr/bin/env python3
"""Pluggable MemoryProvider interface for Feishu AI Avatar (lark-doppel).

Supports four built-in modes configured via `config.json -> memory.mode`:
  - `none`       : Disabled (zero external I/O, returns empty hits).
  - `local-wiki` : Local document/wiki FTS5 via `ai-memory` CLI (~85ms) + optional `MEMORY.md` fallback.
  - `semantic`   : Long-term semantic memory via Hindsight-compatible HTTP REST API
                   (`POST /v1/default/banks/{bank_id}/memories/recall`).
  - `hybrid`     : Concurrent `local-wiki` + `semantic` search fused with Reciprocal Rank Fusion (RRF),
                   with strict per-backend fail-open isolation.
  - `custom`     : Dynamic Python plugin entrypoint (`module.path:ClassName`).

Design invariants:
  - Python 3.10+ standard library only (zero third-party pip dependencies).
  - Strictly fail-open: network timeouts, missing binaries, or misconfigured endpoints
    never crash message routing; degraded backends simply return `[]`.
  - Zero hardcoded secrets or personal paths; auth tokens are resolved from env / `.env`.
"""

from __future__ import annotations

import abc
import argparse
import concurrent.futures
import importlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import avatar_paths  # noqa: E402

VALID_MODES = ("none", "local-wiki", "semantic", "hybrid", "custom")


def _normalize_hit(
    *,
    source: str,
    title: str = "",
    snippet: str = "",
    path: str = "",
    score: str = "",
    occurred_at: str = "",
    metadata: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    hit: Dict[str, Any] = {
        "source": str(source or "unknown"),
        "title": str(title or "").strip()[:140],
        "snippet": str(snippet or "").strip()[:260],
        "path": str(path or "").strip(),
        "rank": str(score or ""),
    }
    if occurred_at:
        hit["occurred_at"] = str(occurred_at).strip()
    if metadata:
        hit["metadata"] = dict(metadata)
    return hit


def _dedup_key(hit: Dict[str, Any]) -> str:
    meta = hit.get("metadata")
    if hit.get("source") == "semantic" and isinstance(meta, dict):
        mem_id = str(meta.get("memory_id") or "").strip()
        if mem_id:
            # A document can contain multiple independently correctable facts.
            bank_id = str(meta.get("bank_id") or "").strip().lower()
            return "fact:" + json.dumps([bank_id, mem_id], separators=(",", ":"), ensure_ascii=False)
    path = str(hit.get("path") or "").strip().lower()
    if path:
        return f"path:{path}"
    title = re.sub(r"\s+", " ", str(hit.get("title") or "").strip().lower())
    snippet = re.sub(r"\s+", " ", str(hit.get("snippet") or "").strip().lower())
    return f"txt:{title[:60]}|{snippet[:80]}"


class MemoryProvider(abc.ABC):
    """Abstract interface for pluggable read/retain memory backends."""

    mode: str = "none"

    @abc.abstractmethod
    def search(self, query: str, *, limit: int = 3, timeout: float = 1.5) -> List[Dict[str, Any]]:
        """Return up to `limit` normalized memory hits. Must never raise."""

    def retain(
        self,
        content: str,
        *,
        context: str = "",
        metadata: Optional[Dict[str, Any]] = None,
        timeout: float = 3.0,
    ) -> Dict[str, Any]:
        """Optional write-back hook for providers that support async memory retention."""
        return {"ok": False, "skipped": True, "mode": self.mode, "reason": "read_only_provider"}

    def health_check(self, timeout: float = 2.0) -> Dict[str, Any]:
        """Lightweight readiness check for `setup.py --doctor` and health diagnostics."""
        return {"ok": True, "mode": self.mode, "detail": "ok"}


class NoopMemoryProvider(MemoryProvider):
    """Explicitly disabled memory provider (`memory.mode = "none"`)."""

    mode = "none"

    def search(self, query: str, *, limit: int = 3, timeout: float = 1.5) -> List[Dict[str, Any]]:
        return []

    def health_check(self, timeout: float = 2.0) -> Dict[str, Any]:
        return {"ok": True, "mode": self.mode, "enabled": False, "detail": "memory provider disabled"}


class LocalWikiMemoryProvider(MemoryProvider):
    """Local markdown/wiki FTS5 provider backed by `ai-memory` CLI (and optional `MEMORY.md`)."""

    mode = "local-wiki"

    def __init__(
        self,
        *,
        binary: str = "",
        data_dir: Optional[Path] = None,
        memory_md_path: Optional[Path] = None,
        timeout_secs: float = 1.5,
        include_memory_md_fallback: bool = False,
        runner: Optional[Callable[..., subprocess.CompletedProcess[str]]] = None,
    ) -> None:
        self.binary = str(binary or "").strip()
        self.data_dir = (
            Path(data_dir).expanduser()
            if data_dir is not None
            else Path(os.environ.get("AI_MEMORY_DATA_DIR", str(Path.home() / ".ai-memory" / "data"))).expanduser()
        )
        self.memory_md_path = (
            Path(memory_md_path).expanduser()
            if memory_md_path is not None
            else Path(
                os.environ.get("FEISHU_AVATAR_MEMORY_MD", str(avatar_paths.get_state_dir() / "MEMORY.md"))
            ).expanduser()
        )
        self.timeout_secs = max(0.2, float(timeout_secs or 1.5))
        self.include_memory_md_fallback = bool(include_memory_md_fallback)
        self._runner = runner or subprocess.run

    def _resolve_binary(self) -> Optional[str]:
        if self.binary:
            p = Path(self.binary).expanduser()
            if p.is_file():
                return str(p)
            found = shutil.which(self.binary)
            if found:
                return found
            return None
        found = shutil.which("ai-memory")
        if found:
            return found
        fallback = Path.home() / ".local" / "bin" / "ai-memory"
        if fallback.is_file():
            return str(fallback)
        return None

    def _search_memory_md(self, query: str, limit: int) -> List[Dict[str, Any]]:
        if not self.memory_md_path.is_file():
            return []
        q_low = query.lower()
        tokens = [t for t in re.split(r"\s+", q_low) if len(t) >= 2]
        if not tokens:
            tokens = [q_low]
        hits: List[Dict[str, Any]] = []
        try:
            for idx, raw_line in enumerate(
                self.memory_md_path.read_text(encoding="utf-8", errors="ignore").splitlines(),
                1,
            ):
                s = raw_line.strip()
                if not s or s.startswith("#"):
                    continue
                low = s.lower()
                if q_low in low or all(tok in low for tok in tokens[:3]):
                    hits.append(
                        _normalize_hit(
                            source="local-wiki",
                            title=f"MEMORY.md:{idx}",
                            snippet=s[:220],
                            path=f"{self.memory_md_path.name}#L{idx}",
                            score="md",
                        )
                    )
                    if len(hits) >= limit:
                        break
        except Exception:
            return []
        return hits

    def search(self, query: str, *, limit: int = 3, timeout: float = 1.5) -> List[Dict[str, Any]]:
        q = str(query or "").strip()
        if len(q) < 2:
            return []
        eff_limit = max(1, min(int(limit or 3), 10))
        eff_timeout = min(self.timeout_secs, float(timeout or self.timeout_secs)) if timeout else self.timeout_secs

        hits: List[Dict[str, Any]] = []
        ai_bin = self._resolve_binary()
        if ai_bin:
            cmd = [ai_bin]
            if self.data_dir.is_dir():
                cmd.extend(["--data-dir", str(self.data_dir)])
            cmd.extend(["search", q, "--limit", str(eff_limit)])
            try:
                proc = self._runner(cmd, capture_output=True, text=True, timeout=eff_timeout)
                if proc.returncode == 0 and proc.stdout:
                    hits = _parse_ai_memory_search_stdout(proc.stdout, limit=eff_limit)
            except Exception:
                hits = []

        if not hits and self.include_memory_md_fallback:
            hits = self._search_memory_md(q, limit=eff_limit)
        return hits[:eff_limit]

    def health_check(self, timeout: float = 2.0) -> Dict[str, Any]:
        ai_bin = self._resolve_binary()
        data_ok = self.data_dir.is_dir()
        md_ok = self.memory_md_path.is_file()
        ok = bool(ai_bin) or md_ok
        detail = (
            f"ai-memory={'found' if ai_bin else 'missing'}, "
            f"data_dir={'exists' if data_ok else 'missing'}, "
            f"memory_md={'exists' if md_ok else 'missing'}"
        )
        return {
            "ok": ok,
            "mode": self.mode,
            "binary": ai_bin or "",
            "data_dir_exists": data_ok,
            "memory_md_exists": md_ok,
            "detail": detail,
        }


def _parse_ai_memory_search_stdout(stdout: str, limit: int = 5) -> List[Dict[str, Any]]:
    """Parse `ai-memory search` CLI stdout into normalized hit dicts."""
    hits: List[Dict[str, Any]] = []
    cur: Optional[Dict[str, Any]] = None
    for raw_line in (stdout or "").splitlines():
        line = raw_line.rstrip()
        if not line or line.startswith(("0 result", "No results")) or re.match(r"^\d+\s+result\(s\)\s+for\b", line):
            continue
        m = re.match(r"^\s{2}(\S+\.md)\s+rank=([-\d.]+)", line)
        if m:
            if cur:
                hits.append(cur)
            cur = _normalize_hit(source="local-wiki", path=m.group(1), score=m.group(2))
            continue
        if cur is not None and line.startswith("    "):
            clean = re.sub(r"</?mark>", "", line.strip())
            if not cur["title"]:
                cur["title"] = clean[:140]
            else:
                sep = " " if cur["snippet"] else ""
                cur["snippet"] = (cur["snippet"] + sep + clean)[:260]
    if cur:
        hits.append(cur)
    return hits[:limit]


class HindsightMemoryProvider(MemoryProvider):
    """Long-term semantic memory provider backed by Hindsight HTTP REST API.

    Compatible with Hindsight's `/v1/default/banks/{bank_id}/memories/recall` (search)
    and `/v1/default/banks/{bank_id}/memories` (retain) endpoints.
    """

    mode = "semantic"

    def __init__(
        self,
        *,
        base_url: str = "",
        bank_id: str = "personal",
        api_token: str = "",
        budget: str = "low",
        max_tokens: int = 1024,
        timeout_secs: float = 2.5,
        types: Optional[List[str]] = None,
        http_opener: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.base_url = str(base_url or "").strip().rstrip("/")
        self.bank_id = str(bank_id or "personal").strip() or "personal"
        self.api_token = str(api_token or "").strip()
        self.budget = str(budget or "low").strip().lower()
        if self.budget not in ("low", "mid", "high"):
            self.budget = "low"
        self.max_tokens = max(128, int(max_tokens or 1024))
        self.timeout_secs = max(0.3, float(timeout_secs or 2.5))
        self.types = [str(t).strip() for t in (types or []) if str(t).strip()]
        self._http_opener = http_opener or urllib.request.urlopen

    def _headers(self) -> Dict[str, str]:
        hdrs = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "lark-doppel-memory-provider/1.0",
        }
        if self.api_token:
            hdrs["Authorization"] = f"Bearer {self.api_token}"
        return hdrs

    def search(self, query: str, *, limit: int = 3, timeout: float = 2.5) -> List[Dict[str, Any]]:
        q = str(query or "").strip()
        if len(q) < 2 or not self.base_url:
            return []
        eff_limit = max(1, min(int(limit or 3), 10))
        eff_timeout = min(self.timeout_secs, float(timeout or self.timeout_secs)) if timeout else self.timeout_secs
        url = f"{self.base_url}/v1/default/banks/{self.bank_id}/memories/recall"
        payload: Dict[str, Any] = {
            "query": q,
            "budget": self.budget,
            "max_tokens": self.max_tokens,
        }
        if self.types:
            payload["types"] = self.types
        req = urllib.request.Request(
            url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers=self._headers(),
            method="POST",
        )
        try:
            with self._http_opener(req, timeout=eff_timeout) as resp:
                raw = resp.read().decode("utf-8", errors="ignore")
                data = json.loads(raw) if raw else {}
        except Exception:
            return []

        results = data.get("results") if isinstance(data, dict) else None
        if not isinstance(results, list):
            return []
        hits: List[Dict[str, Any]] = []
        for idx, item in enumerate(results[:eff_limit], 1):
            if not isinstance(item, dict):
                continue
            text = str(item.get("text") or "").strip()
            if not text:
                continue
            ctx = str(item.get("context") or "").strip()
            mtype = str(item.get("type") or "").strip()
            occ = str(item.get("occurred_start") or item.get("mentioned_at") or "").strip()
            doc_id = str(item.get("document_id") or item.get("id") or f"hindsight-{idx}")
            title = ctx or (f"[{mtype}] {text[:60]}" if mtype else text[:60])
            score_val = ""
            scores = item.get("scores")
            if isinstance(scores, dict):
                for key in ("rerank", "combined", "rrf", "semantic", "score"):
                    if scores.get(key) is not None:
                        score_val = str(scores[key])
                        break
            mem_id = str(item.get("id") or "").strip()
            hits.append(
                _normalize_hit(
                    source="semantic",
                    title=title,
                    snippet=text,
                    path=f"hindsight://{self.bank_id}/{doc_id}",
                    score=score_val or str(idx),
                    occurred_at=occ,
                    metadata={
                        "bank_id": self.bank_id,
                        **({"type": mtype} if mtype else {}),
                        **({"memory_id": mem_id} if mem_id else {}),
                    },
                )
            )
        return hits

    def retain(
        self,
        content: str,
        *,
        context: str = "",
        metadata: Optional[Dict[str, Any]] = None,
        timeout: float = 3.0,
    ) -> Dict[str, Any]:
        body_text = str(content or "").strip()
        if not body_text or not self.base_url:
            return {"ok": False, "skipped": True, "mode": self.mode, "reason": "empty_content_or_base_url"}
        url = f"{self.base_url}/v1/default/banks/{self.bank_id}/memories"
        item: Dict[str, Any] = {"content": body_text}
        if context:
            item["context"] = str(context)
        if metadata:
            item["metadata"] = dict(metadata)
        payload = {"items": [item], "async": True}
        req = urllib.request.Request(
            url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers=self._headers(),
            method="POST",
        )
        try:
            with self._http_opener(req, timeout=max(0.5, float(timeout or 3.0))) as resp:
                raw = resp.read().decode("utf-8", errors="ignore")
                data = json.loads(raw) if raw else {}
            return {"ok": bool(data.get("success", True)), "mode": self.mode, "response": data}
        except Exception as exc:
            return {"ok": False, "mode": self.mode, "error": f"{type(exc).__name__}: {exc}"}

    def health_check(self, timeout: float = 2.0) -> Dict[str, Any]:
        if not self.base_url:
            return {
                "ok": False,
                "mode": self.mode,
                "detail": "semantic.base_url is not configured",
            }
        url = f"{self.base_url}/health"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        t0 = time.time()
        try:
            with self._http_opener(req, timeout=max(0.3, float(timeout or 2.0))) as resp:
                status = getattr(resp, "status", 200)
                ok = 200 <= int(status) < 400
                return {
                    "ok": ok,
                    "mode": self.mode,
                    "bank_id": self.bank_id,
                    "status": int(status),
                    "latency_ms": int((time.time() - t0) * 1000),
                    "detail": f"GET {url} -> {status}",
                }
        except Exception as exc:
            return {
                "ok": False,
                "mode": self.mode,
                "bank_id": self.bank_id,
                "detail": f"unreachable ({type(exc).__name__}: {exc})",
            }


class HybridMemoryProvider(MemoryProvider):
    """Concurrent dual-backend provider fusing `local-wiki` + `semantic` via Reciprocal Rank Fusion (RRF)."""

    mode = "hybrid"

    def __init__(
        self,
        local_provider: MemoryProvider,
        semantic_provider: MemoryProvider,
        *,
        local_weight: float = 1.0,
        semantic_weight: float = 1.0,
        rrf_k: int = 30,
    ) -> None:
        self.local_provider = local_provider
        self.semantic_provider = semantic_provider
        self.local_weight = max(0.1, float(local_weight or 1.0))
        self.semantic_weight = max(0.1, float(semantic_weight or 1.0))
        self.rrf_k = max(1, int(rrf_k or 30))

    def search(self, query: str, *, limit: int = 3, timeout: float = 2.5) -> List[Dict[str, Any]]:
        q = str(query or "").strip()
        if len(q) < 2:
            return []
        eff_limit = max(1, min(int(limit or 3), 10))
        per_backend_limit = max(eff_limit, 4)

        local_hits: List[Dict[str, Any]] = []
        semantic_hits: List[Dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            f_local = pool.submit(self.local_provider.search, q, limit=per_backend_limit, timeout=timeout)
            f_sem = pool.submit(self.semantic_provider.search, q, limit=per_backend_limit, timeout=timeout)
            try:
                local_hits = f_local.result(timeout=max(0.5, float(timeout) + 0.5)) or []
            except Exception:
                local_hits = []
            try:
                semantic_hits = f_sem.result(timeout=max(0.5, float(timeout) + 0.5)) or []
            except Exception:
                semantic_hits = []

        if not local_hits and not semantic_hits:
            return []

        fused: Dict[str, Tuple[float, Dict[str, Any]]] = {}

        def _accumulate(items: List[Dict[str, Any]], weight: float) -> None:
            for rank_idx, hit in enumerate(items, 1):
                key = _dedup_key(hit)
                rrf_score = weight / float(self.rrf_k + rank_idx)
                if key in fused:
                    prev_score, prev_hit = fused[key]
                    merged = dict(prev_hit)
                    if prev_hit.get("source") != hit.get("source"):
                        merged["source"] = "hybrid"
                    if len(str(hit.get("snippet") or "")) > len(str(merged.get("snippet") or "")):
                        merged["snippet"] = hit["snippet"]
                    fused[key] = (prev_score + rrf_score, merged)
                else:
                    fused[key] = (rrf_score, dict(hit))

        _accumulate(local_hits, self.local_weight)
        _accumulate(semantic_hits, self.semantic_weight)

        ranked = sorted(fused.values(), key=lambda pair: pair[0], reverse=True)
        out: List[Dict[str, Any]] = []
        for score, hit in ranked[:eff_limit]:
            item = dict(hit)
            item["rrf_score"] = round(score, 5)
            out.append(item)
        return out

    def retain(
        self,
        content: str,
        *,
        context: str = "",
        metadata: Optional[Dict[str, Any]] = None,
        timeout: float = 3.0,
    ) -> Dict[str, Any]:
        # Delegate long-term semantic retention to the semantic backend when configured.
        return self.semantic_provider.retain(content, context=context, metadata=metadata, timeout=timeout)

    def health_check(self, timeout: float = 2.0) -> Dict[str, Any]:
        local_h = self.local_provider.health_check(timeout=timeout)
        sem_h = self.semantic_provider.health_check(timeout=timeout)
        ok = bool(local_h.get("ok")) or bool(sem_h.get("ok"))
        return {
            "ok": ok,
            "mode": self.mode,
            "local_wiki": local_h,
            "semantic": sem_h,
            "detail": f"local-wiki={'ok' if local_h.get('ok') else 'degraded'}, semantic={'ok' if sem_h.get('ok') else 'degraded'}",
        }


def _load_custom_provider(entrypoint: str, cfg_section: Dict[str, Any]) -> MemoryProvider:
    ep = str(entrypoint or "").strip()
    if ":" not in ep:
        return NoopMemoryProvider()
    mod_name, cls_name = ep.split(":", 1)
    try:
        mod = importlib.import_module(mod_name.strip())
        cls = getattr(mod, cls_name.strip())
        inst = cls(cfg_section)
        if isinstance(inst, MemoryProvider):
            return inst
    except Exception:
        pass
    return NoopMemoryProvider()


def get_memory_config(cfg: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    raw = cfg.get("memory") if isinstance(cfg, dict) else None
    return raw if isinstance(raw, dict) else {}


def resolve_memory_mode(cfg: Optional[Dict[str, Any]], env_vals: Optional[Dict[str, str]] = None) -> str:
    env_map = env_vals if env_vals is not None else avatar_paths.get_env_values()
    env_mode = (os.environ.get("FEISHU_AVATAR_MEMORY_MODE") or env_map.get("FEISHU_AVATAR_MEMORY_MODE") or "").strip().lower()
    if env_mode in VALID_MODES:
        return env_mode
    mem_cfg = get_memory_config(cfg)
    raw_mode = str(mem_cfg.get("mode") or "").strip().lower()
    if raw_mode in VALID_MODES:
        return raw_mode
    # Backward-compatible default when `memory` section is omitted: local-wiki (fail-open if ai-memory absent)
    return "local-wiki"


def build_memory_provider(
    cfg: Optional[Dict[str, Any]] = None,
    *,
    env_vals: Optional[Dict[str, str]] = None,
    data_dir_override: Optional[Path] = None,
    memory_md_override: Optional[Path] = None,
    include_memory_md_fallback: bool = False,
) -> MemoryProvider:
    """Instantiate the configured MemoryProvider from `config.json -> memory` and environment."""
    env_map = env_vals if env_vals is not None else avatar_paths.get_env_values()
    mem_cfg = get_memory_config(cfg)
    mode = resolve_memory_mode(cfg, env_vals=env_map)

    if mode == "none":
        return NoopMemoryProvider()

    lw_cfg = mem_cfg.get("local_wiki") if isinstance(mem_cfg.get("local_wiki"), dict) else {}
    lw_data_raw = str(lw_cfg.get("data_dir") or "").strip()
    lw_data_dir = data_dir_override or (Path(lw_data_raw).expanduser() if lw_data_raw else None)
    lw_md_raw = str(lw_cfg.get("memory_md_file") or "").strip()
    lw_md_path = memory_md_override or (Path(lw_md_raw).expanduser() if lw_md_raw else None)
    local_provider = LocalWikiMemoryProvider(
        binary=str(lw_cfg.get("bin") or "").strip(),
        data_dir=lw_data_dir,
        memory_md_path=lw_md_path,
        timeout_secs=float(lw_cfg.get("timeout_secs") or 1.5),
        include_memory_md_fallback=bool(lw_cfg.get("include_memory_md_fallback", include_memory_md_fallback)),
    )

    if mode == "local-wiki":
        return local_provider

    sem_cfg = mem_cfg.get("semantic") if isinstance(mem_cfg.get("semantic"), dict) else {}
    token_env_name = str(sem_cfg.get("api_token_env") or "HINDSIGHT_API_TOKEN").strip()
    api_token = (
        os.environ.get(token_env_name)
        or env_map.get(token_env_name)
        or str(sem_cfg.get("api_token") or "")
    ).strip()
    base_url = (
        str(sem_cfg.get("base_url") or "").strip()
        or os.environ.get("HINDSIGHT_BASE_URL", "").strip()
        or env_map.get("HINDSIGHT_BASE_URL", "").strip()
    )
    bank_id = (
        str(sem_cfg.get("bank_id") or "").strip()
        or os.environ.get("HINDSIGHT_BANK_ID", "").strip()
        or env_map.get("HINDSIGHT_BANK_ID", "").strip()
        or "personal"
    )
    semantic_provider = HindsightMemoryProvider(
        base_url=base_url,
        bank_id=bank_id,
        api_token=api_token,
        budget=str(sem_cfg.get("budget") or "low"),
        max_tokens=int(sem_cfg.get("max_tokens") or 1024),
        timeout_secs=float(sem_cfg.get("timeout_secs") or 2.5),
        types=sem_cfg.get("types") if isinstance(sem_cfg.get("types"), list) else None,
    )

    if mode == "semantic":
        return semantic_provider

    if mode == "hybrid":
        hyb_cfg = mem_cfg.get("hybrid") if isinstance(mem_cfg.get("hybrid"), dict) else {}
        return HybridMemoryProvider(
            local_provider=local_provider,
            semantic_provider=semantic_provider,
            local_weight=float(hyb_cfg.get("local_weight") or 1.0),
            semantic_weight=float(hyb_cfg.get("semantic_weight") or 1.0),
            rrf_k=int(hyb_cfg.get("rrf_k") or 30),
        )

    if mode == "custom":
        cust_cfg = mem_cfg.get("custom") if isinstance(mem_cfg.get("custom"), dict) else {}
        return _load_custom_provider(str(cust_cfg.get("entrypoint") or ""), cust_cfg)

    return NoopMemoryProvider()


def main() -> int:
    parser = argparse.ArgumentParser(description="MemoryProvider diagnostic CLI")
    parser.add_argument("--config", default=str(avatar_paths.get_config_path()))
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("health", help="Check configured MemoryProvider health")
    p_search = sub.add_parser("search", help="Run a test query against configured MemoryProvider")
    p_search.add_argument("query")
    p_search.add_argument("--limit", type=int, default=5)

    args = parser.parse_args()
    cfg_path = Path(args.config).expanduser()
    cfg: Dict[str, Any] = {}
    if cfg_path.is_file():
        try:
            cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        except Exception:
            cfg = {}
    provider = build_memory_provider(cfg, include_memory_md_fallback=True)
    if args.cmd == "health":
        print(json.dumps(provider.health_check(), ensure_ascii=False, indent=2))
        return 0
    if args.cmd == "search":
        hits = provider.search(args.query, limit=args.limit)
        print(json.dumps({"mode": provider.mode, "count": len(hits), "hits": hits}, ensure_ascii=False, indent=2))
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
