#!/usr/bin/env python3
"""Markdown -> Feishu native RichText (POST, type=2) builder for larkx_watch.py.

Converts common Markdown syntax (headings, bold, italic, strikethrough, inline code,
fenced code blocks, unordered/ordered lists, blockquotes, horizontal rules, links)
into Feishu's native PutMessageRequest(type=2, POST) RichText protobuf tree.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple

# Tag constants from larkx.proto.proto_pb2.RichTextElement.Tag
TAG_TEXT = 1
TAG_P = 3
TAG_AT = 5
TAG_A = 6
TAG_H1 = 23
TAG_H2 = 24
TAG_H3 = 25
TAG_UL = 26
TAG_OL = 27
TAG_LI = 28
TAG_QUOTE = 29
TAG_CODE = 30
TAG_CODE_BLOCK = 31
TAG_HR = 32
TAG_CODE_BLOCK_V2 = 37

# Feishu RichTextElement.CodeBlockV2Property.Language enum numbers (from lark_all_pb2)
_CODE_BLOCK_V2_LANGUAGES: Dict[str, int] = {
    "plain": 0,
    "plaintext": 0,
    "plain_text": 0,
    "text": 0,
    "txt": 0,
    "abap": 1,
    "ada": 2,
    "apache": 3,
    "apex": 4,
    "asm": 5,
    "assembly": 5,
    "bash": 6,
    "zsh": 6,
    "cs": 7,
    "csharp": 7,
    "c#": 7,
    "c_sharp": 7,
    "cpp": 8,
    "c++": 8,
    "cxx": 8,
    "cc": 8,
    "c": 9,
    "cmake": 10,
    "cobol": 11,
    "css": 12,
    "coffee": 13,
    "coffeescript": 13,
    "coffee_script": 13,
    "d": 14,
    "dart": 15,
    "delphi": 16,
    "diff": 17,
    "patch": 17,
    "django": 18,
    "docker": 19,
    "dockerfile": 19,
    "docker_file": 19,
    "erlang": 20,
    "fortran": 21,
    "gherkin": 22,
    "go": 23,
    "golang": 23,
    "graphql": 24,
    "gql": 24,
    "groovy": 25,
    "html": 26,
    "htm": 26,
    "htmlbars": 27,
    "http": 28,
    "haskell": 29,
    "hs": 29,
    "json": 30,
    "jsonc": 30,
    "java": 31,
    "js": 32,
    "javascript": 32,
    "jsx": 32,
    "julia": 33,
    "kt": 34,
    "kotlin": 34,
    "latex": 35,
    "tex": 35,
    "lisp": 36,
    "lua": 37,
    "matlab": 38,
    "make": 39,
    "makefile": 39,
    "md": 40,
    "markdown": 40,
    "nginx": 41,
    "objc": 42,
    "objective-c": 42,
    "objective_c": 42,
    "glsl": 43,
    "php": 44,
    "perl": 45,
    "pl": 45,
    "ps": 46,
    "ps1": 46,
    "powershell": 46,
    "pwsh": 46,
    "prolog": 47,
    "properties": 48,
    "ini": 48,
    "env": 48,
    "dotenv": 48,
    "proto": 49,
    "protobuf": 49,
    "py": 50,
    "python": 50,
    "python3": 50,
    "r": 51,
    "rb": 52,
    "ruby": 52,
    "rs": 53,
    "rust": 53,
    "sas": 54,
    "scss": 55,
    "sass": 55,
    "sql": 56,
    "scala": 57,
    "scheme": 58,
    "sh": 59,
    "shell": 59,
    "sol": 60,
    "solidity": 60,
    "swift": 61,
    "toml": 62,
    "thrift": 63,
    "ts": 64,
    "typescript": 64,
    "tsx": 64,
    "vbscript": 65,
    "vbs": 65,
    "vb": 66,
    "visual_basic": 66,
    "xml": 67,
    "svg": 67,
    "yaml": 68,
    "yml": 68,
}

_RICH_DETECT_PATTERNS = [
    re.compile(r"(?m)^\s{0,3}#{1,6}\s+\S"),          # headings (H1-H6)
    re.compile(r"(?m)^\s*[-*•]\s+\S"),                # unordered list
    re.compile(r"(?m)^\s*\d+\.\s+\S"),                # ordered list
    re.compile(r"(?m)^\s*>\s+\S"),                    # blockquote
    re.compile(r"(?m)^\s*([-*_])\1{2,}\s*$"),         # horizontal rule
    re.compile(r"(?m)^\s*\|?\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)+\|?\s*$"),  # markdown table
    re.compile(r"\*\*[^*\n]+\*\*"),                   # bold
    re.compile(r"`[^`\n]+`"),                         # inline code
    re.compile(r"\[[^\]\n]+\]\(https?://[^)\s]+\)"),  # markdown link
]

_INLINE_TOKEN_RE = re.compile(
    r"(`[^`\n]+`)"                                    # 1: inline code
    r"|(\*\*[^*\n]+\*\*)"                             # 2: bold
    r"|(~~[^~\n]+~~)"                                 # 3: strikethrough
    r"|(\[[^\]\n]+\]\(https?://[^)\s]+\))"            # 4: markdown link
    r"|((?<!\*)\*[^*\n]+\*(?!\*))"                    # 5: italic
)

_LINK_RE = re.compile(r"^\[([^\]\n]+)\]\((https?://[^)\s]+)\)$")
_HEADING_RE = re.compile(r"^\s{0,3}(#{1,6})\s+(.*)$")
_UL_RE = re.compile(r"^(\s*)[-*•]\s+(.*)$")
_OL_RE = re.compile(r"^(\s*)(\d+)\.\s+(.*)$")
_QUOTE_RE = re.compile(r"^\s*>\s?(.*)$")
_HR_RE = re.compile(r"^\s*([-*_])\1{2,}\s*$")
_FENCE_RE = re.compile(r"^([ \t]*)(`{3,}|~{3,})(.*)$")
_TABLE_SEP_RE = re.compile(r"^\s*\|?\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)+\|?\s*$")


def _find_code_fences(lines: List[str]) -> Iterator[Tuple[int, int, str, str]]:
    """Yield opening and closing line indices, indent, and marker. EOF acts as a close."""
    marker = ""
    for index, line in enumerate(lines):
        match = _FENCE_RE.fullmatch(line)
        if not match:
            continue
        indent, candidate, info = match.groups()
        if marker:
            if (
                candidate.startswith(marker)
                and not info.strip(" \t")
                and len(indent.expandtabs(4)) <= closing_indent_limit
            ):
                yield start, index, opening_indent, marker
                marker = ""
        elif candidate[0] == "~" or "`" not in info:
            start, opening_indent, marker = index, indent, candidate
            closing_indent_limit = len(indent.expandtabs(4)) + 3
    if marker:
        yield start, len(lines), opening_indent, marker


def _remove_fence_indent(line: str, width: int) -> str:
    if not width:
        return line
    if width % 4:
        # Preserve visual columns when the shift changes the tab stops.
        body = line.lstrip(" \t")
        prefix = line[:len(line) - len(body)]
        return prefix.expandtabs(4)[width:] + body

    column = 0
    for index, char in enumerate(line):
        if char not in " \t":
            return line[index:]
        column += 4 - column % 4 if char == "\t" else 1
        if column >= width:
            return " " * (column - width) + line[index + 1:]
    return ""


def _dedent_fence_body(lines: List[str], opening_indent: str) -> List[str]:
    width = len(opening_indent.expandtabs(4))
    for line in lines:
        if not width:
            return lines
        body = line.lstrip(" \t")
        if body:
            indent = line[:len(line) - len(body)]
            width = min(width, len(indent.expandtabs(4)))
    return [_remove_fence_indent(line, width) for line in lines]


def normalize_fenced_code_blocks(
    text: str, transform_prose: Optional[Callable[[str], str]] = None,
) -> str:
    """Move fenced blocks to column one for Feishu Markdown and leave code literal."""
    normalized = text.replace("\r\n", "\n").replace("\r", "\n")
    lines = normalized.split("\n")
    trailing_newline = lines[-1] == "" and bool(normalized)
    if trailing_newline:
        lines.pop()

    out: List[str] = []
    cursor = 0
    for start, end, indent, marker in _find_code_fences(lines):
        if start > cursor:
            prose = "\n".join(lines[cursor:start])
            if transform_prose:
                prose = transform_prose(prose)
            out.extend(prose.split("\n"))
        if out and out[-1].strip():
            out.append("")
        out.append(lines[start][len(indent):])
        out.extend(_dedent_fence_body(lines[start + 1:end], indent))
        out.append(lines[end].strip(" \t") if end < len(lines) else marker)
        cursor = end + 1
        if cursor < len(lines) and lines[cursor].strip():
            out.append("")

    if not cursor:
        return transform_prose(text) if transform_prose else text
    if cursor < len(lines):
        prose = "\n".join(lines[cursor:])
        out.append(transform_prose(prose) if transform_prose else prose)
    return "\n".join(out) + ("\n" if trailing_newline else "")


def _split_table_row(line: str) -> List[str]:
    s = line.strip()
    if s.startswith("|"):
        s = s[1:]
    if s.endswith("|"):
        s = s[:-1]
    return [cell.strip() for cell in s.split("|")]


def _format_table_as_items(headers: List[str], rows: List[List[str]]) -> List[str]:
    items: List[str] = []
    for row in rows:
        if not any(c.strip() for c in row):
            continue
        padded = row + [""] * max(0, len(headers) - len(row))
        first = padded[0].strip() if padded else ""
        if first and not (first.startswith("**") and first.endswith("**")):
            first_fmt = f"**{first}**"
        else:
            first_fmt = first
        rest_parts: List[str] = []
        for idx in range(1, max(len(headers), len(padded))):
            val = padded[idx].strip() if idx < len(padded) else ""
            if not val:
                continue
            hdr = headers[idx].strip() if idx < len(headers) else ""
            if hdr and len(headers) > 2:
                rest_parts.append(f"{hdr}：{val}")
            else:
                rest_parts.append(val)
        if first_fmt and rest_parts:
            items.append(f"{first_fmt}：{' ｜ '.join(rest_parts)}")
        elif first_fmt:
            items.append(first_fmt)
        elif rest_parts:
            items.append(" ｜ ".join(rest_parts))
    return items


def has_rich_markdown(text: str, title: Optional[str] = None) -> bool:
    """Return True if text/title should be sent as Feishu native POST RichText."""
    if title and title.strip():
        return True
    if not text:
        return False
    lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    return any(p.search(text) for p in _RICH_DETECT_PATTERNS) or next(
        _find_code_fences(lines), None,
    ) is not None


def _encode_varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def _encode_pb_varint(field_num: int, value: int) -> bytes:
    tag = (field_num << 3) | 0
    return _encode_varint(tag) + _encode_varint(value)


def _encode_pb_bytes(field_num: int, raw: bytes) -> bytes:
    tag = (field_num << 3) | 2
    return _encode_varint(tag) + _encode_varint(len(raw)) + raw


def _encode_pb_str(field_num: int, value: str) -> bytes:
    return _encode_pb_bytes(field_num, value.encode("utf-8"))


def _encode_anchor_property(href: str, text_content: str) -> bytes:
    # Feishu AnchorProperty: 1 = href (string), 2 = content (string), 3 = textContent (string)
    return _encode_pb_str(1, href) + _encode_pb_str(2, text_content) + _encode_pb_str(3, text_content)


def _resolve_code_block_v2_language(lang: str) -> int:
    raw = (lang or "").strip()
    if not raw:
        return 0
    token = raw.split(None, 1)[0].lower()
    return _CODE_BLOCK_V2_LANGUAGES.get(token, 0)


def _encode_code_block_v2_property(code_lines: List[str], lang: str = "") -> bytes:
    """Encode Feishu RichTextElement.CodeBlockV2Property (tag=37).

    Modern Feishu desktop/mobile clients render legacy CODE_BLOCK (tag=31) without
    legacy styleRefs as an empty 1-line box ("1."). CODE_BLOCK_V2 (tag=37) stores
    each line as LineContent { contents: [Content { content: line, type: TEXT(0) }] }.
    """
    expanded: List[str] = []
    for raw_line in code_lines:
        norm = raw_line.replace("\r\n", "\n").replace("\r", "\n")
        expanded.extend(norm.split("\n"))
    if not expanded:
        expanded = [""]
    parts = [_encode_pb_varint(1, _resolve_code_block_v2_language(lang))]
    for line in expanded:
        token_msg = _encode_pb_str(1, line) + _encode_pb_varint(2, 0)
        line_msg = _encode_pb_bytes(1, token_msg)
        parts.append(_encode_pb_bytes(2, line_msg))
    parts.append(_encode_pb_varint(4, 0))  # wordWrap = False
    parts.append(_encode_pb_varint(5, 0))  # version = 0
    return b"".join(parts)


def _encode_code_block_property(code_text: str, lang: str = "") -> bytes:
    # Backward-compatible alias encoding CodeBlockV2Property lines.
    return _encode_code_block_v2_property(code_text.split("\n") if code_text else [""], lang=lang)


def _strip_markdown_inline(text: str) -> str:
    """Produce clean plain text for innerText / notifications."""
    out = text
    out = re.sub(r"\[([^\]\n]+)\]\((https?://[^)\s]+)\)", r"\1 (\2)", out)
    out = re.sub(r"\*\*([^*\n]+)\*\*", r"\1", out)
    out = re.sub(r"~~([^~\n]+)~~", r"\1", out)
    out = re.sub(r"(?<!\*)\*([^*\n]+)\*(?!\*)", r"\1", out)
    out = re.sub(r"`([^`\n]+)`", r"\1", out)
    return out


class _RichTextBuilder:
    def __init__(self, proto_mod: Any, cid_fn: Callable[[], str], rich_text_msg: Any):
        self.P = proto_mod
        self.cid_fn = cid_fn
        self.rt = rich_text_msg
        self.plain_lines: List[str] = []

    def _new_id(self) -> str:
        return str(self.cid_fn())

    def _add_elem(
        self,
        tag: int,
        prop_bytes: Optional[bytes] = None,
        style: Optional[Dict[str, str]] = None,
        child_ids: Optional[List[str]] = None,
    ) -> str:
        eid = self._new_id()
        el = self.rt.elements.dictionary[eid]
        el.tag = tag
        # Feishu server requires `property` to be explicitly present on every
        # RichTextElement (even empty bytes b"" on container nodes like P/UL/LI/H1-H3).
        el.property = prop_bytes if prop_bytes is not None else b""
        if style:
            for k, v in style.items():
                el.style[k] = v
        if child_ids:
            el.childIds.extend(child_ids)
        return eid

    def add_text(self, content: str, style: Optional[Dict[str, str]] = None) -> str:
        tp = self.P.TextProperty()
        tp.content = content
        return self._add_elem(TAG_TEXT, prop_bytes=tp.SerializeToString(), style=style)

    def add_inline_code(self, code_text: str) -> str:
        # Represent inline code as CODE(30) wrapping a TEXT(1) leaf
        # (and also set TextProperty on TEXT leaf so both Feishu client and decoders read it cleanly)
        child_id = self.add_text(code_text)
        return self._add_elem(TAG_CODE, child_ids=[child_id])

    def add_link(self, label: str, href: str) -> str:
        eid = self._add_elem(TAG_A, prop_bytes=_encode_anchor_property(href, label))
        self.rt.anchorIds.append(eid)
        return eid

    def add_at(self, user_id: str, name: str) -> str:
        ap = self.P.AtProperty()
        ap.userId = str(user_id)
        display = str(name or "").strip()
        if not display:
            display = f"@{user_id}"
        elif not display.startswith("@"):
            display = f"@{display}"
        ap.content = display
        eid = self._add_elem(TAG_AT, prop_bytes=ap.SerializeToString())
        self.rt.atIds.append(eid)
        return eid

    def _add_styled_text_with_code(self, content: str, style: Dict[str, str]) -> List[str]:
        """Emit styled text while cleanly unwrapping any nested `inline code`."""
        parts = re.split(r"(`[^`\n]+`)", content)
        out: List[str] = []
        for part in parts:
            if not part:
                continue
            if len(part) >= 2 and part.startswith("`") and part.endswith("`"):
                inner = part[1:-1]
                child_id = self.add_text(inner, style=style)
                out.append(self._add_elem(TAG_CODE, child_ids=[child_id]))
            else:
                out.append(self.add_text(part, style=style))
        return out or [self.add_text("", style=style)]

    def parse_inline(self, line: str) -> List[str]:
        """Parse inline markdown tokens into a list of element IDs."""
        if not line:
            return [self.add_text("")]
        ids: List[str] = []
        pos = 0
        for m in _INLINE_TOKEN_RE.finditer(line):
            if m.start() > pos:
                ids.append(self.add_text(line[pos : m.start()]))
            tok = m.group(0)
            if m.group(1):  # `code`
                ids.append(self.add_inline_code(tok[1:-1]))
            elif m.group(2):  # **bold**
                ids.extend(self._add_styled_text_with_code(tok[2:-2], style={"fontWeight": "bold"}))
            elif m.group(3):  # ~~strike~~
                ids.extend(self._add_styled_text_with_code(tok[2:-2], style={"textDecoration": "lineThrough"}))
            elif m.group(4):  # [label](url)
                lm = _LINK_RE.match(tok)
                if lm:
                    ids.append(self.add_link(lm.group(1), lm.group(2)))
                else:
                    ids.append(self.add_text(tok))
            elif m.group(5):  # *italic*
                ids.extend(self._add_styled_text_with_code(tok[1:-1], style={"fontStyle": "italic"}))
            pos = m.end()
        if pos < len(line):
            ids.append(self.add_text(line[pos:]))
        return ids or [self.add_text("")]

    def add_paragraph(self, line: str) -> str:
        children = self.parse_inline(line)
        self.plain_lines.append(_strip_markdown_inline(line))
        return self._add_elem(TAG_P, child_ids=children)

    def add_heading(self, level: int, text: str) -> str:
        tag = {1: TAG_H1, 2: TAG_H2, 3: TAG_H3}.get(level, TAG_H3)
        children = self.parse_inline(text)
        self.plain_lines.append(_strip_markdown_inline(text))
        return self._add_elem(tag, child_ids=children)

    def add_list(self, ordered: bool, items: List[str]) -> str:
        li_ids: List[str] = []
        for idx, item in enumerate(items, 1):
            children = self.parse_inline(item)
            li_ids.append(self._add_elem(TAG_LI, child_ids=children))
            prefix = f"{idx}. " if ordered else "• "
            self.plain_lines.append(prefix + _strip_markdown_inline(item))
        return self._add_elem(TAG_OL if ordered else TAG_UL, child_ids=li_ids)

    def add_quote(self, lines: List[str]) -> str:
        p_ids: List[str] = []
        for ln in lines:
            children = self.parse_inline(ln)
            p_ids.append(self._add_elem(TAG_P, child_ids=children))
            self.plain_lines.append("> " + _strip_markdown_inline(ln))
        return self._add_elem(TAG_QUOTE, child_ids=p_ids)

    def add_code_block(self, code_lines: List[str], lang: str = "") -> str:
        code_text = "\n".join(code_lines)
        self.plain_lines.append(code_text)
        # CODE_BLOCK_V2 (tag=37) is a leaf element with NO childIds (attaching TEXT children
        # causes Feishu server to linkify URLs inside hidden children and duplicates decoded text).
        return self._add_elem(
            TAG_CODE_BLOCK_V2,
            prop_bytes=_encode_code_block_v2_property(code_lines, lang=lang),
        )

    def add_hr(self) -> str:
        self.plain_lines.append("---")
        return self._add_elem(TAG_HR)


def _strip_leading_plain_mentions(text: str, mentions: List[Dict[str, str]]) -> str:
    """Strip duplicate leading plain-text '@Name' tokens that will be emitted as native AT elements."""
    out = text
    for m in mentions:
        name = str(m.get("name") or "").strip().lstrip("@")
        if not name:
            continue
        pattern = re.compile(r"^\s*@" + re.escape(name) + r"(?:[\s,，:：]+)?")
        out = pattern.sub("", out, count=1)
    return out


def build_post_richtext(
    proto_mod: Any,
    cid_fn: Callable[[], str],
    pm_content: Any,
    markdown_text: str,
    title: Optional[str] = None,
    mentions: Optional[List[Dict[str, str]]] = None,
) -> str:
    """Populate pm_content (PutMessageRequest.content) with native Feishu POST RichText.

    Returns the plain-text innerText summary.
    """
    if title:
        pm_content.title = str(title).strip()

    clean_mentions: List[Dict[str, str]] = [
        {"user_id": str(m["user_id"]).strip(), "name": str(m.get("name") or "").strip()}
        for m in (mentions or [])
        if m and str(m.get("user_id") or "").strip()
    ]
    if clean_mentions:
        markdown_text = _strip_leading_plain_mentions(markdown_text, clean_mentions)

    b = _RichTextBuilder(proto_mod, cid_fn, pm_content.richText)
    lines = markdown_text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    fences = {start: (end, indent) for start, end, indent, _ in _find_code_fences(lines)}
    top_ids: List[str] = []

    i = 0
    n = len(lines)
    while i < n:
        line = lines[i]

        # Skip blank lines (blocks already have visual spacing; keep single spacer only if needed)
        if not line.strip():
            i += 1
            continue

        if i in fences:
            end, indent = fences[i]
            open_match = _FENCE_RE.fullmatch(line)
            lang = open_match.group(3).strip() if open_match else ""
            code_lines = _dedent_fence_body(lines[i + 1:end], indent)
            top_ids.append(b.add_code_block(code_lines, lang=lang))
            i = end + 1
            continue

        # Horizontal rule
        if _HR_RE.match(line):
            top_ids.append(b.add_hr())
            i += 1
            continue

        # Heading # / ## / ###
        hm = _HEADING_RE.match(line)
        if hm:
            top_ids.append(b.add_heading(len(hm.group(1)), hm.group(2).strip()))
            i += 1
            continue

        # Blockquote > ...
        qm = _QUOTE_RE.match(line)
        if qm:
            q_lines: List[str] = []
            while i < n:
                m2 = _QUOTE_RE.match(lines[i])
                if not m2:
                    break
                q_lines.append(m2.group(1).strip())
                i += 1
            top_ids.append(b.add_quote(q_lines))
            continue

        # Markdown table (header | sep | rows...) -> native unordered list
        if "|" in line and (i + 1) < n and _TABLE_SEP_RE.match(lines[i + 1]):
            headers = _split_table_row(line)
            i += 2
            rows: List[List[str]] = []
            while i < n and i not in fences and "|" in lines[i] and lines[i].strip():
                rows.append(_split_table_row(lines[i]))
                i += 1
            t_items = _format_table_as_items(headers, rows)
            if t_items:
                top_ids.append(b.add_list(ordered=False, items=t_items))
            continue

        # Unordered list
        um = _UL_RE.match(line)
        if um:
            items: List[str] = []
            while i < n:
                m2 = _UL_RE.match(lines[i])
                if not m2:
                    break
                items.append(m2.group(2).strip())
                i += 1
            top_ids.append(b.add_list(ordered=False, items=items))
            continue

        # Ordered list
        om = _OL_RE.match(line)
        if om:
            ol_entries: List[Tuple[int, str]] = []
            while i < n:
                m2 = _OL_RE.match(lines[i])
                if not m2:
                    break
                ol_entries.append((int(m2.group(2)), m2.group(3).strip()))
                i += 1
            # Peek next non-blank line: if a single ordered item is followed by a nested UL,
            # or if numbering does not start at 1 (split by sub-lists), emit explicit numbered
            # paragraph(s) so Feishu does not reset every item to "1.".
            j = i
            while j < n and not lines[j].strip():
                j += 1
            followed_by_ul = j < n and bool(_UL_RE.match(lines[j]))
            if (len(ol_entries) == 1 and followed_by_ul) or (ol_entries and ol_entries[0][0] != 1):
                for num, content in ol_entries:
                    top_ids.append(b.add_paragraph(f"{num}. {content}"))
            else:
                top_ids.append(b.add_list(ordered=True, items=[c for _, c in ol_entries]))
            continue

        # Normal paragraph line
        top_ids.append(b.add_paragraph(line))
        i += 1

    if not top_ids:
        top_ids.append(b.add_paragraph(markdown_text))

    if clean_mentions:
        at_children: List[str] = []
        at_plain_parts: List[str] = []
        for m in clean_mentions:
            at_children.append(b.add_at(m["user_id"], m["name"]))
            at_children.append(b.add_text(" "))
            disp = m["name"] if m["name"].startswith("@") else f"@{m['name'] or m['user_id']}"
            at_plain_parts.append(disp)
        first_el = pm_content.richText.elements.dictionary[top_ids[0]]
        if first_el.tag == TAG_P:
            existing_children = list(first_el.childIds)
            del first_el.childIds[:]
            first_el.childIds.extend(at_children + existing_children)
            if b.plain_lines:
                b.plain_lines[0] = " ".join(at_plain_parts) + " " + b.plain_lines[0]
            else:
                b.plain_lines.insert(0, " ".join(at_plain_parts))
        else:
            at_p = b._add_elem(TAG_P, child_ids=at_children)
            top_ids.insert(0, at_p)
            b.plain_lines.insert(0, " ".join(at_plain_parts))

    pm_content.richText.elementIds.extend(top_ids)
    inner_text = "\n".join(b.plain_lines).strip()
    if title and title.strip():
        inner_text = f"{title.strip()}\n{inner_text}".strip()
    pm_content.richText.innerText = inner_text
    return inner_text
