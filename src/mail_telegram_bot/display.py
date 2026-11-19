"""Display-only cleanup. Never alter MIME, attachment bytes, or rule input."""

import re
from copy import deepcopy
from dataclasses import replace
from textwrap import dedent
from urllib.parse import urlsplit

from bs4 import BeautifulSoup, Comment, Doctype, NavigableString

DISPLAY_VERSION = 2
# These are removed only from blank lines or long, isolated padding runs.
# ZWNJ/ZWJ inside words and emoji remain untouched.
FILLERS = "\u200b\u200c\u200d\u2060\ufeff\u2800"
BLANK = re.compile(r"^[\s" + FILLERS + r"]*$")
PADDING = re.compile(r"(?<!\S)(?:[" + FILLERS + r"][ \t\u00a0]*){8,}(?!\S)")
HSPACE = re.compile(r"[^\S\n]+")


def normalize_text(value, protected=()):
    """Keep paragraphs and relative verse/code/table indentation, remove layout padding."""
    value = value.replace("\r\n", "\n").replace("\r", "\n")
    preserved = {}

    def protect(match):
        key = f"\x00mail-display-{len(preserved)}\x00"
        while key in value:
            key += "_"
        preserved[key] = match
        return key

    for fragment in sorted(set(protected), key=len, reverse=True):
        fragment = fragment.replace("\r\n", "\n").replace("\r", "\n")
        if fragment and fragment in value:
            value = value.replace(fragment, protect(fragment))
    value = re.sub(r"(?ms)^```[^\n]*\n.*?^```[^\n]*", lambda m: protect(m[0]), value)
    value = PADDING.sub(" ", value)
    lines = ["" if BLANK.fullmatch(line) else line.rstrip(" \t\u00a0") for line in value.split("\n")]
    value = re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip("\n")
    paragraphs = []
    for paragraph in value.split("\n\n"):
        # A shared email-template margin is not meaningful indentation.
        paragraph = dedent(paragraph)
        lines = paragraph.split("\n")
        indents = [len(s) - len(s.lstrip(" \t")) for s in lines if s.strip()]
        relative_indent = len(set(indents)) > 1
        table = sum(bool(re.search(r"\S(?: {2,}|\t+)\S", s)) for s in lines) >= 2
        paragraphs.append(
            "\n".join(
                s
                if table
                else (s[: len(s) - len(s.lstrip(" \t"))] if relative_indent else "")
                + HSPACE.sub(" ", s.lstrip(" \t")).rstrip()
                for s in lines
            )
        )
    value = "\n\n".join(paragraphs)
    for key, original in preserved.items():
        value = value.replace(key, original)
    return value


def html_display(html, links=None):
    """Extract readable flow, scoped verbatim fragments and table cells with a real parser."""
    soup = BeautifulSoup(html, "html.parser")
    for node in soup(["script", "style", "head", "template"]):
        node.decompose()
    for comment in soup.find_all(string=lambda s: isinstance(s, (Comment, Doctype))):
        comment.extract()
    protected, placeholders = [], {}

    def span(cell, name):
        try:
            return min(100, max(1, int(cell.get(name, 1))))
        except (TypeError, ValueError):
            return 1

    def verbatim(value):
        value = value.replace("\r\n", "\n").replace("\r", "\n")
        key = f"\x00html-fragment-{len(protected)}\x00"
        while key in html:
            key += "_"
        protected.append(value)
        placeholders[key] = value
        return key

    def table(node):
        rows = [r for r in node.find_all("tr") if r.find_parent("table") is node]
        cells = [r.find_all(["td", "th"], recursive=False) for r in rows]
        semantic = (
            node.get("role") == "table"
            or any(c.name == "th" for row in cells for c in row)
            or node.find("caption", recursive=False)
        )
        data = (
            not node.find("table")
            and sum(sum(bool(normalize_text(c.get_text())) for c in r) > 1 for r in cells) >= 2
        )
        if node.get("role") == "presentation" or not (semantic or data):
            return "\n" + "".join(walk(c) for c in node.children) + "\n"
        grid, spans = [], {}
        for row in cells:
            values, col = [], 0
            for cell in row:
                while col in spans:
                    val, count = spans[col]
                    values.append(val)
                    if count <= 1:
                        del spans[col]
                    else:
                        spans[col] = (val, count - 1)
                    col += 1
                val = normalize_text("".join(walk(c) for c in cell.children)).replace("\n", " / ")
                for _ in range(span(cell, "colspan")):
                    values.append(val)
                    count = span(cell, "rowspan")
                    if count > 1:
                        spans[col] = (val, count - 1)
                    col += 1
            for pos in sorted(k for k in spans if k >= col):
                values.extend([""] * (pos - len(values)))
                val, count = spans[pos]
                values.append(val)
                if count <= 1:
                    del spans[pos]
                else:
                    spans[pos] = (val, count - 1)
            if any(values):
                grid.append(" | ".join(values))
        caption = node.find("caption", recursive=False)
        return "\n\n" + (walk(caption) if caption else "") + "\n".join(grid) + "\n\n"

    def walk(node):
        if isinstance(node, NavigableString):
            return HSPACE.sub(" ", str(node).replace("\n", " ").replace("\r", " "))
        if not getattr(node, "name", None):
            return ""
        if node.name == "br":
            return "\n"
        # Empty hidden preheaders and spacers disappear; meaningful hidden preview text stays.
        if (
            node.name not in {"a", "img", "pre", "code"}
            and BLANK.fullmatch(node.get_text())
            and not node.find(["a", "img", "pre", "code"])
        ):
            return ""
        if node.name in {"pre", "code"}:
            raw = node.get_text()
            return ("\n\n" + verbatim(raw) + "\n\n") if node.name == "pre" else verbatim(raw)
        if node.name == "img":
            alt = node.get("alt", "").strip()
            return (
                alt
                if alt and node.get("width") != "1" and not re.fullmatch(r"(?:spacer|pixel|blank)", alt, re.I)
                else ""
            )
        if node.name == "table":
            return table(node)
        value = "".join(walk(c) for c in node.children)
        if node.name == "a":
            href = node.get("href", "").strip()
            try:
                scheme = urlsplit(href).scheme.lower()
            except ValueError:
                scheme = ""
            if scheme in {"https", "http", "mailto", "tel"}:
                label = value.strip()
                if links is not None and label and label != href:
                    links.append({"label": label, "url": href})
                return label if label == href else f"{label} ({href})" if label else href
        if node.name in {
            "div",
            "p",
            "section",
            "article",
            "header",
            "footer",
            "blockquote",
            "h1",
            "h2",
            "h3",
        }:
            return "\n\n" + value + "\n\n"
        if node.name in {"tr", "td", "th", "li", "caption"}:
            return "\n" + value + "\n"
        return value

    value = normalize_text(walk(soup))
    for key, fragment in placeholders.items():
        value = value.replace(key, fragment)
    return value, protected


def presentation_mail(mail):
    if mail.display_text is None:
        return mail
    return replace(mail, text=mail.display_text, preserve_layout=bool(mail.display_protected))


def body_text(mail, prepared):
    body = prepared.get("formatted_body", "")
    if mail.display_text is not None and (not prepared.get("body_valid") or body == mail.text):
        body = mail.display_text
    return normalize_text(body, mail.display_protected)


def rich_plain(value):
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return "".join(rich_plain(x) for x in value)
    return rich_plain(value.get("text", ""))


def link_text(value, links=()):
    """Rebuild rich entities from normalized text, without carrying stale numeric offsets."""
    if links:
        known = {f"{link['label']} ({link['url']})": link for link in links}
        result = []
        for part in re.split(
            "(" + "|".join(re.escape(x) for x in sorted(known, key=len, reverse=True)) + ")", value
        ):
            if part in known:
                link = known[part]
                result.append({"type": "url", "url": link["url"], "text": link["label"]})
            elif part:
                parsed = link_text(part)
                result.extend(parsed if isinstance(parsed, list) else [parsed])
        return result
    result, end = [], 0
    for match in re.finditer(r"https?://[^\s<>]+", value):
        url = match[0].rstrip(".,;!]")
        while url.endswith(")") and url.count(")") > url.count("("):
            url = url[:-1]
        result.extend([value[end : match.start()], {"type": "url", "url": url, "text": url}])
        end = match.start() + len(url)
    if not result:
        return value
    return [x for x in [*result, value[end:]] if x != ""]


def rich_body(value, protected=(), links=()):
    value = normalize_text(value, protected)
    fragments = sorted({x for x in protected if x}, key=len, reverse=True)
    if not fragments:
        return [{"type": "paragraph", "text": link_text(value, links)}] if value else []
    result, inline = [], []
    for part in re.split("(" + "|".join(re.escape(x) for x in fragments) + ")", value):
        if part in fragments and "\n" in part:
            if inline and rich_plain(inline).strip():
                result.append({"type": "paragraph", "text": inline})
            inline = []
            result.append({"type": "pre", "text": part})
        elif part in fragments:
            inline.append({"type": "code", "text": part})
        elif part:
            parsed = link_text(part, links)
            inline.extend(parsed if isinstance(parsed, list) else [parsed])
    if inline and rich_plain(inline).strip():
        result.append({"type": "paragraph", "text": inline})
    return result


def normalize_blocks(blocks):
    """Final guard for old cached/serialized blocks too; document file ids stay byte-identical."""
    result = []
    for original in blocks:
        block = deepcopy(original)
        if block["type"] == "divider":
            if result and result[-1]["type"] != "divider":
                result.append(block)
            continue
        if "text" in block and block["type"] != "pre":
            block["text"] = normalize_inline(block["text"])
            if BLANK.fullmatch(rich_plain(block["text"])):
                continue
        if "blocks" in block:
            block["blocks"] = normalize_blocks(block["blocks"])
            if not block["blocks"]:
                continue
        result.append(block)
    while result and result[-1]["type"] == "divider":
        result.pop()
    return result


def normalize_inline(value):
    if isinstance(value, str):
        return normalize_text(value)
    if isinstance(value, dict):
        result = deepcopy(value)
        if result.get("type") != "code" and "text" in result:
            original = rich_plain(result["text"])
            result["text"] = normalize_inline(result["text"])
            if isinstance(result["text"], str) and result["text"]:
                result["text"] = (
                    (" " if original[:1].isspace() else "")
                    + result["text"]
                    + (" " if original[-1:].isspace() else "")
                )
        return result
    tokens, joined = {}, ""
    for item in value:
        if isinstance(item, str):
            joined += item
        else:
            key = f"\x00rich-node-{len(tokens)}\x00"
            while key in rich_plain(value):
                key += "_"
            tokens[key] = normalize_inline(item)
            joined += key
    joined = normalize_text(joined)
    if not tokens:
        return joined
    return [
        tokens.get(part, part)
        for part in re.split("(" + "|".join(re.escape(x) for x in tokens) + ")", joined)
        if part
    ]
