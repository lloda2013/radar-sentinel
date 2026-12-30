#!/usr/bin/env python3
"""Radar Sentinel: bounded one-shot collection with a durable Box outbox."""

import argparse
import fcntl
import hashlib
import hmac
import html
import http.client
import json
import os
import re
import secrets
import sys
import tempfile
import threading
import xml.etree.ElementTree as ET

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote, urlsplit, urlunsplit


HN_URL = (
    "https://hn.algolia.com/api/v1/search_by_date?"
    "tags=story&hitsPerPage=200"
)
FEED_URL = "https://fly.io/changelog.xml"
USER_AGENT = "RadarSentinel/1.0 (personal opportunity reader)"
SOURCE_LIMIT = 2 * 1024 * 1024
BOX_LIMIT = 256 * 1024
MAX_RECORDS = 500
MAX_UPLOADS = 3
TIMEOUT = 8

TOKEN_RE = re.compile(r"[A-Za-z0-9._~-]{32,256}")
NAME_RE = re.compile(r"radar-\d{4}-\d{2}-\d{2}-[0-9a-f]{64}\.md")
STAMP_RE = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ")
ID_RE = re.compile(r"(?:hn:[0-9]{1,24}|feed:[0-9a-f]{64})")

KEYWORDS = (
    ("Game jam / 游戏创作赛", re.compile(r"\bgame[\s-]*jams?\b", re.I)),
    ("Hackathon / 黑客松", re.compile(r"\bhack[\s-]*a[\s-]*thons?\b", re.I)),
    ("Creator program / 创作者计划",
     re.compile(r"\bcreator[\s-]+program(?:me)?s?\b", re.I)),
    ("Grant / 资助", re.compile(r"\bgrants?\b", re.I)),
)

FIXTURE_HN = b"""{
  "hits": [
    {
      "objectID": "900000001",
      "title": "[SYNTHETIC] Paper Planet Hackathon",
      "url": "https://example.invalid/fixture/paper-planet",
      "created_at": "2026-12-20T10:00:00Z"
    },
    {
      "objectID": "900000002",
      "title": "[SYNTHETIC] A garden notebook",
      "url": "https://example.invalid/fixture/not-a-match"
    }
  ]
}"""

FIXTURE_FEED = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
<title>Synthetic fixture feed</title>
<item>
<title>[SYNTHETIC] Clockwork Game Jam</title>
<link>https://example.invalid/fixture/clockwork</link>
<pubDate>Sun, 20 Dec 2026 12:00:00 GMT</pubDate>
</item>
</channel></rss>"""


class Busy(Exception):
    """Another process or request holds the independent run lock."""


class Issue(Exception):
    """A safe internal diagnostic code, never a remote response or URL."""


@dataclass(frozen=True, repr=False)
class Config:
    base: Path
    fixture: bool = False
    hn_url: str = HN_URL
    feed_url: str = FEED_URL
    upload_url: str = ""
    folder_id: str = ""

    @property
    def mode(self):
        return "fixture" if self.fixture else "live"

    @property
    def root(self):
        return self.base / self.mode

    @classmethod
    def from_env(cls, fixture=False):
        return cls(
            base=Path(os.environ.get("RADAR_DIR", "radar-data")),
            fixture=fixture,
            hn_url=os.environ.get("RADAR_HN_URL", HN_URL),
            feed_url=os.environ.get("RADAR_FEED_URL", FEED_URL),
            upload_url=os.environ.get("BOX_UPLOAD_URL", ""),
            folder_id=os.environ.get("BOX_FOLDER_ID", ""),
        )


@dataclass(frozen=True)
class Item:
    key: str
    source: str
    title: str
    url: str
    date: str
    description: str = ""


def utc_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def box_sha1(data):
    return hashlib.sha1(data, usedforsecurity=False).hexdigest()


def keyword_labels(text):
    return [label for label, pattern in KEYWORDS if pattern.search(text)]


class PlainText(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.hidden = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style"):
            self.hidden += 1

    def handle_endtag(self, tag):
        if tag in ("script", "style") and self.hidden:
            self.hidden -= 1

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)


def plain(value, limit=8192):
    if not isinstance(value, str):
        return ""
    parser = PlainText()
    parser.feed(value[:16384])
    parser.close()
    text = " ".join(parser.parts)
    text = text.encode("utf-8", "replace").decode("utf-8")
    text = re.sub(r"[\x00-\x1f\x7f-\x9f\u202a-\u202e\u2066-\u2069]", " ", text)
    return " ".join(text.split())[:limit]


def published_date(value):
    if not isinstance(value, str):
        return ""
    value = value.strip()[:128]
    try:
        if value.endswith("Z"):
            value = value[:-1] + "+00:00"
        try:
            date = datetime.fromisoformat(value)
        except ValueError:
            date = parsedate_to_datetime(value)
        if date.tzinfo is None:
            date = date.replace(tzinfo=timezone.utc)
        return date.astimezone(timezone.utc).date().isoformat()
    except (ValueError, TypeError, OverflowError, IndexError):
        return ""


def clean_link(value):
    """Accept web links only. Preserve query identity, discard known trackers."""
    if not isinstance(value, str):
        return ""
    value = value.strip()
    if not value or len(value) > 2048 or re.search(r"[\x00-\x20\x7f\\]", value):
        return ""
    try:
        parts = urlsplit(value)
        if parts.scheme not in ("http", "https"):
            return ""
        if not re.fullmatch(r"[A-Za-z0-9.-]+(?::[0-9]{1,5})?", parts.netloc):
            return ""
        host = parts.hostname
        port = parts.port
        if not host or host.startswith(".") or ".." in host:
            return ""
        if port is not None and port < 1:
            return ""
        netloc = host.lower()
        if port and (parts.scheme, port) not in (("http", 80), ("https", 443)):
            netloc += ":" + str(port)

        query = []
        for pair in parts.query.split("&"):
            key = pair.partition("=")[0].lower()
            if key.startswith("utm_") or key in ("fbclid", "gclid", "mc_cid", "mc_eid"):
                continue
            if pair:
                query.append(pair)
        url = urlunsplit((
            parts.scheme, netloc, parts.path or "/", "&".join(query), parts.fragment
        ))
        return quote(url, safe=":/?#@!$&'*+,;=%~-._")
    except (ValueError, UnicodeError):
        return ""


def validate_source(kind, url):
    if not isinstance(url, str) or len(url) > 4096:
        raise Issue("invalid-source-url")
    if not url.isascii() or re.search(r"[\x00-\x20\x7f\\#]", url):
        raise Issue("invalid-source-url")
    try:
        parts = urlsplit(url)
    except ValueError:
        raise Issue("invalid-source-url") from None
    if parts.scheme != "https" or not parts.path.startswith("/"):
        raise Issue("invalid-source-url")
    if parts.path.startswith("//"):
        raise Issue("invalid-source-url")
    host = parts.netloc.lower()
    if kind == "hn":
        if host != "hn.algolia.com" or parts.path != "/api/v1/search_by_date":
            raise Issue("invalid-source-url")
    elif kind == "feed":
        if host not in ("itch.io", "www.itch.io", "fly.io", "www.fly.io"):
            raise Issue("invalid-source-url")
    else:
        raise Issue("invalid-source-url")


def valid_gateway(url):
    """No ambient proxy, redirects, credentials, alternate host or URL guessing."""
    if not isinstance(url, str) or not url or len(url) > 2048:
        return False
    if not url.isascii() or re.search(r"[\x00-\x20\x7f\\?#]", url):
        return False
    try:
        parts = urlsplit(url)
    except ValueError:
        return False
    if parts.scheme not in ("http", "https") or parts.netloc.lower() != "sprite.internal":
        return False
    if not re.fullmatch(r"/[A-Za-z0-9._~/-]+", parts.path):
        return False
    segments = parts.path.strip("/").split("/")
    return bool(segments) and all(s not in ("", ".", "..") for s in segments) and (
        "//" not in parts.path
    )


def box_mode(cfg):
    if cfg.fixture:
        return "fixture-local-only"
    if not cfg.upload_url and not cfg.folder_id:
        return "not-configured"
    if not valid_gateway(cfg.upload_url):
        return "invalid-config"
    if not re.fullmatch(r"[0-9]{1,32}", cfg.folder_id):
        return "invalid-config"
    return "configured"


def exchange(method, url, headers, body, limit):
    """Single direct HTTP request. No redirects, cookie jar or proxy lookup."""
    parts = urlsplit(url)
    connection_class = (
        http.client.HTTPSConnection if parts.scheme == "https"
        else http.client.HTTPConnection
    )
    conn = connection_class(parts.hostname, timeout=TIMEOUT)
    target = parts.path or "/"
    if parts.query:
        target += "?" + parts.query
    request_headers = {
        "User-Agent": USER_AGENT,
        "Accept-Encoding": "identity",
        "Connection": "close",
    }
    request_headers.update(headers)
    try:
        conn.request(method, target, body=body, headers=request_headers)
        response = conn.getresponse()
        encoding = response.getheader("Content-Encoding", "identity").strip().lower()
        if encoding not in ("", "identity"):
            raise Issue("unsupported-encoding")
        declared = response.getheader("Content-Length")
        expected = None
        if declared is not None:
            if not re.fullmatch(r"[0-9]{1,12}", declared.strip()):
                raise Issue("invalid-length")
            expected = int(declared)
            if expected > limit:
                raise Issue("response-too-large")
        data = response.read(limit + 1)
        if len(data) > limit:
            raise Issue("response-too-large")
        if expected is not None and len(data) != expected:
            raise Issue("incomplete-response")
        return response.status, data
    finally:
        conn.close()


def request(transport, method, url, headers, body, limit):
    try:
        status, data = transport(method, url, headers, body, limit)
    except Issue:
        raise
    except (OSError, http.client.HTTPException, UnicodeError, ValueError):
        raise Issue("transport-error") from None
    if type(status) is not int or not 100 <= status <= 599:
        raise Issue("invalid-response")
    if not isinstance(data, bytes):
        raise Issue("invalid-response")
    if len(data) > limit:
        raise Issue("response-too-large")
    return status, data


def checked_items(items, total):
    if total > MAX_RECORDS:
        raise Issue("too-many-records")
    if total and not items:
        raise Issue("no-valid-records")
    return items, total - len(items)


def parse_hn(data):
    document = json.loads(data.decode("utf-8-sig"))
    if not isinstance(document, dict) or not isinstance(document.get("hits"), list):
        raise Issue("invalid-hn-format")
    hits = document["hits"]
    if len(hits) > MAX_RECORDS:
        raise Issue("too-many-records")
    items = []
    for hit in hits:
        if not isinstance(hit, dict):
            continue
        ident = str(hit.get("objectID", ""))
        title = plain(hit.get("title"), 220)
        if not re.fullmatch(r"[0-9]{1,24}", ident) or not title:
            continue
        url = clean_link(hit.get("url"))
        if not url:
            url = "https://news.ycombinator.com/item?id=" + ident
        items.append(Item(
            key="hn:" + ident,
            source="HN",
            title=title,
            url=url,
            date=published_date(hit.get("created_at")),
            description=plain(hit.get("story_text")),
        ))
    return checked_items(items, len(hits))


def local_tag(node):
    return node.tag.rsplit("}", 1)[-1].lower()


def child_text(node, *names):
    for name in names:
        for child in node:
            if local_tag(child) == name:
                text = " ".join(child.itertext()).strip()
                if text:
                    return text
    return ""


def parse_feed(data):
    text = data.decode("utf-8-sig")
    if "\x00" in text or re.search(r"<!\s*(?:DOCTYPE|ENTITY)\b", text, re.I):
        raise Issue("unsafe-xml")
    root = ET.fromstring(text)
    kind = local_tag(root)
    if kind == "rss":
        channels = [node for node in root if local_tag(node) == "channel"]
        if len(channels) != 1:
            raise Issue("invalid-feed-format")
        records = [node for node in channels[0] if local_tag(node) == "item"]
    elif kind == "feed":
        records = [node for node in root if local_tag(node) == "entry"]
    elif kind == "rdf":
        records = [node for node in root if local_tag(node) == "item"]
    else:
        raise Issue("invalid-feed-format")

    if len(records) > MAX_RECORDS:
        raise Issue("too-many-records")
    items = []
    for record in records:
        title = plain(child_text(record, "title"), 220)
        url = ""
        for node in record:
            if local_tag(node) != "link":
                continue
            if node.get("rel", "alternate") != "alternate":
                continue
            url = clean_link(node.get("href") or node.text)
            if url:
                break
        if not url:
            url = clean_link(child_text(record, "guid", "id"))
        if not title or not url:
            continue
        items.append(Item(
            key="feed:" + sha256(url.encode("utf-8")),
            source="RSS",
            title=title,
            url=url,
            date=published_date(
                child_text(record, "pubdate", "published", "updated", "date")
            ),
            description=plain(
                child_text(record, "description", "summary", "content", "encoded")
            ),
        ))
    return checked_items(items, len(records))


def collect(cfg, transport):
    matched = {}
    scanned = {}
    errors = {}
    inputs = (
        ("hn", cfg.hn_url, parse_hn, FIXTURE_HN),
        ("feed", cfg.feed_url, parse_feed, FIXTURE_FEED),
    )
    for kind, url, parser, fixture_data in inputs:
        try:
            if cfg.fixture:
                data = fixture_data
            else:
                validate_source(kind, url)
                accept = (
                    "application/json" if kind == "hn"
                    else "application/rss+xml, application/atom+xml, application/xml, text/xml"
                )
                status, data = request(
                    transport, "GET", url, {"Accept": accept}, None, SOURCE_LIMIT
                )
                if status != 200:
                    raise Issue("http-" + str(status))
            items, skipped = parser(data)
            scanned[kind] = len(items)
            if skipped:
                errors[kind] = "skipped-invalid-" + str(skipped)
            for item in items:
                labels = keyword_labels(item.title + " " + item.description)
                if labels:
                    matched.setdefault(item.key, (item, labels))
        except Issue as exc:
            errors[kind] = str(exc)
        except (ValueError, TypeError, ET.ParseError, OverflowError,
                RecursionError, AssertionError, IndexError):
            errors[kind] = "parse-error"
    return matched, scanned, errors


def md_escape(text):
    text = html.escape(text, quote=False)
    return re.sub(r"([\\`*_\[\]{}()#+.!|>~])", r"\\\1", text)


def render_brief(created, fresh, fixture):
    lines = [
        "# Radar Sentinel · 机会简报",
        "",
        "UTC: " + created,
        "",
        "New opportunities / 新机会: **" + str(len(fresh)) + "**",
        "",
    ]
    if fixture:
        lines.extend([
            "**SYNTHETIC FIXTURE / 合成演示数据 — NO BOX UPLOAD / 未上传**",
            "",
        ])
    for item, labels in fresh:
        source = "FIXTURE-" + item.source if fixture else item.source
        date = item.date or "Date unknown / 日期未知"
        lines.append("- [" + md_escape(item.title) + "](" + item.url + ")")
        lines.append("  - " + source + " · " + date + " · " + " · ".join(labels))
    lines.extend(["", "Only new matches / 仅列出新增匹配。", ""])
    return "\n".join(lines)


def brief_name(created, body):
    return "radar-" + created[:10] + "-" + sha256(body.encode("utf-8")) + ".md"


def make_brief(created, fresh, fixture):
    body = render_brief(created, fresh, fixture)
    return {
        "created": created,
        "name": brief_name(created, body),
        "body": body,
        "count": len(fresh),
        "status": "fixture-local" if fixture else "pending",
        "attempts": 0,
        "error": "",
    }


def multipart(name, folder_id, content):
    if not NAME_RE.fullmatch(name) or not re.fullmatch(r"[0-9]{1,32}", folder_id):
        raise Issue("invalid-upload-metadata")
    boundary = "radar-" + secrets.token_hex(24)
    while boundary.encode("ascii") in content:
        boundary = "radar-" + secrets.token_hex(24)
    attributes = json.dumps({
        "name": name,
        "parent": {"id": folder_id},
    }, separators=(",", ":")).encode("utf-8")
    head = (
        "--" + boundary + "\r\n"
        'Content-Disposition: form-data; name="attributes"\r\n'
        "Content-Type: application/json\r\n\r\n"
    ).encode("ascii")
    middle = (
        "\r\n--" + boundary + "\r\n"
        'Content-Disposition: form-data; name="file"; filename="' + name + '"\r\n'
        "Content-Type: text/markdown; charset=utf-8\r\n\r\n"
    ).encode("ascii")
    tail = ("\r\n--" + boundary + "--\r\n").encode("ascii")
    return (
        {"Content-Type": "multipart/form-data; boundary=" + boundary,
         "Accept": "application/json"},
        head + attributes + middle + content + tail,
    )


def exact_box_file(entry, name, folder_id, content):
    if not isinstance(entry, dict) or entry.get("type") != "file":
        return False
    parent = entry.get("parent")
    ident = entry.get("id")
    digest = entry.get("sha1")
    return (
        isinstance(ident, str)
        and re.fullmatch(r"[0-9]{1,32}", ident) is not None
        and entry.get("name") == name
        and isinstance(parent, dict)
        and parent.get("id") == folder_id
        and type(entry.get("size")) is int
        and entry["size"] == len(content)
        and isinstance(digest, str)
        and re.fullmatch(r"[0-9a-fA-F]{40}", digest) is not None
        and hmac.compare_digest(digest.lower(), box_sha1(content))
    )


def upload_box(cfg, brief, transport):
    if box_mode(cfg) != "configured":
        raise Issue("invalid-config")
    name = brief["name"]
    content = brief["body"].encode("utf-8")
    headers, body = multipart(name, cfg.folder_id, content)
    status, data = request(
        transport, "POST", cfg.upload_url, headers, body, BOX_LIMIT
    )
    if status not in (200, 201, 409):
        raise Issue("http-" + str(status))

    failure = "unverified-conflict" if status == 409 else "unverified-upload"
    try:
        document = json.loads(data.decode("utf-8-sig"))
    except (ValueError, RecursionError):
        raise Issue(failure) from None
    if not isinstance(document, dict):
        raise Issue(failure)

    if status == 409:
        context = document.get("context_info")
        if document.get("code") != "item_name_in_use" or not isinstance(context, dict):
            raise Issue(failure)
        if document.get("status", 409) != 409:
            raise Issue(failure)
        entries = context.get("conflicts")
        if isinstance(entries, dict):
            entries = [entries]
    else:
        entries = document.get("entries")
        if document.get("total_count", 1) != 1:
            raise Issue(failure)

    if not isinstance(entries, list) or len(entries) != 1:
        raise Issue(failure)
    if not exact_box_file(entries[0], name, cfg.folder_id, content):
        raise Issue(failure)
    return "verified-conflict" if status == 409 else "verified-upload"


def fsync_dir(path):
    descriptor = os.open(str(path), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def atomic_write(path, text):
    """Write, flush, fsync, replace in the same directory, then fsync directory."""
    descriptor, temporary = tempfile.mkstemp(
        prefix="." + path.name + ".", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        fsync_dir(path.parent)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


@contextmanager
def run_lock(root):
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (root / ".run.lock").open("a+b") as stream:
        try:
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Busy() from None
        try:
            yield
        finally:
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def empty_state(cfg):
    return {
        "schema": 1, "mode": cfg.mode, "seen": [], "briefs": [], "last": None
    }


def validate_state(cfg, state):
    """Fail closed rather than resetting a damaged or mismatched journal."""
    if not isinstance(state, dict) or state.get("schema") != 1:
        raise ValueError("invalid state")
    if state.get("mode") != cfg.mode:
        raise ValueError("invalid state")
    seen = state.get("seen")
    briefs = state.get("briefs")
    if not isinstance(seen, list) or not isinstance(briefs, list):
        raise ValueError("invalid state")
    if not all(isinstance(key, str) and ID_RE.fullmatch(key) for key in seen):
        raise ValueError("invalid state")
    if len(set(seen)) != len(seen):
        raise ValueError("invalid state")
    names = set()
    total = 0
    allowed = {"fixture-local"} if cfg.fixture else {"pending", "verified"}
    for brief in briefs:
        if not isinstance(brief, dict):
            raise ValueError("invalid state")
        if not isinstance(brief.get("created"), str) or not STAMP_RE.fullmatch(brief["created"]):
            raise ValueError("invalid state")
        name = brief.get("name")
        if not isinstance(name, str) or not NAME_RE.fullmatch(name) or name in names:
            raise ValueError("invalid state")
        if not isinstance(brief.get("body"), str):
            raise ValueError("invalid state")
        if brief_name(brief["created"], brief["body"]) != name:
            raise ValueError("invalid state")
        if brief.get("status") not in allowed:
            raise ValueError("invalid state")
        if type(brief.get("attempts")) is not int or brief["attempts"] < 0:
            raise ValueError("invalid state")
        if type(brief.get("count")) is not int or brief["count"] < 1:
            raise ValueError("invalid state")
        if not isinstance(brief.get("error"), str):
            raise ValueError("invalid state")
        names.add(name)
        total += brief["count"]
    if total != len(seen):
        raise ValueError("invalid state")
    last = state.get("last")
    if last is not None and not isinstance(last, dict):
        raise ValueError("invalid state")
    if last is None and (seen or briefs):
        raise ValueError("invalid state")
    if last is not None:
        if last.get("mode") != cfg.mode or last.get("after") != len(seen):
            raise ValueError("invalid state")
        if not isinstance(last.get("errors"), dict) or not isinstance(last.get("scanned"), dict):
            raise ValueError("invalid state")
        for field in ("before", "new", "after", "matched", "pending_before",
                      "pending", "attempted", "verified"):
            if type(last.get(field)) is not int or last[field] < 0:
                raise ValueError("invalid state")
        if last["before"] + last["new"] != last["after"]:
            raise ValueError("invalid state")
        if last["pending"] != pending_count(state):
            raise ValueError("invalid state")
        if not isinstance(last.get("at"), str) or not STAMP_RE.fullmatch(last["at"]):
            raise ValueError("invalid state")
        if not isinstance(last.get("box"), str):
            raise ValueError("invalid state")
    return state


def load_state(cfg):
    path = cfg.root / "seen.json"
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        if (cfg.root / "index.md").exists() or any((cfg.root / "briefs").glob("*.md")):
            raise ValueError("missing state") from None
        return empty_state(cfg)
    return validate_state(cfg, json.loads(raw))


def pending_count(state):
    return sum(brief["status"] == "pending" for brief in state["briefs"])


def save_state(cfg, state):
    state["last"]["pending"] = pending_count(state)
    validate_state(cfg, state)
    serialized = json.dumps(
        state, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ) + "\n"
    atomic_write(cfg.root / "seen.json", serialized)


def mirror_briefs(cfg, state):
    folder = cfg.root / "briefs"
    folder.mkdir(mode=0o700, exist_ok=True)
    fsync_dir(cfg.root)
    for brief in state["briefs"]:
        path = folder / brief["name"]
        expected = brief["body"].encode("utf-8")
        try:
            actual = path.read_bytes()
        except FileNotFoundError:
            actual = None
        if actual != expected:
            atomic_write(path, brief["body"])


def render_index(cfg, state):
    last = state["last"]
    lines = [
        "# Radar Sentinel · 机会索引",
        "",
        "Mode / 模式: **" + ("SYNTHETIC FIXTURE · 未上传" if cfg.fixture else "LIVE") + "**",
        "",
        "Last run / 最近运行: " + last["at"],
        "",
        "Seen / 已记录: {before} → {after} · New / 新增: {new}".format(**last),
        "",
        "Box: {box} · Pending / 待传: {pending} · Verified this run / 本次确认: {verified}".format(**last),
        "",
    ]
    if last["errors"]:
        lines.append("Diagnostics / 诊断: " + "; ".join(
            key + "=" + str(value) for key, value in sorted(last["errors"].items())
        ))
        lines.append("")
    lines.extend(["## Briefs / 简报", ""])
    for brief in reversed(state["briefs"]):
        label = brief["created"] + " · " + str(brief["count"]) + " new"
        suffix = brief["status"]
        if brief["error"]:
            suffix += " · " + brief["error"]
        lines.append("- [" + label + "](briefs/" + brief["name"] + ") — " + suffix)
    if not state["briefs"]:
        lines.append("No matches yet / 暂无匹配。")
    lines.append("")
    return "\n".join(lines)


def write_index(cfg, state):
    atomic_write(cfg.root / "index.md", render_index(cfg, state))


def run(cfg, transport=None):
    """Perform one finite scan; injectable transport is for offline tests."""
    if transport is None:
        transport = exchange

    with run_lock(cfg.root):
        state = load_state(cfg)
        created = utc_now()
        before = len(state["seen"])
        pending_before = pending_count(state)
        matched, scanned, errors = collect(cfg, transport)
        known = set(state["seen"])
        new_keys = sorted(set(matched) - known)
        fresh = [matched[key] for key in new_keys]

        if fresh:
            state["briefs"].append(make_brief(created, fresh, cfg.fixture))
            state["seen"] = sorted(known.union(new_keys))

        mode = box_mode(cfg)
        if mode == "invalid-config":
            errors["box"] = "invalid-config"

        report = {
            "mode": cfg.mode,
            "at": created,
            "before": before,
            "matched": len(matched),
            "new": len(fresh),
            "after": len(state["seen"]),
            "scanned": scanned,
            "errors": errors,
            "box": mode,
            "pending_before": pending_before,
            "pending": pending_count(state),
            "attempted": 0,
            "verified": 0,
        }
        state["last"] = report

        # Commit the seen IDs and complete outbox payload together, before
        # making a potentially irreversible external upload.
        save_state(cfg, state)
        mirror_briefs(cfg, state)
        write_index(cfg, state)

        if mode == "configured":
            queue = [b for b in state["briefs"] if b["status"] == "pending"]
            # Stable ordering; rotate persistent failures behind less-tried files.
            queue.sort(key=lambda b: b["attempts"])
            failures = set()
            for brief in queue[:MAX_UPLOADS]:
                brief["attempts"] += 1
                report["attempted"] += 1
                try:
                    upload_box(cfg, brief, transport)
                except Issue as exc:
                    brief["error"] = str(exc)
                    failures.add(str(exc))
                    errors["box"] = ", ".join(sorted(failures))
                else:
                    brief["status"] = "verified"
                    brief["error"] = ""
                    report["verified"] += 1
                # Preserve each confirmation independently. If interrupted
                # earlier, the same committed bytes/name are retried next run.
                save_state(cfg, state)
            if queue:
                write_index(cfg, state)
        return report


CSS = """
:root{color-scheme:light;--ink:#172c30;--muted:#52676b;--accent:#076b55}
*{box-sizing:border-box}
body{margin:0;background:#f3f6f4;color:var(--ink);
font:16px/1.55 system-ui,-apple-system,sans-serif}
main{max-width:850px;margin:0 auto;padding:42px 20px 60px}
header{display:flex;justify-content:space-between;align-items:center;
gap:16px;flex-wrap:wrap}
h1{font-size:clamp(26px,5vw,38px);letter-spacing:-1px;margin:0}
h2{font-size:17px;margin:0 0 12px}
p{margin:8px 0}.muted,small{color:var(--muted)}
.badge{font-size:12px;font-weight:700;letter-spacing:.8px;
padding:7px 12px;border:1px solid #b9d7ce;color:var(--accent);
background:#e2f3ea;border-radius:20px}
.fixture{color:#854d0e;background:#fff4d8;border-color:#ead09a}
.cards{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin:24px 0}
article,section{background:white;border:1px solid #dce6e1;border-radius:14px;padding:20px}
article{padding:clamp(10px,3vw,20px)}
article strong{font-size:clamp(26px,6vw,42px);display:block;line-height:1.3}
.plus{color:var(--accent);background:#e5f5ed}
section{margin-top:16px}
a{color:var(--accent);text-underline-offset:3px;overflow-wrap:anywhere}
ul{list-style:none;margin:0;padding:0}
li{display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap;
padding:12px 0;border-top:1px solid #e8eeeb}
li:first-child{border:0}
.warn{color:#8a3f14;overflow-wrap:anywhere}
footer{margin-top:24px;color:var(--muted);font-size:13px}
"""


def dashboard(cfg, state):
    def esc(value):
        return html.escape(str(value), quote=True)

    badge = (
        '<span class="badge fixture">SYNTHETIC FIXTURE · 合成演示</span>'
        if cfg.fixture else '<span class="badge">LIVE INPUTS · 实时源</span>'
    )
    lines = [
        '<!doctype html><html lang="en"><head><meta charset="utf-8">',
        '<meta name="viewport" content="width=device-width,initial-scale=1">',
        "<title>Radar Sentinel · 机会雷达</title><style>" + CSS + "</style></head><body><main>",
        "<header><h1>Radar Sentinel</h1>" + badge + "</header>",
        '<p class="muted">Opportunity radar · 个人机会雷达</p>',
    ]
    last = state["last"]
    if last is None:
        lines.append("<section><h2>Ready / 已就绪</h2><p>No run recorded yet / 暂无运行记录。</p></section>")
    else:
        lines.append('<p class="muted">Last run / 最近运行 · ' + esc(last["at"]) + "</p>")
        lines.append('<div class="cards">')
        for label, field in (
            ("Before / 之前", "before"),
            ("New / 新增", "new"),
            ("After / 之后", "after"),
        ):
            css_class = ' class="plus"' if field == "new" else ""
            value = ("+" if field == "new" else "") + str(last[field])
            lines.append("<article" + css_class + "><small>" + label + "</small><strong>" +
                         esc(value) + "</strong></article>")
        lines.append("</div><section><h2>Run summary / 运行摘要</h2>")
        counts = " · ".join(
            esc(key.upper()) + ": " + esc(value)
            for key, value in sorted(last["scanned"].items())
        ) or "—"
        lines.append("<p>Read / 已读取: " + counts + "</p>")
        lines.append("<p>Matching IDs / 匹配: " + esc(last["matched"]) + "</p>")
        if cfg.fixture:
            lines.append("<p>Synthetic records only. No Box upload. / 仅演示，未上传。</p>")
        else:
            lines.append("<p>Box: " + esc(last["box"]) + " · Pending / 待传: " +
                         esc(last["pending_before"]) + " → " + esc(last["pending"]) +
                         " · Verified / 本次确认: " + esc(last["verified"]) + "</p>")
        for key, value in sorted(last["errors"].items()):
            lines.append('<p class="warn">' + esc(key) + ": " + esc(value) + "</p>")
        lines.append("</section>")
    lines.append("<section><h2>Recent briefs / 最近简报</h2>")
    if not state["briefs"]:
        lines.append('<p class="muted">No briefs yet / 暂无简报。</p>')
    else:
        lines.append("<ul>")
        for brief in reversed(state["briefs"][-10:]):
            lines.append(
                '<li><a href="/briefs/' + esc(brief["name"]) + '">' +
                esc(brief["created"]) + " · " + esc(brief["count"]) +
                " new / 新增</a><small>" + esc(brief["status"]) + "</small></li>"
            )
        lines.append("</ul>")
    lines.append("</section><footer>One run at a time · No automatic refresh / 单次运行，无自动刷新</footer>")
    lines.append("</main></body></html>")
    return "".join(lines)


class RadarServer(ThreadingHTTPServer):
    daemon_threads = False
    request_queue_size = 12

    def __init__(self, address, handler):
        self.slots = threading.BoundedSemaphore(8)
        super().__init__(address, handler)

    def get_request(self):
        sock, address = super().get_request()
        sock.settimeout(TIMEOUT)
        return sock, address

    def process_request(self, request_socket, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request_socket)
            return
        try:
            super().process_request(request_socket, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request_socket, client_address):
        try:
            super().process_request_thread(request_socket, client_address)
        finally:
            self.slots.release()

    def handle_error(self, request_socket, client_address):
        # Do not log request data, authorization headers or upstream exceptions.
        pass


def make_server(cfg, host="127.0.0.1", port=8080, token="", transport=None):
    if token and not TOKEN_RE.fullmatch(token):
        raise ValueError("invalid token configuration")
    if host != "127.0.0.1" and not token:
        raise ValueError("token required")
    expected = ("Bearer " + token).encode("ascii") if token else None

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"
        server_version = "RadarSentinel"
        sys_version = ""

        def log_message(self, format, *args):
            pass

        def send_error(self, code, message=None, explain=None):
            self.reply(code, {"error": "request-rejected"})

        def reply(self, status, data, content_type=None):
            self.close_connection = True
            if content_type is None:
                data = json.dumps(data, ensure_ascii=False, sort_keys=True)
                content_type = "application/json; charset=utf-8"
            payload = data.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Connection", "close")
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'none'; style-src 'unsafe-inline'; "
                "base-uri 'none'; frame-ancestors 'none'; form-action 'none'"
            )
            if status == 401:
                self.send_header("WWW-Authenticate", 'Bearer realm="radar"')
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(payload)

        def do_GET(self):
            if self.path == "/health":
                self.reply(200, {"ok": True})
                return
            is_brief = self.path.startswith("/briefs/")
            if self.path != "/" and not is_brief:
                self.reply(404, {"error": "not-found"})
                return
            name = self.path[len("/briefs/"):] if is_brief else ""
            if is_brief and not NAME_RE.fullmatch(name):
                self.reply(404, {"error": "not-found"})
                return
            try:
                state = load_state(cfg)
                if not is_brief:
                    page = dashboard(cfg, state)
                else:
                    brief = next(
                        (b for b in state["briefs"] if b["name"] == name), None
                    )
            except Exception:
                self.reply(503, {"error": "state-unavailable"})
                return
            if not is_brief:
                self.reply(200, page, "text/html; charset=utf-8")
            elif brief is None:
                self.reply(404, {"error": "not-found"})
            else:
                self.reply(200, brief["body"], "text/plain; charset=utf-8")

        def do_POST(self):
            if self.path != "/run":
                self.reply(404, {"error": "not-found"})
                return
            if expected is None:
                self.reply(403, {"error": "manual-run-disabled"})
                return
            values = self.headers.get_all("Authorization", [])
            supplied = values[0].encode("latin-1") if len(values) == 1 else b""
            if not hmac.compare_digest(supplied, expected):
                self.reply(401, {"error": "unauthorized"})
                return
            lengths = self.headers.get_all("Content-Length", [])
            if self.headers.get_all("Transfer-Encoding") or lengths not in ([], ["0"]):
                self.reply(400, {"error": "empty-body-required"})
                return
            try:
                report = run(cfg, transport=transport)
            except Busy:
                self.reply(409, {"error": "run-in-progress"})
                return
            except Exception:
                self.reply(503, {"error": "run-failed-check-local-state"})
                return
            self.reply(200, report)

    return RadarServer((host, port), Handler)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Radar Sentinel opportunity radar")
    commands = parser.add_subparsers(dest="command", required=True)
    once = commands.add_parser("run", help="scan once, persist, and exit")
    once.add_argument("--fixture", action="store_true", help="isolated synthetic offline input")
    serve = commands.add_parser("serve", help="optional on-demand HTTP service")
    serve.add_argument("--fixture", action="store_true", help="isolated synthetic offline input")
    serve.add_argument("--host", default="127.0.0.1", help="IPv4 bind address")
    serve.add_argument("--port", default=8080, type=int)
    args = parser.parse_args(argv)
    cfg = Config.from_env(args.fixture)
    if args.command == "run":
        try:
            report = run(cfg)
        except Busy:
            print('{"error":"run-in-progress"}', file=sys.stderr)
            return 3
        except Exception:
            print('{"error":"run-failed-check-local-state"}', file=sys.stderr)
            return 2
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
        return 1 if report["errors"] else 0

    token = os.environ.get("RADAR_TOKEN", "")
    if not 1 <= args.port <= 65535:
        print("Invalid HTTP port.", file=sys.stderr)
        return 2
    try:
        server = make_server(cfg, args.host, args.port, token)
    except (ValueError, OSError, OverflowError):
        print("Cannot start service. Check bind address, port and RADAR_TOKEN.", file=sys.stderr)
        return 2
    with server:
        print("Radar Sentinel HTTP ready; mode=" + cfg.mode +
              "; manual-run=" + ("authorized" if token else "disabled"), flush=True)
        try:
            # No timer, periodic polling or internal scheduler. Accept blocks
            # until a request arrives, only when explicitly invoked with serve.
            while True:
                server.handle_request()
        except KeyboardInterrupt:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
