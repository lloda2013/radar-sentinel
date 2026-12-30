"""Offline tests. Only the HTTP integration test uses a loopback socket."""

import http.client
import io
import json
import tempfile
import threading
import unittest

from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from email import policy
from email.parser import BytesParser
from pathlib import Path
from unittest.mock import Mock, patch

import agent


GATEWAY = "http://sprite.internal/test-only/connector/upload"
FOLDER = "1234567"

HN_SAMPLE = {
    "hits": [
        {
            "objectID": "101",
            "title": "Small <b>Hackathon</b> for builders",
            "url": "https://events.example/a?utm_source=test&id=7",
            "created_at": "2026-12-01T09:00:00Z",
        },
        {
            "objectID": "101",
            "title": "Duplicate Hackathon story",
            "url": "https://events.example/revised",
        },
        {
            "objectID": "102",
            "title": "An immigrant's travel diary",
        },
    ]
}

RSS_SAMPLE = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Offline tests</title>
<item>
  <title>Winter Game Jam</title>
  <link>https://events.example/jam?id=1&amp;utm_medium=rss</link>
  <pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate>
  <description><![CDATA[<p>Build a small game.</p>]]></description>
</item>
<item>
  <title>Ordinary release notes</title>
  <link>https://events.example/other</link>
</item>
</channel></rss>"""

ATOM_SAMPLE = b"""<?xml version="1.0"?>
<feed xmlns="http://www.w3.org/2005/Atom">
<entry>
  <title>Open applications</title>
  <link rel="self" href="https://events.example/self"/>
  <link rel="alternate" href="https://events.example/program?a=1&amp;b=2"/>
  <summary type="html">&lt;b&gt;Creator programme&lt;/b&gt; and grants</summary>
  <updated>2026-12-05T00:30:00+02:00</updated>
</entry></feed>"""


def encoded(document):
    return json.dumps(document, ensure_ascii=False).encode("utf-8")


def parse_multipart(headers, body):
    preamble = (
        "MIME-Version: 1.0\r\nContent-Type: " + headers["Content-Type"] + "\r\n\r\n"
    ).encode("ascii")
    message = BytesParser(policy=policy.default).parsebytes(preamble + body)
    if not message.is_multipart():
        raise AssertionError("not a multipart request")
    parts = list(message.iter_parts())
    names = [p.get_param("name", header="content-disposition") for p in parts]
    if names != ["attributes", "file"]:
        raise AssertionError("unexpected multipart layout")
    if parts[0].get_content_type() != "application/json":
        raise AssertionError("missing attributes JSON content type")
    if parts[1].get_content_type() != "text/markdown":
        raise AssertionError("missing Markdown content type")
    attributes = json.loads(parts[0].get_payload(decode=True))
    content = parts[1].get_payload(decode=True)
    if parts[1].get_filename() != attributes["name"]:
        raise AssertionError("filename mismatch")
    return attributes, content


class Offline:
    """In-memory upstream and Box connector, injected by tests only."""

    def __init__(self):
        self.hn = (200, encoded(HN_SAMPLE))
        self.feed = (200, RSS_SAMPLE)
        self.calls = []
        self.uploads = []
        self.saved = {}
        self.action = "success"

    def __call__(self, method, url, headers, body, limit):
        self.calls.append((method, url))
        if method == "GET":
            if url == agent.HN_URL:
                result = self.hn
            elif url == agent.FEED_URL:
                result = self.feed
            else:
                raise AssertionError("unknown offline source")
            if isinstance(result, BaseException):
                raise result
            return result

        if method != "POST" or url != GATEWAY:
            raise AssertionError("unexpected gateway request")
        if "Authorization" in headers:
            raise AssertionError("raw credentials must not be forwarded")
        if limit != agent.BOX_LIMIT:
            raise AssertionError("missing Box response cap")
        attributes, content = parse_multipart(headers, body)
        if set(attributes) != {"name", "parent"} or attributes["parent"] != {"id": FOLDER}:
            raise AssertionError("wrong Box attributes")
        name = attributes["name"]
        self.uploads.append((attributes, content))
        entry = {
            "type": "file",
            "id": "9001",
            "name": name,
            "parent": {"id": FOLDER},
            "size": len(content),
            "sha1": agent.box_sha1(content),
        }

        if self.action == "unavailable":
            return 503, b"upstream private message must not be exposed"
        if self.action == "bad-success":
            return 201, encoded({"entries": [{"name": name}]})
        if self.action == "timeout-after-save":
            self.saved[name] = content
            raise TimeoutError("private connector message")
        if self.action == "success" and name not in self.saved:
            self.saved[name] = content
            return 201, encoded({"total_count": 1, "entries": [entry]})

        if name in self.saved:
            old = self.saved[name]
            entry["size"] = len(old)
            entry["sha1"] = agent.box_sha1(old)
        conflict = {
            "type": "error",
            "status": 409,
            "code": "item_name_in_use",
            "context_info": {"conflicts": entry},
        }
        if self.action == "wrong-name":
            entry["name"] = "other.md"
        elif self.action == "wrong-parent":
            entry["parent"] = {"id": "999"}
        elif self.action == "missing-parent":
            del entry["parent"]
        elif self.action == "wrong-size":
            entry["size"] += 1
        elif self.action == "wrong-hash":
            entry["sha1"] = "0" * 40
        elif self.action == "folder":
            entry["type"] = "folder"
        elif self.action == "wrong-code":
            conflict["code"] = "other_conflict"
        elif self.action == "ambiguous":
            conflict["context_info"]["conflicts"] = [entry, entry]
        elif self.action == "verified-list":
            conflict["context_info"]["conflicts"] = [entry]
        return 409, encoded(conflict)


class RadarTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name) / "radar"
        self.cfg = agent.Config(self.base)
        self.live_box = replace(self.cfg, upload_url=GATEWAY, folder_id=FOLDER)
        self.fixture = replace(self.live_box, fixture=True)
        self.offline = Offline()

        # A missing injection must never accidentally touch an external host.
        blocker = patch.object(
            agent, "exchange", side_effect=AssertionError("external I/O forbidden")
        )
        self.blocked_exchange = blocker.start()
        self.addCleanup(blocker.stop)

    def snapshot(self, cfg=None):
        return agent.load_state(cfg or self.cfg)

    def test_keywords_and_html(self):
        positives = [
            "Game jam", "GAME-JAMS", "gamejam", "Hackathon",
            "hack-a-thon", "creator programs", "creator programme", "Grants",
        ]
        for text in positives:
            with self.subTest(text=text):
                self.assertTrue(agent.keyword_labels(text))
        for text in ["immigrant", "granted", "reprogramming", "jam session", "hackathonist"]:
            with self.subTest(text=text):
                self.assertFalse(agent.keyword_labels(text))
        self.assertEqual(agent.plain("<p>A &amp; B</p><script>Grant</script>"), "A & B")
        self.assertFalse(agent.keyword_labels(agent.plain("<style>grant</style>news")))

    def test_hn_parser_fallback_and_bad_records(self):
        items, skipped = agent.parse_hn(encoded({"hits": [
            {"objectID": "18", "title": "A grant", "url": "javascript:alert(1)"},
            {"objectID": "19", "title": "A story",
             "story_text": "<b>Creator program</b>"},
            {"title": "Missing identity"},
            None,
        ]}))
        self.assertEqual(skipped, 2)
        self.assertEqual(items[0].url, "https://news.ycombinator.com/item?id=18")
        self.assertTrue(agent.keyword_labels(items[1].description))
        self.assertEqual(agent.parse_hn(b'{"hits":[]}'), ([], 0))
        with self.assertRaises(agent.Issue):
            agent.parse_hn(b'{"wrong":[]}')
        with self.assertRaises(agent.Issue):
            agent.parse_hn(b'{"hits":[{"title":"no ID"}]}')

    def test_rss_atom_dates_and_unsafe_xml(self):
        items, skipped = agent.parse_feed(RSS_SAMPLE)
        self.assertEqual((len(items), skipped), (2, 0))
        self.assertEqual(items[0].date, "2026-12-01")
        self.assertEqual(items[0].url, "https://events.example/jam?id=1")
        items, skipped = agent.parse_feed(ATOM_SAMPLE)
        self.assertEqual(skipped, 0)
        self.assertEqual(items[0].url, "https://events.example/program?a=1&b=2")
        self.assertEqual(items[0].date, "2026-12-04")
        self.assertEqual(len(agent.keyword_labels(items[0].description)), 2)
        malicious = b'<!DOCTYPE rss [<!ENTITY x "grant">]><rss><channel/></rss>'
        for body in (malicious, b"<html><body>grant</body></html>", b"<rss/>"):
            with self.subTest(body=body):
                with self.assertRaises(agent.Issue):
                    agent.parse_feed(body)

    def test_clean_links_preserve_identity(self):
        original = "HTTPS://Events.Example:443/jam?id=9&utm_source=x&ref=ok#section"
        self.assertEqual(
            agent.clean_link(original),
            "https://events.example/jam?id=9&ref=ok#section",
        )
        self.assertNotEqual(
            agent.clean_link("https://events.example/jam?id=1"),
            agent.clean_link("https://events.example/jam?id=2"),
        )
        for link in ("javascript:alert(1)", "file:///etc/passwd",
                     "https://user:pass@example.com/", "https://example.com/\nfoo",
                     "//example.com/", "https://example.com:99999/"):
            self.assertEqual(agent.clean_link(link), "")

    def test_dedupe_and_only_new_briefs(self):
        first = agent.run(self.cfg, self.offline)
        self.assertEqual((first["before"], first["new"], first["after"]), (0, 2, 2))
        self.assertEqual(first["matched"], 2)
        self.assertEqual(first["pending"], 1)
        self.assertEqual(first["box"], "not-configured")
        self.assertEqual(first["errors"], {})
        state = self.snapshot()
        self.assertEqual(len(state["briefs"]), 1)
        brief = state["briefs"][0]
        path = self.cfg.root / "briefs" / brief["name"]
        self.assertTrue(path.is_file())
        self.assertEqual(path.read_text(encoding="utf-8"), brief["body"])
        self.assertIn("机会简报", brief["body"])
        self.assertNotIn("immigrant", brief["body"])
        self.assertNotIn("SYNTHETIC", brief["body"])
        self.assertNotIn("utm_source", brief["body"])

        second = agent.run(self.cfg, self.offline)
        self.assertEqual((second["before"], second["new"], second["after"]), (2, 0, 2))
        self.assertEqual(len(self.snapshot()["briefs"]), 1)
        self.assertEqual(len(list(path.parent.glob("*.md"))), 1)

        # Same title and target but a different HN object ID: not a false duplicate.
        extra = json.loads(encoded(HN_SAMPLE))
        extra["hits"].append({
            "objectID": "103", "title": "Small Hackathon for builders",
            "url": "https://events.example/a?id=7",
        })
        self.offline.hn = (200, encoded(extra))
        third = agent.run(self.cfg, self.offline)
        self.assertEqual((third["new"], third["after"]), (1, 3))
        latest = self.snapshot()["briefs"][-1]
        self.assertEqual(latest["count"], 1)
        self.assertNotIn("Winter Game Jam", latest["body"])
        self.assertIn(latest["name"], (self.cfg.root / "index.md").read_text(encoding="utf-8"))

    def test_tracking_changes_do_not_duplicate_feed(self):
        agent.run(self.cfg, self.offline)
        self.offline.feed = (200, RSS_SAMPLE.replace(b"utm_medium=rss", b"utm_source=new"))
        self.assertEqual(agent.run(self.cfg, self.offline)["new"], 0)
        self.offline.feed = (200, RSS_SAMPLE.replace(b"id=1", b"id=2"))
        self.assertEqual(agent.run(self.cfg, self.offline)["new"], 1)

    def test_failed_sources_preserve_state_without_samples(self):
        agent.run(self.cfg, self.offline)
        before = self.snapshot()
        self.offline.hn = (503, b"SECRET-UPSTREAM-TEXT")
        self.offline.feed = (200, b"<html><body>Not RSS</body></html>")
        report = agent.run(self.cfg, self.offline)
        self.assertEqual(report["errors"]["hn"], "http-503")
        self.assertEqual(report["errors"]["feed"], "invalid-feed-format")
        self.assertEqual(report["new"], 0)
        after = self.snapshot()
        self.assertEqual(after["seen"], before["seen"])
        self.assertEqual(after["briefs"], before["briefs"])
        self.assertNotIn("SECRET-UPSTREAM-TEXT", json.dumps(after))

        self.offline.hn = TimeoutError("private failure")
        self.offline.feed = (200, b"<rss>")
        report = agent.run(self.cfg, self.offline)
        self.assertEqual(report["errors"]["hn"], "transport-error")
        self.assertEqual(report["errors"]["feed"], "parse-error")
        self.assertEqual(report["after"], 2)

    def test_partial_success_and_size_cap(self):
        self.offline.hn = (200, b"x" * (agent.SOURCE_LIMIT + 1))
        self.offline.feed = (200, ATOM_SAMPLE)
        report = agent.run(self.cfg, self.offline)
        self.assertEqual(report["errors"], {"hn": "response-too-large"})
        self.assertEqual(report["new"], 1)
        self.assertIn("Open applications", self.snapshot()["briefs"][0]["body"])

    def test_empty_live_sources_do_not_create_brief(self):
        self.offline.hn = (200, b'{"hits":[]}')
        self.offline.feed = (200, b"<rss><channel/></rss>")
        report = agent.run(self.cfg, self.offline)
        self.assertEqual(report["errors"], {})
        self.assertEqual(report["after"], 0)
        self.assertEqual(self.snapshot()["briefs"], [])
        self.assertTrue((self.cfg.root / "index.md").is_file())

    def test_fixture_isolated_and_never_calls_network_or_box(self):
        first = agent.run(self.fixture)
        second = agent.run(self.fixture)
        self.assertEqual(first["mode"], "fixture")
        self.assertEqual((first["new"], second["new"]), (2, 0))
        self.assertEqual(first["box"], "fixture-local-only")
        self.assertEqual(first["pending"], 0)
        self.assertFalse(self.cfg.root.exists())
        state = self.snapshot(self.fixture)
        self.assertIn("SYNTHETIC FIXTURE", state["briefs"][0]["body"])
        self.assertEqual(state["briefs"][0]["status"], "fixture-local")
        self.blocked_exchange.assert_not_called()
        self.assertEqual(agent.run(self.cfg, self.offline)["new"], 2)

    def test_cli_fixture_and_diagnostics(self):
        stdout = io.StringIO()
        environment = {
            "RADAR_DIR": str(self.base),
            "BOX_UPLOAD_URL": GATEWAY,
            "BOX_FOLDER_ID": FOLDER,
        }
        with patch.dict(agent.os.environ, environment, clear=True):
            with redirect_stdout(stdout):
                self.assertEqual(agent.main(["run", "--fixture"]), 0)
        result = json.loads(stdout.getvalue())
        self.assertEqual(result["new"], 2)
        self.assertNotIn(GATEWAY, stdout.getvalue())
        self.assertNotIn(FOLDER, stdout.getvalue())
        self.blocked_exchange.assert_not_called()

    def test_box_unavailable_retry_and_verified_success(self):
        self.offline.action = "unavailable"
        first = agent.run(self.live_box, self.offline)
        self.assertEqual(first["errors"]["box"], "http-503")
        self.assertEqual((first["pending"], first["verified"]), (1, 0))
        state = self.snapshot()
        brief = state["briefs"][0]
        self.assertEqual(brief["attempts"], 1)
        self.assertEqual(brief["status"], "pending")
        self.assertEqual(self.offline.uploads[0][1], brief["body"].encode("utf-8"))
        self.assertNotIn("upstream private", json.dumps(state))
        self.assertNotIn(GATEWAY, json.dumps(state))
        self.assertNotIn(FOLDER, json.dumps(state))

        self.offline.action = "success"
        second = agent.run(self.live_box, self.offline)
        self.assertEqual(second["new"], 0)
        self.assertEqual((second["pending"], second["verified"]), (0, 1))
        self.assertEqual(self.offline.uploads[0], self.offline.uploads[1])
        self.assertEqual(self.snapshot()["briefs"][0]["status"], "verified")
        agent.run(self.live_box, self.offline)
        self.assertEqual(len(self.offline.uploads), 2)
        self.assertEqual(len(self.offline.saved), 1)

    def test_timeout_after_save_then_exact_conflict_is_idempotent(self):
        self.offline.action = "timeout-after-save"
        first = agent.run(self.live_box, self.offline)
        self.assertEqual(first["pending"], 1)
        self.assertEqual(first["errors"]["box"], "transport-error")
        self.assertEqual(len(self.offline.saved), 1)

        # Simulate the next scheduled execution, even with both inputs down.
        self.offline.action = "success"
        self.offline.hn = (502, b"")
        self.offline.feed = (503, b"")
        second = agent.run(self.live_box, self.offline)
        self.assertEqual(second["new"], 0)
        self.assertEqual(second["verified"], 1)
        self.assertEqual(second["pending"], 0)
        self.assertNotIn("box", second["errors"])
        self.assertEqual(self.offline.uploads[0], self.offline.uploads[1])
        self.assertEqual(len(self.offline.saved), 1)

    def test_ambiguous_or_unverified_responses_remain_pending(self):
        for action in (
            "bad-success", "wrong-name", "wrong-parent", "missing-parent",
            "wrong-size", "wrong-hash", "folder", "wrong-code", "ambiguous",
        ):
            with self.subTest(action=action):
                self.offline.action = action
                report = agent.run(self.live_box, self.offline)
                self.assertEqual(report["pending"], 1)
                self.assertEqual(report["verified"], 0)
                self.assertIn("box", report["errors"])
                self.assertEqual(self.snapshot()["briefs"][0]["status"], "pending")
        self.offline.action = "verified-list"
        report = agent.run(self.live_box, self.offline)
        self.assertEqual((report["pending"], report["verified"]), (0, 1))

    def test_later_box_configuration_delivers_existing_pending(self):
        first = agent.run(self.cfg, self.offline)
        self.assertEqual(first["pending"], 1)
        self.assertFalse(self.offline.uploads)
        second = agent.run(self.live_box, self.offline)
        self.assertEqual((second["new"], second["verified"]), (0, 1))
        self.assertEqual(len(self.offline.uploads), 1)

    def test_box_attempts_are_bounded_and_rotate(self):
        self.offline.feed = (200, b"<rss><channel/></rss>")
        for ident in range(5):
            self.offline.hn = (200, encoded({"hits": [{
                "objectID": str(ident + 1),
                "title": "Grant " + str(ident),
            }]}))
            agent.run(self.cfg, self.offline)
        self.offline.action = "unavailable"
        report = agent.run(self.live_box, self.offline)
        self.assertEqual(report["attempted"], agent.MAX_UPLOADS)
        self.assertEqual(report["pending"], 5)
        agent.run(self.live_box, self.offline)
        self.assertTrue(all(b["attempts"] >= 1 for b in self.snapshot()["briefs"]))

    def test_gateway_restrictions_and_no_custom_credentials(self):
        self.assertTrue(agent.valid_gateway(GATEWAY))
        self.assertTrue(agent.valid_gateway("https://sprite.internal/verified/path"))
        invalid = (
            "https://api.box.com/2.0/files/content",
            "http://sprite.internal.evil.example/upload",
            "http://sprite.internal@evil.example/upload",
            "http://user@sprite.internal/upload",
            "http://sprite.internal:8080/upload",
            "http://sprite.internal/upload?token=private",
            "http://sprite.internal/../upload",
            "http://sprite.internal/%2e%2e/upload",
            "http://sprite.internal//upload",
            "http://sprite.internal/",
            "file:///tmp/upload",
        )
        for endpoint in invalid:
            with self.subTest(endpoint=endpoint):
                self.assertFalse(agent.valid_gateway(endpoint))
        cfg = replace(self.live_box, upload_url=invalid[1])
        report = agent.run(cfg, self.offline)
        self.assertEqual(report["errors"]["box"], "invalid-config")
        self.assertEqual(report["pending"], 1)
        self.assertEqual(self.offline.uploads, [])
        self.assertNotIn("evil.example", json.dumps(report))

        bad_folder = replace(self.live_box, folder_id="../not-a-folder")
        self.assertEqual(agent.box_mode(bad_folder), "invalid-config")

    def test_source_allowlist(self):
        for kind, url in (
            ("hn", "http://hn.algolia.com/api/v1/search_by_date"),
            ("hn", "https://hn.algolia.com/other"),
            ("feed", "https://itch.io.evil.example/jams.xml"),
            ("feed", "https://sprite.internal/something"),
            ("feed", "https://user@itch.io/jams.xml"),
        ):
            with self.subTest(url=url):
                with self.assertRaises(agent.Issue):
                    agent.validate_source(kind, url)
        agent.validate_source("hn", agent.HN_URL)
        agent.validate_source("feed", "https://fly.io/changelog/feed.xml")

    def test_durable_journal_precedes_upload_and_repairs_missing_mirror(self):
        with patch.object(agent, "mirror_briefs", side_effect=OSError("simulated interruption")):
            with self.assertRaises(OSError):
                agent.run(self.live_box, self.offline)
        state = self.snapshot()
        self.assertEqual(len(state["seen"]), 2)
        self.assertEqual(state["briefs"][0]["status"], "pending")
        self.assertEqual(self.offline.uploads, [])
        report = agent.run(self.live_box, self.offline)
        self.assertEqual((report["new"], report["verified"]), (0, 1))
        brief = self.snapshot()["briefs"][0]
        path = self.cfg.root / "briefs" / brief["name"]
        self.assertEqual(path.read_text(encoding="utf-8"), brief["body"])
        self.assertTrue((self.cfg.root / "index.md").exists())

    def test_atomic_replace_failure_keeps_prior_state(self):
        agent.run(self.cfg, self.offline)
        state_path = self.cfg.root / "seen.json"
        original = state_path.read_bytes()
        with patch.object(agent.os, "replace", side_effect=OSError("disk unavailable")):
            with self.assertRaises(OSError):
                agent.run(self.cfg, self.offline)
        self.assertEqual(state_path.read_bytes(), original)
        self.assertEqual(list(self.cfg.root.glob("*.tmp")), [])

    def test_corrupt_state_fails_closed(self):
        agent.run(self.cfg, self.offline)
        path = self.cfg.root / "seen.json"
        path.write_text("{corrupted", encoding="utf-8")
        calls = len(self.offline.calls)
        with self.assertRaises(ValueError):
            agent.run(self.cfg, self.offline)
        self.assertEqual(path.read_text(encoding="utf-8"), "{corrupted")
        self.assertEqual(len(self.offline.calls), calls)

        stderr = io.StringIO()
        with patch.dict(agent.os.environ, {"RADAR_DIR": str(self.base)}, clear=True):
            with redirect_stderr(stderr):
                self.assertEqual(agent.main(["run"]), 2)
        self.assertNotIn("corrupted", stderr.getvalue())

    def test_independent_lock_and_real_overlapping_run(self):
        entered = threading.Event()
        release = threading.Event()
        results = []
        errors = []

        def blocking_transport(method, url, headers, body, limit):
            if url == agent.HN_URL:
                entered.set()
                if not release.wait(5):
                    raise TimeoutError("test timeout")
            return self.offline(method, url, headers, body, limit)

        def runner():
            try:
                results.append(agent.run(self.cfg, blocking_transport))
            except Exception as exc:
                errors.append(exc)

        worker = threading.Thread(target=runner)
        worker.start()
        try:
            self.assertTrue(entered.wait(3))
            with self.assertRaises(agent.Busy):
                agent.run(self.cfg, self.offline)
        finally:
            release.set()
            worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertFalse(errors)
        self.assertEqual(results[0]["new"], 2)
        self.assertTrue((self.cfg.root / ".run.lock").exists())
        self.assertEqual(agent.run(self.cfg, self.offline)["new"], 0)

    def test_http_auth_status_and_brief_access(self):
        token = "offline-test-token-" + "a" * 32
        server = agent.make_server(self.fixture, "127.0.0.1", 0, token)
        server.timeout = 3
        self.addCleanup(server.server_close)

        def call(method, path, headers=None, body=None):
            connection = http.client.HTTPConnection(
                "127.0.0.1", server.server_address[1], timeout=4
            )
            try:
                connection.request(method, path, headers=headers or {}, body=body)
                server.handle_request()
                response = connection.getresponse()
                data = response.read().decode("utf-8")
                return response.status, dict(response.getheaders()), data
            finally:
                connection.close()

        auth = {"Authorization": "Bearer " + token}
        status, _, data = call("GET", "/health")
        self.assertEqual(status, 200)
        self.assertTrue(json.loads(data)["ok"])
        status, headers, page = call("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn("No run recorded", page)
        self.assertNotIn(token, page)
        self.assertIn("default-src 'none'", headers["Content-Security-Policy"])
        self.assertFalse(self.base.exists())

        self.assertEqual(call("GET", "/run")[0], 404)
        self.assertEqual(call("POST", "/run")[0], 401)
        self.assertEqual(call("POST", "/run", {"Authorization": "Bearer wrong"})[0], 401)
        self.assertEqual(call("POST", "/run?token=bad", auth)[0], 404)
        self.assertEqual(call("POST", "/run", auth, b"unexpected")[0], 400)
        self.assertFalse(self.base.exists())

        status, _, data = call("POST", "/run", auth)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(data)["new"], 2)
        self.assertNotIn(token, data)

        status, _, page = call("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn("SYNTHETIC FIXTURE", page)
        self.assertIn("Before", page)
        self.assertIn("After", page)
        self.assertIn("+2", page)
        self.assertNotIn(token, page)
        self.assertNotIn(GATEWAY, page)
        self.assertNotIn("<script", page)

        brief = self.snapshot(self.fixture)["briefs"][0]
        brief_path = "/briefs/" + brief["name"]
        self.assertIn(brief_path, page)
        status, headers, data = call("GET", brief_path)
        self.assertEqual(status, 200)
        self.assertTrue(headers["Content-Type"].startswith("text/plain"))
        self.assertEqual(data, brief["body"])
        for path in ("/briefs/../seen.json", "/briefs/%2e%2e/seen.json", "/seen.json", "/.run.lock"):
            self.assertEqual(call("GET", path)[0], 404)

        with agent.run_lock(self.fixture.root):
            self.assertEqual(call("POST", "/run", auth)[0], 409)
        status, _, data = call("POST", "/run", auth)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(data)["new"], 0)
        self.blocked_exchange.assert_not_called()

    def test_http_exposed_token_requirement_and_read_only_loopback(self):
        with self.assertRaises(ValueError):
            agent.make_server(self.cfg, "0.0.0.0", 0, "")
        with self.assertRaises(ValueError):
            agent.make_server(self.cfg, "127.0.0.1", 0, "short")
        with agent.make_server(self.fixture, "127.0.0.1", 0, "") as server:
            server.timeout = 3
            connection = http.client.HTTPConnection(
                "127.0.0.1", server.server_address[1], timeout=4
            )
            try:
                connection.request("POST", "/run")
                server.handle_request()
                response = connection.getresponse()
                self.assertEqual(response.status, 403)
                response.read()
            finally:
                connection.close()
        self.assertFalse(self.base.exists())


class DirectTransportTests(unittest.TestCase):
    """Mock http.client itself; never connect to any live external service."""

    def test_timeout_headers_caps_and_no_redirect_following(self):
        response = Mock()
        response.status = 302
        response.getheader.side_effect = lambda key, default=None: default
        response.read.return_value = b"redirect"
        with patch.object(agent.http.client, "HTTPSConnection") as constructor:
            conn = constructor.return_value
            conn.getresponse.return_value = response
            status, body = agent.exchange(
                "GET", agent.HN_URL, {"Accept": "application/json"}, None, 100
            )
            self.assertEqual((status, body), (302, b"redirect"))
            constructor.assert_called_once_with("hn.algolia.com", timeout=agent.TIMEOUT)
            self.assertEqual(conn.request.call_count, 1)
            sent = conn.request.call_args.kwargs["headers"]
            self.assertEqual(sent["Connection"], "close")
            self.assertEqual(sent["Accept-Encoding"], "identity")
            self.assertIn("RadarSentinel", sent["User-Agent"])
            response.read.assert_called_once_with(101)
            conn.close.assert_called_once()

    def test_declared_oversize_rejected_before_read(self):
        response = Mock()
        response.getheader.side_effect = (
            lambda key, default=None: "999999" if key == "Content-Length" else default
        )
        with patch.object(agent.http.client, "HTTPSConnection") as constructor:
            conn = constructor.return_value
            conn.getresponse.return_value = response
            with self.assertRaisesRegex(agent.Issue, "response-too-large"):
                agent.exchange("GET", agent.HN_URL, {}, None, 50)
            response.read.assert_not_called()
            conn.close.assert_called_once()

    def test_undeclared_oversize_and_short_body(self):
        for declared, body, diagnostic in (
            (None, b"x" * 51, "response-too-large"),
            ("20", b"short", "incomplete-response"),
        ):
            with self.subTest(diagnostic=diagnostic):
                response = Mock()
                response.getheader.side_effect = (
                    lambda key, default=None: declared if key == "Content-Length" else default
                )
                response.read.return_value = body
                with patch.object(agent.http.client, "HTTPSConnection") as constructor:
                    conn = constructor.return_value
                    conn.getresponse.return_value = response
                    with self.assertRaisesRegex(agent.Issue, diagnostic):
                        agent.exchange("GET", agent.HN_URL, {}, None, 50)
                    conn.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
