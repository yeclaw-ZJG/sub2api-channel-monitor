from __future__ import annotations

import datetime as dt
from io import BytesIO
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import monitor as m
import probes as p
from status_page import render


def settings():
    return m.config(
        json.loads(Path(__file__).with_name("config.example.json").read_text(encoding="utf8"))
    )


def row(n=0, errors=0, ms=None):
    return {
        "total": n,
        "window_requests": n,
        "errors": errors,
        "timed": int(ms is not None),
        "median_ms": ms,
        "limited": 0,
        "timeouts": 0,
    }


def sse(*events):
    return BytesIO("".join("data: " + json.dumps(e) + "\r\n\r\n" for e in events).encode())


class Cases(unittest.TestCase):
    def setUp(self):
        self.c = settings()
        self.t = self.c["targets"][0]
        self.p = self.t["probe"]
        self.db = m.open_state(":memory:")
        self.addCleanup(self.db.close)
        self.now = dt.datetime(2026, 1, 3, tzinfo=m.UTC)
        self.proof = {"successes": 3, "attempts": 3, "failures": {}, "median_ms": 110}

    def test_valid_settings(self):
        self.assertEqual(self.c["thresholds"], m.DEFAULTS)
        for t in self.c["targets"]:
            self.assertTrue(t.get("group_id") or t.get("account_id"))

    def test_invalid_scope(self):
        for update in (
            {"id": "?"},
            {"group_id": True},
            {"group_id": 0},
            {"account_id": 3},
            {"name": "x\ny"},
            {"window_seconds": 1},
            {"interval_seconds": None},
        ):
            with self.assertRaises(m.Invalid):
                m.config(dict(self.c, targets=[dict(self.t, **update)]))
        with self.assertRaises(m.Invalid):
            m.config(dict(self.c, targets=[self.t, self.t]))
        with self.assertRaises(m.Invalid):
            m.config(dict(self.c, exclude_key_ids=[True]))
        with self.assertRaises(m.Invalid):
            json.loads('{"a":1,"a":2}', object_pairs_hook=m.unique)

    def test_invalid_probe(self):
        for v in (
            {"base_url": "http://example.org"},
            {"base_url": "https://user@example.org"},
            {"base_url": "https://example.org?t=1"},
            {"attempts": 7},
            {"daily_limit": 2},
            {"timeout_seconds": 0},
            {"when": "always"},
            {"token": "bad"},
        ):
            with self.assertRaises(m.Invalid):
                p.validate(dict(self.p, **v))

    def test_limits(self):
        for total, errors, ms, value in [
            (0, 0, None, "unknown"),
            (10, 5, None, "operational"),
            (10, 6, None, "degraded"),
            (10, 7, None, "degraded"),
            (10, 8, None, "failed"),
            (8, 0, 10000, "operational"),
            (1, 0, 60000, "degraded"),
            (1, 0, 60001, "failed"),
        ]:
            self.assertEqual(m.classify(total, errors, ms, m.DEFAULTS), value)

    def test_missing_database_does_not_spend(self):
        for reason in ("query_error", "database_unavailable", "inactive"):
            self.assertEqual(
                m.evaluate(self.t, {"issue": reason}, self.c, lambda t: self.fail())["status"],
                "unknown",
            )

    def test_default_no_call(self):
        x = m.evaluate(self.t, row(), self.c)
        self.assertEqual(x["status"], "unknown")
        self.assertIsNone(x["probe"])

    def test_empty_probe(self):
        x = m.evaluate(self.t, row(), self.c, lambda t: self.proof)
        self.assertEqual(x["status"], "operational")
        self.assertEqual(x["traffic"]["total"], 0)

    def test_probe_preserves_actual_failure(self):
        x = m.evaluate(self.t, row(16, 14), self.c, lambda t: self.proof)
        self.assertEqual(x["status"], "failed")
        self.assertEqual(x["probe"]["status"], "operational")
        self.assertEqual(x["traffic"]["error_percent"], 87.5)

    def test_only_when_needed(self):
        m.evaluate(self.t, row(20, 1), self.c, lambda t: self.fail())
        self.p["when"] = "empty"
        m.evaluate(self.t, row(2, 2), self.c, lambda t: self.fail())

    def test_quorum(self):
        for ok, expected in [(0, "failed"), (1, "failed"), (2, "degraded"), (3, "operational")]:
            self.assertEqual(
                m.evaluate(self.t, row(), self.c, lambda t: dict(self.proof, successes=ok))[
                    "status"
                ],
                expected,
            )

    def test_history_and_cadence(self):
        visits = []

        def collector(targets, c):
            visits.append([t["id"] for t in targets])
            return self.now, {t["id"]: row() for t in targets}

        for i in range(40):
            report, _ = m.tick(self.c, self.db, collector=collector, clock=lambda: self.now)
            self.now += dt.timedelta(seconds=300)
        self.assertEqual([len(q) for q in visits[:3]], [3, 2, 3])
        self.assertEqual([len(r["history"]) for r in report["targets"]], [36, 20, 36])
        self.t["group_id"] = 7
        report, _ = m.tick(self.c, self.db, collector=collector, clock=lambda: self.now)
        self.assertEqual(len(report["targets"][0]["history"]), 1)

    def test_budget_and_rollover(self):
        self.assertIsNone(m.reserve(self.db, self.t, self.now))
        self.assertEqual(m.reserve(self.db, self.t, self.now), "cooldown")
        for i in (1, 2):
            self.assertIsNone(m.reserve(self.db, self.t, self.now + dt.timedelta(minutes=i * 6)))
        self.assertEqual(
            m.reserve(self.db, self.t, self.now + dt.timedelta(minutes=18)), "daily_limit"
        )
        self.assertIsNone(m.reserve(self.db, self.t, self.now + dt.timedelta(days=1)))

    def test_budget_restart(self):
        with tempfile.TemporaryDirectory() as d:
            for expected in [None, "cooldown"]:
                db = m.open_state(Path(d) / "state")
                try:
                    self.assertEqual(m.reserve(db, self.t, self.now), expected)
                finally:
                    db.close()

    @patch.dict(os.environ, {}, clear=True)
    def test_missing_key(self):
        self.assertEqual(
            m.active(self.db, self.t, self.now, runner=lambda q: self.fail()),
            {"issue": "missing_key"},
        )
        self.assertIsNone(m.reserve(self.db, self.t, self.now))

    def test_invisible_events(self):
        for protocol, event in [
            ("responses", {"type": "response.reasoning_text.delta", "delta": "think"}),
            ("chat", {"choices": [{"delta": {"role": "assistant", "tool_calls": []}}]}),
            (
                "messages",
                {
                    "type": "content_block_delta",
                    "delta": {"type": "thinking_delta", "text": "hidden"},
                },
            ),
        ]:
            self.assertFalse(p.visible(event, protocol))

    def test_visible_events(self):
        for protocol, event in [
            ("responses", {"type": "response.output_text.delta", "delta": "OK"}),
            ("chat", {"choices": [{"delta": {"content": "OK"}}]}),
            ("chat", {"choices": [{"delta": {"content": [{"type": "text", "text": "OK"}]}}]}),
            (
                "messages",
                {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "OK"}},
            ),
        ]:
            self.assertEqual(p.first_text(sse({}, event), protocol, 0, 5, clock=lambda: 1.25), 1250)

    def test_sse_end_and_error(self):
        for body in (
            b"data: [DONE]\n\n",
            b"event: ping\n\n",
            b"data: bad\n\n",
            b"data: " + b"x" * 70000,
        ):
            with self.assertRaises(m.Invalid):
                p.first_text(BytesIO(body), "chat", 0, 5, clock=lambda: 2)
        with self.assertRaises(m.Invalid):
            p.visible({"type": "response.failed"}, "responses")
        with self.assertRaises(TimeoutError):
            p.first_text(BytesIO(b""), "chat", 0, 2, clock=lambda: 2)

    def test_heartbeat_and_thinking_do_not_count_as_text(self):
        ping = b': keepalive\r\n\r\nevent: ping\ndata: {"type":"ping"}\n\n'
        thinking = {
            "type": "content_block_delta",
            "delta": {"type": "thinking_delta", "thinking": "x"},
        }
        visible = {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "ok"}}
        stream = BytesIO(ping + sse(thinking, visible).read())
        self.assertEqual(p.first_text(stream, "messages", 0, 4, clock=lambda: 1.75), 1750)
        self.assertEqual(stream.read(), b"")

    def test_terminal_before_text_finishes_probe(self):
        for protocol, terminal, later in [
            (
                "responses",
                {"type": "response.completed"},
                {"type": "response.output_text.delta", "delta": "late"},
            ),
            (
                "messages",
                {"type": "message_stop"},
                {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "late"}},
            ),
        ]:
            stream = sse(terminal, later)
            with self.assertRaisesRegex(p.Invalid, "no_text"):
                p.first_text(stream, protocol, 0, 4, clock=lambda: 1)
            self.assertEqual(stream.read(), sse(later).read())

    def test_quota_error_is_not_a_successful_first_token(self):
        error = {"code": "insufficient_quota", "type": "quota_exhausted"}
        for frame in [
            {"type": "response.failed", "response": {"error": error}},
            {"type": "response.completed", "response": {"error": error}},
            {"type": "error", "error": error},
        ]:
            with self.assertRaisesRegex(p.Invalid, "upstream_error"):
                p.first_text(sse(frame), "responses", 0, 4, clock=lambda: 1)

    def test_multiline_sse(self):
        data = b': keepalive\r\nevent: update\r\ndata: {"type":"response.output_text.delta",\r\ndata: "delta":"OK"}\r\n\r\n'
        self.assertEqual(p.first_text(BytesIO(data), "responses", 0, 4, clock=lambda: 2.4), 2400)

    def test_protocols(self):
        for protocol, ending in p.ROUTES.items():
            _, path, headers, body = p.payload(
                dict(self.p, protocol=protocol, base_url="https://example.org/ai/v1/"), "fixture"
            )
            self.assertEqual(path, "/ai/v1" + ending)
            self.assertTrue(json.loads(body)["stream"])
            self.assertEqual(headers["User-Agent"], p.AGENT)
            self.assertEqual("x-api-key" in headers, protocol == "messages")

    def test_round_median(self):
        values = iter([("ok", 80), ("ok", 230), ("ok", 133)])
        self.assertEqual(p.run_round(self.p, lambda q: next(values))["median_ms"], 133)

    def test_failed_round(self):
        def fail(_):
            raise OSError("not for report")

        r = p.run_round(self.p, fail)
        self.assertEqual(r["failures"], {"check_error": 3})
        self.assertIsNone(r["median_ms"])

    @patch.dict(os.environ, {"MONITOR_TEST_KEY": "fixture"})
    @patch.object(p.http.client, "HTTPSConnection")
    def test_status_and_no_redirect(self, conn):
        r = conn.return_value.getresponse.return_value.__enter__.return_value
        for code, expected in [
            (307, "redirect"),
            (401, "auth"),
            (429, "rate_limit"),
            (503, "server_error"),
        ]:
            r.status = code
            self.assertEqual(p.attempt(self.p), (expected, None))
        self.assertEqual(conn.return_value.request.call_count, 4)

    @patch.dict(os.environ, {"MONITOR_TEST_KEY": "fixture"})
    @patch.object(p.http.client, "HTTPSConnection")
    def test_model_not_found_is_distinct_from_missing_route(self, conn):
        r = conn.return_value.getresponse.return_value.__enter__.return_value
        r.status = 404
        r.getheader.return_value = "application/json; charset=utf-8"
        for field in ("code", "type"):
            r.read.return_value = json.dumps(
                {"error": {field: "model_not_found", "message": "example-only"}}
            ).encode()
            result = p.run_round(self.p)
            self.assertEqual(result["failures"], {"model_not_found": self.p["attempts"]})
            self.assertNotIn("example-only", json.dumps(result))
        r.read.assert_called_with(8193)
        for body in (b"{}", b"invalid", b"[]" + b" " * 8191, b'{"error":null}'):
            r.read.return_value = body
            self.assertEqual(p.attempt(self.p), ("request_error", None))
        r.getheader.return_value = "text/html"
        r.read.reset_mock()
        self.assertEqual(p.attempt(self.p), ("request_error", None))
        r.read.assert_not_called()

    def test_refusal_alone_is_not_first_text(self):
        for protocol, events in [
            ("responses", [
                {"type": "response.refusal.delta", "delta": "denied"},
                {"type": "response.refusal.done", "refusal": "denied"},
                {"type": "response.completed"},
            ]),
            ("chat", [{"choices": [{"delta": {"refusal": "denied"}}]}]),
        ]:
            with self.assertRaisesRegex(p.Invalid, "no_text"):
                p.first_text(sse(*events), protocol, 0, 4, clock=lambda: 1)

    def test_model_unavailable_codes_do_not_read_bodies(self):
        from unittest.mock import Mock

        for status, expected in [(429, "rate_limit"), (503, "server_error"), (403, "auth")]:
            response = Mock(status=status)
            self.assertEqual(p.http_failure(response), expected)
            response.read.assert_not_called()

    def test_report_safety(self):
        self.t["name"] = "<b>Escaped</b>"
        report = m.demo(self.c)
        page = render(report)
        self.assertIn("&lt;b&gt;", page)
        self.assertNotIn("<b>Escaped", page)
        for key in (
            "MONITOR_TEST_KEY",
            "gateway.example.org",
            "account_id",
            "group_id",
            "example-long",
            "key_env",
        ):
            self.assertNotIn(key, json.dumps(report) + page)


if __name__ == "__main__":
    unittest.main()
