"""Optional, explicitly enabled text checks of an operator's own gateway."""

from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
import re
import socket
import ssl
from statistics import median
import threading
import time
from urllib.parse import urlsplit

AGENT = "yeclaw-channel-monitor/1"
ROUTES = {"responses": "/responses", "chat": "/chat/completions", "messages": "/messages"}
MAX_BYTES = 1024 * 1024


class Invalid(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise Invalid(message)


def integer(value, low, high):
    return type(value) is int and low <= value <= high


def validate(p):
    require(
        isinstance(p, dict)
        and not set(p)
        - {
            "protocol",
            "base_url",
            "key_env",
            "model",
            "when",
            "attempts",
            "daily_limit",
            "timeout_seconds",
        },
        "补测字段不完整或有未知字段",
    )
    require(p.get("protocol") in ROUTES, "补测协议无效")
    require(
        isinstance(p.get("key_env"), str) and re.fullmatch("[A-Za-z_][A-Za-z_0-9]*", p["key_env"]),
        "请提供补测密钥的环境变量名称",
    )
    require(
        isinstance(p.get("model"), str)
        and 0 < len(p["model"]) <= 100
        and p["model"].strip() == p["model"]
        and p["model"].isprintable(),
        "补测模型名无效",
    )
    require(p.get("when") in ("empty", "unhealthy"), "补测条件无效")
    require(
        integer(p.get("attempts"), 1, 5)
        and integer(p.get("daily_limit"), 1, 500)
        and p["attempts"] <= p["daily_limit"],
        "每轮 1 到 5 次，每天必须至少允许一整轮，最多 500 次",
    )
    require(integer(p.get("timeout_seconds"), 2, 90), "单次超时须为 2 到 90 秒")
    url = p.get("base_url")
    require(
        isinstance(url, str) and url.isascii() and not re.search(r"[\x00-\x20\\?#]", url),
        "网关根地址无效",
    )
    u = urlsplit(url)
    require(
        u.scheme == "https"
        and u.hostname
        and u.port != 0
        and u.username is None
        and u.password is None
        and not any(part in (".", "..") for part in u.path.split("/")),
        "请使用不含凭据、查询和片段的 HTTPS 根地址",
    )


def visible(payload, protocol):
    """Accept only a visible content delta, excluding roles, tool calls and thinking."""
    if not isinstance(payload, dict):
        return False
    kind = payload.get("type")
    if payload.get("error") or kind in {
        "error",
        "response.failed",
        "response.incomplete",
        "response.cancelled",
    }:
        raise Invalid("upstream_error")

    def text(value):
        return isinstance(value, str) and bool(value.strip())

    if protocol == "responses":
        return kind == "response.output_text.delta" and text(payload.get("delta"))
    if protocol == "messages":
        delta = payload.get("delta")
        return (
            kind == "content_block_delta"
            and isinstance(delta, dict)
            and delta.get("type") == "text_delta"
            and text(delta.get("text"))
        )
    choices = payload.get("choices")
    if not isinstance(choices, list):
        return False
    for c in choices:
        delta = c.get("delta") if isinstance(c, dict) else None
        content = delta.get("content") if isinstance(delta, dict) else None
        if text(content):
            return True
        if isinstance(content, list) and any(
            isinstance(item, dict)
            and item.get("type") in ("text", "output_text")
            and text(item.get("text"))
            for item in content
        ):
            return True
    return False


def first_text(response, protocol, start, limit, clock=time.monotonic):
    size = 0
    buffer = []
    while True:
        if clock() - start >= limit:
            raise TimeoutError
        raw = response.readline(65537)
        size += len(raw)
        if len(raw) > 65536 or size > MAX_BYTES:
            raise Invalid("oversize")
        line = raw.rstrip(b"\r\n")
        if line.startswith(b"data:"):
            buffer.append(line[5:].lstrip(b" "))
        if line:
            continue
        if buffer:
            data = b"\n".join(buffer)
            buffer.clear()
            if data.strip() == b"[DONE]":
                break
            try:
                event = json.loads(data)
            except (ValueError, UnicodeError, RecursionError) as exc:
                raise Invalid("invalid_stream") from exc
            if visible(event, protocol):
                elapsed = clock() - start
                if elapsed >= limit:
                    raise TimeoutError
                return max(0, round(elapsed * 1000))
            # A terminal event before the first text ends this probe. Do not
            # wait for a transport close or accept text from a later event.
            if isinstance(event, dict):
                if protocol == "responses" and event.get("type") == "response.completed":
                    result = event.get("response")
                    if isinstance(result, dict) and result.get("error"):
                        raise Invalid("upstream_error")
                    break
                if protocol == "messages" and event.get("type") == "message_stop":
                    break
        if not raw:
            break
    raise Invalid("no_text")


def payload(p, token):
    endpoint = urlsplit(p["base_url"])
    protocol = p["protocol"]
    path = endpoint.path.rstrip("/").removesuffix("/v1") + "/v1" + ROUTES[protocol]
    headers = {
        "Accept": "text/event-stream",
        "Content-Type": "application/json",
        "User-Agent": AGENT,
    }
    data = {"model": p["model"], "stream": True}
    prompt = "Reply with OK."
    if protocol == "responses":
        data.update(input=prompt, max_output_tokens=32)
    else:
        data.update(messages=[{"role": "user", "content": prompt}], max_tokens=32)
    if protocol == "messages":
        headers.update({"x-api-key": token, "anthropic-version": "2023-06-01"})
    else:
        headers["Authorization"] = "Bearer " + token
    return endpoint, path, headers, json.dumps(data).encode()


def http_failure(response):
    """Classify the response without copying upstream errors into the report."""
    status = response.status
    if status in (401, 403):
        return "auth"
    if status == 429:
        return "rate_limit"
    if 300 <= status < 400:
        return "redirect"
    if status == 404:
        # An endpoint 404 alone says nothing about the configured model.
        media = response.getheader("Content-Type", "").split(";", 1)[0].strip().lower()
        if media == "application/json" or media.endswith("+json"):
            try:
                data = response.read(8193)
                error = json.loads(data) if len(data) <= 8192 else None
            except (ValueError, UnicodeError, RecursionError, OSError, http.client.HTTPException):
                error = None
            if isinstance(error, dict):
                error = error.get("error", error)
                if isinstance(error, dict) and "model_not_found" in (
                    error.get("type"),
                    error.get("code"),
                ):
                    return "model_not_found"
    return "server_error" if status >= 500 else "request_error"


def attempt(p):
    token = os.environ.get(p["key_env"], "")
    if not token or not token.isascii() or re.search(r"[\s\x00-\x1f]", token):
        return "missing_key", None
    start = time.monotonic()
    end, path, headers, data = payload(p, token)
    timeout = p["timeout_seconds"]
    conn = http.client.HTTPSConnection(
        end.hostname, end.port, timeout=timeout, context=ssl.create_default_context()
    )
    timer = None
    try:
        conn.connect()
        sock = conn.sock

        def expire():
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        remaining = timeout - (time.monotonic() - start)
        if remaining <= 0:
            raise TimeoutError
        timer = threading.Timer(remaining, expire)
        timer.daemon = True
        timer.start()
        conn.request("POST", path, data, headers)
        with conn.getresponse() as response:
            if response.status != 200:
                return http_failure(response), None
            if (
                response.getheader("Content-Type", "").split(";")[0].strip().lower()
                != "text/event-stream"
            ):
                return "not_stream", None
            return "ok", first_text(response, p["protocol"], start, timeout)
    except Invalid as exc:
        return ("timeout" if time.monotonic() - start >= timeout else str(exc)), None
    except TimeoutError:
        return "timeout", None
    except (OSError, http.client.HTTPException):
        return ("timeout" if time.monotonic() - start >= timeout else "connection"), None
    finally:
        if timer:
            timer.cancel()
        conn.close()


def run_round(settings, runner=attempt):
    def checked(_):
        try:
            return runner(settings)
        except Exception:
            return "check_error", None

    n = settings["attempts"]
    with ThreadPoolExecutor(max_workers=n) as pool:
        measurements = list(pool.map(checked, range(n)))
    good = [ms for reason, ms in measurements if reason == "ok" and ms is not None]
    return {
        "attempts": n,
        "successes": len(good),
        "median_ms": median(good) if good else None,
        "failures": dict(Counter(reason for reason, _ in measurements if reason != "ok")),
    }
