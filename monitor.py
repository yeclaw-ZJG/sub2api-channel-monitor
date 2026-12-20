#!/usr/bin/env python3
"""Sub2API aggregate channel monitor. Active requests require an explicit switch."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import time

import probes
from probes import Invalid, require, integer
from status_page import render

UTC = dt.timezone.utc
ROOT = Path(__file__).resolve().parent
DEFAULTS = {
    "degraded_error_pct": 50,
    "failed_error_pct": 70,
    "degraded_ms": 10000,
    "failed_ms": 60000,
}


def unique(pairs):
    result = {}
    for k, v in pairs:
        require(k not in result, "配置项重复")
        result[k] = v
    return result


def text(value, n):
    return (
        isinstance(value, str)
        and 0 < len(value) <= n
        and value.strip() == value
        and value.isprintable()
    )


def config(c):
    require(
        isinstance(c, dict)
        and not set(c) - {"thresholds", "sample_limit", "exclude_key_ids", "targets"},
        "请核对配置字段",
    )
    require(integer(c.get("sample_limit", 200), 1, 5000), "样本限制须为 1 至 5000")
    ids = c.get("exclude_key_ids", [])
    require(
        isinstance(ids, list) and all(integer(v, 1, 2**63 - 1) for v in ids), "排除项只填正整数编号"
    )
    thresholds = c.get("thresholds", {})
    require(isinstance(thresholds, dict) and not set(thresholds) - set(DEFAULTS), "阈值字段有误")
    th = {**DEFAULTS, **thresholds}
    for key, limit in (("error_pct", 100), ("ms", 600000)):
        a, b = th["degraded_" + key], th["failed_" + key]
        require(
            integer(a, 0, limit) and integer(b, a + 1, limit) and (key != "error_pct" or b < 100),
            "阈值应从低到高设置，错误率上限小于 100",
        )
    targets = c.get("targets")
    require(isinstance(targets, list) and 1 <= len(targets) <= 100, "须指定 1 到 100 个监控项")
    seen = set()
    for t in targets:
        require(
            isinstance(t, dict)
            and not set(t)
            - {
                "id",
                "name",
                "group_id",
                "account_id",
                "model",
                "interval_seconds",
                "window_seconds",
                "probe",
            },
            "监控项有未知字段",
        )
        key = t.get("id")
        require(
            text(key, 48) and re.fullmatch("[A-Za-z0-9_-]+", key) and key not in seen,
            "监控项 ID 不能缺失或重复",
        )
        seen.add(key)
        require(
            text(t.get("name"), 60) and ("model" not in t or text(t["model"], 100)),
            "名称或模型无效",
        )
        selected = [t[k] for k in ("account_id", "group_id") if k in t]
        require(
            len(selected) == 1 and integer(selected[0], 1, 2**63 - 1),
            "每项恰好指定一个分组或上游账号编号",
        )
        require(
            integer(t.get("window_seconds"), 30, 86400)
            and integer(t.get("interval_seconds"), 30, 86400),
            "窗口和检查间隔须为 30 至 86400 秒",
        )
        if "probe" in t:
            probes.validate(t["probe"])
    return dict(c, thresholds=th, sample_limit=c.get("sample_limit", 200), exclude_key_ids=ids)


def classify(total, errors, ms, th):
    if not total:
        return "unknown"
    for key in ("failed", "degraded"):
        if errors * 100 > total * th[key + "_error_pct"] or (
            ms is not None and ms > th[key + "_ms"]
        ):
            return key
    return "operational"


def stats(row, thresholds):
    total, errors = row["total"], row["errors"]
    return dict(
        row,
        successes=total - errors,
        error_percent=round(100 * errors / total, 2) if total else None,
        status=classify(total, errors, row["median_ms"], thresholds),
    )


def collect(targets, settings):
    try:
        import psycopg
        from psycopg.rows import dict_row
    except ImportError:
        raise Invalid("请先安装 requirements.txt 中的数据库驱动") from None
    traffic = (ROOT / "traffic.sql").read_text(encoding="utf8")
    rows = {}
    try:
        with psycopg.connect(
            connect_timeout=5,
            row_factory=dict_row,
            application_name="yeclaw_channel",
            options="-c default_transaction_read_only=on -c statement_timeout=12000 -c lock_timeout=800 -c search_path=pg_catalog -c timezone=UTC",
        ) as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            end = db.execute("SELECT transaction_timestamp() AS ts").fetchone()["ts"]
            for t in targets:
                try:
                    with db.transaction():
                        if "group_id" in t:
                            status = db.execute(
                                "SELECT status FROM public.groups WHERE id=%s AND deleted_at IS NULL",
                                (t["group_id"],),
                            ).fetchone()
                        else:
                            status = db.execute(
                                "SELECT status FROM public.accounts WHERE id=%s AND deleted_at IS NULL",
                                (t["account_id"],),
                            ).fetchone()
                        if not status or status["status"] != "active":
                            rows[t["id"]] = {"issue": "inactive"}
                            continue
                        params = {
                            "group": t.get("group_id"),
                            "account": t.get("account_id"),
                            "model": t.get("model"),
                            "start": end - dt.timedelta(seconds=t["window_seconds"]),
                            "end": end,
                            "agent": probes.AGENT,
                            "limit": settings["sample_limit"],
                            "excluded": settings["exclude_key_ids"],
                        }
                        rows[t["id"]] = db.execute(traffic, params).fetchone()
                except psycopg.Error:
                    rows[t["id"]] = {"issue": "query_error"}
            return end, rows
    except psycopg.Error:
        return dt.datetime.now(UTC), {t["id"]: {"issue": "database_unavailable"} for t in targets}


def needs_probe(real, when):
    return real["total"] == 0 or (
        when == "unhealthy" and (real["successes"] == 0 or real["status"] == "failed")
    )


def evaluate(target, row, settings, check=None):
    if "issue" in row:
        return {"status": "unknown", "issue": row["issue"], "traffic": None, "probe": None}
    real = stats(row, settings["thresholds"])
    overall = real["status"]
    test = None
    if check and "probe" in target and needs_probe(real, target["probe"]["when"]):
        test = check(target)
        if "issue" in test:
            test["status"] = "unknown"
        else:
            test["status"] = classify(
                test["attempts"],
                test["attempts"] - test["successes"],
                test["median_ms"],
                settings["thresholds"],
            )
            if test["successes"] * 2 <= test["attempts"]:
                test["status"] = "failed"
            elif test["successes"] < test["attempts"] and test["status"] == "operational":
                test["status"] = "degraded"
        # Active evidence can fill an empty window but never erase real failures.
        if real["total"] == 0:
            overall = test["status"]
    return {"status": overall, "traffic": real, "probe": test}


def iso(now):
    return now.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def fingerprint(target, c):
    raw = json.dumps(
        [target, c["sample_limit"], c["exclude_key_ids"], c["thresholds"]], sort_keys=True
    )
    return hashlib.sha256(raw.encode()).hexdigest()


def open_state(path):
    db = sqlite3.connect(path, timeout=5)
    db.execute("""CREATE TABLE IF NOT EXISTS observations (
        name TEXT PRIMARY KEY, signature TEXT NOT NULL, checked REAL NOT NULL, report TEXT NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS budget (
        name TEXT PRIMARY KEY, day TEXT NOT NULL, used INTEGER NOT NULL, last REAL NOT NULL)""")
    db.commit()
    return db


def reserve(db, t, now):
    key, p = t["id"], t["probe"]
    day = now.astimezone(UTC).date().isoformat()
    with db:
        db.execute("BEGIN IMMEDIATE")
        last = db.execute("SELECT day,used,last FROM budget WHERE name=?", (key,)).fetchone()
        if last and now.timestamp() - last[2] < t["interval_seconds"]:
            return "cooldown"
        used = last[1] if last and last[0] == day else 0
        if used + p["attempts"] > p["daily_limit"]:
            return "daily_limit"
        db.execute(
            "INSERT OR REPLACE INTO budget VALUES(?,?,?,?)",
            (key, day, used + p["attempts"], now.timestamp()),
        )
    return None


def active(db, t, now, runner=probes.run_round):
    if not os.environ.get(t["probe"]["key_env"]):
        return {"issue": "missing_key"}
    reason = reserve(db, t, now)
    if reason:
        return {"issue": reason}
    return runner(t["probe"])


def load(db, t, c):
    row = db.execute(
        "SELECT checked,report FROM observations WHERE name=? AND signature=?",
        (t["id"], fingerprint(t, c)),
    ).fetchone()
    if not row:
        return None
    return row[0], json.loads(row[1])


def public_item(t, result, when, history):
    return dict(
        result,
        id=t["id"],
        name=t["name"],
        window_seconds=t["window_seconds"],
        interval_seconds=t["interval_seconds"],
        measured_at=iso(when),
        history=(history + [{"at": iso(when), "status": result["status"]}])[-36:],
    )


def tick(c, db, enabled=False, force=False, collector=collect, clock=lambda: dt.datetime.now(UTC)):
    now = clock()
    previous = {t["id"]: load(db, t, c) for t in c["targets"]}
    due = []
    items = {}
    next_at = []
    for t in c["targets"]:
        key = t["id"]
        old = previous[key]
        if not force and old and 0 <= now.timestamp() - old[0] < t["interval_seconds"]:
            items[key] = old[1]
            next_at.append(old[0] + t["interval_seconds"])
        else:
            due.append(t)
    if due:
        when, rows = collector(due, c)
        for t in due:
            key = t["id"]
            old = previous[key]
            check = (lambda target: active(db, target, clock())) if enabled else None
            result = evaluate(t, rows[key], c, check)
            item = public_item(t, result, when, old[1]["history"] if old else [])
            items[key] = item
            ts = clock().timestamp()
            next_at.append(ts + t["interval_seconds"])
            with db:
                db.execute(
                    "INSERT OR REPLACE INTO observations VALUES(?,?,?,?)",
                    (key, fingerprint(t, c), ts, json.dumps(item)),
                )
    report = {
        "demo": False,
        "updated_at": iso(clock()),
        "targets": [items[t["id"]] for t in c["targets"]],
    }
    return report, max(1, min(next_at) - clock().timestamp())


def demo(c):
    now = dt.datetime(2026, 1, 8, 8, 30, tzinfo=UTC)
    items = []
    cases = [
        dict(
            total=200,
            window_requests=625,
            errors=4,
            limited=1,
            timeouts=1,
            timed=170,
            median_ms=650,
        ),
        dict(
            total=85,
            window_requests=85,
            errors=12,
            limited=0,
            timeouts=3,
            timed=49,
            median_ms=11840,
        ),
        dict(total=0, window_requests=0, errors=0, limited=0, timeouts=0, timed=0, median_ms=None),
        dict(
            total=10, window_requests=10, errors=9, limited=1, timeouts=5, timed=1, median_ms=1050
        ),
    ]
    for i, t in enumerate(c["targets"]):
        value = evaluate(t, cases[i % 4], c)
        history = [
            {
                "status": evaluate(t, cases[(i + (1 if j in [2, 5, 7] else 0)) % 4], c)["status"],
                "at": iso(now - dt.timedelta(seconds=j * t["interval_seconds"])),
            }
            for j in reversed(range(1, 24))
        ]
        items.append(public_item(t, value, now, history))
    return {"demo": True, "updated_at": iso(now), "targets": items}


def output(report, folder):
    raw = json.dumps(report, ensure_ascii=False, allow_nan=False)
    if folder:
        folder.mkdir(parents=True, mode=0o700, exist_ok=True)
        require(folder.resolve() != ROOT, "请使用独立输出目录")
        for filename, content in (("status.json", raw + "\n"), ("index.html", render(report))):
            temp = None
            try:
                with tempfile.NamedTemporaryFile(dir=folder, delete=False) as f:
                    temp = Path(f.name)
                    f.write(content.encode("utf8"))
                os.replace(temp, folder / filename)
            finally:
                if temp is not None:
                    temp.unlink(missing_ok=True)
    print(raw, flush=True)


def main():
    cli = argparse.ArgumentParser(description="Sub2API 分组及上游账号监控")
    cli.add_argument("config", type=Path)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--demo", action="store_true", help="仅使用模拟数据")
    mode.add_argument("--database", action="store_true", help="读取近期调用汇总")
    cli.add_argument("--probe", action="store_true", help="允许符合配置条件的付费文字补测")
    cli.add_argument("--loop", action="store_true", help="按各项周期重复采集")
    cli.add_argument("--out", type=Path, help="将状态页与 JSON 导出至指定目录")
    cli.add_argument(
        "--state", type=Path, default=Path("monitor.sqlite3"), help="私有历史与补测预算文件"
    )
    args = cli.parse_args()
    c = config(json.loads(args.config.read_text(encoding="utf-8-sig"), object_pairs_hook=unique))
    if args.demo:
        require(not args.probe and not args.loop, "演示禁止联网或循环")
        output(demo(c), args.out)
        return 0
    require(
        args.state.name not in ("", ":memory:") and not args.state.is_symlink(),
        "请使用持久的本地状态文件",
    )
    if args.out:
        require(
            not args.state.resolve().is_relative_to(args.out.resolve())
            and not args.config.resolve().is_relative_to(args.out.resolve()),
            "配置和状态请放在输出目录外",
        )
    if args.probe:
        require(any("probe" in t for t in c["targets"]), "没有配置补测项")
    db = open_state(args.state)
    try:
        while True:
            report, delay = tick(c, db, args.probe, not args.loop)
            output(report, args.out)
            if not args.loop:
                return int(
                    any(
                        r.get("issue") or (r.get("probe") or {}).get("issue") == "missing_key"
                        for r in report["targets"]
                    )
                )
            time.sleep(delay)
    finally:
        db.close()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Invalid as exc:
        sys.exit(str(exc))
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error):
        sys.exit("请检查配置、UTC 时间、状态文件和目录权限")
    except KeyboardInterrupt:
        sys.exit(130)
