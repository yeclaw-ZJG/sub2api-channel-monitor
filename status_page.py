"""Render a self-contained report, with no scripts, third-party resources or requests."""

from __future__ import annotations

from html import escape as esc
from pathlib import Path

STATUS = {"operational": "正常", "degraded": "波动", "failed": "异常", "unknown": "未知"}
ISSUE = {
    "database_unavailable": "数据库连接异常",
    "query_error": "未能读取数据",
    "inactive": "目标不存在或已停用",
    "daily_limit": "今日补测次数已用完",
    "cooldown": "等待下次补测",
    "missing_key": "未设置补测凭据",
}
REASONS = {
    "auth": "凭据或权限",
    "redirect": "拒绝跳转",
    "rate_limit": "限流",
    "model_not_found": "分组不支持该模型",
    "connection": "连接异常",
    "timeout": "超时",
    "upstream_error": "上游报错",
    "oversize": "响应过长",
    "invalid_stream": "数据格式",
    "no_text": "无可见文字",
    "not_stream": "未返回流",
    "missing_key": "凭据缺失",
    "server_error": "服务异常",
    "request_error": "请求异常",
    "check_error": "其他异常",
}


def ms(v):
    if v is None:
        return "—"
    return f"{v / 1000:.2f} s" if v >= 1000 else f"{v:g} ms"


def period(seconds):
    return f"{seconds // 60} 分钟" if seconds % 60 == 0 else f"{seconds} 秒"


def badge(status):
    return f'<strong class="flag {status}">{STATUS[status]}</strong>'


def channel(item):
    history = "".join(
        f'<i class="{h["status"]}" title="{esc(h["at"])} · {STATUS[h["status"]]}"></i>'
        for h in item["history"]
    )
    t = item["traffic"]
    a = item["probe"]
    if t is None:
        body = f'<p class="issue">{ISSUE[item["issue"]]}。本轮未补测。</p>'
    elif not t["total"]:
        body = '<p class="issue">窗口内没有符合条件的调用。</p>'
    else:
        pairs = [
            ("样本 / 窗口总数", f"{t['total']:,} / {t['window_requests']:,}"),
            ("成功", f"{t['successes']:,}"),
            ("失败", f"{t['errors']:,}"),
            ("错误率", f"{t['error_percent']:.2f}%"),
            ("流式首字中位数", ms(t["median_ms"])),
        ]
        body = (
            "<dl>"
            + "".join(f"<div><dt>{name}</dt><dd>{value}</dd></div>" for name, value in pairs)
            + "</dl>"
        )
        body += (
            f"<p>有效首字 {t['timed']} 笔 · 限流 {t['limited']} 笔 · 超时 {t['timeouts']} 笔</p>"
        )
    if a:
        if "issue" in a:
            test = ISSUE[a["issue"]]
        else:
            parts = "，".join(f"{REASONS.get(k, '其他异常')} {v}" for k, v in a["failures"].items())
            test = f"{STATUS[a['status']]}，收到文字 {a['successes']}/{a['attempts']}，首字中位数 {ms(a['median_ms'])}"
            if parts:
                test += "。" + parts
        body += f'<p class="probe">主动补测　{esc(test)}</p>'
    measured = esc(item["measured_at"].replace("T", " ").removesuffix("Z"))
    return f"""<section>
<div class="head"><h2>{esc(item["name"])}</h2>{badge(item["status"])}</div>
<p>观察窗口 {period(item["window_seconds"])} · 每 {period(item["interval_seconds"])} 采集</p>
{body}
<div class="history" aria-label="最近 {len(item["history"])} 次采集，从左到右由旧到新">{history}</div>
<div class="stamp"><span>最近 {len(item["history"])} 次采集</span><time>{measured} UTC</time></div>
</section>"""


def render(report):
    css = Path(__file__).with_name("status.css").read_text(encoding="utf8")
    targets = report["targets"]
    counted = "".join(
        f'<span class="tally {key}">{word} <b>{sum(t["status"] == key for t in targets)}</b></span>'
        for key, word in STATUS.items()
    )
    body = "".join(channel(t) for t in targets)
    stamp = esc(report["updated_at"].replace("T", " ").removesuffix("Z"))
    label = "离线演示" if report["demo"] else "状态快照"
    return f"""<!doctype html><html lang="zh-CN"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none';style-src 'unsafe-inline';base-uri 'none'">
<title>渠道状态 · yeclaw</title><style>{css}</style></head>
<body><main>
<header><strong>yeclaw <span>/ Sub2API</span></strong><span>{label}</span></header>
<h1>渠道状态</h1>
<p>生成于 {stamp} UTC · 请按各渠道的采集时间判断时效</p>
<div class="legend">{counted}</div>
{body}
<footer>各渠道优先显示实际调用结果。无调用时，已启用的主动补测可提供参考。首字只统计有记录的流式请求。历史条从左到右由旧至新。</footer>
</main></body></html>"""
