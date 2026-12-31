**源头中转 [yeclaw.cc](https://www.yeclaw.cc/?aff=NQ7VQ4Q8)**

# Sub2API 智能渠道监控系统

**v0.2.34**　[下载独立 ZIP](https://github.com/yeclaw-ZJG/sub2api-channel-monitor/releases/download/v0.2.34/sub2api-channel-monitor-v0.2.34.zip) · [SHA-256](https://github.com/yeclaw-ZJG/sub2api-channel-monitor/releases/download/v0.2.34/sub2api-channel-monitor-v0.2.34.zip.sha256) · [发布记录](https://github.com/yeclaw-ZJG/sub2api-channel-monitor/releases/tag/v0.2.34)

下载 ZIP 和同名校验文件，在两份文件所在的目录执行以下命令。后面的示例均从解压后的项目目录运行。

```sh
set -eu
sha256sum -c sub2api-channel-monitor-v0.2.34.zip.sha256
unzip sub2api-channel-monitor-v0.2.34.zip
cd sub2api-channel-monitor-v0.2.34
sha256sum -c SHA256SUMS
```

主动补测会把明确标为 `model_not_found` 的 404、普通路径错误、429 限流与 503 服务异常分别记录。仅有拒答、思考或心跳的流不计首字。默认关闭主动补测，保留原监控项编号和 SQLite 状态即可延续探测预算。

先看站内的实际调用，数据不足时可选择补发少量文字请求，输出独立中文状态页和 JSON。可以观察一个分组，也可以把不同分组发往同一上游账号、同一模型的请求合并统计。每个监控项有独立的时间窗、检查周期和最近 36 次状态。

**默认不向模型发请求。** 支持 Sub2API v0.2.34 的 PostgreSQL 表结构。无需改动主站程序或安装其他 yeclaw 扩展。仅做采集和报告，不参与模型调度。

**如何判断 404**　只有补测返回的 JSON 错误类型或错误码为 `model_not_found`，才显示「分组不支持该模型」。普通 404 归入请求异常，避免将路径配置问题误报为模型不可用。状态页不展示上游错误正文，现有真实流量统计范围不变。

## 先看演示

下载 [独立 ZIP 和校验文件](https://github.com/yeclaw-ZJG/sub2api-channel-monitor/releases)，解压进入目录。需要 Python 3.10+。

```sh
sha256sum -c SHA256SUMS
python3 -m unittest -v
python3 monitor.py config.example.json --demo --out ../channel-demo
```

打开 `../channel-demo/index.html`。演示使用固定模拟流量，不联网，不写 SQLite。示例中有正常、首字偏慢、无数据三种场景。机器可读取同目录的 `status.json`。

## 接入实际调用

### 1. 准备只读连接

在站点自己的 PostgreSQL 上使用单独的只读账号。由数据库管理员配置连接和 schema 权限，按需授予下面的列权限。示例中 `monitor_reader` 是已有角色的占位名。

```sql
GRANT SELECT (id, api_key_id, created_at, request_id, account_id, group_id,
  upstream_model, model, requested_model, user_agent, request_type, stream, first_token_ms)
ON public.usage_logs TO monitor_reader;
GRANT SELECT (id, api_key_id, created_at, request_id, client_request_id, account_id, group_id,
  upstream_model, model, requested_model, user_agent, request_type, status_code,
  upstream_status_code, is_business_limited, is_count_tokens)
ON public.ops_error_logs TO monitor_reader;
GRANT SELECT (id, status, deleted_at) ON public.groups TO monitor_reader;
GRANT SELECT (id, status, deleted_at) ON public.accounts TO monitor_reader;
```

安装数据库驱动并把示例配置复制到部署目录之外。连接密码通过受保护的 pgpass 文件或服务环境提供。跨主机连接按自己的证书设置 TLS。

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
mkdir -p ../private
chmod 700 ../private
cp config.example.json ../private/monitor.json
export PGHOST=postgres.example.org PGPORT=5432 PGDATABASE=sub2api PGUSER=monitor_reader
export PGSSLMODE=verify-full
```

**升级前核对只读权限。** 设置好 PostgreSQL 连接后，可用与程序相同的数据库角色执行 [preflight.sql](preflight.sql)。脚本只检查所需字段是否存在且可读，不读取任何业务行。预检不修改数据库，也不会自行授权。出现缺列或权限错误时先检查库名、角色和上面的授权清单。

```sh
psql -X -v ON_ERROR_STOP=1 -f preflight.sql
```

命令成功且最后显示 `READY` 后，再运行实际查询。预检不判断数据库版本或业务数据是否充足。

### 2. 选择监控项

编辑 `../private/monitor.json`，按需要删减 `targets`。示例中的分组号、账号号、名称和模型均为虚构值。

| 字段 | 设置 |
| --- | --- |
| `id` 和 `name` | 唯一稳定的英文编号和显示名。两者都会出现在报告中，请使用可公开的别名 |
| `group_id` | 按入口分组统计 |
| `account_id` | 按上游账号跨组统计，与 `group_id` 二选一 |
| `model` | 可选的精确模型名，按 `upstream_model`、`model`、`requested_model` 的顺序取首个非空值 |
| `window_seconds` | 向前取样的秒数。比如 600 表示最近 10 分钟 |
| `interval_seconds` | 常驻模式的采集间隔，也是两轮补测之间的最短间隔。两项时间范围均为 30 至 86400 秒 |
| `sample_limit` | 每个监控项最近多少笔参与判定，默认 200，最大 5000。报告另列整个窗口去重后的总数 |
| `exclude_key_ids` | 需要排除的测试 Key 数字编号列表。填写编号即可，切勿放入密钥内容 |

### 3. 运行

```sh
# 一次性读取，生成静态报告
python monitor.py ../private/monitor.json --database \
  --state ../private/monitor.sqlite3 --out ../channel-status

# 确认可用后，按每个项目自己的周期持续刷新
python monitor.py ../private/monitor.json --database --loop \
  --state ../private/monitor.sqlite3 --out ../channel-status
```

单次模式立即重新采集，常驻模式会复用未到期数据。单个采集进程按顺序处理到期项目，耗时可能推迟后续项目。修改配置后重启进程。变更监控范围、采样或阈值会重置相应历史。停用时结束进程即可。固定使用同一状态文件，每套配置运行一个进程。

只有 `index.html` 和 `status.json` 用于展示，它们会包含渠道别名、时间、合计请求数、状态和延迟，分享前先核对受众。配置和状态文件应放在展示目录以外。静态页面需刷新查看，请核对更新时间，采集停止后旧快照仍保留。单次运行出现数据源异常、目标停用或缺少所需补测变量时返回非零，业务健康状态请读 `targets[].status`。

## 状态的计算方法

- PostgreSQL 使用一次只读事务和统一的窗口结束时刻。成功来自用量日志，失败只纳入 HTTP 408、429、5xx，优先用最终状态码，在缺失或为 0 时参考上游状态码。排除业务限额、计数请求、请求类型 4/6、指定 Key 和采集器自己的 User-Agent。没有进入错误日志或缺少筛选字段的请求可能无法计入。
- 相同 Key 的可关联请求仅计一次，客户端和本地请求编号分别按原版前缀匹配。成功优先。缺少关联字段时保留独立样本。聚合在库内完成，输出不包含用户、密钥编号、请求编号、提示词或上游地址。
- 首字只对有非负延迟的成功流式请求取中位数，非流式请求仍参与成功率。没有有效延迟显示「—」。阈值可在 `thresholds` 调整。

| 状态 | 默认条件 |
| --- | --- |
| 异常 | 失败占比大于 70% 或首字中位数大于 60 秒 |
| 波动 | 未满足异常条件，且失败占比大于 50% 或首字中位数大于 10 秒 |
| 正常 | 有样本且未超过上述阈值 |
| 未知 | 目标已停用、读取失败，或无实际调用也无补测结论 |

## 可选的主动补测

**补测会产生真实上游请求，可能扣费。** 只有在监控项内配置 `probe` 并运行时加上 `--probe` 才会启动。没有需求时可以直接删除配置中的 `probe`。请使用自己获授权的 HTTPS 网关和独立测试 Key。先把该 Key 的数字编号放入 `exclude_key_ids`。账号维度的补测是否命中指定上游仍取决于网关路由，请使用对应的专用测试分组。

| 补测设置 | 含义 |
| --- | --- |
| `base_url`、`key_env` | HTTPS 接口根地址和存放测试密钥的环境变量名称。不跟随重定向 |
| `protocol`、`model` | `responses`、`chat` 或 `messages`，另填网关可用的文字模型名 |
| `when` | `empty` 只在空窗时检测。`unhealthy` 还会在无成功或判定异常时检测。数据库异常与目标停用均不触发 |
| `attempts`、`daily_limit` | 每轮并发 1 至 5 次，每个监控项每日最多 500 次，UTC 零点重新计数。剩余次数不足一轮则跳过 |
| `timeout_seconds` | 单次 2 至 90 秒，等待首个可见文本。系统 DNS 解析可能额外耗时 |

```sh
# 准备好测试 Key 的环境变量、路由和次数预算之后再执行
python monitor.py ../private/monitor.json --database --probe \
  --state ../private/monitor.sqlite3 --out ../channel-status
```

程序发送短文本，设置最多 32 个输出 Token，收到首个可见文字即结束读取。首字成功仅证明能开始输出，不能保证后续完整生成。部分模型需要更大的输出预算或其他参数，请先确认兼容。空窗补测需严格多数成功，部分失败至少记为波动。实际样本与补测结果分别保存，真实异常不会被成功补测覆盖。

次数预算在请求前落盘，即使发送失败也计入。删除状态文件或更改项目编号会重置累计，请同时在网关限制测试 Key 额度。每日限制控制请求次数，实际费用取决于模型和上游定价。

## 验证

9 项预检覆盖缺列、逐表权限不足和恢复，29 项离线单测覆盖协议、判定、补测开关、时间窗、预算和重启。另在官方 309 份迁移构建的 PostgreSQL 17 临时库中用列级只读账号验证 27 条合成日志、跨组过滤、去重、采样和权限不足。使用本机 HTTPS 模拟网关验证了三种流式协议各 3 次、12 次错误分类、重定向和慢心跳超时。未发起真实付费测试。

[只读统计 SQL](traffic.sql) · [状态判定和采集](monitor.py) · [补测实现](probes.py) · [来源和许可](NOTICE.md)
