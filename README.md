# Trace tail sampler

网关返回 5xx 后，值班员需要凭 trace ID 查到**这次请求调用过的下游服务**，以及
**哪些父 span 从未上报**。本项目是一个单进程 FastAPI 尾采样归档服务：只保留
出错的链路，把它们连同出错的片段一起落进 SQLite，供事后按 trace ID 查询。

## 快速开始

```bash
docker compose up --build
# 服务在 http://localhost:8000，OpenAPI 文档在 /docs
```

本地直接跑：

```bash
python3 -m pip install -r requirements-dev.txt
python3 -m pytest -q            # 31 个测试
TAIL_DB_PATH=./data/traces.db python3 -m app
```

## 上报

`POST /spans` 接受一个片段（也支持 camelCase 字段名）：

```json
{
  "trace_id": "4bf92f3577b34da6",
  "span_id": "00f067aa0ba902b7",
  "parent_span_id": "a3ce929d0e0e4736",
  "service": "payment",
  "request_start_ms": 1796029709159,
  "duration_ms": 812,
  "error": true,
  "status_code": 502
}
```

* `request_start_ms` 是**该片段所属请求**开始的时间（毫秒）。补报期限从它算起，
  不看到达时间，因此网关和下游可以任意乱序上报。
* 不带 `error` 但 `status_code >= 500` 会自动判为错误。
* `POST /spans/batch` 接受 `{"spans": [...]}`，最多 10000 条，返回各类计数。

返回的 `status` 取值：

| status | HTTP | 含义 |
| --- | --- | --- |
| `accepted` | 200 | 已暂存；若链路已有错误，本次同时触发写盘 |
| `duplicate` | 200 | 同一 span 已收到过，不会重复存储（仍会顺带重试失败的写盘） |
| `expired` | 200 | 超出该片段自己的补报期限，不会入档 |
| `evicted` | 200 | 该无错链路刚因容量上限被整条淘汰 |
| `write_failed` | 503 | 写 SQLite 失败；原暂存**原样保留**，期限内的重报会再次尝试 |

## 查询

```bash
curl localhost:8000/traces/4bf92f3577b34da6
```

```json
{
  "trace_id": "4bf92f3577b34da6",
  "span_count": 3,
  "error_spans": 2,
  "dropped": false,
  "dropped_segments": 0,
  "spans": [ ... ],
  "missing_parent_span_ids": ["a3ce929d0e0e4736"]
}
```

* `spans` 只包含实际收到并归档的片段——这就是“下游调用”清单。
* `missing_parent_span_ids` 列出被引用却从未上报的父 span，直接对应
  “缺失的父 span”。
* `dropped` / `dropped_segments` 标明这条链路曾因容量被淘汰过片段，
  所以当次清单可能不完整。
* 未归档时返回 404，`detail.staged` 会说明是否仍在暂存中。

其他端点：`GET /traces?limit=50`（最近的归档）、`GET /stats`（暂存/淘汰状态）、
`GET /healthz`。

## 行为约定

| 关注点 | 行为 |
| --- | --- |
| 乱序上报 | 每个片段按自带的 `request_start_ms` 校验期限；同一链路的暂存等所有片段到齐（或期限内陆续到达）。 |
| 何时入档 | 链路出现错误片段时，立即把该链路**当前全部暂存片段**连同错误片段写入 SQLite。 |
| 补报归入原档 | 归档后内存状态保留到该链路的期限结束；此期间的补报直接并入原 `trace_id` 行。 |
| 只存一次 | 内存 `seen` 集合 + SQLite 主键 `(trace_id, span_id)` 双重去重。 |
| 暂存上限 | 按 **span 条数** 全局计数（`TAIL_MAX_STAGED_SPANS`）。 |
| 满时淘汰 | 只整条淘汰**未报错**的链路，优先最老的；带错误的链路绝不因容量被丢。 |
| 淘汰标记 | 被淘汰的链路在相当于整个补报期限的时间内记住“丢过片段”；它之后报错入档时 `dropped` 为真。 |
| 写盘失败 | 整批回滚，暂存恢复原样；重报或后台清扫会按指数退避重试，期限到时才释放。 |
| 写盘期间 | 先持锁快照并扣减暂存计数，再放锁做 SQLite I/O；其他链路可用剩余空间继续暂存，写入期间新到的片段由下一次 flush 合并。 |
| 进程模型 | 单进程单 worker（内存暂存 + SQLite WAL）。需要水平扩展时应换外部分阶段存储，这不是当前目标。 |

## 配置

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `TAIL_DB_PATH` | `./data/traces.db` | SQLite 文件；目录自动创建 |
| `TAIL_RETENTION_MS` | `600000` | 补报期限，从各片段 `request_start_ms` 算起 |
| `TAIL_MAX_STAGED_SPANS` | `10000` | 暂存上限（span 条数） |
| `TAIL_SWEEP_INTERVAL_MS` | `500` | 后台清扫周期：过期释放、失败重试、标记清理 |
| `TAIL_RETRY_BASE_MS` / `TAIL_RETRY_MAX_MS` | `1000` / `30000` | 写盘重试退避 |
| `TAIL_HOST` / `TAIL_PORT` | `0.0.0.0` / `8000` | 监听地址 |

## 数据

`traces` 表一条链路一行（含 `dropped_segments`、`span_count`、`error_spans`），
`spans` 表以 `(trace_id, span_id)` 为主键。WAL 模式下读查询不会阻塞写入。

## 测试

```bash
python3 -m pytest -q
```

覆盖：乱序到达、期限按片段各自计算、补报并入原档、双重去重、容量淘汰与
`dropped` 标记、错误链路不被淘汰、写失败保留暂存并可选重报/后台重试、
写盘期间其他链路继续暂存、写盘中新片段不丢、进程重启后继续并入原档。
