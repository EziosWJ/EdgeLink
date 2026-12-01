# EdgeLink 存储与数据转发契约（Storage & Forward Contract）

- 文档版本：v0.1
- 状态：详细设计评审基线
- 关联架构决策：D06（缓存与历史）、D07（转发适配器）、D08（配置持久化）、D11（可靠性与资源控制）
- 已确认基线：**单库 `edgelink.db`**（纯 Go `modernc.org/sqlite` + WAL 模式）；默认历史保留 **7 天 / 上限 256MB**，续传队列上限 **64MB**。

---

## 1. SQLite 单库架构与连接策略

### 1.1 运行参数（PRAGMA）

打开 `edgelink.db` 时强制执行以下初始化：

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;       -- 普通批量历史采用 NORMAL；关键事务显式处理（见 3.2）
PRAGMA busy_timeout = 5000;
PRAGMA foreign_keys = ON;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -4000;         -- 约 4MB 页缓存，严控 256MB 设备 RSS
PRAGMA wal_autocheckpoint = 1000;  -- 约 4MB 自动检查点，防止 WAL 无限膨胀
```

### 1.2 连接池与单写者串行化

为彻底消除 SQLite `SQLITE_BUSY` 竞争并最小化内存占用：
- **写连接（`writeDB`）**：`SetMaxOpenConns(1)`，所有写操作经由应用层单写入口串行化（普通历史走异步有界批量通道，关键记录走高优同步写通道）。
- **读连接（`readDB`）**：`SetMaxOpenConns(4)`，供 REST API 历史查询、配置读取、转发消费者拉取待发队列并发读取（WAL 模式下读写互不阻塞）。

---

## 2. 数据库 Schema 与索引设计

### 2.1 Schema 迁移表（`schema_migrations`）

```sql
CREATE TABLE IF NOT EXISTS schema_migrations (
    version     INTEGER PRIMARY KEY,
    name        TEXT NOT NULL,
    applied_at  INTEGER NOT NULL -- Unix ms
);
```

迁移 SQL 通过 Go `embed.FS` 内嵌在单二进制中，启动时在单个事务内按版本号顺序幂等执行。

### 2.2 配置与版本表（D08）

```sql
-- 草稿表：始终仅存 1 条当前工作草稿（id = 1）
CREATE TABLE IF NOT EXISTS config_draft (
    id              INTEGER PRIMARY KEY CHECK (id = 1),
    schema_version  INTEGER NOT NULL,
    base_revision   INTEGER NOT NULL, -- 基于哪个已发布 revision 编辑（乐观锁冲突检查）
    payload_json    TEXT NOT NULL,
    updated_at      INTEGER NOT NULL
);

-- 发布历史快照表：不可变，用于版本审计与回滚
CREATE TABLE IF NOT EXISTS config_revisions (
    revision        INTEGER PRIMARY KEY AUTOINCREMENT,
    schema_version  INTEGER NOT NULL,
    payload_json    TEXT NOT NULL,
    comment         TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL, -- 'active' | 'superseded' | 'failed'
    created_at      INTEGER NOT NULL
);
```

### 2.3 历史数据表（`point_history`）

```sql
CREATE TABLE IF NOT EXISTS point_history (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms           INTEGER NOT NULL, -- 采集时间戳（Unix ms）
    device_id       TEXT NOT NULL,
    point_id        TEXT NOT NULL,
    data_type       TEXT NOT NULL,
    value_num       REAL,             -- 数值型快速聚合/查询（bool 存 0/1）
    value_text      TEXT NOT NULL,    -- 精确字符串表示（保护 int64/uint64 无损精度与 string）
    quality         TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_history_dev_pt_ts
    ON point_history (device_id, point_id, ts_ms DESC);
CREATE INDEX IF NOT EXISTS idx_history_ts
    ON point_history (ts_ms); -- 专用于按时间窗口高效批量清理
```

### 2.4 故障事件表（`fault_events`）

```sql
CREATE TABLE IF NOT EXISTS fault_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms           INTEGER NOT NULL,
    entity_type     TEXT NOT NULL, -- 'channel' | 'device' | 'task' | 'storage' | 'forward'
    entity_id       TEXT NOT NULL,
    event_type      TEXT NOT NULL, -- 'disconnected' | 'offline' | 'recovered' | 'disk_full' | ...
    severity        TEXT NOT NULL, -- 'info' | 'warn' | 'error' | 'critical'
    message         TEXT NOT NULL,
    resolved_at     INTEGER        -- NULL 表示尚未恢复
);

CREATE INDEX IF NOT EXISTS idx_fault_ts ON fault_events (ts_ms DESC);
CREATE INDEX IF NOT EXISTS idx_fault_entity ON fault_events (entity_type, entity_id, ts_ms DESC);
```

### 2.5 控制审计表（`control_executions`）

```sql
CREATE TABLE IF NOT EXISTS control_executions (
    exec_id             TEXT PRIMARY KEY,
    idempotency_key     TEXT UNIQUE,   -- NULL 允许多个，非 NULL 全局唯一防重
    source              TEXT NOT NULL,
    device_id           TEXT NOT NULL,
    control_template_id TEXT NOT NULL,
    params_json         TEXT NOT NULL,
    status              TEXT NOT NULL, -- 'accepted'|'running'|'succeeded'|'failed'|'unknown_timeout'|'rejected'
    error_code          TEXT NOT NULL DEFAULT '',
    error_message       TEXT NOT NULL DEFAULT '',
    steps_json          TEXT NOT NULL DEFAULT '[]',
    cleanup_error       TEXT NOT NULL DEFAULT '',
    created_at          INTEGER NOT NULL,
    finished_at         INTEGER
);

CREATE INDEX IF NOT EXISTS idx_ctrl_dev_created ON control_executions (device_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ctrl_created ON control_executions (created_at DESC);
```

### 2.6 每目标独立续传队列表（`forward_queue`）

```sql
CREATE TABLE IF NOT EXISTS forward_queue (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    target_id       TEXT NOT NULL,
    msg_id          TEXT NOT NULL,    -- 幂等消息 ID，重放时保持不变
    created_at      INTEGER NOT NULL,
    payload         BLOB NOT NULL,
    payload_bytes   INTEGER NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_retry_at   INTEGER NOT NULL, -- Unix ms，支持指数退避
    last_error      TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_fwd_target_retry
    ON forward_queue (target_id, next_retry_at, id);
```

---

## 3. 写入管线、关键记录可靠性与掉电边界

### 3.1 历史异步批量写入

- 历史存储订阅 `PointBatchEvent`，按测点配置的 `history.policy`（`none`/`periodic`/`on_change`/`deadband`/`all`/`on_event`）过滤后写入有界内存批次缓冲（默认容量 `4096` 条）。
- **刷盘条件**：累积达到 `200` 条 **或** 距上次刷盘达到 `1000ms`（可配置），合并为单个 SQLite `BEGIN IMMEDIATE ... COMMIT` 事务提交。
- **正常丢失窗口说明（D06/D11）**：在 `WAL + synchronous=NORMAL` + `1000ms` 批量刷盘下，极端突然断电可能丢失最近约 **1–2 秒** 的普通历史数据。该窗口在文档与配置中明确声明，**不将 WAL 本身宣称为绝对无损**。

### 3.2 关键记录高优同步提交

以下写入绕过普通历史批次缓冲，直接进入高优写路径，并在事务提交后返回结果给调用方：
1. `config_revisions` 发布与回滚；
2. `control_executions` 的 `accepted` 落盘与最终状态（`succeeded`/`failed`/`unknown_timeout`）更新；
3. `critical` 级别 `fault_events`（如磁盘满、设备长时间离线）。

> 可选强化项（待负载验证）：若在掉电实测中需要进一步缩小关键记录丢失概率，可提供配置开关 `critical_wal_checkpoint: true`（在控制审计/配置发布后执行轻量 `PRAGMA wal_checkpoint(PASSIVE)` 或使用 `synchronous=FULL`）。

### 3.3 逻辑配额清理与磁盘满降级（D06/D11）

虽然采用单库 `edgelink.db`，但对历史与续传队列实行**独立逻辑配额管理**：
- **后台清理任务**（每 `5 分钟` 运行一次）：
  1. `point_history`：删除 `ts_ms < now - history_retention_days` 的过期行；若估算占用超过 `history_max_mb`（默认 `256MB`），按 `ts_ms ASC` 分批（每批 5000 行）裁剪最旧记录。
  2. `forward_queue`：每个 `target_id` 独立检查总条数 `<= max_items` 与 `SUM(payload_bytes) <= max_bytes`（全局总和 `<= forward_queue_max_mb`，默认 `64MB`）；超限时按 FIFO 裁剪最旧待发记录并递增 `forward_evicted_total` 指标与记录 `warn` 事件。
  3. `control_executions` / `fault_events`：默认保留最近 `30 天` 或最近 `50,000` 条。
- **磁盘空间监测与分级降级**：
  - 每 `30 秒` 检查数据目录剩余磁盘空间（`syscall.Statfs`）：
    - **预警阈值**（剩余 `< 10%` 或 `< 64MB`）：发出 `disk_low` 告警，立即触发一次历史裁剪。
    - **危急/满盘阈值**（剩余 `< 20MB` 或 SQLite 返回 `SQLITE_FULL`）：
      1. 立即暂停 `point_history` 写入（标记 `history_degraded = true`，通过健康检查与指标暴露）；
      2. 暂停新入队低优转发消息；
      3. **保护配置与审计**：若连 `control_executions` 都无法写入，控制引擎拒绝所有新的控制请求（返回 `503`），绝不静默丢失审计记录。

---

## 4. 多协议转发与断网续传契约（D07）

### 4.1 适配器架构与故障隔离

- 每个启用的 `ForwardTarget` 运行独立的 Goroutine（`TargetWorker`）：
  - **Producer 侧**：接收测点快照/变化事件或按 `interval_ms` 定时打包（可选调用指定 Lua 转换脚本格式化 payload），校验大小 `<= max_payload_bytes`（默认 `64KB`），持久化写入 `forward_queue` 表。
  - **Consumer 侧**：仅从 `forward_queue` 拉取本 `target_id` 且 `next_retry_at <= now` 的记录发送；**仅在收到目标协议明确确认（ACK）后才 `DELETE` 该记录**。
- 某目标网络中断或 Broker 宕机时，仅该 `TargetWorker` 进入指数退避（`retry_min_ms` → `retry_max_ms`）并积压自己的队列，**完全不阻塞采集调度器或其他转发目标**。
- **投递语义**：明确承诺 **At-Least-Once（至少一次）**；每条消息携带稳定 `msg_id`，重放时保持不变，由接收端按 `msg_id` 去重，不宣称端到端 Exactly-Once。

### 4.2 四类转发协议与确认语义

| 协议类型 | 确认（ACK）判定标准 | 双向控制支持 | 备注 |
|---|---|---|---|
| **MQTT**（`paho.mqtt.golang`） | `QoS 1` 时等待 `PUBACK` 成功返回才删除队列记录；`QoS 0` 明确标注为“尽力而为（无可靠确认）”，不得宣称可靠送达 | 订阅 `control_sub_topic`，解析 JSON 控制指令提交控制引擎，结果异步发布到 `control_ack_topic` | 断线自动重连并重新订阅控制主题 |
| **HTTP / HTTPS** | 收到 `2xx`（200–299）状态码即视为确认；`4xx`（除 408/429 外）视为格式错误记录告警并移出队列避免永久阻塞；`5xx`/超时按退避重试 | 可选支持从 HTTP 响应体中解析下行控制指令列表（或由上层直接调 REST API） | 使用标准库 `net/http.Client`，支持自定义 Header 与超时 |
| **TCP 自定义报文** | 支持两种配置模式：① `ack_mode: "match"`（在超时内读到匹配期望字节/正则/长度的应答帧才删除队列）；② `ack_mode: "none"`（写出即删，明确标注无应用层可靠确认） | 当连接上收到符合约定格式的下行控制帧时，交由 Lua 转换脚本解析为控制请求提交控制引擎 | 独立长连接维护与断线重连 |
| **UDP 自定义报文** | 同 TCP 支持 `ack_mode: "match"` 或 `"none"`；`none` 模式下明确无送达保证 | 可选监听对端回包交 Lua 解析 | 单包大小限制建议 `<= 1400` 字节避免 IP 分片 |

### 4.3 默认 JSON 上报格式（`json_default`）

```json
{
  "msg_id": "01J...",
  "node_id": "gw-edge-01",
  "ts_ms": 1796047200000,
  "points": [
    {
      "device_id": "dev_meter_01",
      "point_id": "pt_voltage_a",
      "value": 220.5,
      "value_str": "220.5",
      "quality": "good",
      "sampled_at": 1796047199800
    }
  ]
}
```
