# EdgeLink REST API 与 Modbus 从站契约（API & Slave Contract）

- 文档版本：v0.1
- 状态：详细设计评审基线
- 关联架构决策：D07（REST API 与 Modbus 从站）、D08（配置草稿/发布/回滚）、D10（诊断订阅与手动报文）、D13（GoDesk 独立集成）
- 已确认基线：
  - **首版安全边界**：默认仅绑定 `127.0.0.1:8080`，**首版无鉴权、无 Token 开关**（精简先跑通）；所有远程访问与鉴权机制留待 v1.0 之后或由外部反向代理承担。
  - **Modbus 从站**：首版仅实现 **Modbus TCP Server**；写寄存器触发控制模板采用 **异步受理 + 状态寄存器回读** 语义。

---

## 1. REST API 通用约定

- **实现方式**：Go 1.22+ 标准库 `net/http` (`http.ServeMux` 支持 `METHOD /path/{param}`)，零第三方 Web 框架依赖。
- **版本前缀**：所有业务接口统一挂载在 `/api/v1`。
- **内容格式**：请求与响应统一 `application/json; charset=utf-8`（SSE 流为 `text/event-stream`）。
- **64 位整型保护**：测点值响应同时返回 `value`（JSON 原生类型，适合 JS/Web 展示）与 `value_str`（精确十进制字符串，保证 `int64`/`uint64` 无精度损失）。

### 1.1 统一错误模型

所有非 `2xx` 响应返回统一 JSON 结构：

```json
{
  "error": {
    "code": "CONFIG_VALIDATION_FAILED",
    "message": "配置校验失败，发现 2 处错误",
    "details": [
      { "path": "devices[0].slave_id", "message": "slave_id 必须在 1..247 范围内" }
    ]
  }
}
```

常用 HTTP 状态码与错误码映射：
- `400 Bad Request`：`INVALID_ARGUMENT`、`CONFIG_VALIDATION_FAILED`
- `404 Not Found`：`NOT_FOUND`
- `409 Conflict`：`REVISION_CONFLICT`（草稿基于过期版本）、`CONTROL_BUSY`（同设备已有在途控制）、`PUBLISH_BLOCKED_BY_CONTROL`
- `503 Service Unavailable`：`STORAGE_UNAVAILABLE`（磁盘满/审计无法落盘，拒绝控制）、`DEVICE_OFFLINE`
- `500 Internal Server Error`：`INTERNAL_ERROR`

### 1.2 分页约定

列表与历史查询统一采用 `limit`（默认 `100`，最大 `1000`）+ 游标 `cursor`（或时间范围 `start_ms` / `end_ms`）：

```json
{
  "items": [],
  "next_cursor": "10482",
  "has_more": true
}
```

---

## 2. REST API 端点总览

### 2.1 系统健康与运行指标

| Method & Path | 用途 |
|---|---|
| `GET /api/v1/health` | 存活与就绪检查（返回 `status: "ok"|"degraded"`, `version`, `active_revision`, `uptime_sec`, `storage_degraded`） |
| `GET /api/v1/metrics` | 运行态轻量 JSON 指标（RSS MB、Goroutine 数、磁盘剩余 MB、各通道吞吐/超时/CRC 错误率、事件丢弃数、转发积压条数） |

### 2.2 实时测点与历史/故障查询

| Method & Path | 用途 |
|---|---|
| `GET /api/v1/points` | 查询当前实时测点快照（支持 `?device_id=&quality=` 过滤） |
| `GET /api/v1/points/{device_id}/{point_id}` | 查询单个测点最新值、原始值、质量、最后有效值与时间 |
| `GET /api/v1/history` | 查询历史数据（`?device_id=&point_id=&start_ms=&end_ms=&limit=&cursor=`） |
| `GET /api/v1/faults` | 查询故障与恢复记录（`?entity_type=&entity_id=&unresolved_only=true&limit=&cursor=`） |
| `GET /api/v1/devices/status` | 查询所有通道与设备的在线状态、连续失败次数、最后成功时间 |

### 2.3 控制执行与审计

| Method & Path | 用途 |
|---|---|
| `POST /api/v1/controls/execute` | 提交控制模板执行（Body 含 `device_id`, `control_template_id`, `params`, 可选 `idempotency_key`）；前置校验通过且审计落盘后返回 `202 Accepted` 及 `exec_id` |
| `GET /api/v1/controls/{exec_id}` | 查询单次控制执行状态及每步明细（`accepted`/`running`/`succeeded`/`failed`/`unknown_timeout`） |
| `GET /api/v1/controls` | 分页查询控制审计记录（支持 `?device_id=&status=&limit=&cursor=`） |

### 2.4 配置草稿、校验、差异、发布与回滚（D08）

| Method & Path | 用途 |
|---|---|
| `GET /api/v1/config/active` | 获取当前运行态配置快照与 `revision` |
| `GET /api/v1/config/draft` | 获取当前草稿与 `base_revision` |
| `PUT /api/v1/config/draft` | 保存草稿（需携带 `base_revision`，若与当前 active 不一致返回 `409 REVISION_CONFLICT`） |
| `POST /api/v1/config/draft/validate` | 对当前草稿执行全量静态校验（返回 `valid: bool` + `errors[]` + `warnings[]`） |
| `POST /api/v1/config/draft/diff` | 计算草稿相对当前运行态的变更计划（列出受影响的通道、转发目标、规则、从站映射） |
| `POST /api/v1/config/publish` | 执行统一发布：校验 → 写 `config_revisions` → 通道/目标级局部热更新 → 确认生效；返回新 `revision` 及 `apply_summary` |
| `GET /api/v1/config/revisions` | 查询历史发布版本列表 |
| `GET /api/v1/config/revisions/{revision}` | 读取单个历史版本及其完整 `payload`（只读，用于版本快照与差异查看） |
| `POST /api/v1/config/rollback/{revision}` | 回滚到指定历史 `revision`（生成一条新的递增 `revision` 记录，配置回滚不回滚历史数据） |
| `GET /api/v1/config/export` | 导出完整配置 JSON（支持 `?redact_secrets=true`，默认 `true`） |
| `POST /api/v1/config/import` | 导入配置 JSON 至草稿（不直接生效，需走校验与发布） |

**发布失败与在途控制处理规则（D08）**：
1. 若待重启的通道存在在途控制序列，发布器等待最多 `3s` 排空；超时仍未结束则返回 `409 PUBLISH_BLOCKED_BY_CONTROL`，不强杀在途控制。
2. 局部热更新过程中若新通道初始化失败（例如串口设备不存在），立即将受影响通道恢复为上一运行版本配置，并将该次 `config_revisions` 标记为 `failed`，**绝不假设任何设备物理动作可回滚**。
3. 进程异常重启时，总是加载 `config_revisions` 中最新一条 `status = 'active'` 的版本。

### 2.5 调试与报文诊断（D10）

| Method & Path | 用途 |
|---|---|
| `GET /api/v1/diagnostics/frames` | 查询内存环形缓冲中的最近原始报文（支持 `?channel_id=&device_id=&result=&limit=`） |
| `GET /api/v1/diagnostics/frames/stream` | **SSE 实时报文订阅**（`text/event-stream`，按 `channel_id`/`device_id` 过滤；慢客户端丢弃旧帧不阻塞采集） |
| `POST /api/v1/diagnostics/manual-tx` | 通过通道调度器发送单次手动 Modbus 请求（禁止 `slave_id=0`；写功能码强制记录审计且 `NoRetry=true`） |
| `POST /api/v1/diagnostics/capture/start` | 开启按需磁盘抓包（强制指定 `max_duration_sec <= 300`, `max_size_mb <= 10`） |
| `POST /api/v1/diagnostics/capture/stop` | 停止磁盘抓包 |

---

## 3. OpenAPI 3.1 精简草案

```yaml
openapi: 3.1.0
info:
  title: EdgeLink Local Management API
  version: 0.1.0
  description: EdgeLink 单二进制工业网关本地管理与诊断 API（首版仅监听 127.0.0.1，无鉴权）。
servers:
  - url: http://127.0.0.1:8080/api/v1
paths:
  /health:
    get:
      summary: 服务健康检查
      responses:
        '200':
          description: OK
  /points:
    get:
      summary: 获取实时测点快照
      parameters:
        - name: device_id
          in: query
          schema: { type: string }
        - name: quality
          in: query
          schema: { type: string, enum: [init, good, bad_comm, invalid, stale, paused] }
      responses:
        '200':
          description: 实时测点列表
  /controls/execute:
    post:
      summary: 异步提交控制模板执行
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              required: [device_id, control_template_id]
              properties:
                idempotency_key: { type: string }
                device_id: { type: string }
                control_template_id: { type: string }
                params: { type: object, additionalProperties: true }
      responses:
        '202':
          description: 控制已受理并落盘审计
        '400':
          description: 参数或前置条件校验失败
        '409':
          description: 目标设备已有在途控制
        '503':
          description: 审计存储不可用或设备离线
  /controls/{exec_id}:
    get:
      summary: 查询控制执行状态与步骤审计
      parameters:
        - name: exec_id
          in: path
          required: true
          schema: { type: string }
      responses:
        '200':
          description: 控制执行详情
  /config/draft:
    get:
      summary: 读取配置草稿
      responses: { '200': { description: OK } }
    put:
      summary: 更新配置草稿（乐观锁 base_revision）
      responses:
        '200': { description: Saved }
        '409': { description: Revision conflict }
  /config/revisions/{revision}:
    get:
      summary: 读取单个历史版本及其配置快照
      responses: { '200': { description: OK }, '404': { description: Not found } }
  /config/publish:
    post:
      summary: 校验并局部热更新发布当前草稿
      responses:
        '200': { description: Published }
        '400': { description: Validation failed }
        '409': { description: Blocked by in-flight control }
  /diagnostics/frames/stream:
    get:
      summary: SSE 实时原始报文流
      responses:
        '200':
          description: text/event-stream
```

---

## 4. Modbus 从站契约（D07）

### 4.1 首版传输范围与地址空间

- **传输模式**：首版仅实现 **Modbus TCP Server**（默认监听配置地址，例如 `0.0.0.0:5020`，复用自主实现的 `internal/modbus` MBAP 与 PDU 编解码器）。RTU Slave 留待后续版本按需扩展。
- **支持功能码**：
  - 读：`0x01`（Coil）、`0x02`（Discrete Input）、`0x03`（Holding Register）、`0x04`（Input Register）。
  - 写：`0x05`（Write Single Coil）、`0x06`（Write Single Register）、`0x0F`（Write Multiple Coils）、`0x10`（Write Multiple Registers）。
- **数据来源**：所有读请求直接从 `point.Store` 读取实时快照并按映射配置的 `data_type` / `byte_order` / `scale` 编码；**绝不触发同步现场总线读取**，避免外部主站高频轮询拖垮 RS485 采集。
- **质量状态暴露**：在从站映射上配置可选的 `quality_register`（0–65535），通过功能码 `0x04` 读取该映射的 `source_point` 质量。此地址占一个只读输入寄存器，与已有输入映射及控制状态寄存器互斥。质量编码为 `uint16`。
  - `0 = good`、`1 = init`、`2 = bad_comm`、`3 = invalid`、`4 = stale`、`5 = paused`。

### 4.2 写寄存器触发控制的异步受理语义

当外部 Modbus 主站写入映射了 `control_binding` 的寄存器/线圈时：
1. **禁止篡改真实缓存**：从站**绝不**直接修改 `point.Store` 中的物理测点值。
2. **解码参数并调用控制引擎**：将写入寄存器值解码为 `control_binding.param_name`，以 `source = "modbus_slave"` 提交至 `control.Engine.Execute()`。
3. **异步受理即时响应**：
   - 若控制引擎完成前置校验且审计成功落盘（进入 `accepted`），从站**立即返回标准 Modbus 正常写响应**，并将关联的 `status_register` 置为 `1 (Running/Accepted)`。
   - 若前置校验失败或拒绝，从站立即返回对应的标准 Modbus 异常码：

| 场景 | 返回 Modbus 异常码 | 说明 |
|---|---|---|
| 地址未映射或只读映射被写入 | `0x02`（Illegal Data Address） | 非法地址/权限不足 |
| 参数越界或前置条件不满足 | `0x03`（Illegal Data Value） | 非法数据值 |
| 审计落盘失败或内部错误 | `0x04`（Slave Device Failure） | 从站故障 |
| 目标设备已有在途控制 | `0x06`（Slave Device Busy） | 设备忙 |
| 目标设备离线或通道断开 | `0x0B`（Gateway Target Device Failed to Respond） | 目标不可达 |

4. **执行结果状态寄存器回读**：
   - 每个 `control_binding` 可绑定一个 `status_register`（Holding/Input Register，默认从 `status_base_address` 分配），主站通过 `0x03`/`0x04` 读取异步执行结果：
     - `0` = Idle（从未执行）
     - `1` = Accepted / Running（执行中）
     - `2` = Succeeded（成功）
     - `3` = Failed（明确失败）
     - `4` = UnknownTimeout（写后超时结果未知）

---

## 5. 本地与远程部署安全边界说明

- **首版（v0.1–v1.0）定位**：EdgeLink HTTP API 默认且推荐仅绑定 `127.0.0.1`，供同机 GoDesk 插件或本地 CLI 调用，零鉴权开销，快速跑通核心功能。
- **未来扩展边界**：若需跨网络远程访问管理 API，当前建议通过同机 Nginx/Caddy 反向代理叠加 TLS 与认证；代码结构在 `internal/api` 预留 `http.Handler` Middleware 挂载点，v1.0 之后可无侵入增加 Bearer Token 或 mTLS。
- **Modbus 网络边界**：Modbus TCP 从站无内置认证，部署时应置于可信工控内网或通过防火墙限制允许访问的源 IP。
