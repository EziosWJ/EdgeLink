# EdgeLink 规则引擎、Lua 脚本与控制引擎契约（Rules & Control Contract）

- 文档版本：v0.1
- 状态：详细设计评审基线
- 关联架构决策：D04（规则引擎与 Lua）、D05（控制引擎）、D09（数据质量与控制门禁）

---

## 1. 基础 JSON 规则引擎（D04）

基础规则引擎消费规则专用的非合并 `PointBatchEvent` 流，零脚本依赖即可覆盖常见工业逻辑。

### 1.1 条件表达式 AST

支持嵌套逻辑组合与常见比较/边沿算子：

```json
{
  "op": "and",
  "children": [
    { "op": "eq", "point": "pt_fault_flag", "value": true },
    { "op": "gt", "point": "pt_voltage_a", "value": 240 }
  ]
}
```

| 算子 `op` | 参数 | 语义说明 |
|---|---|---|
| `and` / `or` / `not` | `children`（数组或单节点） | 短路布尔组合 |
| `eq` / `ne` / `gt` / `gte` / `lt` / `lte` | `point`, `value` | 数值/布尔/字符串比较；默认要求 `point.Quality == "good"`，否则条件求值为 `false`（可配置 `allow_non_good: true` 显式放开） |
| `changed` | `point` | 仅当本次 `PointBatchEvent` 中该点工程值与上次有效值不同时为 `true` |
| `rising_edge` | `point`（bool 或数值） | 前值为 `false`/`0` 且当前值为 `true`/`!=0` 时触发一次 |
| `falling_edge` | `point`（bool 或数值） | 前值为 `true`/`!=0` 且当前值为 `false`/`0` 时触发一次 |
| `quality_is` | `point`, `value` | 检查测点质量是否等于指定状态（用于故障告警规则） |

### 1.2 四类基础规则动作

| `rule.type` | 典型场景 | 行为定义 |
|---|---|---|
| `conditional_task` | **A=1 时采集 A1–A10，A=0 时暂停** | 维护规则上次布尔状态 `prev_matched`：`false→true` 时调用 `scheduler.SetTaskEnabled(dev, task, true)`；`true→false` 时调用 `SetTaskEnabled(..., false)` 并由 `point.Store` 将该任务下属测点质量置为 `paused`（保留 `LastGoodValue` 与 `LastGoodAt`） |
| `event_task` | 边沿触发单次读取 | 条件在本次事件求值为 `true` 时调用 `scheduler.TriggerTask(dev, task)` 提交一次 `PriorityEvent` 采集任务 |
| `set_virtual_point` | 衍生告警/状态位 | 条件匹配时更新指定虚拟测点的值（仅允许写虚拟点） |
| `trigger_control` | 自动联动控制 | 条件匹配时向控制引擎提交指定 `control_template_id` 与参数；强制附带最小冷却间隔 `cooldown_ms`（默认 ≥ `1000ms`），防止规则震荡反复下发写指令 |

---

## 2. 内置 Lua 脚本运行时（D04）

采用纯 Go 的 `github.com/yuin/gopher-lua`，作为核心服务独立的设备逻辑运行环境（与 GoDesk 的 Lua 插件完全独立）。

### 2.1 脚本触发方式与隔离

- **触发方式**：
  - `on_point_change`：监听指定测点（列表）变化时异步入队触发。
  - `on_interval`：按周期定时器触发（最小间隔 `500ms`）。
  - `on_control`：作为复杂控制的编排脚本，被控制引擎显式调用。
- **状态隔离**：每个脚本实例拥有独立的 `lua.LState`（以及独立的键值持久/内存状态命名空间 `state`），禁用标准库中的 `io`、`os`、`package`、`debug`、`dofile`、`loadfile`；仅开放安全的 `base`（去掉 `dofile`/`loadfile`/`load`）、`string`、`table`、`math`、`bit32` 子集。
- **严禁绕过调度**：Lua 无法直接访问串口、TCP/UDP、系统进程或文件系统。

### 2.2 标准 Lua API 契约

| API 签名 | 返回值 | 说明与约束 |
|---|---|---|
| `point.get(point_ref)` | `{ value, raw, quality, sampled_at, last_good_value, last_good_at }` 或 `nil` | `point_ref` 可为本设备 `pt_id` 或全局 `dev_id.pt_id`；读取并发安全缓存快照 |
| `point.set(vpoint_ref, value)` | `ok, err` | **仅允许写虚拟测点**；写物理测点直接返回错误 |
| `task.trigger(task_id [, device_id])` | `ok, err` | 异步向调度器提交一次性 `PriorityEvent` 采集任务，**不阻塞等待结果** |
| `task.enable(task_id, enabled [, device_id])` | `ok, err` | 启停条件采集任务（与 `conditional_task` 语义一致） |
| `control.execute(ctrl_id, params [, opts])` | `exec_id, err` | 异步提交控制请求至控制引擎（携带 `source = "lua:" .. script_id`），走完整前置校验与审计；可选 `opts.idempotency_key` |
| `state.get(key)` / `state.set(key, val)` | `val` / `ok, err` | 脚本私有内存状态（限制总键数 ≤ `256`，单值 ≤ `4KB`） |
| `log.info(msg [, fields])` / `log.warn(...)` | 无 | 写入核心结构化日志（自动附带 `script_id`，受速率限制） |

> **关键约束**：`task.trigger` 与 `control.execute` 均为**异步提交**，严禁脚本在回调中同步阻塞等待自身触发的采集或控制完成，避免死锁或卡死事件管线。

### 2.3 安全限制与防洪泛（诚实边界）

| 限制维度 | 首版默认值 | 实现机制 |
|---|---|---|
| 单次执行超时 | `200ms`（可配上限 `2000ms`） | `L.SetContext(ctxWithTimeout)`，在 VM 指令循环检查取消，可强杀 `while true do end` 死循环 |
| 调用栈深度 | `64` | `lua.Options{CallStackSize: 64, RegistryMaxSize: 4096}` |
| 待执行队列上限 | 每脚本 `32` | 有界队列；队列满时丢弃新事件并递增 `script_dropped_total` 指标，防止触发洪泛 |
| 触发频率限制 | 默认 `10 次/秒` | 令牌桶限流；超限丢弃并记录告警 |
| 防止递归自触发 | 强制禁止 | 脚本通过 `point.set` 修改的虚拟点若又订阅了自身脚本，运行时按调用链 `origin_script_id` 阻断递归环 |
| **内存隔离说明** | **软约束（非硬隔离）** | `gopher-lua` 运行于 Go 堆上，Go 运行时无法对单个 `LState` 施加 OS 级硬内存上限。首版通过限制 `RegistryMaxSize`、限制 `state` 大小、单次执行超时及禁止大字符串拼接（校验参数长度）降低 OOM 风险；**不将此描述为硬内存隔离**（符合 D04 诚实原则） |

---

## 3. 控制引擎契约（D05）

所有下行写操作（无论来自 REST API、MQTT/HTTP 双向控制、规则、Lua 还是 Modbus 从站写寄存器）必须统一进入 `internal/control` 引擎。

### 3.1 控制请求与幂等性

```go
type ExecuteRequest struct {
    IdempotencyKey    string         // 可选但强烈建议；由调用方提供或 API 层生成
    Source            string         // "api" | "mqtt:fwd_id" | "modbus_slave" | "rule:rule_id" | "lua:scr_id"
    DeviceID          string
    ControlTemplateID string
    Params            map[string]any
}
```

- **持久化幂等键**：在 `edgelink.db` 的 `control_executions` 表中对 `(idempotency_key)` 建立唯一索引（非空时生效）。重复提交相同 `idempotency_key` 时，**直接返回已有执行记录与当前状态**，绝不重复下发 Modbus 写指令。
- **审计优先（D06）**：控制请求在受理并下发前，必须先将 `accepted` 审计记录**同步落盘**至 `edgelink.db`。若 SQLite 因磁盘满或 IO 故障无法写入审计记录，控制引擎**直接拒绝该控制请求**（返回 `503 StorageUnavailable`），确保无“黑盒写设备”行为。

### 3.2 前置校验（受理门禁）

受理前按顺序校验，任一项失败即直接拒绝（状态记为 `rejected`，不占用通道事务）：
1. **模板与参数校验**：`device_id`、`control_template_id` 存在；必填参数齐全；数值类型与 `[min, max]` 范围合法。
2. **设备在线校验**：目标设备状态不为 `Offline`，所属通道未断开。
3. **前置条件校验**：遍历 `preconditions` 读取 `point.Store`；默认 `require_good_quality = true`，若任一依赖测点处于 `bad_comm` / `invalid` / `stale` / `paused` / `init`，**一律拒绝控制**。
4. **设备级序列互斥**：同一 `device_id` 同一时刻只允许 **1 个** `running` 态控制序列；若已有控制正在执行，新请求直接返回 `409 ControlBusy`（Modbus 从站返回异常码 `0x06`）。

### 3.3 多步骤执行与通道并发语义

- **步骤类型**：
  1. `modbus_write`：向调度器提交 `PriorityControl` 写事务（`NoRetry = true`，支持 `0x05`/`0x06`/`0x0F`/`0x10`）。
  2. `delay`：非阻塞定时器等待 `delay_ms`（可被服务关闭上下文取消）。
  3. `read_back`：向调度器提交 `PriorityControl` 读事务（`0x01`/`0x02`/`0x03`/`0x04`），解码并与 `expected_expr` 比对，支持配置 `confirm_retries`（仅读回确认允许有限次轮询，默认 `0` 次即一次读回，或在 `confirm_window_ms` 内间隔读回）。
  4. `check_point`：检查实时缓存中的测点条件。
- **步骤间调度语义**：控制引擎仅施加**设备级互斥**，不锁死整条 RS485 总线。在 `delay` 等待期间或步骤间隙，同一总线上的**其他设备**可正常被调度器采集；同设备的普通采集仍可按防饥饿配额穿插，但不会并发执行第二个控制序列。
- **失败终止与显式清理**：
  - 任意步骤明确失败（如参数错、从站返回 Modbus 异常码、读回值不匹配）时，立即中止后续主步骤。
  - 若模板定义了 `cleanup_steps`，按序执行清理步骤，并将每步结果写入审计日志。若清理步骤本身失败或超时，标记主状态为 `failed`（或 `unknown_timeout`）并在 `cleanup_error` 字段明确记录，绝不掩盖清理失败。

### 3.4 控制状态机与“超时结果未知”语义

```mermaid
stateDiagram-v2
  [*] --> Rejected: 前置校验失败/设备忙/审计落盘失败
  [*] --> Accepted: 校验通过且审计已落盘
  Accepted --> Running: 开始执行步骤 1
  Running --> Succeeded: 全部步骤成功（含读回确认）
  Running --> Failed: 收到明确异常码 / 读回不匹配 / 前置中断
  Running --> UnknownTimeout: modbus_write 发送后超时或链路断开（可能已到达设备）
```

- **核心原则（D05）**：
  - 收到写响应仅代表“从站已应答”，若模板未配置 `read_back`，语义为 `succeeded (write_acked)`；配置了 `read_back` 则以读回比对为准。
  - **`UnknownTimeout` 严禁自动重试**：一旦 `modbus_write` 字节已经写出到串口/Socket，随后等待应答超时或连接断开，设备可能已经执行了物理动作。此时必须将步骤与整体控制标记为 `unknown_timeout`，**禁止自动重发**，并立即同步更新审计记录，交由人工或上层系统确认。
  - 设备本地硬件安全联锁永远高于网关软件控制，网关不替代物理急停/互锁。

### 3.5 控制审计记录结构

每次控制执行（含 `rejected` 外的全部生命周期，以及可配记录 `rejected`）落盘字段：
- `exec_id`（UUID/ULID）、`idempotency_key`、`source`、`device_id`、`control_template_id`
- `params_json`、`status`、`error_code`、`error_message`
- `steps_json`（数组：每步 `step_id`, `type`, `status`, `started_at`, `finished_at`, `raw_tx_hex`, `raw_rx_hex`, `error`）
- `cleanup_error`、`created_at`、`finished_at`

### 3.6 寄存器查询

控制模板可按顺序执行 `modbus_write`、`delay` 和 `modbus_read`，设备互斥覆盖整个执行。用 `show_as_query: true` 声明工作台入口。可用参数的 `label`、`default`、`min` 和 `max` 配置表单。调用者随执行请求提交实际参数值。

`modbus_read` 使用功能码 3 或 4。`address` 是起始寄存器，`quantity` 是寄存器数，`read_fields` 使用测点的地址、数据类型和解码属性。`read_fields` 中的字段必须全部解码成功，才将本次查询标记为成功。执行详情的 `steps[].read_fields` 保存字段 ID、名称、原始值、工程值、单位、枚举标签及字段错误。每次读尝试独立记录，成功尝试的 `finished_at` 可作为采样时间。

默认读取一次。`timeout_ms` 配置单次报文超时，`read_retries` 配置额外的超时重试次数，启用时需配置正数 `read_window_ms` 作为读取总预算。Modbus 异常响应及解码错误直接结束读取。写操作结果不确定时，以 `unknown_timeout` 结束整个执行。

[馈电保护器 IIIA 示例](../../examples/feeder-iiia-config.json) 是可导入的独立配置包。接线前先核对串口设备路径和从站地址。若要部署到现有配置，先合并模板、通道和设备实例，再导入合并后的配置包。示例只开放索引 `0`。投用前在实机测定写入应答后的刷新等待，确认历史索引范围和无记录响应后再扩展模板。
