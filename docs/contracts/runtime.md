# EdgeLink 运行时通信与调度契约（Runtime Contract）

- 文档版本：v0.1
- 状态：详细设计评审基线
- 关联架构决策：D01（协议与传输）、D03（测点快照）、D09（故障与数据质量）、D10（报文诊断）、D12（内部架构与事件总线）

---

## 1. 模块分层与职责边界

运行时通信严格拆分为四层，上层不直接触碰字节流或串口/Socket 句柄：

```mermaid
flowchart LR
  SCHED["scheduler (通道调度器)"] --> TXN["modbus.Transaction (事务与校验)"]
  TXN --> CODEC["modbus.Codec (PDU/ADU 编解码)"]
  TXN --> TRANS["transport.Conn (串口/TCP/UDP)"]
  TXN -.原始帧旁路.-> DIAG["diagnostics.RingBuffer"]
  SCHED --> CACHE["point.Store (并发安全快照)"]
  CACHE --> BUS["event.Bus (有界内部事件总线)"]
```

- **transport**：负责物理链路生命周期（打开、重连、超时读写、清缓冲区、UDP 来源过滤），不感知 Modbus 语义。
- **codec**：纯函数式 Modbus PDU 与 4 种 ADU（RTU / TCP MBAP / RTU over TCP / RTU over UDP）编解码与 CRC-16/MBAP 校验，无 IO、易于单元测试与 Fuzz 测试。
- **transaction**：负责单次请求-响应事务执行、帧完整性读取（解决 TCP 粘拆包与 RTU 帧定界）、请求与响应匹配校验、耗时统计与原始报文上报。
- **scheduler**：每通道一个独立 Goroutine（Channel Worker）独占连接，串行执行所有采集、控制、手动报文与离线探测事务；负责优先级仲裁、防饥饿、固定通信间隔与设备健康状态机。

---

## 2. 核心 Go Interface 定义

### 2.1 `internal/transport`

```go
package transport

import (
    "context"
    "time"
)

type Mode string

const (
    ModeRTU        Mode = "rtu"
    ModeTCP        Mode = "tcp"
    ModeRTUOverTCP Mode = "rtu_over_tcp"
    ModeRTUOverUDP Mode = "rtu_over_udp"
)

// Conn 表示一条通道独占的底层收发连接。非并发安全，由单 Channel Worker 独占调用。
type Conn interface {
    Open(ctx context.Context) error
    Close() error
    IsOpen() bool
    // FlushInput 在发起新请求前清空残留的迟到/噪声字节（对 RTU / RTU-over-TCP / RTU-over-UDP 至关重要）。
    FlushInput() error
    // Write 发送完整 ADU 字节。
    Write(ctx context.Context, frame []byte, timeout time.Duration) error
    // Read 从链路读取可用字节，遵守绝对截止时间 deadline。
    Read(buf []byte, deadline time.Time) (int, error)
    // Mode 返回传输模式。
    Mode() Mode
}
```

### 2.2 `internal/modbus`

支持的功能码（16 进制）：`0x01`、`0x02`、`0x03`、`0x04`、`0x05`、`0x06`、`0x0F`、`0x10`。

```go
package modbus

type FunctionCode uint8

const (
    FCReadCoils              FunctionCode = 0x01
    FCReadDiscreteInputs     FunctionCode = 0x02
    FCReadHoldingRegisters   FunctionCode = 0x03
    FCReadInputRegisters     FunctionCode = 0x04
    FCWriteSingleCoil        FunctionCode = 0x05
    FCWriteSingleRegister    FunctionCode = 0x06
    FCWriteMultipleCoils     FunctionCode = 0x0F
    FCWriteMultipleRegisters FunctionCode = 0x10
)

type Request struct {
    SlaveID  uint8        // 1..247（首版禁止 0 广播写）
    Function FunctionCode
    Address  uint16       // 0-based 偏移
    Quantity uint16       // 读/写数量
    Data     []byte       // 写数据负载（0x05/0x06 为 2 字节；0x0F/0x10 为打包字节）
}

type Response struct {
    SlaveID       uint8
    Function      FunctionCode
    ExceptionCode uint8  // 非 0 表示从站返回异常（Function | 0x80）
    Data          []byte // 读数据或写回显载荷
}

// TransactionResult 包含解码结果与诊断元信息。
type TransactionResult struct {
    Response Response
    RawTX    []byte
    RawRX    []byte
    Duration time.Duration
    Err      error
}
```

### 2.3 `internal/scheduler`

```go
package scheduler

type Priority uint8

const (
    PriorityControl Priority = 1 // 最高：控制写入与读回确认
    PriorityManual  Priority = 2 // 调试手动报文
    PriorityEvent   Priority = 3 // 边沿事件触发采集
    PriorityNormal  Priority = 4 // 普通周期与条件采集
    PriorityProbe   Priority = 5 // 离线设备降频探测
)

type JobKind string

const (
    JobPoll    JobKind = "poll"
    JobControl JobKind = "control"
    JobManual  JobKind = "manual"
    JobProbe   JobKind = "probe"
)

// SubmitRequest 用于控制引擎、规则引擎、调试 API 向指定通道提交一次性事务。
type SubmitRequest struct {
    ChannelID string
    DeviceID  string
    TaskID    string
    Kind      JobKind
    Priority  Priority
    Request   modbus.Request
    Timeout   time.Duration
    NoRetry   bool // 控制与手动写强制为 true
    ResultCh  chan<- modbus.TransactionResult // 容量为 1，发送方不阻塞
}

type Manager interface {
    Submit(ctx context.Context, req SubmitRequest) error
    TriggerTask(ctx context.Context, deviceID, taskID string) error
    SetTaskEnabled(deviceID, taskID string, enabled bool) error
    ChannelStats(channelID string) (ChannelMetrics, bool)
}
```

---

## 3. 四种传输模式的分帧、校验与边界处理

| 模式 | ADU 结构 | 帧定界（粘包/拆包处理） | 事务关联校验 | 特殊防护与限制 |
|---|---|---|---|---|
| **RTU**（串口） | `[SlaveID:1][PDU:N][CRC16-LE:2]` | 先读 2 字节（SlaveID + FC），判断是否为异常响应（`FC & 0x80 != 0`，固定总长 5 字节）；否则按功能码推导期望总长度（01/02/03/04 读第 3 字节 `ByteCount`，总长 `3+ByteCount+2`；05/06/0F/10 固定 8 字节），循环读满期望字节直到超时 | `SlaveID` 一致 + `FC` 一致（或异常位） + CRC16 通过 + 长度匹配 + 写操作回显地址/值校验 | 发请求前 `FlushInput()` 清空总线噪声；帧间静默由 `inter_tx_gap_ms` 保证；禁止并发在途请求 |
| **TCP**（标准 MBAP） | `[TxID:2][ProtoID:2=0][Len:2][UnitID:1][PDU:N]` | 严格读满 6 字节 MBAP 头 → 校验 `ProtoID == 0` 且 `Len` 在 `[2, 254]` → 再精确读满 `Len` 字节（彻底避免 TCP 粘包与半包）；若流损坏立即关闭重连 | `TxID`（单调递增 uint16）+ `ProtoID == 0` + `UnitID == SlaveID` + `FC` + 长度 | 虽协议支持流水线，但首版每通道仍串行单在途事务，降低设备兼容风险 |
| **RTU over TCP**（串口服务器透传） | 同 RTU（无 MBAP，带 CRC16） | 同 RTU 长度推导循环读取；因 TCP 流可能残留上一次超时后的迟到字节，若首字节不匹配当前 `SlaveID` 或 CRC 失败，则在剩余超时窗口内丢弃错位字节或触发重连 | 同 RTU（`SlaveID` + `FC` + CRC16） | 严格禁止并发在途请求；发包前非阻塞排空 Socket 读缓冲 |
| **RTU over UDP**（UDP 透传） | 同 RTU（单 UDP Datagram 承载一帧） | 每次 `ReadFromUDP` 读取完整数据报 | 校验远端 `IP:Port` 与通道配置一致（`strict_udp_source`）+ `SlaveID` + `FC` + CRC16 | **已知限制（D01）**：UDP 无事务 ID，若上一笔超时后收到同从站同功能码同长度的迟到响应，协议层无法 100% 消歧。防护措施：① 发包前排空 Socket 缓冲；② 严格串行 + `inter_tx_gap_ms`；③ 控制写超时标记 `unknown_timeout` 绝不盲目重发 |

### 3.1 广播写语义（首版已确认）

- 首版**禁止** `slave_id == 0` 广播写（配置校验与手动报文 API 均拒绝）。
- 所有通道模式的合法从站地址统一限定为 `1..247`。

---

## 4. 通道调度器（Scheduler）规则

1. **物理通道串行，通道间并发**：每个启用的 `Channel` 启动 1 个独立 Worker Goroutine；单通道同一时刻最多 1 个在途 Modbus 事务，绝不重叠。
2. **固定事务间隔（Inter-TX Gap）**：无论上一笔事务成功、异常还是超时，完成后都必须等待 `inter_tx_gap_ms`（默认 `100ms`，可配）再发起下一笔请求；支持被 `ctx.Done()` 立即打断以实现优雅退出。
3. **优先级与防饥饿（Fair Scheduling）**：
   - 通道内部维护按 `Priority` 分级的有界队列（默认总容量 `256`；队列满时，普通/事件任务丢弃并记指标，控制任务返回 `ErrQueueFull` 给调用方，绝不静默吞掉）。
   - **防饥饿配额**：连续执行最多 **3 次** 高优先级任务（`Control` / `Manual` / `Event`）后，若存在到期普通周期任务，强制插入执行 **1 次** 普通周期任务，避免持续控制或脚本洪泛导致采集饥饿。
4. **超时与重试**：
   - 普通读任务失败（超时、CRC 错、IO 错）时，最多按 `read_retries`（默认 `1`）重试；Modbus 从站返回的合法协议异常码（如 `0x02 非法地址`）**不重试**。
   - 控制写任务（`NoRetry = true`）与手动写报文**绝不自动重试**。
5. **在途控制不可中断**：高优先级控制任务只能排队插队到下一笔事务，绝不中断当前正在进行的串口/TCP 事务。

---

## 5. 设备健康状态机与测点质量模型（D09）

### 5.1 设备健康状态机

```mermaid
stateDiagram-v2
  [*] --> Online: 启动默认
  Online --> Degraded: 单次通信失败 (fail_count < threshold)
  Degraded --> Online: 任意事务成功 (fail_count = 0)
  Degraded --> Offline: 连续失败 >= offline_fail_threshold
  Offline --> Probing: 到达 offline_probe_interval_ms
  Probing --> Online: 探测事务成功 (fail_count = 0)
  Probing --> Offline: 探测失败
```

- **通道断开**：当底层串口/TCP 连接断开时，通道进入指数退避重连（`reconnect_backoff_min_ms` → `reconnect_backoff_max_ms`），该通道下所有设备暂停普通采集并标记测点质量为 `bad_comm`。
- **单任务隔离**：设备在线但某一个采集任务反复返回 Modbus 异常码（如寄存器地址配置错误），仅标记该任务下属测点为 `invalid`，不触发整台设备 `Offline`，也不影响同通道其他设备。
- **离线降频探测**：设备进入 `Offline` 后，暂停其所有普通周期/条件任务，仅按 `offline_probe_interval_ms`（默认 `5000ms`）以最低优先级 `PriorityProbe` 发送该设备首个启用的读任务作为心跳探测，避免拖垮同总线其他在线设备。

### 5.2 测点数据模型与质量状态

实时缓存 `point.Store`（进程内 `sync.RWMutex` + Map）为每个测点保存：

```go
type Quality string

const (
    QualityInit    Quality = "init"     // 尚未采集到任何值
    QualityGood    Quality = "good"     // 有效且未过期
    QualityBadComm Quality = "bad_comm" // 通道断开、设备离线或读取超时/CRC错
    QualityInvalid Quality = "invalid"  // 解析失败、越界或协议异常码
    QualityStale   Quality = "stale"    // 超过 stale_after_ms 未刷新
    QualityPaused  Quality = "paused"   // 条件采集任务已停止更新
)

type PointValue struct {
    DeviceID      string
    PointID       string
    DataType      string
    RawValue      any       // 解码原始值（int64/uint64 保持精确类型）
    EngValue      any       // 工程值（缩放/公式后）
    Quality       Quality
    SampledAt     time.Time // 本次采集/更新时间戳
    LastGoodValue any       // 最后一次 QualityGood 的工程值（永不以 0 覆盖）
    LastGoodAt    time.Time // 最后一次有效时间
    Revision      uint64    // 单调递增版本号
}
```

**核心不变量**：
1. 发生 `bad_comm`、`invalid`、`stale`、`paused` 时，**必须保留 `LastGoodValue` 与 `LastGoodAt`**，绝不将其清零。
2. **任务级原子快照（D03）**：一次采集任务（读取连续寄存器块）解码出的多个测点，在同一把写锁内一次性写入 `point.Store` 并作为一个 `PointBatchEvent` 发布，确保规则引擎与转发模块不会读到同一任务的“半批新值 + 半批旧值”。
3. **虚拟点质量传播**：虚拟点依赖的任一上游测点质量非 `good` 时，虚拟点质量同步降级（优先级：`bad_comm > invalid > stale > paused`），保留自身 `LastGoodValue`。

---

## 6. 进程内事件总线与背压契约（D12）

EdgeLink 不引入外部 MQ，采用轻量进程内事件总线 `internal/event`，按可靠性与语义分为**三条隔离通道**：

| 通道/事件类型 | 典型事件 | 消费者 | 缓冲与背压策略 | 顺序保证 |
|---|---|---|---|---|
| **1. 实时批量更新通道** | `PointBatchEvent`（任务级快照） | 历史存储缓冲、实时查询、转发周期快照 | 有界 channel（默认容量 `512`）；消费者慢时允许**按 `(device_id, point_id)` 合并覆盖最新值**，不阻塞采集 Worker | 单通道内严格 FIFO |
| **2. 规则与边沿事件通道** | `PointBatchEvent`（规则引擎专用订阅） | 基础规则引擎、Lua 触发器 | 独立有界 channel（默认容量 `1024`）；**不可在规则判断前无条件合并**，防止 `0→1→0` 短脉冲边沿丢失；队列满时告警并计入 `dropped_rule_events` 指标 | 同设备内严格按采集先后顺序 |
| **3. 关键可靠路径（不经可丢弃总线）** | `ControlAuditEvent`、`DeviceFaultEvent`、`DiskFullEvent` | SQLite 同步/高优落盘、告警转发 | **不走可丢弃异步广播**，由产生方直接调用存储接口同步落盘或写入阻塞式高优队列（带明确超时与拒绝策略），绝不静默丢弃 | 强一致提交 |

**订阅者隔离原则**：
- 每个订阅者拥有独立 goroutine 与有界缓冲；某个转发目标断开或诊断 SSE 客户端卡死，只能填满其自身缓冲并触发自身背压/断开，**绝不阻塞采集调度器或其他订阅者**。
- 所有订阅通过 `context.Context` 统一取消，服务优雅退出时按 `Scheduler → Rules/Lua → Forward → Storage` 顺序排空关闭。

---

## 7. 报文诊断旁路（D10）

- 每次 Modbus 事务完成（无论成功/超时/异常）后，通过非阻塞方式写入 `diagnostics.RingBuffer`（默认容量 `2000` 帧，可配）。
- 帧结构：`seq`, `timestamp`, `channel_id`, `device_id`, `task_id`, `direction ("tx"|"rx")`, `mode`, `hex`, `duration_ms`, `result ("ok"|"timeout"|"crc_err"|"exception"|"io_err")`, `error_msg`。
- 实时订阅（REST SSE）为每个客户端分配容量 `128` 的缓冲；客户端消费过慢时直接丢弃该客户端旧帧并发送 `dropped_count` 提示，零影响采集性能。
- 按需抓包落盘：默认关闭；开启时强制指定 `max_duration_sec`（默认 ≤ 300s）与 `max_size_mb`（默认 ≤ 10MB），到期或满额自动停止。
