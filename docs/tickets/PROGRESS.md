# EdgeLink 工单进度

## 跨阶段执行约定

- 全范围为 T01–T27，按 v0.1 → v0.2 → v0.3 → v0.4 → v0.5 → v0.6 → v0.7 → v1.0 推进。主控负责调度、审查、独立验收和进度记录，业务代码由每个工单全新独立 Codex 会话交付。不得以 subagent 替代。开发会话在交付闭环后退出或归档。
- 严格遵循总体设计、工程规划、当前工单与按需查阅的相关契约。依赖或文件范围冲突时串行。有架构冲突先暂停汇报。生产构建保持纯 Go 零 CGO，模拟与真实硬件证据分开报告。每个里程碑完成后汇报再继续。
- 自 T07 起，开发会话只完成工单要求的代码，按当前工单和相关契约章节控制上下文。当前里程碑的工单均交付后，新开独立验收会话集中补齐测试并执行全量竞态、vet 和专项门禁。主控核对 Git 变更和依赖顺序，验收发现的问题交给独立开发会话修复，验收会话复跑门禁。里程碑汇报包含关键产物、实际测试及风险。
- 主控上下文超过 256k 时主动压缩。压缩交接保留执行约定、当前里程碑、工单与会话 ID、验收证据、未决事项和最新额度状态。用户已授权必要的沙箱外执行。

## v0.1 调度表

按 T01 → T02 → T03 → T04 → T05 严格串行。每个工单使用新建的独立开发会话，前置工单通过验收后才启动后续工单。

| 工单 | 前置 | 文件范围 | 专项验收 | 状态 |
|---|---|---|---|---|
| T01 工程脚手架 | 无 | `go.mod`、`cmd/edgelink/`、`Makefile` | CLI 构建、三架构静态构建、SIGTERM 后 1 秒内干净退出 | 已通过，`4584a9d` |
| T02 Modbus 编解码 | T01 | `internal/modbus/` 工单指定文件 | 8 个功能码与异常帧，RTU 和 MBAP Fuzz | 已通过，`d2b64c2` |
| T03 传输与事务 | T02 | `internal/transport/`、`internal/modbus/transaction*.go` | 半包粘包、UDP 错源、RTU 迟到噪声 | 已通过，`94357a2` |
| T04 调度与健康状态 | T03 | `internal/scheduler/` 工单指定文件 | 通道内串行、防饥饿、离线降频 | 已通过，`a1382d9` |
| T05 诊断与集成 | T04 | `internal/diagnostics/` 工单指定文件及两处集成测试 | 模拟从站多通道端到端测试与统计 | 已通过，`8daaa75` |

T01 开发会话 `01a22cd0-920f-7353-b12c-f020437ffa1d`。

- T01 独立验收通过。`go test -count=1 -race ./...`、`go vet ./...`、`CGO_ENABLED=0 go test -count=1 ./...`、CLI 构建与 `make build-all` 成功。三个产物均为静态 ELF，构建元数据确认 `CGO_ENABLED=0`。Linux amd64 实测 SIGTERM 0.59 ms、SIGINT 0.64 ms，均退出码 0 并记录停止日志。ARM 仅交叉编译。开发会话已归档。

T02 开发会话 `01a22cd3-e62c-7051-8502-bd1bd5704c6b`。

- T02 首个独立会话要求在其会话内确认授权，未改文件，已归档。改用全新 Codex CLI 开发会话 `01a22cd4-c003-7150-9868-1060779d7d3f`，从标准输入接收完整工单。

- T02 独立验收通过。`go test -count=1 -race ./...`、Modbus 专项竞态、`go vet ./...` 均通过，Modbus 语句覆盖率 100.0%。RTU 和 MBAP 各用 4 个 worker 独立 Fuzz 10 秒，分别执行 587909 次和 626505 次，均通过。CLI 临时会话已退出。

T03 开发会话 `01a22cda-7ace-7f83-9abc-78dfa327b4b4`。

- T03 独立验收通过。`go test -count=1 -race ./...`、传输/事务专项竞态 5 轮、`go vet ./...`、`go mod verify`、三架构纯 Go 编译及 Go 1.24.0 构建均成功。回环网络和 PTY 为模拟。串口驱动写阻塞时调用可超时返回，端口重开需等底层写结束。透传 RTU 无事务 ID，匹配当前请求的同形迟到帧仍无法完全消歧。独立 CLI 会话已退出。

T04 开发会话 `01a22ce3-db6c-7740-95a9-45d4ca460213`。

- T04 独立验收通过。`go test -count=1 -race ./...`、`go vet ./...` 与调度专项竞态连续 10 轮均通过。已验证通道内串行、跨通道并行、持续控制下普通采集、离线探测及恢复。探测优先级最低，饱和通道可能延后探测。独立 CLI 会话已退出。

- T04 闭环额度检查通过。2026-11-30 22:46 CST，五小时窗口剩余 64%，可继续派单。

T05 开发会话 `01a22cec-014f-7ee1-8e02-4cb7c98c60a8`。

- T05 首个独立会话已退出，范围内交付保留在工作区。独立检验全量竞态、`go vet ./...`、诊断及回环专项竞态 5 轮、全量纯 Go 测试均通过。回环和 PTY 均为模拟。
- T05 的完整门禁未通过。现有调度 `ResultCh` 仅交付最终结果，不能记录重试过程。需按 runtime.md §7 在 `worker.execute` 的每次事务结束后非阻塞接入诊断，并验证重试和写失败的报文记录。该生产接线涉及 T05 原文件清单之外的调度文件，已发出最小扩围授权请求。T05 尚未提交，T06 尚未启动。

- 用户要求继续，主控据此按最小范围派发逐笔诊断接线。T05 新独立修复会话 `01a22eaf-6105-7f50-ac47-36f2d0dd77ca`。

- T05 修复通过独立验收。逐笔诊断接入处理失败和成功重试，诊断环以有界不可变快照发布。`go test -count=1 -race ./...`、`go vet ./...`、诊断专项竞态 5 轮、`CGO_ENABLED=0 go test -count=1 ./...` 均通过。修复会话已退出。回环和 PTY 均为模拟，实际串口硬件待验。部分写无法从现有接口获得已发字节数，诊断保留错误和耗时。

- T05 闭环额度检查通过。2026-12-01 07:06，五小时窗口剩余 87%。
- v0.1 完成。工程脚手架、8 功能码与四种传输、调度、逐笔诊断均已验收。三架构静态发布构建完成，回环和 PTY 仿真通过。真实 RS485/PLC 和 ARM 运行验证待后续阶段。

## v0.2 调度表

按 T06 → T07 → T08 → T09 串行。跨阶段依赖 T01、T04、T05 已通过。

| 工单 | 前置 | 文件范围 | 专项验收 | 状态 |
|---|---|---|---|---|
| T06 配置模型与校验 | T01 | `internal/config/` 指定文件及 `examples/basic-config.json` | 八类正反校验与示例可加载 | 已通过，`9939f87` |
| T07 解析与快照 | T06 | `internal/point/` 指定文件 | 四种字序、64 位值、越界保值、虚拟点质量 | v0.2 验收通过 |
| T08 总线与采集接通 | T04、T07 | `internal/event/`、`internal/app/runtime.go`、调度最终结果接线 | 慢消费者及脉冲 0→1→0 | v0.2 验收通过 |
| T09 REST API 与 CLI | T05、T08 | `internal/api/`、CLI 入口及设备最后成功时间 | 启动模拟从站，经 HTTP 查询实时工程值与质量 | v0.2 验收通过 |

T06 开发会话 `01a22eb6-1114-7f13-88b9-b2c0c19dd9fc`。

- 用户指定停点为 T06 完成。T06 验收、提交与额度检查结束后暂停全局目标，保留 T07–T27 待后续恢复。

- T06 独立验收通过。`go test -count=1 -race ./...`、配置专项竞态和纯 Go 测试、`go vet ./...` 与纯 Go 构建均通过。示例通过八类静态校验。升级流程需提供已发布快照进行类型兼容比较，状态寄存器当前同时检查 holding 和 input 冲突。独立开发会话已退出。
- T06 闭环额度检查完成。2026-12-01 07:15，五小时窗口剩余 74%。按用户指定在 T06 完成后停止，T07 未启动。

T07 开发会话 `01a22ec0-e33c-7a40-bcc7-c2a054646d06`。用户恢复后续工单，测试统一在 v0.2 工单交付后进行。

- T07 交付测点解码、公式、原子快照、stale 与表达式虚拟点。T08 可调用 `ApplyTask`、`PauseTask`、`ScanStale`，T09 可调用 `Get`、`Snapshot`。已格式化，阶段验收未运行。

T08 开发会话 `01a22ec5-fe07-7fa3-ae0c-0c8d5dfeb6a3`。

- T08 交付进程内事件总线及配置驱动采集运行时。调度器新增配置任务最终结果回调以维持跨任务采集顺序，旧 `ResultCh` 接口保留。阶段验收未运行。

T09 开发会话 `01a22eca-0746-7231-888b-64d69985ef34`。

- T09 交付 CLI 配置启动和六组查询 API，并在调度器保存设备最后成功时间。工单开发未编写或运行测试。

v0.2 独立验收会话 `01a22ecd-ef71-7f61-85df-e1e33dc5097e`。T06–T09 整体验收通过。

- 验收复现通道断线后仅当前任务的测点转为 `bad_comm`。独立修复会话 `01a22ed2-450b-7aa2-920a-63ab7bc07989` 处理中，验收会话保留复现测试。
- 断线修复已交付并经一轮全仓竞态验证。验收新增合法测点 ID 含连字符时虚拟表达式误判为减法的复现，独立修复会话 `01a22ed5-c9f1-7151-8061-e56cbe2bcc4d` 已启动。
- 验收复现通道最后成功时间随诊断帧淘汰而消失，独立修复会话 `01a22ed6-f653-7950-89ae-2d242da20333` 已启动。
- 三项缺陷修复后，全仓竞态、`go vet`、全仓纯 Go 测试、T06–T09 专项竞态五轮及三架构静态构建均通过。Go 1.24.0 amd64 构建通过。原始示例连接模拟从站，通过默认回环地址取得电压 `230`、计数 `65538`、虚拟点 `false`，质量均为 `good`。自动 HTTP 用例验证 `9007199254740993` 文本值无损。真实从站、串口硬件和 ARM 真机未验。

## 后续里程碑调度

- v0.3 在 v0.2 验收通过后开始。依次开发 T10 → T12 → T11 → T13，T11 使用 T12 已交付的控制接口。四个工单全部交付后，另开 v0.3 验收会话。
- v0.4 依次开发 T14 → T15 → T16，三个工单全部交付后，另开 v0.4 验收会话。用户指定当前停点为 v0.3 验收完成，v0.4 等待恢复。

T10 开发会话 `01a22ed9-9705-7f91-9bf9-58d927601bc1`，已交付规则 AST、非合并订阅、四类动作及任务暂停竞态处理。进程装配留给 T13，测试待 v0.3 验收。

T12 开发会话 `01a22ede-92df-7d10-93ec-6577e64bb845`，已交付控制门禁、设备互斥、幂等、多步与清理、内存审计及写发送证据。测试待 v0.3 验收。

T11 开发会话 `01a22ee4-e15a-7223-9772-0ed57ade1a32`，已交付 Lua VM、沙箱、标准 API、限流、队列和递归阻断，依赖 `gopher-lua v1.1.2`。测试待 v0.3 验收。

T13 开发会话 `01a22eeb-7c5b-7b61-9714-6c2b38217211`，已交付三条控制 REST 路由并装配规则、Lua 和控制运行时。测试待 v0.3 验收。

v0.3 独立验收会话 `01a22ef0-bb74-7381-8363-92eff0495c12`。T10–T13 验收结束，已执行门禁通过。

- 验收发现 `Condition.UnmarshalJSON` 重复定义，独立修复会话 `01a22ef3-d5ae-79c1-b18d-653c093d2f25` 已启动。Lua `on_control` 已有显式运行入口，当前控制模板 schema 缺少绑定字段，验收会记录该契约边界。
- 重复解码修复已交付，保留 T06 原有方法。全仓竞态、专项竞态及模拟集成十轮、`go vet` 和纯 Go 三架构静态构建均通过。回环模拟验证条件采集启停、最后良值保留、上升沿一次、Lua 洪泛下正常采集、REST 多步控制逐帧审计，以及写后静默进入 `unknown_timeout` 且只发一次写请求。
- 已验证 `Runner.TriggerControl` 可显式调用 `on_control`。控制模板自动调用缺少 schema 绑定，未扩展配置格式。真实设备、物理串口和 SQLite 持久审计未纳入 v0.3 验收。代码与验收测试均保留在工作区，未提交。
- 按用户指定，当前目标暂停在 v0.3 验收完成，v0.4 的 T14 未启动。

## v0.3 收口与 v0.4 完成（用户恢复后续做）

用户要求完成 v0.3 和 v0.4，本轮在同一工作区继续。

v0.3 契约缺口已关闭：
- `ControlTemplate.script_id` 可选绑定同模板中启用的 `on_control` 脚本；校验要求与 `steps`/`cleanup_steps` 互斥；控制引擎在门禁、设备互斥与审计落盘后自动调用，控制参数通过脚本可变参数表传入（`local params = ...`）。
- 新增 `TestControlScriptBinding` 与 `TestV03ControlTemplateInvokesBoundOnControlScript`。v0.3 不再存在“控制模板自动调用缺少配置绑定”的缺口。真实设备、物理串口仍未验证。

v0.4 T14–T16 已完成：
- T14：`internal/storage` 单库 `edgelink.db`，纯 Go `modernc.org/sqlite v1.39.1`（`go 1.24.0` 基线），WAL、写连接 1/读连接 4、约定 PRAGMA、`embed.FS` 迁移与 7 张表；二次打开幂等。
- T15：6 种历史策略异步批量写（4096 上限、200 条或 1000ms 刷盘）、退出排空；替代内存实现的 SQLite 控制审计（幂等键唯一、重启可查）；故障发生/恢复记录，接入设备离线/恢复与通道断开/恢复；规则/脚本虚拟点写入显式触发 `on_event` 历史。
- T16：5 分钟配额清理（历史 7 天/256MB，审计/故障 30 天/5 万条）、30 秒磁盘守卫（64MB 或 10% 预警、20MB 危急、`SQLITE_FULL` 降级）、`GET /api/v1/history` 与 `GET /api/v1/faults` 游标分页，health/metrics 暴露 `storage_degraded` 与历史写入/丢弃计数。
- CLI 新增 `-data`，默认使用配置文件目录；启动时打开存储并接入运行时与 API。

本轮门禁证据：
- `go test -count=1 -race ./...`、`go vet ./...`、`CGO_ENABLED=0 go test -count=1 ./...` 均通过。
- `make build-all` 生成 amd64/arm64/armv7 三个静态 ELF。
- 专项覆盖：迁移幂等、并发读写无 `SQLITE_BUSY`、6 策略精确命中、审计重启后查询与幂等、历史关闭排空、设备离线/恢复与通道恢复故障、配额裁剪、满盘降级与指标、历史/故障 API 分页。
- 模拟从站与回环验证；真实 RS485/PLC、ARM 真机、真实掉电与真实磁盘满未执行。
- 代码已按依赖顺序分批提交：`cd24109` 文档与工单；`721399d` 传输发送证据；`cec3570` 调度回调与恢复事件；`5d29c0d` 测点缓存与事件总线；`e0e33d9` 规则引擎与脚本控制绑定；`0230c4b` 控制引擎；`60841f6` 依赖；`d2471f0` Lua 沙箱；`340ecb7` SQLite 存储；`1838db3` REST API；`ea92a39` 运行时装配与 CLI。

## v0.5 与 v0.6 完成（用户恢复后续做）

v0.5 T17–T20 已完成并接入运行时：
- T17：`forward_queue` 每目标独立持久化续传（按 `(target_id, next_retry_at)` 拉取、ACK 删除、指数退避、单目标/全局 64MB FIFO 裁剪与驱逐指标）；`internal/forward` 每目标独立 Producer/Consumer、稳定 `msg_id`、周期/变化触发、Lua 转换与 `max_payload_bytes`、下行控制 ack。目标断网仅积压自身队列。
- T18：MQTT（paho v1.5.1，QoS 1 等 `PUBACK`、重连重订阅、`control_sub_topic` 下行受理并发布 `control_ack_topic`）与 HTTP/HTTPS（2xx 确认、408/429 重试、其余 4xx 永久移出、5xx/超时退避、可选响应体控制指令）。
- T19：TCP/UDP 自定义报文，`match`（hex/regex/length）与 `none` 确认模式，UDP 单包上限，未匹配下行帧转交控制处理器。
- T20：并发安全 Modbus TCP 从站，01/02/03/04 直接读 `point.Store`（不触发总线读取），05/06/0F/10 仅受理绑定了 `control_binding` 的写并异步提交控制引擎，映射 `0x02/0x03/0x04/0x06/0x0B` 异常码，`status_register` 0..4 跟踪执行结果。
- 运行时新增转发管理器、Modbus 从站启动/关闭与发布热重配；metrics 暴露转发积压与驱逐计数。

v0.6 T21–T23 已完成：
- T21：SQLite 配置草稿（`base_revision` 乐观锁）与不可变 revision（active/superseded/failed）；首次启动无 active 时校验并导入 `-config` 为 revision 1；`config.Diff` 精确输出通道/设备/转发目标变更、受影响通道与规则/脚本/从站标志。
- T22：统一发布协调器：全量校验 → Diff → 在途控制等待（≤3s，超时 `409 PUBLISH_BLOCKED_BY_CONTROL`）→ 同步预检并仅重启受影响通道 → 按目标重配转发 → 重建脚本/规则/控制绑定/从站 → 原子切换运行配置 → 持久化 active revision；任一步失败自动补偿并标记 `failed`。全部 `/api/v1/config/*` 端点（草稿读写、校验、Diff、发布、版本列表、回滚、导入导出）已挂载。
- T23：标准库 SSE 实时报文流（每客户端 128 帧、慢客户端丢旧帧并发送 `dropped_count`、零阻塞采集）；按需磁盘抓包（≤300s / ≤10MB 自动停止）；`manual-tx` 经 `PriorityManual` 执行，禁止 `slave_id=0`，写功能码强制 `NoRetry` 且同步写审计（`fault_events` 中 `entity_type=manual_tx` 可查）。
- 调度器支持单通道热替换；`point.Store.Rebind` 保留同名同类型测点值与最后良值；控制引擎 `BeginPublish` 阻止发布期间新控制受理。

本轮门禁证据：
- `go test -count=1 -race ./...`、`go vet ./...`、`CGO_ENABLED=0 go test -count=1 ./...`、`go mod verify` 均通过。
- `make build-all` 生成 amd64/arm64/armv7 三个静态 ELF。
- 专项覆盖：1000 条断网积压按序重放与 ACK 清零、目标间隔离、配额裁剪；MQTT 最小 Broker 与 httptest HTTP 的 ACK/重试/下行闭环；TCP/UDP `match`/`none` 与超时重放；从站读写、异常码与状态寄存器 0..4；草稿乐观锁、revision 状态迁移、仅通道 B 变更的 Diff；发布时通道 A 持续采集无中断、失败发布保留旧版本、回滚后运行态与版本一致；手动写审计与不重试；SSE 慢客户端零阻塞与抓包自动停止。
- 模拟边界：转发与从站均为本地回环/Mock（HTTP `httptest`、最小 MQTT 3.1.1 Broker、TCP/UDP 回环、模拟 Modbus 主站与从站）；真实 Broker、真实 HTTP 服务、RS485/PLC、物理串口与 ARM 真机未验证。
- 已知范围边界：历史策略与保留配额的发布热更新不在 T17–T23 工单范围，需重启生效；Modbus 从站仅 TCP，RTU Slave 未实现；质量寄存器映射在配置模型中无对应字段，质量通过状态寄存器与 REST 查询暴露。（注：工作区已补充可选的 `quality_register` 映射，见 v0.7 工作树改动。）

## v0.7 完成：三架构静态交付与 GoDesk 真实联调（2026-12-01）

本轮以 `docs/tickets/v0.7.md` 为范围，保留工作区已有的 v0.5/v0.6 硬化改动，在同一工作区完成 T24 → T25，并在 Linux amd64 上用真实 GoDesk 安装待发布插件 ZIP 做了联调验收。状态：**T24、T25 已通过**；完成依据为下列实测结果。

### T24 三架构静态交付与服务包

- `Makefile` 新增 `static-check`、`package-all` 和版本注入；产物位于 `dist/`：
  - `edgelink-linux-amd64` 14 MB、`edgelink-linux-arm64` 13 MB、`edgelink-linux-armv7` 13 MB。
  - 三个文件均为 `ELF ... statically linked ... stripped`；`readelf -d` 无 `NEEDED`。
  - `edgelink-b4800dd-dirty-linux-{amd64,arm64,armv7}.tar.gz` 与 `SHA256SUMS` 已生成。
- `deploy/systemd/edgelink.service`：`Restart=always`、`RestartSec=2`、`TimeoutStopSec=15`、`MemoryMax=128M`、`ProtectSystem=strict` + 数据目录可写；安装脚本按实际前缀/目录渲染占位符。
- `deploy/openrc/edgelink`：`supervise-daemon`、`respawn_delay=2`、`respawn_max=0`、`term_timeout=15`、`command_user` 和日志目录检查。
- `deploy/install.sh`：离线安装/升级；升级前用新二进制的 `backup` 子命令对 `edgelink.db` 做 `VACUUM INTO` 热备份，备份失败即中止；保留已有配置、数据目录和旧二进制（`edgelink.previous`）；支持 `--destdir` 无 root 演练。
- 验证：
  - `systemd-analyze verify` 对渲染后的打包单元退出码 0；`sh -n deploy/openrc/edgelink` 通过。
  - 使用发布 tar 包在 `--destdir` 下完成“首次安装 → 启动生成数据库 → 再次升级”，升级自动生成 77,824 字节热备份。
  - 未在本机安装 system-wide systemd/OpenRC 服务：沙箱拒绝持久化服务安装；OpenRC 运行时也不可用。服务脚本目前只有语法/单元校验和 staging 安装证据，真实守护运行待目标机复验。

### T25 CLI、联调手册与 ext-edgelink 接入

EdgeLink：
- 新增 `edgelink backup -db ... -out ...`（`VACUUM INTO`，校验 `integrity_check`、行数不回退和快照内 active revision 有效）、`edgelink export-config`（配置文件或数据库 active/指定 revision）、`edgelink validate -config ...`。
- `internal/storage/backup.go` 增加热备份与只读 revision 读取；新增 `GET /api/v1/config/revisions/{revision}` 返回版本快照，供插件版本查看/差异使用。
- 新增 `cmd/modbussim`（两个模拟 Modbus TCP 通道）和 `examples/two-channel-config.json`，用于 v0.7 验收。
- 新增 `docs/godesk-integration.md`：Core 安装/升级、systemd/OpenRC、CLI、插件 ZIP 安装与 `coreApiUrl`、API 示例、备份恢复、故障排查和验收摘要。

ext-edgelink（`0.2.0`，ZIP `de.jianwang.edgelink-0.2.0.zip`，5,148,176 字节，SHA256 `d9b2bba84f09eef72240b6003d75ac7a17c11330169fdad5d7cb18e58efc8c66`）：
- `lua/init.lua` 改为同源代理：浏览器 `../api/*` → `coreApiUrl/api/v1/*`；GET 读取超时 4 s、写操作 15 s；Core 不可达返回 502 `CORE_OFFLINE`。
- `web/services/http-adapter.js` 对接真实 Core 并归一化为既有视图契约：health/metrics、topology、设备详情/测点、诊断报文、草稿/校验/差异/发布/回滚/版本快照、故障/审计/配额、模板/规则/从站/转发只读视图；新增 tick（1 s）与诊断 frames 短轮询（1.2 s，离开页面停止）。
- 默认使用真实适配器：GoDesk / Extension Host 的 `/extensions/<id>/web` 路径直接走真实 Core；原始静态开发页默认 Mock，`?adapter=http` 可强制真实，`?adapter=mock`/`?mock=1` 可强制 Mock。真实模式隐藏 Mock 场景切换与插件内服务启停，改为提示由 systemd/OpenRC 管理。
- 设备编辑仅开放名称；保存完整 `config` + `base_revision`；409 时保留输入、自动合并/刷新共享草稿并显示冲突说明，操作者确认后重提。
- 诊断支持通道/设备/方向/结果/FC/关键字筛选；离开页面后轮询停止。
- 联调中修复的四个真实问题：
  1. 经 Lua 代理时 Core 离线表现为 502 `CORE_OFFLINE`，原适配器只识别网络错误；现已把 502–504/`CORE_OFFLINE` 映射为离线横幅。
  2. 慢请求下壳层每次 tick 重入刷新，`shellSeq` 使所有结果被丢弃，离线横幅无法出现；已加单飞刷新与排队。
  3. 诊断页恢复计数器 `let` 误放在 view 工厂 `return` 之后，会触发 TDZ；已移到返回前。
  4. 静态开发页与 GoDesk 插件页默认适配器冲突；现按 `/extensions/<id>/web` 路径判定真实适配器，原始静态页保留 Mock，既有前端测试无需改动。

### 正式验收结果（Linux amd64 / WSL2）

环境：GoDesk `dev (aecf2da)`（`make build`，内嵌 Extension-Host `6a4edc8` 源码）、插件 `0.2.0`、Core 工作树二进制；Core 与 GoDesk 均 `127.0.0.1`，Core 8080、GoDesk 5010，两个 `modbussim` 通道 1502/1503。

1. **实时监控**：通过 GoDesk 扩展 API 安装 `de.jianwang.edgelink-0.2.0.zip` 并启用（与扩展页“安装 ZIP/启用”同一后端），再从 GoDesk 扩展窗口打开插件；运行概览显示 Simulator A/B 两个通道、2 台设备、8 个测点全部 `good`；电压 230 V、温度 25 °C、计数递增。截图与证据记录在 `/tmp/accept-overview.png`、`/tmp/godesk-acceptance-evidence.json`。
2. **通信诊断**：初始加载 84 帧真实 TX/RX 报文；按 `ch_a` 筛选后 48 行全部为 Simulator A，按 `dev_b` 筛选后 50 行全部为 Channel B meter；离开诊断页后 3 s 内 frames 请求数 11→11，短轮询已停止。
3. **Core 离线/恢复**：停止 Core 进程后插件出现“核心服务离线”横幅；重启后横幅消失，`/health` 恢复 `ok`（PID 1715655 → 1715982），测点继续刷新。
4. **设备改名与发布/回滚**：`dev_a` 改名 → 草稿 1 项变更 → 校验通过 → 差异显示名称字段 → 发布 Rev #1→#2 → 回滚 Rev #3；回滚后名称恢复。发布/回滚期间两通道保持在线；同一环境的功能复跑另测得 ch_b 事务 308→315，证明无关通道持续采集。
5. **409 重提**：保持设备编辑弹窗，外部发布使运行版本到 Rev #4；保存旧基线返回 409，弹窗保留输入“Channel A meter (GoDesk 409)”并显示刷新说明；操作者确认后重提、发布到 Rev #5，最终名称生效。
6. **管理端退出不影响采集**：关闭插件页面后 5 s，Core PID 1715982 不变，uptime 25→30 s，采样时间 11:45:50→11:45:55，计数 57→62，ch_a/ch_b 事务 11/13→16/18。停止 GoDesk 后再等 5 s：PID 仍为 1715982，uptime 37 s，采样时间 11:46:03，计数 70，事务 24/25。重启 GoDesk 后插件自动恢复 `enabled/running`，重新打开显示 Rev #5，`dev_a.pt_voltage=230`（`good`），`pageErrors=[]`。
7. **热备份恢复**：Core 运行中执行 `backup` 生成 98,304 字节快照（active Rev #5、5 条 revision、1 条成功的控制执行、2 条 `manual_tx` 故障/写审计）。以该文件（`/tmp/restore3/data/edgelink.db`）在独立数据目录启动 Core 8082：active 配置与设备名一致、5 条版本历史一致、2 条 `manual_tx` 审计存在，`pt_voltage=230`、`pt_counter=97` 均为 `good`。
8. **门禁**：`go test -count=1 -race ./...`（补跑两次通过）、`go vet ./...`、`CGO_ENABLED=0 go test -count=1 ./...` 全部通过；`make package-all` 三架构静态构建成功；`./dist/edgelink-linux-amd64 validate -config examples/basic-config.json` 退出码 0。

### 验收补记（2026-12-01 12:50–12:58）

验收会话在最终文档同步前中断；本轮补跑并核对：

- 插件最终 ZIP SHA256 为 `d9b2bba84f09eef72240b6003d75ac7a17c11330169fdad5d7cb18e58efc8c66`（5,148,176 字节）；GoDesk 验收数据目录内已安装的 `data-client.js`、`http-adapter.js`、`lua/init.lua`、`manifest.json` 与 ZIP 逐文件一致，证据对应当前待发布包。
- 全量 `go test -count=1 -race ./...` 复跑两次通过。首轮曾在 `internal/scheduler` 的 `TestDisconnectedChannelBacksOffWithoutBlockingAnother` 出现一次 3 s 等待超时；该用例单跑 5 连、包级 `-count=5` 与随后全量复跑均通过，判定为竞态模式下的时序抖动，非产品回归。
- `go vet ./...`、`CGO_ENABLED=0 go test -count=1 ./...` 通过；`sha256sum -c dist/SHA256SUMS` 三包 OK；`systemd-analyze verify` 对渲染后的打包单元退出码 0；`ext validate` 插件 ZIP 通过。
- 三个发布 ELF 再次确认 `statically linked`、`readelf -d` 无 `NEEDED`；amd64 tar 包内二进制与 `dist/edgelink-linux-amd64` SHA256 一致，包内 `deploy/install.sh` 与工作区一致。
- 验收用 Core、GoDesk `:5010` 与两个 `modbussim` 已停止，`:8080/:8082/:5010/:1502/:1503` 释放；预置 GoDesk `:5000` 未改动。

### 产物位置

- Core：`dist/edgelink-linux-{amd64,arm64,armv7}`、`dist/edgelink-b4800dd-dirty-linux-*.tar.gz`、`dist/SHA256SUMS`。
- 部署：`deploy/install.sh`、`deploy/systemd/edgelink.service`、`deploy/openrc/edgelink`。
- 验收配置与工具：`examples/two-channel-config.json`、`cmd/modbussim/`。
- 插件：`../ext-edgelink/dist/de.jianwang.edgelink-0.2.0.zip`。
- 手册：`docs/godesk-integration.md`。

### 仍待实测 / 明确边界

- ARM64/ARMv7 仅交叉编译与静态链接检查，未在真机运行；OpenRC 仅 `sh -n`，未在 OpenRC 主机启动；systemd 单元仅 `systemd-analyze verify` 与 staging 安装，未在本机安装为系统服务。
- 现场设备为 `modbussim` 模拟，真实 RS485/PLC、物理串口未验证。
- 插件只按单编辑者共享草稿验收；同一运行版本下的并行草稿仍可能互相覆盖。
- 插件仅接入运行概览、设备管理、通信诊断和“设备改名”配置流；模板/规则/数据管理/转发/从站/系统设置的写交互、控制执行、手动发报文、抓包和 SSE 订阅未接入，页面保留入口并按实际能力展示。
- Core 未提供逐转发目标运行态；概览中的转发目标状态为配置推断。Core API 仍无鉴权，仅监听回环地址，远程部署需反向代理与访问控制。
- 真实历史写入/大规模数据下的备份恢复未覆盖（本次仅验证配置 revision 与手动写审计）；GoDesk 与插件仅在上述版本组合联调。
- 插件 ZIP 通过 GoDesk 扩展 API 安装（`POST /api/v1/extensions`）并在扩展窗口打开；GoDesk 文件选择器安装路径未单独点击验证，但它调用同一后端端点。
- 本轮改动提交到 EdgeLink `main`（`df6ec8a`）；EdgeLink 工作区同时包含此前未提交的 v0.5/v0.6 硬化改动（一并提交），`ext-edgelink` 的插件 0.2.0 改动提交到其 `main`（`8e0a77a`）。`.claude/` 与既有 worktree 未触碰。
