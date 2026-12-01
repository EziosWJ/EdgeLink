# EdgeLink 详细工程规划与实施计划（Engineering Plan）

- 文档版本：v0.1
- 状态：详细设计评审基线
- 目标仓库：`github.com/EziosWJ/EdgeLink`
- Go 版本：Go 1.24+（本机实测 `go1.26.5`，利用标准库增强 `net/http` 路由与 `log/slog`）

---

## 1. Go Package 布局与依赖方向

遵循**模块化单体、按里程碑渐进建包（不提前建空壳包）**原则，目录布局如下：

```text
EdgeLink/
├── cmd/edgelink/              # CLI 入口、参数解析、优雅启停（SIGINT/SIGTERM）
├── internal/
│   ├── config/                # 配置结构、JSON Schema 校验、Diff、模板版本与导入导出
│   ├── transport/             # 串口 / TCP / UDP 连接封装（Conn 接口）
│   ├── modbus/                # 自主标准 Modbus 编解码（01/02/03/04/05/06/0F/10）与事务校验
│   ├── diagnostics/           # 内存环形缓冲、SSE 订阅广播、按需抓包落盘与统计指标
│   ├── point/                 # 测点解析（字序/位/公式/越界）、虚拟点求值、并发安全实时快照 Store
│   ├── event/                 # 进程内有界事件总线（快照合并通道 + 非合并规则通道）
│   ├── scheduler/             # 每通道串行 Worker、优先级防饥饿队列、设备健康状态机
│   ├── rule/                  # 基础 JSON 规则（条件采集、边沿触发、虚拟点、联动）
│   ├── script/                # gopher-lua 沙箱、API 绑定、超时/队列/频控
│   ├── control/               # 控制模板前置校验、设备互斥、多步状态机、幂等与审计
│   ├── storage/               # 单库 edgelink.db（WAL、迁移、异步批量历史、高优关键写、配额/满盘降级）
│   ├── forward/               # 每目标独立 Worker（MQTT/HTTP/TCP/UDP）、续传消费与双向控制
│   ├── slave/                 # Modbus TCP Server、地址空间映射与异步写控制受理
│   ├── api/                   # REST API (/api/v1) 路由、错误处理、SSE 诊断流
│   └── app/                   # 依赖装配、统一发布协调器（草稿→校验→局部热更新→失败回滚）、生命周期管理
├── deploy/                    # systemd / OpenRC 服务脚本、默认配置模板
├── examples/                  # 典型设备模板与单机配置示例
└── docs/
    ├── overall-design-spec.md
    ├── development-prompt.md
    ├── contracts/             # 5 份详细契约文档
    ├── engineering-plan.md    # 本文档
    └── tickets/               # 分阶段一条龙可执行工单
```

### 1.1 模块依赖有向无环图（DAG）

严格禁止循环依赖；`api` 仅通过 `app` / 领域接口调用，绝不直接操作底层连接或 SQL 语句：

```mermaid
flowchart TD
  CMD["cmd/edgelink"] --> APP["internal/app"]
  APP --> API["internal/api"]
  APP --> CFG["internal/config"]
  APP --> SCH["internal/scheduler"]
  APP --> RULE["internal/rule"]
  APP --> SCR["internal/script"]
  APP --> CTRL["internal/control"]
  APP --> STO["internal/storage"]
  APP --> FWD["internal/forward"]
  APP --> SLV["internal/slave"]

  API --> CFG
  API --> PT["internal/point"]
  API --> CTRL
  API --> STO
  API --> DIAG["internal/diagnostics"]
  API --> SCH

  SCH --> MB["internal/modbus"]
  SCH --> TR["internal/transport"]
  SCH --> PT
  SCH --> EV["internal/event"]
  SCH --> DIAG

  MB --> TR
  MB --> DIAG

  RULE --> PT
  RULE --> EV
  RULE --> SCH
  RULE --> CTRL

  SCR --> PT
  SCR --> SCH
  SCR --> CTRL

  CTRL --> SCH
  CTRL --> PT
  CTRL --> STO

  FWD --> PT
  FWD --> EV
  FWD --> STO
  FWD --> CTRL
  FWD --> SCR

  SLV --> MB
  SLV --> PT
  SLV --> CTRL

  STO --> CFG
  STO --> EV
```

---

## 2. 候选依赖对比与技术选型（全纯 Go 零 CGO）

已确认选型基线：**全纯 Go（`CGO_ENABLED=0`）**，一条命令即可静态交叉编译 `linux/amd64`、`linux/arm64`、`linux/arm (GOARM=7)`。

| 能力领域 | 推荐方案 | 备选方案 | 推荐依据与风险权衡 |
|---|---|---|---|
| **Modbus 编解码** | **自主实现**（`internal/modbus`） | `goburrow/modbus`、`simonvetter/modbus` | 严格符合 D01；自主掌控 4 种模式（含 RTU over TCP/UDP）、原始帧抓取、异常码与延迟帧防护，零黑盒 |
| **串口驱动** | `go.bug.st/serial` | `tarm/serial`、`jacobsa/go-serial` | Linux 平台纯 Go syscall 实现，无需 CGO，维护活跃，支持完整波特率/奇偶校验/停止位与 `ResetInputBuffer` |
| **SQLite** | `modernc.org/sqlite` | `mattn/go-sqlite3`（CGO）、`ncruces/go-sqlite3`（WASM） | 纯 Go 编译，无交叉编译工具链痛点，支持 `linux/arm`（ARMv7）与 WAL；内存占用略高于 CGO 版本，需在 ARMv7 实测验证 50MB RSS 目标 |
| **Lua 引擎** | `github.com/yuin/gopher-lua` | `Shopify/go-lua`、`aarzilli/golua`（CGO） | 纯 Go 最成熟实现，原生支持 `L.SetContext(ctx)` 强杀死循环与 `CallStackSize` 限制；无硬内存隔离（已在 `rules-control.md` 诚实标注） |
| **MQTT 客户端** | `github.com/eclipse/paho.mqtt.golang` | `eclipse/paho.golang`（MQTT v5） | 工业物联网 MQTT 3.1.1 兼容性最广、断线重连与 QoS 1 `PUBACK` 确认语义成熟稳定 |
| **HTTP 路由与 SSE** | Go 标准库 `net/http` | `go-chi/chi`、`gin` | Go 1.22+ `http.ServeMux` 原生支持 Method 与路径参数，零外部依赖、极低二进制体积与内存开销 |
| **日志** | Go 标准库 `log/slog` | `zap`、`zerolog` | 零依赖结构化 JSON/Text 日志，满足边缘网关需求 |

---

## 3. 静态交叉编译方案

目标三平台构建命令（零 CGO，带符号裁剪降低二进制体积）：

```bash
# Linux amd64
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o dist/edgelink-linux-amd64 ./cmd/edgelink

# Linux arm64
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o dist/edgelink-linux-arm64 ./cmd/edgelink

# Linux armv7
CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 go build -trimpath -ldflags="-s -w" -o dist/edgelink-linux-armv7 ./cmd/edgelink
```

---

## 4. 分阶段开发计划（v0.1 – v1.0）

详细可执行工单（含精确文件范围、前置依赖、验收命令与完成定义）已拆分为独立文档位于 `docs/tickets/`：

| 里程碑 | 核心目标 | 对应工单文件 | 工单编号 |
|---|---|---|---|
| **v0.1** | 工程脚手架、4 种传输、自主 Modbus 编解码与事务校验、通道调度器、报文诊断与模拟测试 | [v0.1.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.1.md) | T01 – T05 |
| **v0.2** | 配置模型/校验、模板与实例解析、测点/虚拟点快照缓存、基础查询 REST API | [v0.2.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.2.md) | T06 – T09 |
| **v0.3** | 基础 JSON 规则（A=1 条件采集/边沿）、gopher-lua 沙箱、多步控制状态机与同步审计 | [v0.3.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.3.md) | T10 – T13 |
| **v0.4** | 单库 `edgelink.db`、迁移、异步批量历史、关键记录同步写、配额清理与满盘/掉电降级 | [v0.4.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.4.md) | T14 – T16 |
| **v0.5** | 多协议转发（MQTT/HTTP/TCP/UDP）+ 断网续传 + 双向控制、Modbus TCP 从站 | [v0.5.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.5.md) | T17 – T20 |
| **v0.6** | 配置草稿/Diff/局部热更新发布/回滚、完整 REST API、SSE 诊断流与手动收发 | [v0.6.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.6.md) | T21 – T23 |
| **v0.7** | 三架构交叉编译、systemd/OpenRC 守护脚本、配置备份恢复与 GoDesk 本地 API 联调 | [v0.7.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.7.md) | T24 – T25 |
| **v1.0** | 8+ 路并发长稳、掉电/满盘故障注入、RSS 与性能基线实测验收、正式发布文档 | [v1.0.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v1.0.md) | T26 – T27 |

### 4.1 推荐的 v0.1 最小可验收切片

v0.1 完成后即可独立编译运行并端到端验证通信底座：
- `go.mod` 初始化与 `cmd/edgelink` CLI 骨架（支持 `-config` 与优雅退出）；
- `internal/transport`（RTU / TCP / RTU over TCP / RTU over UDP）；
- `internal/modbus`（01/02/03/04/05/06/0F/10 黄金报文编解码、CRC16、MBAP、异常码、粘拆包与 Fuzz 测试）；
- `internal/scheduler`（单通道严格串行、多通道并发、固定 `inter_tx_gap_ms`、优先级防饥饿、设备离线降频探测）；
- `internal/diagnostics`（环形缓冲原始 TX/RX 报文记录与统计）；
- 内置测试用 Mock Modbus 从站（支持 TCP / RTU over TCP / RTU over UDP 与虚拟串口 PTY），通过 `go test -race ./...` 与 `go vet ./...`。

---

## 5. 测试矩阵与验收基准

> **诚实声明**：所有基于 Mock 从站或虚拟串口（PTY/socat）的测试仅称为**仿真/集成测试**，绝不冒充真实 RS485/PLC 硬件测试；以下 RSS 与性能指标为**待实测验收目标**，而非已完成实测结果。

| 维度 | 测试方法与覆盖内容 | 执行命令/环境 |
|---|---|---|
| **协议单元测试与 Fuzz** | 8 个功能码黄金报文、CRC16、MBAP 长度边界、异常码、TCP 粘包/半包切片、UDP 错源与迟到报文 | `go test -v ./internal/modbus/...` + `go test -fuzz=FuzzDecode ./internal/modbus` |
| **并发与竞态检测** | 12 路模拟通道（含 64 台模拟设备）并发采集 + 随机注入离线/控制/手动报文，验证零数据竞争、单通道零重叠事务 | `go test -race ./...` |
| **规则与 Lua 隔离** | A=1 启用 A1–A10 / A=0 暂停保值、边沿单次触发、Lua `while true` 死循环强杀、触发洪泛队列限流、递归阻断 | `go test -race ./internal/rule/... ./internal/script/...` |
| **控制与审计** | 前置质量拒绝、参数越界、设备忙 `409`、写后读回失败触发 cleanup、写后超时 `unknown_timeout` 不重试、幂等键防重、模拟满盘拒绝控制 | `go test -race ./internal/control/...` |
| **存储与故障注入** | 6 种历史策略、断网积压与 ACK 删除、At-Least-Once 重放、`SQLITE_FULL` 模拟降级、进程 `SIGKILL` 模拟掉电后 WAL 恢复验证 | `go test -race ./internal/storage/... ./internal/forward/...` |
| **配置热更新** | 草稿隔离、非法配置拦截、通道级局部热更新（验证无关通道采集序列号连续无中断）、热更新失败补偿回滚 | `go test -race ./internal/config/... ./internal/app/...` |
| **资源与长稳基线** | 256MB 目标口径（空载 RSS ≤ 20MB、64 设备常规采集 RSS ≤ 50MB），记录架构、Go 版本、吞吐、DB 大小、峰值/稳态 RSS 与运行时长 | Linux amd64/arm64/armv7 实机或容器限额长跑 24h+ |

---

## 6. 十三项架构决策覆盖矩阵

| 决策 | 覆盖契约文档 | 对应落地里程碑 |
|---|---|---|
| D01 协议与传输 | `runtime.md` §1–§4 | v0.1 |
| D02 设备模板与实例 | `config-model.md` §2, §4.2–§4.3, §6 | v0.2 |
| D03 测点模型与解析 | `config-model.md` §2.2–§2.4；`runtime.md` §5.2 | v0.2 |
| D04 规则引擎与 Lua | `rules-control.md` §1–§2 | v0.3 |
| D05 控制引擎 | `rules-control.md` §3 | v0.3 |
| D06 缓存与历史 | `runtime.md` §5.2；`storage-forward.md` §1–§3 | v0.2（缓存）+ v0.4（持久化） |
| D07 转发与从站 | `storage-forward.md` §4；`api.md` §4 | v0.5 |
| D08 配置发布 | `config-model.md` §5–§6；`api.md` §2.4 | v0.2（基础）+ v0.6（完整热更新） |
| D09 故障与数据质量 | `runtime.md` §5；`storage-forward.md` §2.4 | v0.1–v0.4 |
| D10 调试与诊断 | `runtime.md` §7；`api.md` §2.5 | v0.1（缓冲）+ v0.6（SSE/抓包/手动） |
| D11 可靠性与资源控制 | `storage-forward.md` §3；`engineering-plan.md` §2, §5 | 全程 + v1.0 验收 |
| D12 内部架构 | `runtime.md` §1, §6；`engineering-plan.md` §1 | v0.1 起贯彻 |
| D13 部署与集成 | `api.md` §1, §5；`engineering-plan.md` §3 | v0.7 |

---

## 7. 风险与待后续实测/确认事项清单

| 编号 | 事项 | 当前默认策略 | 风险与后续验证点 |
|---|---|---|---|
| R01 | `modernc.org/sqlite` 在 ARMv7 上的 RSS 与写入延迟 | 默认采用纯 Go `modernc.org/sqlite` + 4MB `cache_size` | 需在 v0.4/v1.0 实测 ARMv7 RSS 是否 ≤ 50MB；若显著超标，可评估通过构建标签切换 `mattn/go-sqlite3` |
| R02 | `gopher-lua` 缺乏硬内存上限 | 限制调用栈、注册表大小、执行超时与 `state` 容量 | 需在文档与用户指引中明确禁止在脚本中构造超大字符串/表；若未来有强隔离需求需评估独立子进程方案 |
| R03 | RTU over UDP 迟到同形响应无法 100% 消歧 | 串行 + 发前排空 + 严格源校验 + 写超时不重发 | 现场文档明确建议关键控制优先使用标准 Modbus TCP 或串口 RTU |
| R04 | `WAL + synchronous=NORMAL` 掉电窗口 | 明确声明普通历史 1–2s 丢失窗口，关键记录同步提交 | v1.0 掉电实测验证；如现场对控制审计零丢失有极端要求，可开启 `critical_wal_checkpoint` 或 `synchronous=FULL` |
| R05 | 真实 RS485 硬件半双工收发切换延迟 | 默认 `inter_tx_gap_ms = 100ms`、`read_timeout_ms = 500ms` | 需在真实 8 路 RS485 硬件与多品牌电表/PLC 上实测微调默认参考值 |
| R06 | 远端 API 鉴权与 HTTPS | 首版仅监听 `127.0.0.1` 无鉴权（已确认） | 若后续需要公网/跨网段直连，通过 `internal/api` Middleware 扩展静态 Token 或由反向代理接管 |
