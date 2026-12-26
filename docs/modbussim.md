# 使用 Modbus 设备模拟器联调 EdgeLink

[设备模拟器契约](contracts/modbussim.md)定义功能范围，[实施工单](tickets/modbussim.md)记录实现顺序。在仓库根目录运行 `make sim` 即可启动通用 Modbus TCP 模拟器，数据端口为 `1502`，本地面板端口为 `18082`。

## 启动命令

各目标在前台运行，按 Ctrl+C 停止。`make sim-all` 会同时启动下表七个实例。网络地址和面板都绑定到 `127.0.0.1`；串口目标在日志中打印各自的虚拟串口路径。

| Make 命令 | 设备与传输 | Modbus 端点 | 面板端口 |
|---|---|---|---|
| `make sim-tcp`（也可用 `make sim`） | 通用 Modbus TCP | `127.0.0.1:1502` | `18082` |
| `make sim-rtu-over-tcp` | 通用 RTU over TCP | `127.0.0.1:1503` | `18083` |
| `make sim-rtu-over-udp` | 通用 RTU over UDP | `127.0.0.1:1504` | `18084` |
| `make sim-rtu` | 通用串口 RTU | 日志中的 PTY | `18085` |
| `make sim-pa63-rtu` | PA63 串口 RTU | 日志中的 PTY | `18086` |
| `make sim-pa63-udp` | PA63 RTU over UDP | `127.0.0.1:20001` | `18087` |
| `make sim-iiia` | 馈电保护器 IIIA 串口 RTU | 日志中的 PTY | `18088` |

如果 TCP 端口 `1502` 已被占用，可以运行 `make sim SIM_TCP_PORT=11502` 或 `make sim-all SIM_TCP_PORT=11502`。把 EdgeLink 配置中对应的 TCP 通道端口也改为 `11502`。

## 四种通用传输

分别启动四个通用目标，或直接运行 `make sim-all`。启动 EdgeLink 前，复制 [通用四通道配置](../examples/modbussim-generic-config.json)，把 `/dev/pts/MODBUSSIM_GENERIC` 替换为 `sim-rtu` 打印的虚拟串口路径。仅测试 TCP 时，用 `make sim` 对接 [基础配置](../examples/basic-config.json)。

四路应该读到 `230.0 V`、`25.0 °C` 及各自递增的计数。可以在十进制地址 `16` 起测试写线圈和寄存器并读回。

## PA63 与馈电保护器 IIIA

- **PA63** 使用 `make sim-pa63-rtu` 与 `make sim-pa63-udp`，各自在独立终端运行。串口用 `9600 8N1`，UDP 用端口 `20001`，两路均为站号 `1`。在 [PA63 联调配置](../examples/modbussim-pa63-config.json)的副本中替换 `/dev/pts/MODBUSSIM_PA63`。读 `0x0600–0x0602` 应分别看到 `0.801 A`、`0.798 A`、`0.803 A`。可以写年份及三个时间字，再用 `03` 读回。
- **IIIA** 使用 `make sim-iiia`，串口配置为 `9600 8E1`，站号为 `10`。在 [IIIA 联调配置](../examples/modbussim-feeder-iiia-config.json)的副本中替换 `/dev/pts/MODBUSSIM_IIIA`。运行故障查询，索引设为 `0`。先查询默认“欠压”，再在模拟器页面切换为“过流”后查询。

把联调配置保存为 `/tmp/edgelink-sim.json` 后，执行以下命令。为每次验收创建新的数据目录，避免复用先前持久化的配置。

```sh
go run ./cmd/edgelink validate -config /tmp/edgelink-sim.json
sim_data=$(mktemp -d)
go run ./cmd/edgelink -config /tmp/edgelink-sim.json -data "$sim_data" -listen 127.0.0.1:18080
```

运行后可通过 GoDesk 或 `GET /api/v1/points` 查看测点。使用 EdgeLink 的 [手动报文接口](contracts/api.md)逐路读写验证。

## 本地面板

Make 目标会自动开启面板。打开启动日志提供的 URL，即可查看最近请求和响应，修改设备测量字段或选择故障预设。修改后，在 EdgeLink 或 GoDesk 查看下一次采集或手动触发查询。页面的“恢复默认值”操作复位当前实例。

模拟器与虚拟串口验证的是软件链路。七条连接的结果和复现步骤见 [进程级验收报告](tickets/modbussim-acceptance.md)。真实 RS485 电气条件、PA63 的 TCP 套接字兼容性和 IIIA 的历史故障刷新时序需要实机复验。
