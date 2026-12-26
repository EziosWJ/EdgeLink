# 从复位到报告

从仓库根执行现有基线。第一条只检查完整配置，第二条运行宿主和内建模拟器测试，均不能替代新业务脚本的运行验证。

```sh
go run ./cmd/edgelink validate -config examples/modbussim-feeder-iiia-config.json
go test -count=1 ./internal/script ./cmd/modbussim
```

1. 对源码包按 schemas/device-package/ 内同名 Schema 分别检查 manifest、template、simulator/registers 和 tests/scenarios。再核对跨文件引用、能力、版本冲突、参数边界与脚本编译。记录文件、字段或行号。用隔离副本验证缺引用、越界写、Lua 语法错误会被拒绝。未实现的检查列为阻塞。
2. 按 docs/modbussim.md 和 docs/contracts/modbussim.md 验证 IIIA。用 make sim-iiia 创建本轮 PTY，仅在临时完整配置中替换占位路径。核对进程和端点，隔离数据库和脚本状态，关闭无关通道及外发。TCP 仅用本轮回环监听。无法确认归属则停止连接。加载脚本并核实实际触发，结束回收实例。
3. 每例记录初值、动作、预期帧顺序、独立业务断言、超时与复位。IIIA 复位，写索引 0 读欠压 2。切过流后核对 8166 为 3，直接读 8121 仍为 2。再执行 F01，确认快照刷新。保存原始帧、执行详情和测量值，复位后重跑。多记录、覆盖及断电恢复需另行合成测试，见 docs/contracts/device-simulator.md。
4. 保留首次失败输入、预期与实际差异，定位模板、脚本或模拟器，修复后先跑失败例再全包回归。不得删除用例、放宽断言或为通过而改写预期。缺证或无新线索时留下最小复现与阻塞原因。
5. 从同一结果集生成 report.json 和 report.md，逐项列厂家型号、固件、协议与包版本、环境、功能编号、用例、预期、实际、证据路径、结论和待确认项。按范围分别统计模拟和实机的分母、通过、失败、阻塞、未执行，核对两份计数一致。未接实机明确写未执行。
