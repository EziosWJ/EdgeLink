# 协议平台离线验收记录

2026-12-26，Linux amd64，Go 1.26.5。当前工作树，无发布。协议依据见各样板 protocol.md。IIIA 使用仓库模拟器契约，另外五种为合成资料。真实高开协议、实机和物理 RS485 时序均未验证。

## 结果

| 阶段 | 已通过 | 失败注入及边界 |
|---|---|---|
| P0 | 原 IIIA 完整配置、禁用草稿、四份 Schema、脚本内联、基础类型与 Skill 引用核对 | 缺引用、越界、同版本冲突、包外链接和 Lua 语法错误均拒绝 |
| P1 | TestWaitBudget 的 50 ms 活跃预算跨 120 ms 等待恢复，取消后无写入。TestPersistentAPI 重开恢复 | TestInterruptedCommit 在提交前后终止子进程。TestRealSQLiteFull 限制页数制造 SQLITE_FULL。TestRecordRecovery 验证跨设备隔离及回滚 |
| P2 | TestMovingDirectory 验证移动目录、分批、失锚。TestCalendarRecovery 初次执行两项，停机 40 天后只补一次 | TestHistoryBacklog 用每帧 1 ms、周期 10 ms 的合成时钟调度 500 条双帧查询，轮询 111 次，最大延迟 3 ms。容差来自三次高优先级配额，不能外推到现场 |
| P3 | TestIsolated 包含 IIIA 双传输复位、离线回放与错误目标拒绝 | 第 2 帧注入超时、迟到、断开、异常及坏帧。TestSamples 对合成目录注入重复和覆盖 |
| P4 | TestDeviceLifecycle 从空目录运行六个子命令、核对 JSON 与 Markdown | 首次把倍率 0.1 改成 1，F01 第 1 帧得到 2300，预期 230。修正倍率后通过，原预期未改 |
| P5 | TestDeviceLibrary 验证重复导入、冲突及授权文件排除。TestPackageMigration 迁移后无关设备继续采集 | 第二个键重名引发 SQLite 唯一约束，先前重命名回滚，旧脚本可运行。GoDesk ext-edgelink 真实 HTTP 适配器只读检查 getActive、getStatus、getHealth。未运行完整桌面 UI 和外部发布 |
| P6 | 六类样板共 8 项，TCP 8/8，Linux RTU PTY 8/8，两种离线回放各 8/8。六个交付包均成功导入临时版本库 | 模拟 16 项中失败 0、阻塞 0、未执行 0。实机全部未执行，厂家协议待补 |

## 复现

在仓库根执行。每个用例独立创建模拟器、Lua VM 和临时 SQLite。测试需要回环套接字和 Linux PTY，回放不打开通信端点。

```sh
set -eu
root=$(mktemp -d)
go test -race -count=1 ./...
go vet ./...
python3 -B schemas/device-package/test_schema.py
go build -o "$root/edgelink" ./cmd/edgelink
bin="$root/edgelink"
"$bin" validate -config examples/modbussim-feeder-iiia-config.json
"$bin" device validate -dir examples/devices/feeder-iiia -out "$root/draft.json"
"$bin" validate -config "$root/draft.json"
for dir in examples/devices/*/; do
  name=$(basename "$dir")
  for mode in tcp rtu; do
    out="$root/$name/$mode"
    "$bin" device test -dir "$dir" -transport "$mode" -out "$out"
    "$bin" device replay -dir "$dir" -recording "$out/report.json" -out "$out-replay"
  done
  "$bin" device package -dir "$dir" -out "$root/$name.zip"
  "$bin" device package -import "$root/$name.zip" -library "$root/packages"
done
echo "$root"
```

本次产物在 `/tmp/edgelink-acceptance-F8uvzK/`，包含设备目录下的 report.json、report.md、双向帧及版本 ZIP。首次故障与修复结果在 `/tmp/p4-augjFA/`。最终竞态日志为 `/tmp/edge-final-race.log`。临时文件不进入源码包，清理后可用上述命令复现。

## 范围与限制

- 六类入口分别是 basic-meter、protection-relay、feeder-iiia、event-history、fault-history 和 daily-inspection。每包的场景与合成预期独立维护。附带 Skill 和类型文件由并行工作负责，当前仍描述 P0 基线。扩展接口以本工作树的契约、命令帮助与测试为准。未另派 Agent 复现。
- 模拟使用站号 10、逻辑时钟、FC03/04 与字寄存器写入。simulate 是有限场景运行，结束即释放端点。离线业务夹具使用控制步骤编译器、点位解码、脚本 Runner 及真实记录事务，未走现场发布和设备授权。模拟器不支持任意私有帧、所有网关控制前置条件或任意抓包格式。
- 业务记录的去重保证止于身份保留期。现场授权不属于接入包，本工作树对含 package_version 的设备拒绝网关写步骤与手工写。旧配置继续使用原控制门禁。归档采用文件白名单，人工写进说明或脚本的敏感信息仍需交付前审查。摘要只校验内容一致性，不证明发布者身份。
- 迁移仅支持相邻版本内同脚本的持久键重命名。进度不能借迁移脚本直接改写。变更点表或采集任务仍可能要求重启所属通道。无关通道保持运行。主机掉电、系统级磁盘故障及设备真实动作未执行。
