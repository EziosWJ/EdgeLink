# 馈电保护器 IIIA 离线接入样例

这是源码包。清单中的 demo、modbussim-iiia-1、simulation-only 和运行时下限 1.0.0 用于本仓库测试，未确认厂家固件或网关发行版本。协议依据、手算 PDU 和待核实项见 [protocol.md](protocol.md)。

## 在仓库根目录复现

使用项目 Go 环境和支持 Draft 2020-12 的 Python jsonschema。以下命令只检查文件和内存模型。

```sh
python3 schemas/device-package/test_schema.py -v
go test ./schemas/device-package ./internal/devicepackage -count=2 -v
go test ./cmd/modbussim -run FeederIIIA -count=2 -v
```

[验证代码](../../../schemas/device-package/iiia_test.go)加载接入包，对照[原单设备模板](../../modbussim-feeder-iiia-config.json)，逐帧比较请求、响应，并用网关测点解码器核对工程值。每例重新加载欠压初值和 Lua 状态。2000 ms 为本地测试超时，不能据此设置现场刷新等待。

| 用例 | 动作及检查 | 本地结果 |
|---|---|---|
| F01 | query_latest 按 query_fault 两步执行。select_overcurrent 切换预设，read_status 读当前代号，read_snapshot 直接读旧快照，再查询核对 14 个字段 | 通过 |
| F02 | read_status、read_measurements、read_switch_state 分别读取同名采集任务，核对 8 个测点。单独用模拟宿主检查业务脚本的正常、异常和缺测分支 | 通过 |
| F03 | invalid_index、write_readonly、unsupported_fc 分别模拟非法值、只读地址写入和不支持功能码，复读确认快照未变 | 通过 |

## 复用边界

- 从 manifest.json 加载。template.json 只含单个模板，scripts[].source_file 指向 business.lua。加载器将脚本内联到草稿的 source。脚本只读取当前故障并记录日志，不触发写操作。
- simulator/registers.json 中每个块从 address 起连续排列，长度等于 initial 的字数。behavior.lua 返回按初值创建请求处理函数的工厂。tests/scenarios.json 中 requests 与 responses 按下标一一对应。切换预设仅修改模拟状态，不产生 Modbus 请求。
- 复制修改时更换包版本或标识，复核模板版本及冲突。不得直接覆盖同版本模板。现场连接参数、设备实例和授权由部署方独立提供。写 8120 选择索引也需要单独授权。
- 已验证内存模型和现有 Go 模型。未执行串口联调、实机验证、多条历史同步或持久化，未生成发布验收报告。
