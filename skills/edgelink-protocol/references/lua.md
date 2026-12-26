# 业务 Lua 版本核对

在 LuaLS 的 workspace.library 中加入仓库 types/edgelink 的绝对路径，runtime.version 选 Lua 5.1。runtime.lua 仅供编辑器读取，不要 require 或拼入业务代码。以 internal/script/api.go、runner.go、sandbox.go 为准。模拟器脚本和转发转换脚本有各自的环境。

## 当前宿主

触发时直接运行脚本正文。on_point_change 在 trigger.points 声明关注点，on_interval 间隔至少 500 ms，on_control 用 `local params = ...` 接收参数。单次默认 200 ms、最高 2000 ms，队列 32。禁止忙等、直接访问网络、文件、串口和数据库。使用 log 代替 print，避免 require 和 string.format。

```lua
local p = point.get("current_fault_code")
if not p or p.quality ~= "good" or p.value == nil then
    log.warn("F02 当前故障不可用")
    return
end
log.info("F02 当前故障", {code = p.value})
```

- point.get 返回缓存快照或 nil，时间为可缺省的 RFC3339Nano 字符串。point.set 仅写虚拟点。task.trigger 异步提交，task.enable 只控制条件任务。上述写入和任务方法返回布尔值和可空错误字符串。
- control.execute(id, params, opts) 必传参数表，可选 opts.idempotency_key。成功返回执行 ID 和 nil，失败返回 nil 和错误字符串。用执行详情核对 steps[].read_fields。禁止用固定等待或缓存代表查询结果，禁止嵌套等待本设备控制，未知写结果不得自动重发。
- state.get(key) 缺失返回 nil。state.set(key, value) 返回布尔值和可空错误字符串，nil 删除。脚本私有内存限 256 键，单值预算 4096 字节。表用字符串键或从 1 开始的连续数组，禁止混合及循环引用。log.info/warn 可带字段表，无返回值。

## 规划，当前不可调用

按 docs/contracts/lua-extension.md 和 docs/contracts/device-records.md 核对，阶段号不代表发布版本。

- P1 的 control.await 计划返回含 exec_id、steps 的结果或结构化错误。state.load/save 计划跨重启保存独立状态。
- P1 的 record.save 保存独立记录，record.exists/query 用于查找，record.checkpoint 取进度。关联进度用 record.commit 在事务内比较 expected_checkpoint、去重、写记录并推进 checkpoint，失败保留原进度。不得用 state.save 分开推进。
- P2 的 schedule.daily/every 和历史同步库依赖前序能力。缺少稳定身份时注明重复风险，锚点丢失报告缺口。
