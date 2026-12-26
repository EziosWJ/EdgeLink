# Lua 扩展契约（目标设计）

沿用[现行沙箱和控制约束](rules-control.md)。以下为拟议接口，现有 control.execute 仍返回执行 ID 和错误。业务脚本不能直接操作串口、网络、数据库或文件。

| 接口 | 返回和语义 |
|---|---|
| `control.await(id, params, opts?)` | 成功返回结果表、nil，失败返回 nil、错误。opts 可带 timeout_ms、idempotency_key |
| `state.load(key, default)` | 返回持久值和 nil，仅键不存在时使用 default。存储错误单独返回 |
| `state.save(key, value)` | 返回 ok、err，按设备实例和脚本 ID 隔离，重启可恢复 |
| `state.get/set` | 保留原内存语义，禁止依赖其跨重启恢复 |
| `schedule.daily(time, fn, opts)` | 按指定时区的 HH:MM 注册巡检 |
| `schedule.every(interval, fn, opts)` | 按正周期注册，沿用宿主频率限制 |

## 等待与取消

成功结果含 exec_id 和按模板步骤排序的 steps，各读步骤在 read_fields 下提供解码字段。错误含 code、message、retryable 和可用的 exec_id。区分参数错误、拒绝、队列满、通讯超时、取消、设备异常及写结果未知。未知写结果禁止自动重发。

提交后挂起协程，恢复前核对设备、脚本、运行版本和执行 ID。执行完成、超时与取消只允许一个终态，迟到响应仅留审计。拒绝等待自身执行链或已持有通道的嵌套请求。关闭或升级取消等待，重启从持久进度恢复，不序列化协程栈。

## 执行预算

当前 internal/script/runner.go 中单次默认 200 ms、上限 2 s，周期下限 500 ms，队列容量 32。扩展后分别限制脚本活跃执行预算、单次通讯等待和任务总时长。挂起仅暂停活跃预算，恢复时沿用剩余额度。并发数、循环步数、批量和重试均有有限上限，由宿主强制执行。任务耗尽配额时终止并归属到设备与脚本，释放资源，其他设备不受该任务阻塞。

## 巡检计划

在脚本初始化阶段注册。建议 opts 指定稳定计划 ID、时区和错过策略 skip 或 run_once。用设备、计划 ID 和计划时刻标识一次运行；重启后合并补执行，同计划不并发。记录计划时间、实际时间、测点质量、结果和异常。缺测或过期数据不得判为巡检正常。

## 实现约定（源码工作树）

设备脚本的 control.await 在独立协程中执行，on_control 回调禁止嵌套等待。每次运行总长至多 60 秒，最多等待 32 次，每次默认 5 秒、上限 30 秒。超时结束观察，已受理指令仍按原控制审计落地。活跃预算沿用 timeout_ms。旧 control.execute 语义不变。

巡检脚本用 on_interval 指定检查分辨率，首次调度在设备作用域注册最多 16 个计划。声明计划后，后续触发只运行到期回调。every 使用毫秒，最短 500 毫秒且不得短于分辨率。daily 使用 HH:MM 和显式 IANA timezone。opts.id 在本脚本内唯一，opts.missed 取 skip 或 run_once。回调收到 planned_ms 和 actual_ms。inspection/脚本ID/计划ID 保存计划时刻、实际时间和读取质量，无读数标为 unverified。
