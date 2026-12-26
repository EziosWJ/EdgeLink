# EdgeLink 协议接入平台设计

当前实现范围和未验证项见[离线验收记录](tickets/protocol-acceptance.md)。适用标准 Modbus RTU/TCP。私有帧、现场控制授权和前端开发不在本轮交付范围。

## 两条工作路径

- 接入设备时按[接入指南](protocol-onboarding.md)从厂家证据生成[设备接入包](contracts/device-package.md)，在[隔离模拟器](contracts/device-simulator.md)验证，输出带版本的报告。未覆盖项必须可见。
- 开发平台时从[开发入口](protocol-development.md)选择工单。现有 [配置模型](contracts/config-model.md)、[控制引擎](contracts/rules-control.md)及 [GoDesk 集成](godesk-integration.md)继续有效。

## 从包到运行时

1. 工具检查文件、版本、引用、写入范围和运行时能力，将模板和脚本转换为当前完整配置的草稿。站号、串口、IP 和现场授权由部署环境绑定。导入不触发发布。
2. 周期测点走原采集调度。业务脚本通过[宿主 API](contracts/lua-extension.md)提交模板指令，控制引擎校验参数、调度和审计。指令结果只恢复对应设备、脚本和版本的等待者。
3. 宿主负责[记录与同步进度](contracts/device-records.md)。完成一次查询后让出通道，再决定是否继续下一条。禁止在数据库事务中等待设备。
4. 设备级队列、状态和错误计数独立。共享通道按设备公平调度，先满足实时采集预算，再分配历史批次。若请求耗时已超过周期预算，报告过载及实际延迟，禁止以无限积压隐藏问题。

## 兼容、升级和回退

现有完整 JSON、异步 Lua 接口、HTTP 响应和 GoDesk 工作流保留。旧配置不强制补清单。现有脚本变化可能重建整个 Runner，当前兼容检查也不能覆盖同版本原地修改。目标实现须比较实际内容，同一包版本内容冲突拒绝覆盖。

发布前构建候选实例，核对受影响设备、控制参数、点位引用、存储版本和设备授权。暂停受影响设备的新任务，限时排空旧请求；无法确认写入结果时保留审计并停止自动重发。对持久状态快照执行迁移，成功后原子切换版本和状态，丢弃过期回调。切换失败恢复旧实例及快照，保留历史业务记录和审计。已发生的物理动作无法通过软件回滚。无关设备继续采集。

## 决策依据

[交付边界](adr/0001-protocol-package.md) · [协程等待](adr/0002-lua-workflows.md) · [记录存储](adr/0003-device-records.md) · [热更新](adr/0004-device-hot-update.md) · [术语](../GLOSSARY.md)
