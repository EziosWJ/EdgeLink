# 开发 Agent 入口

适用于实现协议平台。新设备配置请读[设备接入指南](protocol-onboarding.md)。本文档描述后续开发任务，未实现的命令不得作为现有工具调用。

1. 读[总体设计](protocol-design.md)和[术语](../GLOSSARY.md)，从[工单](tickets/protocol-platform.md)选择依赖已通过的最早任务。首项是 P0。
2. 按工单链接阅读契约，对照现有 internal/config、internal/control、internal/script 和 cmd/modbussim，先记录差异，再写失败用例。
3. 用 [IIIA 配置](../examples/modbussim-feeder-iiia-config.json)和[联调说明](modbussim.md)验证现有行为。新增能力用合成协议明确标识，禁止将合成结果写成厂家验证结论。
4. 按[工单总览](tickets/README.md)执行适用门禁。提交变更清单、实际命令、测试结果、证据路径、兼容性影响、未覆盖项与下一项依赖。未通过的依赖保持阻塞。
5. 更新契约、示例与接口声明，保留现有接入方式。不得连接现场设备或自动发布。
