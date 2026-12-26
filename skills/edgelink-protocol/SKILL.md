---
name: edgelink-protocol
description: 根据厂家手册、点表或授权报文，在 EdgeLink 中接入或复核 Modbus RTU/TCP 设备，编写设备包、Lua 业务脚本和隔离模拟验收报告。平台内部功能开发请走 docs/protocol-development.md。
---

# EdgeLink 设备接入

先定位目标 EdgeLink 工作树，读取 `docs/protocol-onboarding.md` 和 `GLOSSARY.md`。本文的仓库路径均相对该工作树，下面的参考链接相对已安装的 Skill。缺少目标版本时先整理协议证据，标记无法核实的接口和测试。

1. 按[协议分析](references/protocol.md)先写 protocol.md，给每项功能编号并标明证据来源。
2. 按[清单和模板](references/package.md)核对目标版本 Schema，生成源码包。优先核查 `examples/devices/feeder-iiia/` 的适用范围。
3. 按[脚本接口](references/lua.md)逐一核对宿主实现和清单依赖。缺少能力时禁用相关功能，继续独立部分。
4. 按[隔离验收](references/acceptance.md)复位重跑并交付证据。只连接本轮创建且已确认归属的模拟器。禁止现场连接、自动发布和导出凭据或授权。

区分现行完整配置、P0 源码包和后续规划。工单阶段与 Schema 版本均不能证明运行时可用。不要调用规划中的 `edgelink device init/validate/simulate/test/replay/package`。先查目标版本实现和帮助。
