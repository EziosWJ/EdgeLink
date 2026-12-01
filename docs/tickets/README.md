# EdgeLink 分阶段可执行工单总览（一条龙实现手册）

本目录包含 EdgeLink 从 `v0.1` 到 `v1.0` 的全部 **27 个可执行工单（T01–T27）**，严格对齐 `docs/contracts/` 与 `docs/engineering-plan.md`，供 Coding Agent 或工程师按序一条龙推进实现。

---

## 1. 一条龙执行规范（所有工单通用）

每个工单在执行前、中、后必须遵循以下统一纪律：
1. **先读契约**：实现前必读工单指定的 `docs/contracts/*.md` 对应章节，严禁偏离十三项架构决策。
2. **先测试后/同实现**：每个工单必须先建立或同步编写可复现的单元/集成测试，覆盖边界条件与异常路径。
3. **不建空壳包**：仅创建当前工单所需的包与文件，不提前堆砌未使用抽象。
4. **门禁验证**：每个工单完成前必须运行：
   - `go test -race ./...`
   - `go vet ./...`
   - 工单指定的专项测试（Fuzz / 交叉编译 / 故障注入等）
5. **诚实汇报**：明确区分仿真测试与真实硬件测试；若涉及架构方向变更，停止实现并先提交 ADR。

---

## 2. 里程碑与工单索引

| 里程碑 | 文件 | 工单列表 | 核心验收闭环 |
|---|---|---|---|
| **v0.1** | [v0.1.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.1.md) | `T01` 工程脚手架 · `T02` 自主 Modbus 编解码 · `T03` 四种传输与事务引擎 · `T04` 通道调度器与健康状态机 · `T05` 诊断环形缓冲与模拟集成 | 4 种模式通信 + 串行调度 + 报文诊断全绿 |
| **v0.2** | [v0.2.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.2.md) | `T06` 配置模型与全量静态校验 · `T07` 测点解析与虚拟点快照缓存 · `T08` 进程内事件总线与采集接通 · `T09` 基础查询 REST API 与 CLI 启动 | 配置驱动采集 + 实时点位查询 API 可运行 |
| **v0.3** | [v0.3.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.3.md) | `T10` 基础 JSON 规则引擎 · `T11` gopher-lua 沙箱与 API · `T12` 多步控制状态机与互斥 · `T13` 控制执行 REST API 与基础审计 | A=1 条件采集 + Lua 安全隔离 + 可控状态机 |
| **v0.4** | [v0.4.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.4.md) | `T14` 单库 edgelink.db 与迁移框架 · `T15` 异步批量历史与高优关键写 · `T16` 配额清理、满盘降级与历史/故障 API | SQLite WAL 持久化 + 满盘保护控制审计 |
| **v0.5** | [v0.5.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.5.md) | `T17` 转发框架与持久化续传队列 · `T18` MQTT & HTTP 适配器（含双向控制） · `T19` TCP & UDP 自定义报文适配器 · `T20` Modbus TCP 从站与异步写控制 | 断网续传 + 双向控制 + Modbus TCP 从站 |
| **v0.6** | [v0.6.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.6.md) | `T21` 配置草稿/版本库与 Diff 计划 · `T22` 通道/目标级局部热更新与失败恢复 · `T23` SSE 诊断流、抓包与手动报文 API | 不停无关通道热更新 + 完整调试诊断 API |
| **v0.7** | [v0.7.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v0.7.md) | `T24` 三架构静态构建与守护脚本 · `T25` 备份恢复 CLI 与 GoDesk 联调验收包 | amd64/arm64/armv7 单二进制 + 独立守护 |
| **v1.0** | [v1.0.md](file:///home/wangjian/projects/EdgeLink/docs/tickets/v1.0.md) | `T26` 64 设备并发长稳与掉电/满盘故障注入 · `T27` RSS/吞吐实测报告与 v1.0 发布清单 | 资源与可靠性验收数据闭环、正式发布 |
