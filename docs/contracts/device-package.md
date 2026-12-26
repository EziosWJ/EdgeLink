# 设备接入包契约（目标设计）

## 目录与版本

按 `packages/<manufacturer>/<model>/<package_version>/` 组织。`manifest.json` 为机器入口，`protocol.md` 追踪证据，`template.json` 声明测点、指令及脚本绑定，`business.lua` 编排业务。模拟器、测试、README 和报告见[接入指南](../protocol-onboarding.md)。源码包可先校验，验收交付包必须附报告。

以下为拟议清单样例，版本仅演示格式，不代表已发行的网关能力。

```json
{
  "schema_version": 1,
  "manufacturer": "demo",
  "model": "relay",
  "package_version": "1.0.0",
  "protocol_version": "demo-1",
  "firmware": ["demo"],
  "capabilities": ["realtime", "fault_history"],
  "requires": {
    "runtime": ">=1.2.0",
    "features": ["control.await", "record.commit"]
  },
  "state_version": 1
}
```

包版本使用语义化版本，协议及固件版本保留原文。能力枚举首批含 realtime、event_history、fault_history、inspection。每项须有用例或明确的阻塞记录。清单声明与扫描到的接口依赖取并集，缺少运行时能力时禁止启用。无法静态判断的调用在运行时再次校验。

## 生成与加载

复用[配置契约](config-model.md)中的设备模板、控制步骤和稳定 ID。模板引用包内脚本，构建时内联到原配置结构，禁止读取包外文件。简写由生成工具展开为完整参数化指令。展示展开后的功能码、零基地址、长度、参数范围与用途，禁止绕过宿主调度。重复安装相同内容不产生第二份实例，复制修改须换标识或版本。导出排除现场凭据、真实连接参数和授权。

## 安装前检查

| 等级 | 判据 | 处理 |
|---|---|---|
| error | 路径越界、未知格式、缺失引用、脚本编译失败、越界写、版本或现场配置冲突 | 阻止安装，定位文件与字段 |
| warning | 固件适用性未验证、存在分合闸等危险指令 | 展示影响，相关动作保持禁用 |
| info | 兼容性转换、复用既有依赖 | 记录转换结果 |

写地址、数量和动态参数组合须在声明范围内。真实设备写入含查询索引写入均需另行授权。导入、模拟通过或清单声明均不授予现场权限。加载后仍须逐次执行原有门禁与审计。

## P0 源码包绑定

包内 `template.json` 是单个模板。每项 `scripts[].source_file` 固定为根目录的 `business.lua`，不能同时带 `source`。加载器拒绝符号链接与非普通文件，按源码白名单的相对路径和原始内容计算摘要，排除报告及无关文件。源码总量上限 16 MiB，业务脚本沿用宿主 64 KiB 上限。运行时版本要求使用 `>=` 加完整语义版本。宿主提供实际版本及可用扩展。

`internal/devicepackage.Load` 使用内嵌 Schema 检查清单、模板、寄存器表和场景。写入范围由寄存器块及 allowed_values 约束，动态写当前支持布尔值和单字 uint16 有界参数。Draft 内联脚本，生成禁用设备与通道的完整配置，回环地址和站号 1 仅作占位。Compare 区分相同内容复用和同版本冲突。模拟器表不能授予现场写权限。

## 本地版本库和升级

`device package -import FILE -library DIR` 只安装到本地版本库。导入校验清单、摘要、报告和场景结果，拒绝未允许的 ZIP 路径。设备实例携带 package_version 和 state_version。可选 migration.json 为数组，例如 `[{"script":"sync","from":"old","to":"new"}]`。升级一个状态版本时按顺序重命名，回退时逆序反向执行。SQLite 事务同时提交状态和活跃配置版本。命名冲突会回滚整个事务。控制授权不得写入包，包设备的网关写入默认拒绝。
