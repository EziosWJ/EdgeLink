# 源码包与完整配置

从仓库根读取 docs/contracts/device-package.md、config-model.md 和 rules-control.md（后两份同目录）。核对 schemas/device-package/ 下对应版本的 manifest.schema.json、template.schema.json 和场景 Schema。缺失时记录未验证项。按 packages/<manufacturer>/<model>/<package_version>/ 归档。

1. manifest.json 使用 schema_version 1，填写 manufacturer、model、语义化 package_version、原文 protocol_version、firmware 数组、capabilities 数组、requires.runtime 版本约束、requires.features 数组和 state_version。按实际范围选 realtime、event_history、fault_history、inspection，每项对应测试或阻塞原因。契约演示版本不能作为已发布版本依据。合并声明和代码扫描依赖，动态调用仍需宿主检查。
2. template.json 取完整配置 templates 数组中的单个对象。沿用稳定 ID，核对 tasks、points、control_templates、scripts 及其引用。检查每个字段所占字与读块边界。展开所有写步骤（含清理）核查功能码、地址、数量、用途、参数上下界及组合。危险动作和固件不明的动作保持禁用。
3. P0 包内 scripts 数组元素示例（核对目标版本绑定契约）：

```json
{"id":"scr_monitor","name":"状态观察","enabled":true,"source_file":"business.lua","trigger":{"mode":"on_interval","interval_ms":1000}}
```

只引用包根 business.lua，拒绝路径逃逸、外部链接及同时提供 source。构建时将脚本文本内联为 scripts[].source，移除 source_file。完整配置另需通道、设备和模板引用，草稿默认禁用设备与通道。旧配置无需添加清单。

4. 查询选择与读取保留在同一条控制模板的 steps。IIIA 的 query_fault 用 uint16 参数 index，min=max=0，先 modbus_write 再 modbus_read，read_fields 使用实际地址。若改用控制编排，control_templates[].script_id 引用同模板已启用的 on_control 脚本，与 steps、cleanup_steps 互斥。
5. 补 protocol.md、README.md（版本、复现步骤和限制）、simulator/registers.json、simulator/behavior.lua、tests/scenarios.json，交付时附 report.md 和 report.json。后续模拟器文件的执行取决于目标工具支持。相同内容重复导入避免重复实例，同版本不同内容拒绝覆盖，修改后换版本。包内排除真实端点、凭据和授权。
