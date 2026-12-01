# EdgeLink 配置数据模型契约（Config Model Contract）

- 文档版本：v0.1
- 状态：详细设计评审基线
- 关联架构决策：D02（设备模板与实例）、D03（测点模型与解析）、D08（配置发布）、D13（部署与集成）
- 规模设计基线：约 8 路 RS485 + 若干网络通道（10–20 路并发），默认 64 台设备、约 1,000–2,000 个测点。

---

## 1. 设计目标与原则

1. **配置与运行分离**：所有配置持久化在 `edgelink.db` 的配置表中，分为 `draft`（草稿）与 `published`（运行快照）两个边界，并支持完整的 JSON 导入导出。
2. **层次清晰、模板复用**：采用 `Channel（通信通道）→ DeviceInstance（设备实例）→ Task（采集任务）→ Point（测点）` 四层模型；同型号设备通过 `DeviceTemplate（设备模板）` 复用寄存器块、点位解析、虚拟点、基础规则、控制模板与脚本。
3. **零基内部地址**：所有 Modbus 地址在配置模型与运行时内部统一采用**零基偏移（0-based offset，0–65535）**。前端/GoDesk 插件可按需做常见 PLC 编号（如 `40001`、`30001`）与零基偏移的展示转换。
4. **64 位精度保护**：`int64` / `uint64` 的测点常量、阈值、上下限及接口数值在需要无损传递的场景使用字符串或明确类型包装，避免 IEEE-754 float64 JSON 转换丢失精度（超过 $2^{53}-1$）。
5. **精简务实**：首版不做复杂的分布式配置中心或多租户命名空间，单实例单配置树，校验清晰、错误可定位。

---

## 2. 稳定 ID、命名与类型系统

### 2.1 稳定 ID 规范

所有可引用实体必须具备稳定字符串 ID，用于跨实体引用、事件路由、历史存储、控制审计与配置 Diff：

- **格式正则**：`^[a-z][a-z0-9_-]{1,63}$`（2–64 字符，小写字母开头，仅允许小写字母、数字、下划线、连字符）。
- **推荐前缀约定**（非强制校验，便于人工阅读）：
  - 通道：`ch_`（如 `ch_rs485_1`、`ch_tcp_meter`）
  - 模板：`tpl_`（如 `tpl_chint_dtsu666`）
  - 设备实例：`dev_`（如 `dev_meter_01`）
  - 采集任务：`task_`（如 `task_fast_vi`）
  - 测点/虚拟点：`pt_` / `vpt_`（模板内局部唯一；全局键为 `<device_id>.<point_id>`）
  - 规则：`rule_`
  - 脚本：`scr_`
  - 控制模板：`ctrl_`
  - 转发目标：`fwd_`
  - 从站映射：`map_`
- **全局测点引用语法**：`<device_id>.<point_id>`（例如 `dev_meter_01.pt_voltage_a`）。模板内部规则/公式/控制引用本设备测点时，允许直接写 `<point_id>`，实例化时自动绑定当前 `<device_id>`。

### 2.2 测点数据类型（`data_type`）

| `data_type` | 位宽 | 寄存器数（16-bit） | 适用功能码 | 说明 |
|---|---:|---:|---|---|
| `bool` | 1 bit / 16 bit | 1（或线圈 1 bit） | 01, 02, 03, 04 | 线圈/离散输入直接为 bool；寄存器配合 `bit_offset`（0–15）提取 |
| `int16` | 16 bit | 1 | 03, 04 | 有符号 16 位整型 |
| `uint16` | 16 bit | 1 | 03, 04 | 无符号 16 位整型 |
| `int32` | 32 bit | 2 | 03, 04 | 有符号 32 位整型 |
| `uint32` | 32 bit | 2 | 03, 04 | 无符号 32 位整型 |
| `int64` | 64 bit | 4 | 03, 04 | 有符号 64 位整型（JSON 工程值以 string 或精确整型表达） |
| `uint64` | 64 bit | 4 | 03, 04 | 无符号 64 位整型（JSON 工程值以 string 或精确整型表达） |
| `float32` | 32 bit | 2 | 03, 04 | IEEE-754 单精度浮点 |
| `float64` | 64 bit | 4 | 03, 04 | IEEE-754 双精度浮点 |
| `string` | `8 * byte_len` | `ceil(byte_len/2)` | 03, 04 | ASCII/UTF-8 定长字符串，支持去尾 `\0` 与空格 |

### 2.3 字节序与寄存器字序（`byte_order`）

Modbus 标准为大端（Big-Endian）。多字节/多寄存器类型通过统一的 `byte_order` 枚举描述（A 为最高字节）：

| `byte_order` | 16-bit 字节序 | 32-bit 4 字节排列 | 64-bit 8 字节排列 | 常见工业俗称 |
|---|---|---|---|---|
| `ABCD`（默认） | `AB` | `A B C D` | `A B C D E F G H` | Big-Endian（标准 Modbus） |
| `CDAB` | `AB` | `C D A B` | `G H E F C D A B` | Word-Swap / Little-Endian Word |
| `BADC` | `BA` | `B A D C` | `B A D C F E H G` | Byte-Swap |
| `DCBA` | `BA` | `D C B A` | `H G F E D C B A` | Little-Endian |

- 仅当 `data_type` 为 16/32/64 位数值类型时生效；`string` 额外支持 `string_swap_bytes: bool`（是否交换每 16 位寄存器内的两字节）。

### 2.4 数值变换与工程值

物理测点从原始寄存器字节解码为 `raw_value` 后，按以下固定顺序生成 `eng_value`（工程值）：

1. **位提取**（仅 `bool` 且来自寄存器 `03`/`04`）：`(uint16 >> bit_offset) & 1 == 1`。
2. **线性缩放**（可选）：`val = raw * scale + offset`（默认 `scale = 1.0`, `offset = 0.0`）。
   - 注意：当 `data_type` 为 `int64`/`uint64` 且 `scale == 1 && offset == 0` 且无 `formula` 时，**严禁转为 float64**，直接保持 64 位整型精度。
3. **表达式公式**（可选 `formula`）：轻量四则运算与基础函数（`abs`, `min`, `max`, `round`, `clamp`），变量 `x` 表示缩放后的值。
4. **枚举映射**（可选 `enum_map`）：将整型值映射为可读标签（仅作元数据/展示辅助，不改变底层数值比较语义）。
5. **越界检查**（可选 `min_valid` / `max_valid`）：若配置了有效范围且 `eng_value` 越界，则质量标记为 `invalid`（见 `runtime.md`），不覆盖 `last_good_value`。

---

## 3. 顶层配置包结构（Config Bundle）

配置导入/导出与发布快照采用统一顶层 JSON 结构：

```json
{
  "schema_version": 1,
  "revision": 12,
  "exported_at": "2026-11-30T22:00:00Z",
  "system": {
    "node_id": "gw-edge-01",
    "history_retention_days": 7,
    "history_max_mb": 256,
    "forward_queue_max_mb": 64,
    "diag_ring_capacity": 2000
  },
  "channels": [],
  "templates": [],
  "devices": [],
  "rules": [],
  "scripts": [],
  "forward_targets": [],
  "modbus_slave": {
    "enabled": false,
    "listen_addr": "0.0.0.0:5020",
    "unit_id": 1,
    "mappings": []
  }
}
```

---

## 4. 核心实体 JSON Schema 与示例

### 4.1 通信通道（`Channel`）

支持四种传输模式：`rtu`、`tcp`、`rtu_over_tcp`、`rtu_over_udp`。

```json
{
  "id": "ch_rs485_1",
  "name": "1号RS485电表总线",
  "enabled": true,
  "mode": "rtu",
  "serial": {
    "device": "/dev/ttyS1",
    "baud_rate": 9600,
    "data_bits": 8,
    "parity": "N",
    "stop_bits": 1
  },
  "network": null,
  "timing": {
    "inter_tx_gap_ms": 100,
    "read_timeout_ms": 500,
    "write_timeout_ms": 1000,
    "read_retries": 1,
    "offline_fail_threshold": 3,
    "offline_probe_interval_ms": 5000,
    "reconnect_backoff_min_ms": 1000,
    "reconnect_backoff_max_ms": 30000
  }
}
```

网络通道示例（`tcp` / `rtu_over_tcp` / `rtu_over_udp`）：

```json
{
  "id": "ch_tcp_plc1",
  "name": "车间PLC网关",
  "enabled": true,
  "mode": "tcp",
  "serial": null,
  "network": {
    "host": "192.168.10.20",
    "port": 502,
    "connect_timeout_ms": 2000,
    "idle_timeout_ms": 60000,
    "strict_udp_source": true
  },
  "timing": {
    "inter_tx_gap_ms": 50,
    "read_timeout_ms": 500,
    "write_timeout_ms": 1000,
    "read_retries": 1,
    "offline_fail_threshold": 3,
    "offline_probe_interval_ms": 5000,
    "reconnect_backoff_min_ms": 1000,
    "reconnect_backoff_max_ms": 30000
  }
}
```

**字段约束**：
- `mode == "rtu"` 时 `serial` 必填且 `network` 为空；其余三种模式 `network` 必填且 `serial` 为空。
- `parity` 枚举：`"N"`（无）、`"E"`（偶）、`"O"`（奇）；`data_bits` 仅允许 `7` 或 `8`；`stop_bits` 仅允许 `1` 或 `2`。
- `inter_tx_gap_ms` 范围 `[0, 10000]`，默认 `100`；`read_retries` 范围 `[0, 5]`，默认 `1`（仅适用于读事务，控制写永不沿用该重试）。

---

### 4.2 设备模板（`DeviceTemplate`）

模板带语义化版本号 `version`（如 `"1.0.0"`），支持独立 JSON 导入/导出。模板主键为 `(id, version)`。

```json
{
  "id": "tpl_power_meter",
  "version": "1.0.0",
  "name": "通用三相电表模板",
  "description": "支持电压电流功率采集与继电器分合闸控制",
  "tasks": [
    {
      "id": "task_vi",
      "name": "电压电流快采",
      "mode": "periodic",
      "interval_ms": 1000,
      "function_code": 3,
      "start_address": 0,
      "quantity": 10,
      "priority": "normal",
      "enabled": true
    },
    {
      "id": "task_fault_detail",
      "name": "故障详情条件采集",
      "mode": "conditional",
      "interval_ms": 1000,
      "function_code": 3,
      "start_address": 100,
      "quantity": 10,
      "priority": "normal",
      "enabled": false
    }
  ],
  "points": [
    {
      "id": "pt_voltage_a",
      "name": "A相电压",
      "task_id": "task_vi",
      "address": 0,
      "data_type": "uint16",
      "byte_order": "ABCD",
      "scale": 0.1,
      "offset": 0,
      "unit": "V",
      "min_valid": 0,
      "max_valid": 500,
      "stale_after_ms": 5000,
      "history": {
        "policy": "deadband",
        "deadband": 0.5,
        "min_interval_ms": 5000
      }
    },
    {
      "id": "pt_fault_flag",
      "name": "故障总标志",
      "task_id": "task_vi",
      "address": 9,
      "bit_offset": 0,
      "data_type": "bool",
      "stale_after_ms": 5000,
      "history": {
        "policy": "on_change"
      }
    }
  ],
  "virtual_points": [
    {
      "id": "vpt_over_voltage",
      "name": "过压告警标志",
      "data_type": "bool",
      "source": "expression",
      "expression": "pt_voltage_a > 250",
      "depends_on": ["pt_voltage_a"],
      "history": {
        "policy": "on_change"
      }
    }
  ],
  "control_templates": [
    {
      "id": "ctrl_trip_relay",
      "name": "继电器分闸",
      "script_id": "",
      "params": [
        {
          "name": "target_state",
          "type": "uint16",
          "required": true,
          "min": 0,
          "max": 1
        }
      ],
      "preconditions": [
        {
          "point": "pt_voltage_a",
          "op": "lt",
          "value": 450,
          "require_good_quality": true
        }
      ],
      "steps": [
        {
          "id": "step_write",
          "type": "modbus_write",
          "function_code": 6,
          "address": 200,
          "value_expr": "params.target_state",
          "timeout_ms": 1000
        },
        {
          "id": "step_wait",
          "type": "delay",
          "delay_ms": 300
        },
        {
          "id": "step_confirm",
          "type": "read_back",
          "function_code": 3,
          "address": 200,
          "data_type": "uint16",
          "expected_expr": "params.target_state",
          "timeout_ms": 1000
        }
      ],
      "cleanup_steps": []
    }
  ],
  "rules": [
    {
      "id": "rule_fault_detail_poll",
      "name": "故障标志为1时启用详情采集",
      "type": "conditional_task",
      "when": {
        "op": "eq",
        "point": "pt_fault_flag",
        "value": true
      },
      "target_task_id": "task_fault_detail"
    }
  ],
  "scripts": []
}
```

**控制编排脚本（`control_templates[].script_id`）**：
- 可选的同模板 `on_control` 脚本 ID，用于替代 `steps`/`cleanup_steps` 完成复杂编排；配置校验要求三者互斥且脚本已启用。
- 控制引擎在受理、设备互斥与审计落盘后调用该脚本，参数以脚本的第一个可变参数表传入（`local params = ...`），脚本执行结果决定控制执行状态。

**任务模式（`task.mode`）**：
- `periodic`：周期轮询，`interval_ms` 必填（建议 ≥ 50ms）。
- `conditional`：条件采集，仅当绑定规则条件为真时按 `interval_ms` 执行；条件转假时停止调度并将下属测点标记为 `paused`（保留最后有效值）。
- `event`：事件触发，不自动周期轮询，仅在规则边沿或 Lua `task.trigger()` 调用时执行一次。

**历史策略（`history.policy`）**：
- `none`（默认）：不写入历史表。
- `periodic`：按 `interval_ms` 周期落盘。
- `on_change`：工程值变化时落盘。
- `deadband`：与上次落盘值差值 `>= deadband` 时落盘（可配合 `min_interval_ms` 限频）。
- `all`：每次有效采集均落盘。
- `on_event`：仅由规则或脚本显式触发时落盘。

---

### 4.3 设备实例（`DeviceInstance`）

设备实例绑定特定 `(template_id, template_version)`，仅填写稳定 ID、所属通道、从站地址及可选的差异覆盖项。

```json
{
  "id": "dev_meter_01",
  "name": "1号配电柜电表",
  "enabled": true,
  "channel_id": "ch_rs485_1",
  "slave_id": 1,
  "template_id": "tpl_power_meter",
  "template_version": "1.0.0",
  "overrides": {
    "task_intervals_ms": {
      "task_vi": 500
    },
    "point_history": {
      "pt_voltage_a": { "policy": "periodic", "interval_ms": 10000 }
    },
    "params": {
      "rated_current": 100
    }
  }
}
```

**约束**：
- `slave_id` 范围：`1–247`（首版明确禁止 `0` 广播写与 `248–255` 保留地址）。
- 同一 `channel_id` 下，`slave_id` 必须唯一。
- `template_id` + `template_version` 必须存在于配置包的 `templates` 列表中。

---

### 4.4 全局规则与脚本（`Rule` / `Script`）

模板内的规则/脚本作用于单台设备；顶层 `rules` / `scripts` 支持跨设备联动（测点引用必须使用完整 `<device_id>.<point_id>`）。详细语义与 Lua 沙箱限制见 [rules-control.md](file:///home/wangjian/projects/EdgeLink/docs/contracts/rules-control.md)。

---

### 4.5 转发目标（`ForwardTarget`）

支持 `mqtt`、`http`、`tcp_custom`、`udp_custom` 四种适配器，每个目标独立队列与确认配置。

```json
{
  "id": "fwd_cloud_mqtt",
  "name": "云端MQTT上报",
  "enabled": true,
  "type": "mqtt",
  "trigger": {
    "mode": "periodic",
    "interval_ms": 5000,
    "on_change_points": ["dev_meter_01.pt_fault_flag"]
  },
  "points": ["dev_meter_01.pt_voltage_a", "dev_meter_01.pt_fault_flag"],
  "format": "json_default",
  "transform_script_id": "",
  "mqtt": {
    "broker": "tcp://192.168.1.100:1883",
    "client_id": "edgelink-gw-01",
    "username": "",
    "password": "",
    "topic": "edgelink/gw-01/telemetry",
    "qos": 1,
    "control_sub_topic": "edgelink/gw-01/control/req",
    "control_ack_topic": "edgelink/gw-01/control/ack"
  },
  "queue": {
    "max_items": 50000,
    "max_bytes": 16777216,
    "batch_size": 50,
    "retry_min_ms": 1000,
    "retry_max_ms": 60000,
    "max_payload_bytes": 65536
  }
}
```

---

### 4.6 Modbus 从站映射（`ModbusSlave`）

首版仅支持 Modbus TCP Server。将真实测点与虚拟测点映射到独立的从站地址空间，写映射必须指向 `control_template_id`。

```json
{
  "enabled": true,
  "listen_addr": "0.0.0.0:5020",
  "unit_id": 1,
  "status_base_address": 9000,
  "mappings": [
    {
      "id": "map_v_a",
      "register_type": "holding",
      "address": 0,
      "data_type": "uint16",
      "byte_order": "ABCD",
      "access": "ro",
      "source_point": "dev_meter_01.pt_voltage_a",
      "quality_register": 9100,
      "scale": 10.0,
      "offset": 0
    },
    {
      "id": "map_trip_cmd",
      "register_type": "holding",
      "address": 100,
      "data_type": "uint16",
      "byte_order": "ABCD",
      "access": "wo",
      "control_binding": {
        "device_id": "dev_meter_01",
        "control_template_id": "ctrl_trip_relay",
        "param_name": "target_state",
        "status_register": 9000
      }
    }
  ]
}
```

---

## 5. 完整校验规则（Publish Gate）

配置在从草稿进入发布前，必须通过**全量静态校验**，返回结构化错误列表（包含 `code`, `path`, `message`），任意 `error` 级别问题都会阻止发布：

| 校验类别 | 规则详情 |
|---|---|
| **ID 与唯一性** | 所有实体 ID 符合正则；同级集合内无重复 ID；同通道内 `slave_id` 无重复且在 `1–247` |
| **引用完整性** | 设备引用的 `channel_id`、`(template_id, template_version)` 必须存在；测点引用的 `task_id` 必须存在；规则/转发/从站引用的 `device_id.point_id` 与 `control_template_id` 必须存在 |
| **地址与长度** | 测点地址必须落在所属 `task` 的 `[start_address, start_address + quantity)` 范围内，且占用寄存器数不越界；功能码与 `data_type` 兼容（`01`/`02` 仅允许 `bool`）；单次读数量符合 Modbus 协议上限（线圈/离散输入 ≤ 2000，寄存器 ≤ 125） |
| **虚拟点依赖环** | 构建所有虚拟点的有向依赖图，执行拓扑排序；发现环路直接拒绝发布 |
| **从站地址冲突** | 同一 `register_type`（`coil`/`discrete`/`holding`/`input`）下，所有映射区间 `[address, address + reg_count)` 不得重叠，且不得与 `status_register` 重叠 |
| **从站写绑定** | `access` 为 `wo` 或 `rw` 的映射必须提供有效的 `control_binding`，禁止直接覆写物理测点缓存 |
| **配额合理性** | `history_max_mb >= 16`、`forward_queue_max_mb >= 8`；所有转发目标 `max_bytes` 总和建议不超过 `forward_queue_max_mb`（超出给 warning 或拒绝） |
| **模板版本兼容** | 设备升级绑定模板版本时，检查原有 `overrides`、全局规则、转发目标、从站映射引用的 `point_id` 与 `control_template_id` 在新版本中是否仍存在且类型兼容 |

---

## 6. 模板版本与配置迁移策略

1. **模板不可变快照**：一旦某 `(template_id, version)` 被已发布版本引用，修改模板内容时推荐递增 `version`（例如 `1.0.0 → 1.1.0`），避免暗中破坏旧实例；在草稿态允许直接编辑未发布版本。
2. **实例显式升级**：设备实例不自动跟随最新模板版本，必须显式修改 `template_version` 并走统一校验与发布流程。
3. **Config Schema 迁移**：顶层配置包携带整型 `schema_version`（首版为 `1`）。未来升级时在导入/加载入口执行确定性迁移函数 `MigrateV1ToV2(raw []byte) ([]byte, error)`，并在 SQLite 的 `config_revisions` 表中保留原始版本 JSON，确保跨版本可审计与可降级。
4. **敏感字段脱敏**：导出配置时默认支持 `redact_secrets=true`（将 MQTT password、HTTP Authorization 等替换为 `***`），诊断日志绝不打印凭据字段。
