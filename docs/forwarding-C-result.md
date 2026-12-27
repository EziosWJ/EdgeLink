# 任务 C · Core 转发服务与运行状态

2026-12-28，EdgeLink 工作区增量开发。依据同级 ext-edgelink 的 forwarding-contract.md 和 forwarding-acceptance.md。仅用 Linux amd64、Go 1.26.5、临时 SQLite、回环随机端口、临时证书和 Linux PTY。未操作现场设备，未修改工作台。

## 交付

- config 增加 modbus_rtu_slave、opcua_server。旧配置缺项保持关闭。校验共享映射、串口冲突、UA 节点与监听参数。差异和发布摘要新增 modbus_rtu_slave_changed、opcua_server_changed。共享点表变化会重建已启用的 RTU，单独切换 TCP 保留 RTU 实例。UA 节点、设备或模板变化会重建 UA 服务。
- Bundle JSON 保留顶层和四个转发配置子树中的未知成员，含按 ID 重排的映射、节点、目标和旧控制绑定。默认脱敏导出省略没有脱敏规则的扩展成员。保留原有显式非脱敏导出功能，不能将该导出用作公开点表。
- app 接入启动、发布、失败补偿、回滚和关闭。服务启动失败通过现有校验响应返回字段路径和原因。恢复会重建受影响的实例，旧连接可能断开，计数重新开始。若原端口也被占用，记录恢复错误并报告服务不可用。
- GET /api/v1/forwarding/status 使用 Core 的 writeJSON，正文直接含 services 和 targets。服务状态来自实际监听或串口打开结果。TCP clients 为已接受连接数，UA 为会话数，RTU 为 null。requests 统计本站 Modbus 请求或 UA 服务请求，errors 涵盖帧错误、异常响应、UA 通道拒绝、服务错误和写拒绝等。时间为 UTC。停用实例计数为 null。
- 目标按 ID 汇总队列深度和脱敏错误。MQTT 使用客户端连接状态，tcp_custom 使用当前持有的连接，静默断线需等 I/O 察觉。HTTP 和 UDP 成功后为 unknown，失败为 error。未增加远程控制。保留原有上报格式、触发、队列和 ACK 行为。

## 实测

| 验证 | 结果 |
|---|---|
| TestForwardingLifecycle | 用 dev_meter.pt_low 原值 441 × 0.5 得 220.5。TCP 与伪串口站号 1、FC03、偏移 0、数量 2 都返回 43 5C 80 00。API 观察到 TCP 1 连接、1 请求。占用新端口发布失败后仍能读旧配置。关 TCP 后 RTU 实例不变，仍可读。 |
| RTU 边界和离线 | 错 CRC、其他站号、广播无响应，FC06 返回 86 01。模拟通信中断后读数保持 220.5，质量 bad_comm，FC04 偏移 20 返回 2，下一次有效采样后返回 0。实物断线恢复时间待测。 |
| TestForwardingChecks、TestForwardingExtensions | 仅开 RTU 时偏移 1 与首项冲突、65535 起始越界，采集串口冲突、站号越界、UA 重复 ID、无效引用、非回环 None、端口冲突均报错。扩展字段、超大整数及读写绑定往返通过。 |
| TestForwardingDraftPublishRollback | 旧版本启动未启用新服务，保存草稿不监听，发布启用 RTU 和 UA，缺少 trusted.pem 发布失败，运行版本不变，UA 恢复，RTU 不重启。分别回滚旧版本及启用版本成功。 |
| TestReadSubscribe | 真实 UA 客户端浏览 Objects/EdgeLink/meter1，读 n1 初始 BadWaitingForInitialData，Double 220 → 221，订阅收到 Good 和 UncertainLastUsableValue，源时间与采样时间一致。写返回 BadNotWritable。挂起 Publish 时停服，客户端收到断线，会话和订阅归零。改显示名重启后相同字符串 ID 仍可读。 |
| TestSecure | 缺材料拒绝启动。Basic256Sha256、SignAndEncrypt、X.509 身份下受信客户端建立会话，非受信客户端失败。 |
| 主动上报 | 本地 HTTP 503 后 204，状态从 error 恢复到 unknown，错误不带 URL 参数和响应体。UDP 更新合并、1400 字节限制和恢复见 TestForwardingTargets。既有 forward 测试覆盖 MQTT PUBACK、超时与重连、HTTP 请求、TCP ACK 与重连、UDP ACK、失败隔离和积压重放。 |

## 联调约定与限制

1. UA 使用 urn:edgelink:points，按 URI 查 namespace 索引。变量为字符串 ID，前导斜杠留给目录。设备目录用设备 ID。数值、布尔、文本分别为 Double、Boolean、String。测试端点需显式配置 None、allow_anonymous=true 和回环 IP，例如 127.0.0.1:4840 加 /edgelink。测试时临时生成证书，夹具仅在此模式跳过自签名验证。
2. 安全模式通过 certificate_ref 选择本机目录，默认 /etc/edgelink/opcua/<ref>，可由 EDGELINK_OPCUA_PKI 指定根目录。放置 server.pem、server.key 和 trusted.pem。服务证书需含应用 URI、有效期及匹配的至少 2048 位 RSA 密钥。客户端应用证书必须受信，关闭匿名时还需受信 X.509 用户身份。未增加凭据上传接口。正式部署请核对实际地址、证书 SAN、客户端信任链与密钥文件权限。未实测现场 PKI、证书轮换或第三方工控客户端。
3. internal/opcua/stack 从 github.com/awcullen/opcua v1.4.1 的 server 包引入，保留 MIT LICENSE 和标准 nodeset。上游监听忽略主机且默认提供 Sign，因此本地调整了预绑定监听、端点路径与模式限制、请求观测、会话和订阅清理。客户端及 UA 类型仍用原模块。后续升级需对照这些改动并复跑安全模式和断线测试。
4. RTU 只读，使用 8 数据位、N/E/O、1 或 2 停止位。按静默间隔分帧，受系统调度和串口驱动批量交付影响。未验证真实 RS-485 方向切换、电气干扰和高负载时序。TCP 原有控制绑定继续有效，RTU 不执行控制。现场待签认端口、站号、地址基准、预留段、字节序和离线策略。
5. 未做浏览器、Lua 代理或 Excel 联调。W/M/U/F 需对照实际响应，区分草稿与活动版本，并验证脱敏占位符不会覆盖已有凭据。旧 Core 的 404 由工作台降级。未提交、未推送。

## 最终检查

以下命令在仓库根目录执行，退出码均为 0。普通测试与竞态测试各有 21 个包通过，另有 3 个包无测试文件。

```sh
go test -race -count=1 -timeout 120s ./...
go test -count=1 ./...
go vet ./...
git diff --check
```

开发中主动停服的竞态测试曾发现第三方客户端 Abort 与接收线程并发访问关闭标记。夹具现先等待挂起的 Publish 返回 BadSecureChannelClosed，再释放客户端套接字。最终全仓竞态检测通过。该客户端仅用于测试。
