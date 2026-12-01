# EdgeLink Core 与 GoDesk 插件联调手册（v0.7）

本文记录 EdgeLink Core 的离线安装、升级、备份恢复，以及 `ext-edgelink` 插件在 GoDesk 中的安装、启用和验收步骤。Core 与 GoDesk 同机部署，Core 始终由 systemd 或 OpenRC 独立管理；插件只读取 Core 的 `/api/v1` 并展示数据，不参与采集进程生命周期。

## 1. 已验证版本

| 组件 | 版本 / 提交 | 说明 |
|---|---|---|
| EdgeLink Core | v0.7 工作树（`b4800dd` + v0.5/v0.6 硬化改动） | Linux amd64 实机联调；arm64/armv7 仅交叉编译并通过静态链接检查 |
| `ext-edgelink` | `0.2.0`（ZIP SHA256 `d9b2bba84f09eef72240b6003d75ac7a17c11330169fdad5d7cb18e58efc8c66`） | 真实 `http-adapter` + Lua 同源代理；GoDesk/Extension Host 页面默认真实适配器，原始静态开发页默认 Mock，`?adapter=http` 强制真实，`?adapter=mock`/`?mock=1` 强制 Mock |
| GoDesk | `dev` (`aecf2da`, 2026-12-01 构建) | 使用仓库内 `make build`，内嵌本地 Extension Host |
| Extension Host | 源码 `6a4edc8`（经 GoDesk `go.work` 嵌入） | Host API 1；插件 `hostApi` 1–1 |
| 模拟现场 | `cmd/modbussim` 两个实例 | `127.0.0.1:1502`（ch_a）与 `127.0.0.1:1503`（ch_b），unit 1 |

## 2. 部署拓扑

```text
浏览器 ──同源──> GoDesk :5010
                     │
                     └─ /extensions/de.jianwang.edgelink/web/   插件页面
                        /extensions/de.jianwang.edgelink/api/*   Lua 路由（同源代理）
                              │ host.http.request
                              ▼
                    EdgeLink Core 127.0.0.1:8080  /api/v1/*
                              │
                              ├─ ch_a ──> 127.0.0.1:1502 模拟 Modbus TCP
                              └─ ch_b ──> 127.0.0.1:1503 模拟 Modbus TCP

Core 由 systemd/OpenRC 独立守护；关闭插件页面或停止 GoDesk 不影响 Core。
```

浏览器只访问 GoDesk 的同源路径，不直接跨域访问 Core。Lua 读取插件配置 `coreApiUrl`（默认 `http://127.0.0.1:8080`），转发白名单内的路径和方法。Core 负责校验、发布、审计和所有运行状态。

## 3. 安装与升级 Core

### 3.1 发布产物

```sh
make static-check      # 构建三架构并校验静态链接
make package-all       # 生成 dist/edgelink-<version>-linux-{amd64,arm64,armv7}.tar.gz + SHA256SUMS
```

每个 tar 包包含：

```text
edgelink                    静态单二进制
config.example.json         示例配置（首次安装种子）
deploy/install.sh           离线安装/升级脚本
deploy/systemd/edgelink.service
deploy/openrc/edgelink
README.md
```

产物校验：

```sh
file dist/edgelink-linux-*
readelf -d dist/edgelink-linux-amd64 | grep NEEDED || echo "no dynamic dependencies"
sha256sum -c dist/SHA256SUMS
```

### 3.2 离线安装（systemd）

```sh
tar -xzf edgelink-<version>-linux-amd64.tar.gz
cd edgelink-<version>-linux-amd64
sudo ./deploy/install.sh --config-src ./config.example.json
```

默认路径：

| 项目 | 路径 |
|---|---|
| 二进制 | `/usr/local/bin/edgelink` |
| 配置 | `/etc/edgelink/config.json` |
| 数据目录 | `/var/lib/edgelink`（数据库 `edgelink.db`） |
| 服务账号 | `edgelink:edgelink` |
| 监听 | `127.0.0.1:8080` |

systemd 单元要点：`Restart=always`、`RestartSec=2`、`TimeoutStopSec=15`、建议 `MemoryMax=128M`、`ProtectSystem=strict` 且仅数据目录可写。安装脚本会创建服务账号、种子配置、目录和单元，并校验配置后再启动。

常用命令：

```sh
systemctl status edgelink
journalctl -u edgelink -n 100 --no-pager
sudo systemctl restart edgelink
```

### 3.3 离线安装（OpenRC）

```sh
sudo ./deploy/install.sh --service openrc --config-src ./config.example.json
rc-service edgelink status
tail -n 100 /var/log/edgelink/edgelink.log
```

OpenRC 脚本使用 `supervise-daemon`，`respawn_delay=2`、`respawn_max=0`、`term_timeout=15`，异常退出自动拉起。本机没有 OpenRC 运行时，已执行 `sh -n` 语法校验；目标机需执行 `rc-service edgelink start` 复验。

### 3.4 升级与数据库保护

直接对同一目录再次运行安装脚本即可升级：

```sh
sudo ./deploy/install.sh --binary ./edgelink
```

升级顺序：

1. 使用**新二进制**的 `backup` 子命令对现有 `edgelink.db` 执行 `VACUUM INTO` 热备份，输出到 `/var/lib/edgelink/backups/edgelink-<UTC时间>-<pid>.db`；备份失败则中止升级。
2. 停止旧服务。
3. 旧二进制保留为 `edgelink.previous`，新二进制原子替换。
4. 已存在的 `/etc/edgelink/config.json` 不会被覆盖；数据目录和数据库不会被替换。
5. 重启服务并检查 `systemctl is-active`。

安装脚本支持 `--destdir DIR` 进行无 root 的打包/CI 演练：所有文件写到 DIR 下，跳过服务命令与账号创建。v0.7 验收使用该模式完整演练了“首次安装 → 产生数据库 → 再次升级并生成热备份”。

### 3.5 默认配置

首装会复制 `config.example.json` 到 `/etc/edgelink/config.json`。正式使用前至少替换：

- `system.node_id`
- `channels[].network.host/port` 或串口参数
- `devices[].slave_id` 与模板引用
- 按需配置 `forward_targets`、`modbus_slave`、规则与脚本

`examples/two-channel-config.json` 是 v0.7 联调样例，连接 1502/1503 两个模拟通道。

## 4. CLI 子命令

```sh
# 校验配置文件；0 表示通过，1 表示存在 error
edgelink validate -config /etc/edgelink/config.json

# 从运行库或指定数据目录导出当前激活配置到 stdout 或文件
edgelink export-config -data /var/lib/edgelink
edgelink export-config -db /var/lib/edgelink/edgelink.db -out ./active-config.json
edgelink export-config -config ./config.json -out ./normalized.json

# 在线热备份（VACUUM INTO，一致性快照）
edgelink backup -db /var/lib/edgelink -out /var/lib/edgelink/backups/manual-$(date -u +%Y%m%dT%H%M%SZ).db
```

`backup` 会校验目标库的 `integrity_check`、表行数不回退以及 active revision 负载一致；失败时删除半成品文件并以非零退出。备份文件是自包含 SQLite 数据库，可直接作为新数据目录的 `edgelink.db` 启动。

## 5. 备份与恢复

### 5.1 热备份

Core 运行中执行：

```sh
sudo -u edgelink /usr/local/bin/edgelink backup \
  -db /var/lib/edgelink \
  -out /var/lib/edgelink/backups/edgelink-$(date -u +%Y%m%dT%H%M%SZ).db
```

输出示例：

```text
backup written: /var/lib/edgelink/backups/edgelink-20261201T033400Z-1234.db
  size: 98304 bytes
  active revision: 5
  revisions: 5
  control audits: 1
  fault events: 2
```

### 5.2 恢复

恢复是“停止服务 → 准备独立数据目录 → 启动 → 核对”的离线操作：

```sh
sudo systemctl stop edgelink
sudo install -d -o edgelink -g edgelink -m 0750 /var/lib/edgelink-restore
sudo install -o edgelink -g edgelink -m 0640 \
  /var/lib/edgelink/backups/edgelink-20261201T033400Z-1234.db \
  /var/lib/edgelink-restore/edgelink.db
sudo -u edgelink /usr/local/bin/edgelink \
  -config /etc/edgelink/config.json \
  -data /var/lib/edgelink-restore \
  -listen 127.0.0.1:8081
```

核对：

```sh
curl -s http://127.0.0.1:8081/api/v1/health
curl -s http://127.0.0.1:8081/api/v1/config/active
curl -s http://127.0.0.1:8081/api/v1/config/revisions
curl -s 'http://127.0.0.1:8081/api/v1/faults?entity_type=manual_tx&limit=5'
```

确认 revision、设备名称、版本历史、控制/手动写审计和实时测点后，停止临时实例，再把正式服务的数据目录指向恢复库（或替换 `edgelink.db`）。**原库和备份都不要就地覆盖**，确认恢复成功后再切换。

v0.7 实测：从 revision 5 的热备份启动独立实例，active 配置、5 条版本历史、2 条 `manual_tx` 审计和实时采集均恢复。

## 6. 安装 GoDesk 与插件

### 6.1 构建并启动 GoDesk

```sh
cd ../goDesk
make build
./godesk -listen 127.0.0.1:5010 -data-dir /home/<user>/godesk-acceptance
```

首次打开 `http://127.0.0.1:5010/` 创建操作员密码。验收使用独立数据目录和端口，避免影响已有 GoDesk 实例。

### 6.2 打包插件

```sh
cd ../ext-edgelink
../Extension-Host/bin/ext validate .
../Extension-Host/bin/ext pkg
# 产物：dist/de.jianwang.edgelink-0.2.0.zip
```

### 6.3 在 GoDesk 中安装、配置并启用

界面路径：开始菜单 → 扩展 → 安装 ZIP → 启用 → 打开。

API 等价操作（先登录取得 `godesk_session` Cookie）：

```sh
BASE=http://127.0.0.1:5010
JAR=/tmp/godesk-cookies.txt

curl -s -c "$JAR" -H 'Content-Type: application/json' \
  -d '{"password":"<password>"}' "$BASE/api/v1/auth/login"

curl -s -b "$JAR" -X POST \
  -H 'Content-Type: application/zip' \
  --data-binary @dist/de.jianwang.edgelink-0.2.0.zip \
  "$BASE/api/v1/extensions"

curl -s -b "$JAR" -X PUT -H 'Content-Type: application/json' \
  -d '{"coreApiUrl":"http://127.0.0.1:8080"}' \
  "$BASE/api/v1/extensions/de.jianwang.edgelink/config"

curl -s -b "$JAR" -X POST \
  "$BASE/api/v1/extensions/de.jianwang.edgelink/enable"
```

插件状态应为 `enabled: true`、`status: "running"`。升级同 ID ZIP 使用 `POST /api/v1/extensions/{id}/upgrade`，会保留设置与插件数据并重启插件。

### 6.4 打开与验证

```sh
curl -s -b "$JAR" "$BASE/extensions/de.jianwang.edgelink/api/health"
curl -s -b "$JAR" "$BASE/extensions/de.jianwang.edgelink/api/points?limit=4"
curl -s -b "$JAR" "$BASE/extensions/de.jianwang.edgelink/api/diagnostics/frames?limit=4"
```

插件页面：`$BASE/extensions/de.jianwang.edgelink/web/`。浏览器内使用相对 `../api/`，因此不依赖 GoDesk 的端口或 Core 的跨域设置。

## 7. 插件功能与 API 映射

| 页面/流程 | v0.7 行为 | Core 路径（省略 `/api/v1`） |
|---|---|---|
| 运行概览 | 通道在线/降级、设备健康计数、测点质量、实时事务、转发与积压 | `GET /health`、`GET /metrics`、`GET /devices/status`、`GET /points`、`GET /config/active` |
| 设备管理 | 真实通道/设备树、测点值与质量、设备详情；仅设备名称可编辑 | `GET /devices/status`、`GET /points`、`GET /config/active` |
| 通信诊断 | 1.2 s 短轮询最近报文；按通道/设备/方向/结果/FC/关键字筛选；离开页面停止轮询 | `GET /diagnostics/frames` |
| 设备配置 | 共享草稿；保存名称、校验、差异、发布、版本列表/快照、回滚 | `GET/PUT /config/draft`、`POST /config/draft/validate`、`POST /config/draft/diff`、`POST /config/publish`、`GET /config/revisions`、`GET /config/revisions/{revision}`、`POST /config/rollback/{revision}` |
| 数据/故障 | 测点快照、故障列表、控制审计只读展示 | `GET /points`、`GET /faults`、`GET /controls` |
| 模板/规则/从站/转发 | 以运行配置为基础只读展示；未接入写交互 | `GET /config/active` |

配置页的行为约定：

- 无草稿时以运行配置为起点；保存时提交完整 `config` 和 `base_revision`。
- `base_revision` 检测的是运行 revision 变化；同一运行版本下的并行草稿保存仍可能互相覆盖，v0.7 按单编辑者验收。
- 保存遇到 `409 REVISION_CONFLICT` 时保留输入，自动刷新运行版本与共享草稿，显示冲突说明；操作者确认后再次点击“保存草稿”重提。
- 发布与回滚由 Core 执行统一校验、局部热更新和审计；插件不在浏览器内直接改数据库。
- 未实现的 Core 端点返回 `501 NOT_IMPLEMENTED`，页面保留入口但不会伪造数据。

## 8. 运维独立性

Core 与 GoDesk 是两个进程：

- Core 由 systemd/OpenRC 守护；关闭浏览器、关闭插件窗口或停止 GoDesk 进程都不会影响 Core 采集。
- 插件设置页在真实模式下隐藏“启动/停止/重启服务”和 Mock 场景切换，只展示 Core 状态；生命周期操作使用系统服务命令。
- GoDesk 重启后，Extension Host 根据持久化的启用意图自动拉起插件；Core 的 PID、运行时间和采集计数保持不变。

验收时的观测方法：

```sh
# Core 进程与运行时间
ps -o pid,etime,cmd -p "$(cat /run/edgelink/edgelink.pid 2>/dev/null || pgrep -f '/usr/local/bin/edgelink')"

# 采样时间与事务计数
curl -s http://127.0.0.1:8080/api/v1/points?limit=4
curl -s http://127.0.0.1:8080/api/v1/metrics
```

## 9. 故障排查

| 现象 | 检查 |
|---|---|
| 插件页面提示“核心服务离线” | `systemctl status edgelink`；`curl http://127.0.0.1:8080/api/v1/health`；插件日志 `logs/by-plugin/de.jianwang.edgelink/<version>.log` |
| 插件 API 返回 502 `CORE_OFFLINE` | Core 未启动或 `coreApiUrl` 写错；同机请使用 `http://127.0.0.1:8080`，不要写 GoDesk 的地址 |
| 代理请求耗时约 15 s | 主机设置了 `HTTP_PROXY` 但没有把 `127.0.0.1` 放入 `NO_PROXY`。Core 读取超时为 4 s，写入为 15 s；建议为宿主进程设置 `NO_PROXY=127.0.0.1,localhost` |
| 草稿发布 409 | 运行 revision 已变化；在抽屉中合并或丢弃冲突草稿后重新发布；设备编辑弹窗会保留输入并要求确认重提 |
| GoDesk 重启后插件未运行 | 查看扩展列表的 `enabled/status/error`；`GET /api/v1/extensions/{id}/logs?lines=200` |
| 无诊断报文 | 确认通道在线且 `GET /metrics` 的 `transactions` 在增长；诊断仅展示内存环形缓冲 |

## 10. v0.7 验收记录摘要

正式验收在 Linux amd64（WSL2）上执行：GoDesk 安装 `de.jianwang.edgelink-0.2.0.zip`，Core 连接 1502/1503 两个 `cmd/modbussim` 通道。

- 运行概览显示 2 个通道、2 台设备、8 个测点（含虚拟点），全部 `good`，电压 230 V、计数递增、温度 25 °C。
- 通信诊断显示真实 TX/RX 报文；按 `ch_a` / `dev_b` 筛选正确；离开诊断页后 3 s 内无新增 frames 请求。
- 停止 Core 后页面出现离线横幅；重启 Core 后横幅消失并恢复实时测点。
- 设备改名 → 保存草稿（1 项变更）→ 校验 → 差异（名称字段）→ 发布（Rev #1→#2）→ 回滚（Rev #3）均成功；另一通道事务计数持续增长。
- 外部发布使运行版本前进到 Rev #4，再保存旧基线触发 409；输入保留，冲突说明显示刷新后的基线 Rev #4；确认重提并发布到 Rev #5。
- 关闭插件页面、停止 GoDesk 后，Core PID 不变，uptime 25→37 s，采样时间持续推进，`ch_a` 事务 11→24、`ch_b` 13→25；重启 GoDesk 后插件自动恢复并继续展示 Rev #5 实时数据。
- 从 rev 5 热备份启动独立 Core（8082）：active 配置、5 条版本历史、2 条 `manual_tx` 审计和实时采集均恢复。

完整证据和命令输出见 `docs/tickets/PROGRESS.md` 的 v0.7 记录。
