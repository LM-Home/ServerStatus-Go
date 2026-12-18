# ServerStatus-Go

[LM-Home/ServerStatus](https://github.com/LM-Home/ServerStatus) 的 Go 客户端。它按[参考客户端](https://github.com/LM-Home/ServerStatus/tree/master/clients)的协议采集主机状态，通过 TCP 上报给服务端。

[![Build](https://github.com/LM-Home/ServerStatus-Go/actions/workflows/main.yml/badge.svg)](https://github.com/LM-Home/ServerStatus-Go/actions)
[![Go Version](https://img.shields.io/badge/Go-1.26.1-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![Protocol](https://img.shields.io/badge/Protocol-LM--Home%2FServerStatus-4EC5D4.svg)](https://github.com/LM-Home/ServerStatus)
[![Platform](https://img.shields.io/badge/Platform-Linux%20%7C%20FreeBSD-blue.svg)]()

## 功能特性

| 类别 | 说明 |
|------|------|
| 系统监控 | CPU / 内存 / 磁盘 / Swap / 负载 / 运行时长 |
| 网络监控 | 按网卡统计实时网速、累计流量，识别 Linux 网桥、VLAN 和链路聚合 |
| 磁盘监控 | 统计磁盘读写，识别重复挂载，标记无法完整采集的宿主机磁盘 |
| 连通性检测 | IPv4 / IPv6 双栈在线检测 |
| 延迟探测 | 联通 / 电信 / 移动三大运营商延迟与丢包率 |
| 自定义监控 | 测量服务端下发的 HTTP / HTTPS / TCP 目标的 TCP 建连耗时 |
| 连接统计 | TCP / UDP 连接数、进程数、线程数 |
| 连接保活 | TCP Keepalive，防止 Docker 等环境下 conntrack 清理空闲连接 |
| 优雅退出 | 收到 SIGINT / SIGTERM 后安全关闭 |

连接数的统计口径随平台不同：Linux 排除监听 TCP 和未连接 UDP；FreeBSD 与 Windows 包含这些套接字。FreeBSD 使用系统自带的 `netstat` 和 `ps` 采集连接、进程及线程数，无需安装 `lsof`。

## 快速开始

### 编译

```bash
go build -o serverStatus .
```

### 运行

**命令行参数方式：**

```bash
./serverStatus -host 1.2.3.4 -port 35601 -user myuser -password mypass -interval 1.5
```

**DSN 方式：**

```bash
./serverStatus -dsn "myuser:mypass@1.2.3.4:35601" -interval 1.5
```

## 命令行参数

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `-host` | string | (必填) | 服务端地址 |
| `-port` | int | `35601` | 服务端端口 |
| `-user` | string | (必填) | 客户端用户名 |
| `-password` | string | (必填) | 客户端密码 |
| `-dsn` | string | - | DSN 格式: `username:password@host:port`，与上述参数二选一 |
| `-interval` | float | `1.0` | 采集周期（秒）。前 60 次按此间隔上报，此后上报间隔为该值的 5 倍 |
| `-vnstat` | bool | `false` | 使用 vnStat 的累计流量，实时网速仍取自系统网卡计数器（仅 Linux） |
| `-cu` | string | `cu.tz.cloudcpp.com` | 联通探针地址 |
| `-ct` | string | `ct.tz.cloudcpp.com` | 电信探针地址 |
| `-cm` | string | `cm.tz.cloudcpp.com` | 移动探针地址 |
| `-proto` | string | `ipv4` | 探针协议偏好（`ipv4` 或 `ipv6`） |
| `-probePort` | int | `80` | 探针探测端口 |
| `-debug` | bool | `false` | 开启调试日志（输出更详细的运行信息） |

## 升级与流量统计

原有启动参数和 DSN 都可以继续使用。默认情况下，客户端会跳过回环及部分虚拟接口。在 Linux 上，客户端还会根据网桥、VLAN 和 bond 的关系排除重复计数。升级后建议检查面板上的流量，尤其是同时使用网桥和物理网卡的主机。

如需只统计指定出口，启动时设置环境变量 `TRAFFIC_INTERFACES`，用逗号分隔网卡名。下面的命令合计 `eth0` 和 `eth1` 的流量。

```bash
TRAFFIC_INTERFACES=eth0,eth1 ./serverStatus -dsn "myuser:mypass@1.2.3.4:35601"
```

- 留空时自动选择网卡。指定网卡后会跳过自动过滤，相同名称只统计一次。请避免同时选中网桥和承载同一流量的端口。
- 任一指定网卡缺失或没有可用网卡时，客户端会上报 `traffic_unavailable`，省略本轮流量和网速。新版服务端会保留已有累计值，其他系统指标仍会更新。网卡恢复后自动继续统计。
- 开启 `-vnstat` 后，`TRAFFIC_INTERFACES` 仅影响实时网速。累计值由 vnStat 提供，客户端不发送分网卡明细。vnStat 读取失败或单次调用超过 3 秒时，本轮流量标为不可用，保留已有累计值，下一轮重新尝试。命令退出或被取消后，输出管道的清理等待上限为 1 秒，避免后代进程持续占用管道而阻塞采集和退出。

## 如何解读探测结果

- 服务端根据当前连接判断该地址族是否在线，客户端每 10 秒检测另一地址族。
- 每条运营商线路从第 31 次采样开始上报丢包率，最多统计最近 100 次。延迟 `-1` 表示尚未测得或本次探测失败，`0` 表示实测不足 1 毫秒。
- 自定义监控只计 TCP 建连时间，不包含 DNS 查询、TLS 握手和网页下载。`pending` 表示等待首次结果，`failed` 表示连接失败，`0ms` 表示连接耗时不足 1 毫秒，其余数字的单位是毫秒。重名任务会自动加上编号。

## 部署示例

以 systemd 服务方式常驻运行（保存为 `/etc/systemd/system/serverstatus-go.service`）：

```ini
[Unit]
Description=ServerStatus-Go Client
After=network.target

[Service]
# 可选，取消注释前请将 eth0 替换为实际网卡名
# Environment="TRAFFIC_INTERFACES=eth0"
ExecStart=/usr/local/bin/serverStatus -host 1.2.3.4 -port 35601 -user myuser -password mypass
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

```bash
systemctl daemon-reload
systemctl enable --now serverstatus-go
```

## 交叉编译

项目支持静态编译，可跨平台构建，方便直接部署到目标机器：

```bash
GOOS=linux   GOARCH=386   CGO_ENABLED=0 go build -ldflags "-s -w" -tags netgo -o serverStatus-linux-386
GOOS=linux   GOARCH=amd64 CGO_ENABLED=0 go build -ldflags "-s -w" -tags netgo -o serverStatus-linux-amd64
GOOS=linux   GOARCH=arm64 CGO_ENABLED=0 go build -ldflags "-s -w" -tags netgo -o serverStatus-linux-arm64
GOOS=freebsd GOARCH=amd64 CGO_ENABLED=0 go build -ldflags "-s -w" -tags netgo -o serverStatus-freebsd-amd64
```

## 运行原理

1. 解析命令行参数并校验配置（`-dsn` 会自动拆分为 user/password/host/port）
2. 初始化日志（默认 Info 级别，`-debug` 时输出 Debug 级别）
3. 初始化数据存储及采集器、监控器、发送器三个模块
4. 注册 SIGINT / SIGTERM 信号处理
5. 启动采集和运营商探测，完成认证并接收服务端下发的监控列表
6. 首轮采集完成后开始上报。连接空闲时每 5 秒发送心跳。采集超过一个周期再加 20 秒仍未更新时，客户端会断开连接，等采集恢复后重连
7. 收到终止信号后取消所有任务并优雅退出

## 项目结构

```
ServerStatus-Go/
├── main.go               # 入口：组装各模块、启动后台任务
├── .github/workflows/    # GitHub Actions 构建发布
└── pkg/
    ├── collector/        # 系统数据采集（CPU/内存/磁盘/负载/网络/连接数）
    ├── common/           # 数据类型定义与并发安全存储
    ├── config/           # 命令行参数解析与校验
    ├── monitor/          # 网络探测（运营商延迟、双栈检测、自定义监控）
    └── sender/           # TCP 连接、认证、状态上报
```

## 依赖

- [json-iterator/go](https://github.com/json-iterator/go) — 高性能 JSON 序列化
- [shirou/gopsutil](https://github.com/shirou/gopsutil) — 跨平台系统信息采集
- [golang.org/x/sys](https://pkg.go.dev/golang.org/x/sys/unix) — 校验 Linux 挂载点对应的设备号

## CI/CD

GitHub Actions 在手动触发（`workflow_dispatch`）或仓库事件（`repository_dispatch`）时，自动构建多架构二进制并发布 Release：

| 目标平台 | 架构 |
|----------|------|
| Linux | 386 / amd64 / arm64 |
| FreeBSD | amd64 |
