> 为 Tailscale 或 Headscale 自建 DERP 和 STUN 服务, 按设备管理访问权限, 流量配额和速率上限

[English](README.md) | 简体中文

## 启动服务

使用 Go 1.27.5 在仓库根目录构建, 将生成的程序放入 PATH. 把示例域名换成服务器的公网域名

```sh
go build -o derpctl ./cmd/derpctl
derpctl all-in-one --hostname derp.example.com --data-dir /var/lib/derpctl
```

这条命令在同一进程中启动 Manager 和一个 Worker. 保存首次启动时日志中显示的管理员令牌, 也可以用 `--admin-token` 指定. 所有参数都支持环境变量, 将参数名转为大写, 连字符换成下划线, 再加 `DERPCTL_` 前缀. 命令行参数优先

| 服务 | 默认监听地址 | 对外开放方式 |
|---|---|---|
| Manager API | `127.0.0.1:8080` | 仅供内部管理, 按需公开地图接口 |
| DERP | `127.0.0.1:8081` | 通过 HTTPS 代理开放 TCP 443, 其他公网端口用 `--derp-port` 声明 |
| STUN | `:3478` | 直接放行 UDP |
| 可选的 Peer Relay | 随机 UDP 端口 | 用 `--relay-port` 固定端口并直接放行 UDP |

## 反向代理

derpctl 只提供明文 HTTP, 由反向代理终止 TLS. 使用 Caddy 时可以这样配置

```caddyfile
derp.example.com {
	reverse_proxy 127.0.0.1:8081
}
```

使用 nginx 时设置 `proxy_http_version 1.1`, 转发 DERP 和 WebSocket 所需的 `Upgrade` 和 `Connection` 请求头. 空闲客户端可能每分钟才发送一次保活包, 将 `proxy_read_timeout` 调高到 60 秒以上. 代理对外可支持 HTTP/2 和 HTTP/3, DERP 使用 HTTP/1.1 Upgrade. 让可信代理设置 `X-Forwarded-For`, derpctl 记录最后一项

同机部署时, `--listen`, `--derp-listen` 和 Worker 的 `--api-url` 均支持 `unix:/path/to.sock`. Caddy 可用 `reverse_proxy unix//path/to.sock`. 通过共享组和合适的 umask 授予代理访问权限, 例如 `UMask=0007`

## 登记客户端

另开终端, 将保存的令牌写入环境变量 `DERPCTL_ADMIN_TOKEN`. 如果 Manager 地址与 `http://127.0.0.1:8080` 不同, 再设置 `DERPCTL_MANAGER`. 可以手动登记设备, 也可以从 Tailscale 或 Headscale 同步. 手动登记时将 `USER_ID` 设为创建用户后返回的 ID, 将 `NODE_KEY` 设为 `tailscale status --json` 中以 `nodekey:` 开头的设备公钥

```sh
derpctl users create --name alice --quota-bytes 100000000000 --quota-reset monthly --quota-reset-day 1
derpctl devices create --user "$USER_ID" --name laptop --node-key "$NODE_KEY"
```

使用 Headscale 同步时, 将 `HS_API_KEY` 设为 API 密钥. 同步会停用已删除, 未授权或已过期的设备, 保留历史记录和本地设置的封禁, 限额及备注

```sh
derpctl sources create --name hs --type headscale --base-url https://hs.example.com --api-key "$HS_API_KEY" --enabled
```

## 发布 DERP 地图

Tailscale 地图默认移除官方区域. 上线期间如需保留官方服务器, 在导出前执行 `derpctl settings set --omit-default-regions=false`

| 控制平面 | 配置方式 |
|---|---|
| Tailscale | 将 `derpctl derpmap` 或 `/derpmap/tailscale.json` 返回的 `derpMap` 合并到 Tailnet 策略 |
| Headscale `derp.urls` | 添加 `https://manager.example.com/derpmap/headscale.json`, 移除默认 URL 即可去掉默认区域 |
| Headscale `derp.paths` | 将 `/derpmap/headscale.yaml` 保存为本地文件并填写其路径 |

地图接口默认公开. 如需限制访问, 执行 `derpctl settings set --derpmap-token "$MAP_TOKEN"`, 在每个地图 URL 后追加 `?token=` 和经过 URL 编码的令牌

如果代理使用自签名证书或私有 CA 签发的证书, 用对应的 Worker ID 在地图中固定代理的叶证书

```sh
HASH=$(openssl x509 -in cert.pem -outform DER | sha256sum | cut -d' ' -f1)
derpctl workers update "$WORKER_ID" --cert-name "sha256-raw:$HASH"
```

## 配置 UDP Peer Relay 和 ACL

Tailnet 是由同一个控制平面管理的用户和设备组成的私有网络. 只有可选的 [Peer Relay](https://tailscale.com/kb/1591/peer-relays) 需要以设备身份加入网络. 客户端无法直连时可以使用获授权的 UDP 中继, DERP 作为后备路径

### 授予中继权限

Tailnet 管理员需要手动配置策略. derpctl 使用 Auth Key 注册内嵌节点并申请标签, 不会修改策略. 发布 DERP 地图也不会授予 UDP 中继权限

1. 打开 Tailscale 的访问控制页面, 将下面的条目合并到已有的 `tagOwners` 和 `grants` 中, 保留其他条目. 示例允许管理员分配中继标签, 允许成员名下的设备使用中继
2. 确保 `src` 覆盖通信双方. 带标签的客户端需要加入对应的客户端标签, 也可以将来源缩小到已有的用户组. 客户端访问具体业务服务仍需单独授权
3. 保存前检查全部 `acls` 和 `grants`. 所有匹配的允许规则都会叠加. 将 `*` 到 `*:*` 之类的全放行规则改为实际需要的客户端权限. 检查所有包含 `tag:relay` 的来源, 确保它们无权访问受保护的设备或已发布的子网

```json
{
  "tagOwners": {
    "tag:relay": ["autogroup:admin"]
  },
  "grants": [
    {
      "src": ["autogroup:member"],
      "dst": ["tag:relay"],
      "app": {
        "tailscale.com/cap/relay": [{}]
      }
    }
  ]
}
```

这条应用授权允许客户端申请中继端点, 不授予访问中继节点上 IP 服务的权限. 对应的 `tailscale.com/cap/relay-target` 能力由控制平面处理. 如果还要限制 Worker 宿主机访问物理局域网, 需要单独配置主机防火墙或网络隔离

使用 Headscale 时, 先确认当前版本支持 Peer Relay 所需的能力, 再按该版本支持的策略语法配置. 单独设置控制服务器地址无法补足控制平面缺少的功能

### 启动和验证

创建允许使用 `tag:relay` 的 Auth Key, 首次注册时在服务环境中设置 `DERPCTL_RELAY_AUTH_KEY`. 沿用原数据目录, 指定持久化的中继状态目录, 重启一体化进程

```sh
derpctl all-in-one --hostname derp.example.com --data-dir /var/lib/derpctl \
  --relay --relay-port 40000 --relay-tags tag:relay \
  --relay-state-dir /var/lib/derpctl/worker/relay
```

- 后续启动保留 `--relay-state-dir`, 即可移除 Auth Key. 状态目录默认位于 Worker 数据目录下的 `relay`. 构建时添加 `-tags ts_omit_logtail` 可关闭内嵌节点的日志上传
- 使用 Tailscale 时省略 `--relay-control-url`. 使用 Headscale 时添加 `--relay-control-url https://hs.example.com`. 如果位于 NAT 后, 转发 UDP 40000, 并用 `--relay-static-endpoint 203.0.113.10:40000` 声明公网地址, 将示例 IP 换成实际地址
- 确认节点已获得 `tag:relay`, 检查策略是否拒绝该标签访问受保护的主机和子网. 中继必须能将两个客户端分别映射到唯一可见的节点公钥, 双方也都要通过 derpctl 准入检查
- 在无法直连的两个授权客户端之间传输数据, 等待统计更新后查看 `derpctl stats --protocol relay`, 对照 `derpctl stats --protocol derp`. 如果走直连, 两项计数都可能保持不变

## 分离部署 Manager 和 Worker

在各自主机上分别运行以下命令. 用 `openssl rand -hex 24` 生成双方共用的 `WORKER_TOKEN`. 每个区域部署一个 Worker, 分配不小于 900 的唯一区域 ID. Worker 之间不组网

```sh
derpctl manager --db sqlite:///var/lib/derpctl/derpctl.db
```

```sh
derpctl worker --api-token "$WORKER_TOKEN" --stun-listen :3478 --data-dir /var/lib/derpctl-worker
```

在已设置管理员令牌的终端登记 Worker. Manager 主动连接 Worker API 拉取流量记录并推送策略. 如需 UDP 中继, 在 Worker 进程上添加 `--relay` 和状态目录参数, 首次启动提供密钥, 同时在 Manager 的 Worker 记录上配置 `--relay --relay-port 40000 --relay-tags tag:relay`

```sh
derpctl workers create --name fra1 --region-id 901 --hostname derp.example.com \
  --api-url https://derp.example.com --api-token "$WORKER_TOKEN" --enabled
```

**从未收到策略的 Worker 允许任意节点公钥接入, 且不限流量或速率.** 首次推送前限制公网访问. 缺少 Worker 令牌或登记的 API 地址时, Manager 无法推送策略. Manager 离线期间 Worker 继续执行上次收到的策略

## 准入和计量

- 受管 Worker 要求设备处于活动状态, 设备和用户均未被封禁, 未过期且未超额. 到期时间取两者中较早的值. 上下行分别优先使用设备限速, 其次使用用户限速, 都未设置时不限速
- `derpctl groups set-workers "$GROUP_ID" --worker "$WORKER_ID"` 会替换该组的 Worker 列表. 多个 Worker 可重复传入 `--worker`. 有分组授权的 Worker 只接受获授权组中符合条件的设备. 删除该 Worker 的最后一条授权后, 所有符合其他准入条件的设备都能使用它
- `ban` 禁止接入并断开连接, `kick` 只断开当前连接, `reset-quota` 清零本期用量. 日, 周, 月配额按 UTC 划分
- DERP 按字节统计数据流, 包含协议帧和保活包. Peer Relay 统计获准转发的 UDP 载荷, 包含 Geneve 封装, 排除绑定消息和因限速丢弃的包. 从 A 到 B 的流量计入 A 的上行和 B 的下行
- Worker 在本地保留记录直到 Manager 确认, Manager 对每条记录只计量一次. Worker 突然崩溃时, 活跃连接最多可能丢失一个 `--flush-interval` 的用量
- Manager 的 `/metrics` 接受管理员令牌或 `--metrics-token`. Worker 的 `/worker/v1/*`, `/metrics` 和 `/debug/clients` 共用 DERP 监听地址, 需要配置 `--api-token` 并以 Bearer 令牌访问. 使用 `derpctl --help` 查看可用命令
