# derpctl

[![CI](https://github.com/Sn0wo2/derpctl/actions/workflows/ci.yml/badge.svg)](https://github.com/Sn0wo2/derpctl/actions/workflows/ci.yml) [![CodeQL](https://github.com/Sn0wo2/derpctl/actions/workflows/codeql.yml/badge.svg)](https://github.com/Sn0wo2/derpctl/actions/workflows/codeql.yml) [![Release](https://github.com/Sn0wo2/derpctl/actions/workflows/release.yml/badge.svg)](https://github.com/Sn0wo2/derpctl/actions/workflows/release.yml) [![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/Sn0wo2/derpctl)

> 为 Tailscale 或 Headscale 自建 DERP 和 STUN 服务, 按设备控制访问权限, 流量配额和速率上限

[English](README.md) | 简体中文

## 快速开始

从源码构建, 或运行 `ghcr.io/sn0wo2/derpctl` 镜像. 将示例域名换成服务器的公网域名

```sh
go build -o derpctl ./cmd/derpctl
derpctl all-in-one --hostname derp.example.com --data-dir /var/lib/derpctl
```

这条命令在同一进程中运行 Manager 和一个 Worker. 保存首次启动时日志中的管理员令牌, 或用 `--admin-token` 或 `DERPCTL_MANAGER_ADMIN_TOKEN` 指定. Manager 参数读取 `DERPCTL_MANAGER_*`, Worker 参数读取 `DERPCTL_WORKER_*`, CLI 客户端参数读取 `DERPCTL_CLIENT_*`, 全局日志参数读取 `DERPCTL_LOG_*` (参数名大写, 连字符换下划线), 显式参数优先

| 服务              | 默认监听地址          | 对外开放方式                                                   |
| ----------------- | --------------------- | -------------------------------------------------------------- |
| Manager API       | `127.0.0.1:8080`      | 仅供内部管理, 按需公开地图接口                                 |
| DERP              | `127.0.0.1:8081`      | 通过 HTTPS 代理开放 TCP 443, 其他公网端口用 `--derp-port` 声明 |
| STUN              | `:3478`               | 直接放行 UDP                                                   |
| 可选的 Peer Relay | 每个中继随机 UDP 端口 | 设置 `--relay-config` 并放行配置的 UDP 端口                    |

## 反向代理

derpctl 只提供明文 HTTP, 由反向代理终止 TLS

```caddyfile
derp.example.com {
	reverse_proxy 127.0.0.1:8081
}
```

使用 nginx 时设置 `proxy_http_version 1.1`, 转发 `Upgrade` 和 `Connection`, 并将 `proxy_read_timeout` 调到 60 秒以上. 让可信代理设置 `X-Forwarded-For`, derpctl 记录最后一项. `--listen`, `--derp-listen` 和 Worker 的 `--api-url` 也支持 `unix:/path/to.sock`

## 客户端

将保存的令牌写入 `DERPCTL_CLIENT_ADMIN_TOKEN`; Manager 不在 `http://127.0.0.1:8080` 时再设置 `DERPCTL_CLIENT_MANAGER`. 手动登记需要用户 ID 和 `tailscale status --json` 中设备的 `nodekey:` 值

```sh
derpctl users create --name alice --quota-bytes 100000000000 --quota-reset monthly --quota-reset-day 1
derpctl devices create --user "$USER_ID" --name laptop --node-key "$NODE_KEY"
```

把控制面的节点列表推送到 `POST /v1/devices/sync` (cron, CI 或脚本均可). 设备按用户名和 `nodekey:` 匹配; 开启 `deactivate_missing` 后, 同一 `source` 下未出现在列表中的设备会被停用而不是删除, 历史记录, 封禁, 限额和备注保持不变. Headscale 示例:

```sh
curl -fsS -H "Authorization: Bearer $HS_API_KEY" https://hs.example.com/api/v1/node |
  jq -c '{source: "headscale", deactivate_missing: true,
          devices: [.nodes[]
            | select(.expiry == null or (.expiry | startswith("0001")) or .expiry > (now | todate))
            | {user: .user.name, node_key: .nodeKey, name: .givenName}]}' |
  curl -fsS -H "Authorization: Bearer $DERPCTL_CLIENT_ADMIN_TOKEN" -H "Content-Type: application/json" \
    --data-binary @- http://127.0.0.1:8080/v1/devices/sync
```

命令行也可从文件同步, 每行 `用户 nodekey [名称]`: `derpctl devices sync --source headscale --deactivate-missing nodes.txt`.

## DERP 地图

地图默认移除官方区域; 上线期间执行 `derpctl settings set --omit-default-regions=false` 可在导出时保留 Tailscale 官方服务器

| 控制平面               | 配置方式                                                                                 |
| ---------------------- | ---------------------------------------------------------------------------------------- |
| Tailscale              | 将 `derpctl derpmap` 或 `/derpmap/tailscale.json` 返回的 `derpMap` 合并到 Tailnet 策略   |
| Headscale `derp.urls`  | 添加 `https://manager.example.com/derpmap/headscale.json`. 移除默认 URL 即可去掉默认区域 |
| Headscale `derp.paths` | 将 `/derpmap/headscale.yaml` 保存为本地文件并填写其路径                                  |

地图接口默认公开. 设置 `--derpmap-token` 后, 在每个地图 URL 后追加 `?token=` 和 URL 编码后的令牌. 使用私有 CA 时, 用 Worker ID 固定代理的叶证书:

```sh
derpctl workers update "$WORKER_ID" --cert-name "sha256-raw:$(openssl x509 -in cert.pem -outform DER | sha256sum | cut -d' ' -f1)"
```

## Peer Relay

只有可选的 [Peer Relay](https://tailscale.com/kb/1591/peer-relays) 需要加入 Tailnet. 需由 Tailnet 管理员授权; derpctl 用 Auth Key 注册节点, 不改策略, 发布 DERP 地图也不会授权. 将下面的条目合并到已有的 `tagOwners` 和 `grants` 中, 保留其他条目:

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

这条应用授权只允许申请中继端点; 中继宿主机对受保护主机, 子网和物理局域网的访问需另行限制. 检查已有的 `acls` 和 `grants`: 所有匹配的规则都会叠加, 确认没有覆盖 `tag:relay` 的来源能访问它们. Headscale 需确认版本支持 Peer Relay 能力

一个中继节点只属于一个 Tailnet. 一个 Worker 可以运行多个中继: `--relay-config` 中每项用自己的 Auth Key 加入一个 Tailnet, 所以一套 derpctl 可以为多个互相隔离的 Tailnet 分别提供中继. 在每个 Tailnet 创建允许 `tag:relay` 的 Auth Key, 然后写一个 JSON 数组 (权限 0600, 内含密钥):

```json
[
  {
    "name": "tailnet-a",
    "auth_key": "tskey-auth-...",
    "hostname": "derp-a-relay",
    "port": 40000,
    "tags": ["tag:relay"],
    "static_endpoints": ["203.0.113.10:40000"]
  },
  {
    "name": "tailnet-b",
    "auth_key": "tskey-auth-...",
    "hostname": "derp-b-relay",
    "port": 40000,
    "tags": ["tag:relay"]
  }
]
```

启动时传给 Worker 或 `all-in-one`:

```sh
derpctl all-in-one --hostname derp.example.com --data-dir /var/lib/derpctl \
  --relay-config /etc/derpctl/relays.json
```

每个中继的状态存放在 Worker 数据目录下的 `relay/<name>` (`all-in-one` 下为 `worker/relay/<name>`). 同一个 Worker 上的多个 Tailnet 可填写相同的非零 `port` 共用 UDP 端口. 修改文件后重启 Worker. 首次注册成功后删除 `auth_key` 并保留状态目录. Headscale 用 `control_url` 指定 `https://hs.example.com`. 位于 NAT 后时转发配置的 UDP 端口, 并在 `static_endpoints` 写入公网地址. 用 `derpctl stats --protocol relay` 对照 `--protocol derp` 验证

## 分离部署

用 `openssl rand -hex 24` 生成双方共用的 `WORKER_TOKEN`. 每个区域部署一个 Worker, 分配不小于 900 的唯一区域 ID; Worker 之间不组网

```sh
derpctl manager --db sqlite:///var/lib/derpctl/derpctl.db
```

```sh
derpctl worker --api-token "$WORKER_TOKEN" --stun-listen :3478 --data-dir /var/lib/derpctl-worker
```

在已设置管理员令牌的终端登记 Worker. Manager 主动连接 Worker API 拉取流量记录并推送策略

```sh
derpctl workers create --name fra1 --region-id 901 --hostname derp.example.com \
  --api-url https://derp.example.com --api-token "$WORKER_TOKEN" --enabled
```

如需 UDP 中继, 在 Worker 进程上添加 `--relay-config /etc/derpctl/relays.json`; 中继配置只保存在 Worker 本地, 不属于它的 Manager 记录

**默认配置下, Worker 收到首份策略前允许任意节点公钥接入.** 首次推送前限制公网访问. `--verify-clients` 查询本机 tailscaled, `--verify-client-url` 向 HTTP(S) 验证服务提交 `NodePublic` 和 `Source`. 启用的 DERP 校验必须全部通过. 配有 Worker API 令牌时, 启用校验后需等待策略下发. 通过校验的未登记设备仅可使用无分组授权限制的 Worker, 不计入用户配额. 缺少 Worker 令牌或登记的 API 地址时, Manager 无法推送策略; Manager 离线期间 Worker 继续执行上次策略

## 准入和计量

- 受管 Worker 只接受设备记录和用户记录均未被封禁, 未过期且未超额的活跃设备; 到期时间取两者中较早的值. 设备限速优先于用户限速, 都未设置时不限速
- `groups set-workers` 会替换组的 Worker 列表, 多个 Worker 可重复传入 `--worker`. 有分组授权的 Worker 只接受获授权组中符合条件的设备, 删除最后一条授权后向所有符合其他条件的设备开放
- `ban` 禁止接入并断开连接, `kick` 只断开当前连接, `reset-quota` 清零本期用量. 周期按 UTC 划分
- DERP 按字节统计数据流, 包含协议帧和保活包; Peer Relay 统计获准转发的 UDP 载荷, 包含 Geneve 封装. 绑定消息和因限速丢弃的包不计入; 从 A 到 B 的流量计入 A 的上行和 B 的下行
- Worker 在本地缓存记录直到 Manager 确认, Manager 对每条记录只计量一次; 突然崩溃时最多丢失一个 `--flush-interval` 的用量
- Manager 的 `/metrics` 接受管理员令牌或 `--metrics-token`. Worker 的 `/worker/v1/*`, `/metrics` 和 `/debug/clients` 需要以 Bearer 令牌携带 `--api-token`

使用 `derpctl --help` 查看全部命令
