# derpctl

> Run a self-hosted DERP and STUN service for Tailscale or Headscale with per-device access control, quotas and rate limits.

English | [简体中文](README.zh-CN.md)

## Start a server

Build with Go 1.27.5 from the repository root. The examples assume the binary is on your PATH. Replace the example hostname with the public DNS name of your server.

```sh
go build -o derpctl ./cmd/derpctl
derpctl all-in-one --hostname derp.example.com --data-dir /var/lib/derpctl
```

This starts the manager and one worker. Save the admin token logged on first start or set it with `--admin-token`. Every flag accepts a `DERPCTL_` environment variable in uppercase with hyphens replaced by underscores. Explicit flags take precedence.

| Service | Default listener | Exposure |
|---|---|---|
| Manager API | `127.0.0.1:8080` | Keep private. Publish map paths as needed |
| DERP | `127.0.0.1:8081` | Proxy HTTPS on TCP 443. Set `--derp-port` to advertise another port |
| STUN | `:3478` | Allow UDP directly |
| Optional peer relay | Random UDP port | Set `--relay-port` and allow that UDP port directly |

## Reverse proxy

derpctl serves plain HTTP. Terminate TLS at the proxy. A minimal Caddy configuration follows.

```caddyfile
derp.example.com {
	reverse_proxy 127.0.0.1:8081
}
```

For nginx, use `proxy_http_version 1.1`, forward `Upgrade` and `Connection` for DERP and WebSocket connections, and raise `proxy_read_timeout` above 60 seconds. Idle clients may send only one keepalive per minute. The proxy can accept HTTP/2 or HTTP/3 externally. DERP uses HTTP/1.1 Upgrade. Set `X-Forwarded-For` at the trusted proxy. derpctl records the last entry.

`--listen`, `--derp-listen` and worker `--api-url` accept `unix:/path/to.sock` on the same host. For Caddy use `reverse_proxy unix//path/to.sock`. Allow socket access through a shared group and an appropriate umask such as `UMask=0007`.

## Register clients

In another shell, set `DERPCTL_ADMIN_TOKEN` to the saved token. Set `DERPCTL_MANAGER` if the manager is outside `http://127.0.0.1:8080`. Register devices manually or sync them from Tailscale or Headscale. For manual registration, use the returned user ID and set `NODE_KEY` to the device's `nodekey:` value from `tailscale status --json`.

```sh
derpctl users create --name alice --quota-bytes 100000000000 --quota-reset monthly --quota-reset-day 1
derpctl devices create --user "$USER_ID" --name laptop --node-key "$NODE_KEY"
```

For Headscale sync, set `HS_API_KEY` to the API key. Sync deactivates removed, unauthorized or expired devices while retaining history, local bans, limits and notes.

```sh
derpctl sources create --name hs --type headscale --base-url https://hs.example.com --api-key "$HS_API_KEY" --enabled
```

## Publish the DERP map

The Tailscale map omits default regions by default. To keep Tailscale's servers available during rollout, run `derpctl settings set --omit-default-regions=false` before exporting.

| Control plane | Configuration |
|---|---|
| Tailscale | Merge `derpMap` from `derpctl derpmap` or `/derpmap/tailscale.json` into the tailnet policy |
| Headscale `derp.urls` | Add `https://manager.example.com/derpmap/headscale.json`. Remove the default URL to drop default regions |
| Headscale `derp.paths` | Save `/derpmap/headscale.yaml` locally and list its path |

Map endpoints are public by default. To restrict them, run `derpctl settings set --derpmap-token "$MAP_TOKEN"` and append `?token=` followed by the URL-encoded token to each map URL.

For a self-signed or private CA certificate, pin the proxy leaf certificate in the map using the worker ID.

```sh
HASH=$(openssl x509 -in cert.pem -outform DER | sha256sum | cut -d' ' -f1)
derpctl workers update "$WORKER_ID" --cert-name "sha256-raw:$HASH"
```

## Configure the UDP peer relay and ACL

A tailnet is the private network of devices and users managed by one control plane. Only the optional [peer relay](https://tailscale.com/kb/1591/peer-relays) needs to join it. When clients cannot connect directly they can use an authorized UDP relay, with DERP as fallback.

### Grant relay access

A tailnet administrator must configure policy. derpctl uses an auth key to register the embedded node and requests tags. It does not edit policy. Publishing a DERP map does not grant peer relay access.

1. In Tailscale's access controls, merge the following entries into the existing `tagOwners` and `grants`. Preserve other entries. This example lets administrators assign the tag and member-owned devices use the relay.
2. Include both peer identities in `src`. Add specific client tags for tagged devices or narrow the source to an existing group. Keep separate access rules for the actual services the clients need.
3. Review all `acls` and `grants` before saving. Any matching allow rule adds access. Replace broad rules such as `*` to `*:*` with the intended client permissions. Check that no source covering `tag:relay` can reach protected devices or advertised subnets.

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

The app grant allows relay allocation without granting IP access to services on the relay. The control plane handles the corresponding `tailscale.com/cap/relay-target` capability. A host firewall or network isolation must separately restrict the worker's access to its physical LAN.

For Headscale, verify that your version supports peer relay capabilities and use its supported policy syntax. Setting the control URL alone cannot provide missing control-plane support.

### Start and verify

Create an auth key authorized for `tag:relay` and set `DERPCTL_RELAY_AUTH_KEY` in the service environment for first registration. Restart the all-in-one process with the same data directory and a persistent relay state directory.

```sh
derpctl all-in-one --hostname derp.example.com --data-dir /var/lib/derpctl \
  --relay --relay-port 40000 --relay-tags tag:relay \
  --relay-state-dir /var/lib/derpctl/worker/relay
```

- Keep `--relay-state-dir` on subsequent starts so you can remove the auth key. The default is `relay` under the worker data directory. Build with `-tags ts_omit_logtail` to disable log uploads from the embedded node.
- For Tailscale, leave `--relay-control-url` unset. For Headscale, add `--relay-control-url https://hs.example.com`. Behind NAT, forward UDP 40000 and advertise the public address with `--relay-static-endpoint 203.0.113.10:40000`, replacing the example IP.
- Confirm the node has `tag:relay`. Check policy for denied access from that tag to a protected host and subnet. Both clients must resolve uniquely to node keys visible to the relay and pass derpctl admission.
- Send traffic between two authorized clients without a direct path. Check `derpctl stats --protocol relay` after accounting updates. Compare with `derpctl stats --protocol derp`. A direct connection can leave both counters unchanged.

## Separate manager and workers

Run these commands on their respective hosts. Generate a shared `WORKER_TOKEN` with `openssl rand -hex 24`. Use one worker per region with a unique region ID of at least 900. Workers do not mesh.

```sh
derpctl manager --db sqlite:///var/lib/derpctl/derpctl.db
```

```sh
derpctl worker --api-token "$WORKER_TOKEN" --stun-listen :3478 --data-dir /var/lib/derpctl-worker
```

From an authenticated admin shell, register the worker. The manager connects to its API to fetch traffic records and push policy. For UDP relay, add `--relay` and the state directory to the worker process, supply the initial key there, and configure `--relay --relay-port 40000 --relay-tags tag:relay` on the manager's worker record too.

```sh
derpctl workers create --name fra1 --region-id 901 --hostname derp.example.com \
  --api-url https://derp.example.com --api-token "$WORKER_TOKEN" --enabled
```

**A worker that has never received policy admits every node key without limits.** Restrict exposure until the first push. Without a worker token or registered API URL, the manager cannot push policy. During an outage the worker keeps enforcing its last policy.

## Admission and accounting

- Managed workers admit active devices whose device and user records are unbanned, unexpired and within quota. The earlier expiry applies. Device upload and download limits override user limits independently, otherwise traffic is unlimited.
- `derpctl groups set-workers "$GROUP_ID" --worker "$WORKER_ID"` replaces the group's worker list. Repeat `--worker` for multiple workers. A worker with grants admits only eligible members of granted groups. Removing its last grant opens it to all otherwise eligible devices.
- `ban` blocks access and disconnects clients. `kick` drops current connections once. `reset-quota` clears current usage. Daily, weekly and monthly periods follow UTC.
- DERP counts stream bytes including framing and keepalives. Peer relay counts admitted UDP payload bytes including Geneve framing. Bind messages and packets dropped by rate limits are excluded. Traffic from A to B counts as upload for A and download for B.
- The worker retains records locally until acknowledged. The manager applies each record once. A hard worker crash can lose up to one `--flush-interval` of open connection usage.
- Manager `/metrics` accepts the admin token or `--metrics-token`. Worker `/worker/v1/*`, `/metrics` and `/debug/clients` share the DERP listener and require the configured `--api-token` as a bearer token. Run `derpctl --help` for available commands.
