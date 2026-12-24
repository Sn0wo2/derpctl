# derpctl

[![CI](https://github.com/Sn0wo2/derpctl/actions/workflows/ci.yml/badge.svg)](https://github.com/Sn0wo2/derpctl/actions/workflows/ci.yml) [![CodeQL](https://github.com/Sn0wo2/derpctl/actions/workflows/codeql.yml/badge.svg)](https://github.com/Sn0wo2/derpctl/actions/workflows/codeql.yml) [![Release](https://github.com/Sn0wo2/derpctl/actions/workflows/release.yml/badge.svg)](https://github.com/Sn0wo2/derpctl/actions/workflows/release.yml) [![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/Sn0wo2/derpctl)

> Self-host DERP and STUN for Tailscale or Headscale with per-device access control, quotas and rate limits.

English | [简体中文](README.zh-CN.md)

## Quick start

Build from source or run the `ghcr.io/sn0wo2/derpctl` image. Replace the example hostname with the public DNS name of your server.

```sh
go build -o derpctl ./cmd/derpctl
derpctl all-in-one --hostname derp.example.com --data-dir /var/lib/derpctl
```

This runs the manager and one worker in a single process. Save the admin token logged on first start, or set `--admin-token` or `DERPCTL_MANAGER_ADMIN_TOKEN`. Manager flags read `DERPCTL_MANAGER_*`, worker flags `DERPCTL_WORKER_*`, CLI client flags `DERPCTL_CLIENT_*` and global log flags `DERPCTL_LOG_*`, each name in uppercase with hyphens replaced by underscores; explicit flags win.

| Service             | Default listener          | Exposure                                                            |
| ------------------- | ------------------------- | ------------------------------------------------------------------- |
| Manager API         | `127.0.0.1:8080`          | Keep private. Publish map paths as needed                           |
| DERP                | `127.0.0.1:8081`          | Proxy HTTPS on TCP 443. Set `--derp-port` to advertise another port |
| STUN                | `:3478`                   | Allow UDP directly                                                  |
| Optional peer relay | Random UDP port per relay | Set `--relay-config` and allow the configured UDP ports             |

## Reverse proxy

derpctl serves plain HTTP; terminate TLS at the proxy.

```caddyfile
derp.example.com {
	reverse_proxy 127.0.0.1:8081
}
```

For nginx, use `proxy_http_version 1.1`, forward `Upgrade` and `Connection`, and set `proxy_read_timeout` above 60 seconds. Set `X-Forwarded-For` at the trusted proxy; derpctl records the last entry. `--listen`, `--derp-listen` and worker `--api-url` also accept `unix:/path/to.sock`.

## Clients

Set `DERPCTL_CLIENT_ADMIN_TOKEN` to the saved token and `DERPCTL_CLIENT_MANAGER` if the manager is not at `http://127.0.0.1:8080`. Manual registration needs the user ID and the device's `nodekey:` value from `tailscale status --json`.

```sh
derpctl users create --name alice --quota-bytes 100000000000 --quota-reset monthly --quota-reset-day 1
derpctl devices create --user "$USER_ID" --name laptop --node-key "$NODE_KEY"
```

Push your control plane's node list to `POST /v1/devices/sync` from your own automation (cron, CI or a script). Devices are matched by user name and `nodekey:`; with `deactivate_missing` devices of the same `source` that are absent from the payload are deactivated, never deleted, keeping history, bans, limits and notes. For Headscale:

```sh
curl -fsS -H "Authorization: Bearer $HS_API_KEY" https://hs.example.com/api/v1/node |
  jq -c '{source: "headscale", deactivate_missing: true,
          devices: [.nodes[]
            | select(.expiry == null or (.expiry | startswith("0001")) or .expiry > (now | todate))
            | {user: .user.name, node_key: .nodeKey, name: .givenName}]}' |
  curl -fsS -H "Authorization: Bearer $DERPCTL_CLIENT_ADMIN_TOKEN" -H "Content-Type: application/json" \
    --data-binary @- http://127.0.0.1:8080/v1/devices/sync
```

The CLI takes one `user nodekey [name]` per line: `derpctl devices sync --source headscale --deactivate-missing nodes.txt`.

## DERP map

Maps omit default regions by default; run `derpctl settings set --omit-default-regions=false` before exporting to keep Tailscale's servers.

| Control plane          | Configuration                                                                                            |
| ---------------------- | -------------------------------------------------------------------------------------------------------- |
| Tailscale              | Merge `derpMap` from `derpctl derpmap` or `/derpmap/tailscale.json` into the tailnet policy              |
| Headscale `derp.urls`  | Add `https://manager.example.com/derpmap/headscale.json`. Remove the default URL to drop default regions |
| Headscale `derp.paths` | Save `/derpmap/headscale.yaml` locally and list its path                                                 |

Map endpoints are public by default. Set `--derpmap-token` and append `?token=` with the URL-encoded token to each map URL. For a private CA, pin the leaf certificate with the worker ID:

```sh
derpctl workers update "$WORKER_ID" --cert-name "sha256-raw:$(openssl x509 -in cert.pem -outform DER | sha256sum | cut -d' ' -f1)"
```

## Peer relay

Only the optional [peer relay](https://tailscale.com/kb/1591/peer-relays) joins the tailnet. A tailnet administrator must grant access; derpctl registers the node with an auth key but does not edit policy, and publishing a DERP map grants nothing. Merge into existing `tagOwners` and `grants`, preserving other entries:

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

The app grant allows relay allocation only; restrict the worker's access to protected hosts, subnets and its physical LAN separately. Review existing `acls` and `grants`: any matching rule adds access, so ensure no source covering `tag:relay` reaches them. Check that your Headscale version supports peer relay capabilities.

A relay node belongs to exactly one tailnet. A worker can run several of them: each entry in `--relay-config` joins one tailnet with its own auth key, so a single derpctl instance can give several isolated tailnets their own relay. Create an auth key for `tag:relay` in each tailnet, then write a JSON array (mode 0600; it contains keys):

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

Pass it to the worker or to `all-in-one`:

```sh
derpctl all-in-one --hostname derp.example.com --data-dir /var/lib/derpctl \
  --relay-config /etc/derpctl/relays.json
```

Each relay keeps its state under the worker's data directory at `relay/<name>` (`worker/relay/<name>` under `all-in-one`). To share a UDP port across tailnets on one worker, set the same nonzero `port` on each relay. Restart the worker after editing the file. After the first registration remove `auth_key` and keep the state. Set `control_url` for Headscale (`https://hs.example.com`). Behind NAT, forward the configured UDP port and list the public address in `static_endpoints`. Verify with `derpctl stats --protocol relay` against `--protocol derp`.

## Separate deployments

Generate a shared `WORKER_TOKEN` with `openssl rand -hex 24`. Run one worker per region with a unique region ID of at least 900; workers do not mesh.

```sh
derpctl manager --db sqlite:///var/lib/derpctl/derpctl.db
```

```sh
derpctl worker --api-token "$WORKER_TOKEN" --stun-listen :3478 --data-dir /var/lib/derpctl-worker
```

Register the worker from an authenticated admin shell. The manager connects to its API for traffic records and policy pushes.

```sh
derpctl workers create --name fra1 --region-id 901 --hostname derp.example.com \
  --api-url https://derp.example.com --api-token "$WORKER_TOKEN" --enabled
```

For UDP relay, add `--relay-config /etc/derpctl/relays.json` to the worker; relay configuration stays on the worker and is not part of its manager record.

**By default a worker admits every key before its first policy.** Restrict exposure until the first push. `--verify-clients` checks local tailscaled and `--verify-client-url` posts `NodePublic` and `Source` to an HTTP(S) controller. All enabled DERP checks must pass. With a worker API token, verification waits for policy. Verified unregistered keys are allowed only on workers without group grants and have no user quota. Without a worker token or registered API URL, the manager cannot push policy; during an outage the worker keeps its last policy.

## Admission and accounting

- Managed workers admit active devices with unbanned, unexpired device and user records within quota; the earlier expiry applies. Device rate limits override user limits; otherwise traffic is unlimited.
- `groups set-workers` replaces a group's worker list; repeat `--worker` for multiple workers. A worker with grants admits only eligible members of granted groups, and removing its last grant opens it to all otherwise eligible devices.
- `ban` blocks access and disconnects clients, `kick` drops current connections, and `reset-quota` clears usage. Periods follow UTC.
- DERP counts stream bytes including framing and keepalives; peer relay counts admitted UDP payload including Geneve framing. Bind messages and rate-limited drops are excluded; traffic from A to B counts as upload for A and download for B.
- The worker buffers records until acknowledged; the manager applies each once, and a hard crash can lose up to one `--flush-interval` of usage.
- Manager `/metrics` accepts the admin token or `--metrics-token`. Worker `/worker/v1/*`, `/metrics` and `/debug/clients` require `--api-token` as a bearer token on the DERP listener.

Run `derpctl --help` for all commands.
