# derpctl

[![CI](https://github.com/Sn0wo2/derpctl/actions/workflows/ci.yml/badge.svg)](https://github.com/Sn0wo2/derpctl/actions/workflows/ci.yml) [![CodeQL](https://github.com/Sn0wo2/derpctl/actions/workflows/codeql.yml/badge.svg)](https://github.com/Sn0wo2/derpctl/actions/workflows/codeql.yml) [![Release](https://github.com/Sn0wo2/derpctl/actions/workflows/release.yml/badge.svg)](https://github.com/Sn0wo2/derpctl/actions/workflows/release.yml) [![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/Sn0wo2/derpctl)

> Self-host DERP and STUN for Tailscale or Headscale with per-device access control, quotas and rate limits.

English | [简体中文](README.zh-CN.md)

## Quick start

Build from source or run the `ghcr.io/sn0wo2/derpctl` image. Replace the example hostname with the public DNS name of your server.

```sh
go build -o derpctl ./cmd/derpctl
derpctl worker --hostname derp.example.com --data-dir /var/lib/derpctl
```

The worker owns the database, policy, accounting, OAuth device sync and HTTP API. Set `DERPCTL_WORKER_ADMIN_TOKEN` or save the token logged at first startup. Worker flags use `DERPCTL_WORKER_*`, client flags use `DERPCTL_MANAGER_*`. Explicit flags take priority.

| Service             | Default listener          | Exposure                                                            |
| ------------------- | ------------------------- | ------------------------------------------------------------------- |
| Worker API          | `127.0.0.1:8080`          | Keep private. Publish map paths as needed                           |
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

For nginx, use `proxy_http_version 1.1`, forward `Upgrade` and `Connection`, and set `proxy_read_timeout` above 60 seconds. Set `X-Forwarded-For` at the trusted proxy; derpctl records the last entry. `--listen` and `--admin-listen` also accept `unix:/path/to.sock`.

## Clients

Set `DERPCTL_MANAGER_ADMIN_TOKEN` to the saved token and `DERPCTL_MANAGER_SERVER` if the admin API is not at `http://127.0.0.1:8080`. Manual registration needs the user ID and the device's `nodekey:` value from `tailscale status --json`.

```sh
derpctl manager users create --name alice --quota-bytes 100000000000 --quota-reset monthly --quota-reset-day 1
derpctl manager devices create --user "$USER_ID" --name laptop --node-key "$NODE_KEY"
```

Push your control plane's node list to `POST /v1/devices/sync` from your own automation (cron, CI or a script). Devices are matched by user name and `nodekey:`; with `deactivate_missing` devices of the same `source` that are absent from the payload are deactivated, never deleted, keeping history, bans, limits and notes. For Headscale:

```sh
curl -fsS -H "Authorization: Bearer $HS_API_KEY" https://hs.example.com/api/v1/node |
  jq -c '{source: "headscale", deactivate_missing: true,
          devices: [.nodes[]
            | select(.expiry == null or (.expiry | startswith("0001")) or .expiry > (now | todate))
            | {user: .user.name, node_key: .nodeKey, name: .givenName}]}' |
  curl -fsS -H "Authorization: Bearer $DERPCTL_MANAGER_ADMIN_TOKEN" -H "Content-Type: application/json" \
    --data-binary @- http://127.0.0.1:8080/v1/devices/sync
```

The CLI takes one `user nodekey [name]` per line: `derpctl manager devices sync --source headscale --deactivate-missing nodes.txt`.

## DERP map

Maps omit default regions by default; run `derpctl manager settings set --omit-default-regions=false` before exporting to keep Tailscale's servers.

Merge `derpMap` from `derpctl manager derpmap` or `/derpmap/tailscale.json` into the Tailscale policy.

The map download is public by default. Set `--derpmap-token` and append `?token=` with the URL-encoded token to the map URL. For a private CA, pin the leaf certificate with the worker ID:

```sh
derpctl manager workers update "$WORKER_ID" --cert-name "sha256-raw:$(openssl x509 -in cert.pem -outform DER | sha256sum | cut -d' ' -f1)"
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

Pass it to the worker:

```sh
derpctl worker --hostname derp.example.com --data-dir /var/lib/derpctl \
  --relay-config /etc/derpctl/relays.json
```

Each relay keeps its state under the worker's data directory at `worker/relay/<name>`. To share a UDP port across tailnets on one worker, set the same nonzero `port` on each relay. Restart the worker after editing the file. After the first registration remove `auth_key` and keep the state. Set `control_url` for Headscale (`https://hs.example.com`). Behind NAT, forward the configured UDP port and list the public address in `static_endpoints`. Verify with `derpctl manager stats --protocol relay` against `--protocol derp`.

## Remote administration

`derpctl all` and `derpctl worker` start the same service. Manager is a stateless HTTP CLI. Set `DERPCTL_MANAGER_ADMIN_TOKEN` locally and forward the private API over SSH.

```sh
ssh -fNT -L 127.0.0.1:18080:127.0.0.1:8080 server
export DERPCTL_MANAGER_SERVER=http://127.0.0.1:18080
derpctl manager overview
derpctl manager users list
```

The worker loads policy from its own database before accepting connections. Both relay peers must be registered and allowed. Where a relay has an owner, both peers must belong to that user.

`--verify-clients` checks local tailscaled and `--verify-client-url` posts `NodePublic` and `Source` to an HTTP(S) controller. All enabled checks must pass. Only `--allow-verified-unregistered` lets verified DERP clients bypass registration under policy, without user quotas or device limits. Workers require a policy permitting verification, no group grants and no explicit denial. STUN binding requests carry no node identity. Use `--stun-listen=""` to disable STUN.

## Admission and accounting

- Workers admit active devices with unbanned, unexpired device and user records within quota; the earlier expiry applies. Device rate limits override user limits; otherwise traffic is unlimited.
- `manager groups set-workers` replaces a group's worker list; repeat `--worker` for multiple workers. A worker with grants admits only eligible members of granted groups, and removing its last grant opens it to all otherwise eligible devices.
- `ban` blocks access and disconnects clients, `kick` drops current connections, and `reset-quota` clears usage. Periods follow UTC.
- DERP counts stream bytes including framing and keepalives; peer relay counts admitted UDP payload including Geneve framing. Bind messages and rate-limited drops are excluded; traffic from A to B counts as upload for A and download for B.
- The worker acknowledges records after local ingestion and counts each once. A hard crash can lose up to one `--flush-interval` of usage.

Run `derpctl --help` for all commands.
