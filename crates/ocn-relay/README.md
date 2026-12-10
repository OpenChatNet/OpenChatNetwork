# Deploying an `ocn-relay`

An OCN relay is the store-and-forward node every client syncs through. It
holds no user keys: messages are end-to-end encrypted between the devices,
and the relay only sees encrypted envelopes and routing metadata. This
guide covers running one relay on a public Linux server so that desktop
clients can reach it.

## What you need

- A Linux server with a public IPv4 address (a domain name is optional but
  recommended, see [The address clients use](#the-address-clients-use)).
- Two ports open in the host firewall and the cloud security group:
  **UDP 4001** (QUIC, the transport clients use) and **TCP 4002**.
- Persistent disk for the data directory (a few hundred MB is plenty to
  start). The relay's identity lives there; see
  [Back up the identity](#back-up-the-identity).
- Either Docker (any version; no BuildKit needed) or a Rust toolchain and
  a C compiler. Compiling the relay takes about ten minutes on a small
  server and wants 2 GB of RAM; add swap if the build is killed.

Memory and disk limits are set in `config.toml` (`[cache]`, `[limits]`); the
defaults cap the in-memory cache at 512 MB and 500 connections.

## Option A: Docker

Build from the repository root (the `Dockerfile` is there):

```bash
docker build -t ocn-relay .
```

Start it with a named volume so the identity and database survive
recreation:

```bash
docker run -d --name ocn-relay --restart unless-stopped \
  -p 4001:4001/udp -p 4002:4002 \
  -v ocn-relay:/var/lib/ocn-relay \
  ocn-relay
```

A fresh named volume is populated from the image with a default
`config.toml` and the directory skeleton, so this starts as-is. The relay
prints its PeerId on stdout (`peer_id 12D3KooW...`):

```bash
docker logs ocn-relay | grep '^peer_id'
```

The `listening` lines that follow it are not the full listener set: the
relay reports the first listener that comes up and that is usually the TCP
one. Confirm the ports with `ss -ulnp | grep 4001` and
`ss -tlnp | grep 4002` on the host instead.

The admin API binds `127.0.0.1:9090` **inside** the container and is never
published. Query it through `docker exec`:

```bash
docker exec ocn-relay ocn-relay status --config /var/lib/ocn-relay/config.toml
docker exec ocn-relay ocn-relay peers --config /var/lib/ocn-relay/config.toml
docker exec ocn-relay ocn-relay doctor --config /var/lib/ocn-relay/config.toml
```

To change the configuration, edit it in the volume and restart:

```bash
docker volume inspect ocn-relay --format '{{.Mountpoint}}'   # path on the host, needs root
docker restart ocn-relay
```

If you prefer a bind mount (`-v /srv/ocn-relay:/var/lib/ocn-relay`), populate
it first: a bind mount is not seeded from the image.

```bash
mkdir -p /srv/ocn-relay && chown 1000:1000 /srv/ocn-relay
docker run --rm -v /srv/ocn-relay:/var/lib/ocn-relay ocn-relay \
  config init --data-dir /var/lib/ocn-relay
```

## Option B: binary and systemd

Build on the server (or anywhere with the same glibc), then install:

```bash
git clone https://github.com/OpenChatNet/OpenChatNetwork.git
cd OpenChatNetwork
cargo build --release -p ocn-relay
sudo install -m 755 target/release/ocn-relay /usr/local/bin/ocn-relay

sudo useradd --system --home-dir /var/lib/ocn-relay --create-home ocn
sudo mkdir -p /etc/ocn-relay
# Writes /var/lib/ocn-relay/config.toml; refuses to overwrite an existing one.
sudo -u ocn ocn-relay config init --data-dir /var/lib/ocn-relay
sudo cp /var/lib/ocn-relay/config.toml /etc/ocn-relay/config.toml
```

Edit `/etc/ocn-relay/config.toml` (see below), then
`/etc/systemd/system/ocn-relay.service`:

```ini
[Unit]
Description=OCN relay
After=network-online.target
Wants=network-online.target

[Service]
User=ocn
ExecStart=/usr/local/bin/ocn-relay run --config /etc/ocn-relay/config.toml
Restart=on-failure
NoNewPrivileges=true
ProtectSystem=strict
ReadWritePaths=/var/lib/ocn-relay

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now ocn-relay
journalctl -u ocn-relay -f
```

## The configuration that matters

`config.toml` is the full schema; unknown keys are rejected. For a first
public relay, look at these:

| Key | What to set |
| --- | --- |
| `relay.name` | A label for your own logs and metrics. |
| `relay.role` | Default `public`: you have a public IP or a port forward, so the relay lists itself in the DHT right away. `auto` is for a home host or NAS — listed only once AutoNAT confirmed a public address. `private` (reachable but unlisted) and `lan` (LAN only) never show up in client discovery; only clients that know the address can still use them. |
| `relay.data_dir` | Where the identity and `relay.db` live. Must match the volume or the `ReadWritePaths` entry. |
| `network.listen_addresses` | Defaults to `0.0.0.0` UDP 4001 (QUIC), `0.0.0.0` TCP 4002 and `[::]` UDP 4001. A listener that cannot bind (a host without IPv6, a port already taken) is logged at startup, skipped and listed under `listen_failures` in `status`; the relay starts as long as one listener is up. |
| `network.external_addresses` | When the NIC only shows an internal address (cloud VPC, Docker bridge), put the real public address here so the advertisement names it: `["/ip4/<public-ip>/udp/4001/quic-v1", "/ip4/<public-ip>/tcp/4002"]` or `/dns4/<host>/...`. No `/p2p/` segment; private and loopback entries are rejected at startup. Recommended on cloud hosts. Under `auto` they are not registered with the swarm (they stay out of identify and do not influence the kad mode); they are used for the advertisement only, once AutoNAT confirmed them. |
| `network.enable_autonat` | Default `true`. Under `public` it is only a watchdog: a failed probe logs a warning and `status` shows `nat_status = PRIVATE`, the listing is unaffected. Under `auto` it is the gate. |
| `network.enable_mdns` | Optional. Unset: on for `auto` and `lan`, off for `public` and `private`; an explicit `true` / `false` is honoured. On means the relay answers mDNS on every interface so clients on the same LAN find it; it never dials what it discovers and the listing is unaffected. Configs written by `config init` before 2026-12-04 carry `enable_mdns = true`: on a `public` relay delete the line (or set it to `false`) unless it should also serve its LAN; startup warns. |
| `network.enable_upnp` | Default `false`. Ask the NAT gateway (UPnP/IGD) to forward the listen ports. Only valid with `relay.role = "auto"` — any other role with `true` is rejected at startup. IPv4 only; with it on, the `0.0.0.0` listeners are bound to the default-route interface instead (libp2p-upnp maps only concrete private addresses). A mapping does not list the relay by itself: AutoNAT still has to confirm the address. A host with a public IPv6 address does not need it. |
| `discovery.bootstrap_nodes` | **Empty for the first relay**: it is the seed. Later relays point at it, see [Adding relays](#adding-relays). |
| `admin.bind` | Loopback only; the relay refuses to start on anything else. Leave it. |
| `cache.max_total_size_mb`, `limits.max_connections` | Raise with the number of users. |
| `blob.*` | Optional (2026-12-09): temporary storage for the files and original pictures sent in a chat. The client encrypts and chunks them; the relay sees ciphertext under `(route_id, cipher_hash)` only. Defaults: `enabled = true`, `max_file_size_mb = 50`, `max_total_size_mb = 2048`, `max_route_size_mb = 200`, `ttl_seconds = 86400`. The files live in `<data_dir>/blobs` next to the database, so the volume, or systemd's `ReadWritePaths`, already covers them; they are deleted 24 hours after the upload completes. `enabled = false` answers every blob request with `OCN_5001` and leaves existing files on disk until the next start. |

At startup the relay logs one `config field accepted but not wired`
warning per schema key that is parsed but has no effect yet (for example
`gossipsub.*`). These are expected. Since 2026-12-03 `relay.role` and since 2026-12-04 `network.enable_mdns` and `network.enable_upnp` are wired and no longer appear in that list.

One integration test turns mDNS on — `cargo test --offline -p ocn-relay --test lan_discovery` — and it is the only one; every other test fixture keeps mDNS off, because all mDNS processes on a machine see each other. On a machine without a non-loopback IPv4 address it skips itself and prints one `SKIP` line, which the default capture hides: run it with `-- --nocapture` on CI to see that line.

`cargo test --offline -p ocn-relay --test ipv6_loopback` covers the IPv6 path on `::1` and skips itself with one `SKIP` line on a host without IPv6 loopback (same `-- --nocapture` note).

## Verify

On the server:

```bash
ocn-relay status --config /etc/ocn-relay/config.toml
```

prints JSON with `state` (`ONLINE`, `DEGRADED` or `OVERLOADED`), `uptime_secs`
and `version`. Since 2026-12-03 it also carries `nat_status` (`UNKNOWN` /
`PUBLIC` / `PRIVATE`, the AutoNAT verdict), `announcing` (whether the relay
is currently listed in the DHT) and `advertised_addresses` (the address list
of its advertisement); since 2026-12-04 also `upnp_status` (`disabled` /
`searching` / `mapped` / `gateway_not_found` / `non_routable_gateway`), `kad_mode`
(`client` or `server`: an `auto` relay is a client while unlisted and a server
while it announces) and `listen_failures` (the listen addresses that could not
be bound, each with its error). A confirmed address is withdrawn when it
expires — today that means a UPnP mapping **renewal that failed** (libp2p-upnp renews every 30 minutes; a successful renewal emits no event, and a mapping deleted by hand is re-created silently at the next renewal, so the relay can advertise a dead port for up to 30 minutes); a
mapping of the same address restores it without a new probe, a changed public
address is tested by AutoNAT as a new candidate. Note that `announcing = false` does not mean the relay is gone from the DHT: kad has no "revoke provider" RPC, and the copies on other nodes expire with the provider record TTL (48 hours by default). On shutdown the mapping is not removed either (libp2p-upnp has no Drop cleanup); it expires on its own when the lease runs out (at most 1 hour). A public IP change (e.g. a PPPoE redial) is invisible to the UPnP path — the mapping address uses the WAN IP cached when the gateway was discovered — restart the relay. Without UPnP the AutoNAT
verdict still does not expire within the process lifetime: after your public
address changes, restart the relay to re-evaluate it. `peers` lists connected nodes; `doctor` checks that the config
parses, the directories are writable and the database opens. Prometheus
metrics (connections, routes, cache bytes, rate limiter counters, SQLite
write latency) are at `http://127.0.0.1:9090/admin/v1/metrics`.

The end-to-end check is a desktop app on another machine: start it with the
relay as its bootstrap node and open the Relay panel in Settings; the relay
must be listed and connected.

```bash
OCN_BOOTSTRAP=/ip4/<public-ip>/udp/4001/quic-v1/p2p/<PeerId> npx tauri dev
```

If the relay does not show up: confirm the firewall and security group let
UDP 4001 through, confirm the relay is listening (`ss -ulnp | grep 4001`),
and confirm the address in `OCN_BOOTSTRAP` carries the `/p2p/<PeerId>` part.
Do not use the `listening` lines as the address: they show `0.0.0.0`, or a
single listener.

## The address clients use

The `listening` lines the relay prints are `0.0.0.0` and are not dialable.
Build the public address from the server's public IP and the PeerId printed
by `peer_id` (or by `ocn-relay identity show --data-dir /var/lib/ocn-relay`):

```
/ip4/<public-ip>/udp/4001/quic-v1/p2p/<PeerId>
```

With a domain name pointing at the server, use it instead of the IP so the
address survives a change of host without a new client release:

```
/dns4/relay.example.com/udp/4001/quic-v1/p2p/<PeerId>
```

This is the value to put in a client's `OCN_BOOTSTRAP`, in its `relays.txt`,
or in the built-in default list of a release.

## Back up the identity

`<data_dir>/identity/node.key` is the relay's Ed25519 private key; the
PeerId is derived from it.

- **Lost** → the relay comes back with a new PeerId, and every client that
  learned the old address has to be told the new one. Keep an offline copy.
- **Leaked** → whoever holds it can run a relay with the same PeerId and
  impersonate this one to clients (they still cannot read messages, which
  stay end-to-end encrypted). Store the backup like any production secret;
  never commit it.

`relay.db` is a cache: losing it loses messages not yet fetched by their
recipients, nothing else. Back it up only if that matters to you.

## Adding relays

Each additional relay joins the same network through the first one. On the
new relay set, in `config.toml`:

```toml
[discovery]
bootstrap_nodes = ["/dns4/relay.example.com/udp/4001/quic-v1/p2p/<PeerId of the first relay>"]
```

Once connected, it announces itself in the same DHT and clients discover
it through the relay they already know; clients never need its address.

A home host or NAS can help too: set `relay.role = "auto"` and point
`bootstrap_nodes` at the seed; leave everything else alone. It becomes
discoverable only once AutoNAT confirmed that its address is reachable from
the internet; when the connection does not allow that, it simply stays
unlisted instead of polluting discovery. Behind a router with UPnP enabled, add `network.enable_upnp = true`: the relay
asks the gateway to forward its ports and withdraws itself from the DHT when a mapping **renewal fails** (libp2p-upnp renews every 30 minutes; a successful renewal emits no event). A mapping deleted by hand is silently re-created at the next renewal, so for up to 30 minutes the relay still advertises a dead port before it notices. When the gateway refuses to create mappings, libp2p-upnp retries immediately; ocn-net throttles it to at most one poll every 2 seconds (`UPNP_POLL_INTERVAL`). A host with a public IPv6 address needs neither UPnP nor
a port forward — keep the `/ip6/` listener and let the firewall pass UDP 4001
and TCP 4002 inbound.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| `failed to load manifest for workspace member .../apps/ocn-desktop/src-tauri` during `docker build` | The build context is incomplete. Build from the repository root with the `.dockerignore` in place. |
| `admin.bind must be a loopback address` | You pointed `admin.bind` at a public address. Revert it; the admin API has no authentication. |
| `refusing to overwrite existing .../config.toml` | `config init` ran on a populated data directory. Edit the file instead. |
| `status` says `cannot reach admin API` | The relay is not running, or `admin.enabled = false`. Check `journalctl -u ocn-relay` / `docker logs`. |
| Only one `listening` line at startup | Expected: the relay reports its first listener, not the whole set. Check the sockets with `ss`. |
| `status` reports `DEGRADED` | None of the configured `bootstrap_nodes` is reachable (checked only when the list is non-empty; a seed relay with an empty list is `ONLINE`). The seed relay is down or its address is wrong. |
| The client's Relay panel is empty | The bootstrap address lacks the `/p2p/<PeerId>` part, UDP 4001 is blocked, or the relay is down. |
| `status` shows `announcing = false` while `role = public` | Cannot happen; if you ever see it, file an issue. |
| `invalid config <path>: ... external_addresses ... not publicly routable` / `must not carry a /p2p segment` | `external_addresses` holds a private address or carries a `/p2p/<PeerId>` segment. Drop the `/p2p` segment and use public addresses. |
| `role = auto` stays `nat_status = UNKNOWN` | No `bootstrap_nodes` configured (a warn is logged at startup), the upstream relay has `enable_autonat` off, or the NAT does not pass. With `enable_upnp = true` read `upnp_status`: `gateway_not_found` / `non_routable_gateway` mean the router cannot help (UPnP off, or double NAT / CGNAT). None of these changes under `role = auto`: `external_addresses` only shapes the advertisement there and AutoNAT still has to confirm an address. To go on with IPv4, switch to a manual port forward on the router plus `relay.role = "public"` and `external_addresses`; or use a public IPv6 address, which needs no mapping. `searching` for more than a minute is logged as a warning (the gateway answers but maps nothing); `mapped` with `nat_status = PRIVATE` means the mapping exists but AutoNAT could not dial it — either the router rewrites the outgoing source port, so the observed address differs from the mapped one (way out: manual port forward + `relay.role = "public"` + `external_addresses`, or a public IPv6 address), or AutoNAT probed the address before the mapping existed (v2 does not retest; restart the relay). |
| `invalid config <path>: unknown field \`blob\`, expected one of ...` | The relay binary predates 2026-12-09 and the config has a `[blob]` section. **Upgrade the binary first, then add the section** — or delete the section (the default is on). |
| `invalid config <path>: blob.ttl_seconds must be in 3600..=604800, got ...` / `blob.max_file_size_mb must be in 1..=1024` / `blob.max_route_size_mb (...) must not exceed blob.max_total_size_mb (...)` | A `[blob]` value is out of range. The message names the key. |
| The relay does not start and the log names `<data_dir>/blobs` | The blob directory or its `index.db` could not be created (permissions, read-only filesystem). Under systemd check `ReadWritePaths`; `relay.data_dir` must be under it. The relay refuses to run without the blob store rather than serving chats without file transfer. |
| `listen_failures` names `/ip6/::/udp/4001/quic-v1` | The host has no IPv6. Harmless: the relay serves on the other listeners; delete the line from `listen_addresses` to silence it. |
| `invalid config …: network.enable_upnp requires relay.role = auto` | `enable_upnp = true` is left in a config whose role is not `auto`. Delete the line or set it to `false`. |
