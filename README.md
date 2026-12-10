# OCN — OpenChat Network

OCN is an end-to-end encrypted, server-light messaging network. Devices talk to each other over
libp2p (QUIC and TCP); relay nodes store and forward **ciphertext only** and can be run
by anyone. Groups are encrypted with MLS (RFC 9420), identities are Ed25519 keys that users exchange
as QR "identity cards", and the desktop client is a Tauri 2 + SolidJS app.

> **Status:** pre-1.0 and under active development. Protocols, wire formats and on-disk formats change
> without notice. The cryptography has not been independently audited — do not rely on it for
> anything sensitive yet.

## Install the desktop app (beta)

Builds are produced by GitHub Actions (`.github/workflows/release.yml`)
from the tagged commit and attached to the [Releases](../../releases).

### macOS

Download the `.dmg` for your Mac: `_aarch64` for Apple Silicon (M1 and
later), `_x64` for Intel.

The app is **not signed with an Apple Developer ID**, so Gatekeeper refuses
to open it on first launch. That is deliberate: such a certificate carries
the developer's legal name inside every copy of the app. To open it anyway:

- macOS 15 and later: try to open it once, then go to
  **System Settings > Privacy & Security**, scroll to the message about the
  blocked app and click **Open Anyway**.
- Earlier versions: right-click the app in Finder and choose **Open**.
- Any version: `xattr -d com.apple.quarantine /Applications/OCN.app`

The app keeps its keys in your login keychain, and without a stable signing
identity macOS treats every new version as a new program: the first unlock
after an update asks for your login keychain password. Choose
**Always Allow**.

### Windows

Download the `-setup.exe` installer. Windows SmartScreen warns about an
unknown publisher: click **More info > Run anyway**.

Unlocking the app, revealing the recovery phrase and changing the lock
settings ask for Windows Hello (your PIN, fingerprint or face). The phrase
itself is stored in Credential Manager under your Windows account. If no
Hello PIN is set up, these actions stay disabled until one is.

One difference from macOS, deliberate for the beta:

- **No screenshot protection.** While the recovery phrase is on screen,
  screenshots and recordings can capture it; the app says so. Write the
  words down in private.

### Log files

The installed app also writes a log file: starts, stops, locks, relay
searches and crashes. It never holds chat content or keys. The file is
rolled at 5 MiB and keeps three generations (`ocn.log`, `ocn.log.1`,
`ocn.log.2`). This version has no button inside the app for it: when you
report a problem, attach the file itself.

- macOS: `~/Library/Logs/network.ocn.desktop/ocn.log`
- Windows: `%LOCALAPPDATA%\network.ocn.desktop\logs\ocn.log`
- Linux: `~/.local/share/network.ocn.desktop/logs/ocn.log`

If `RUST_LOG` is set, it decides what goes to the file as well as to the
console.

## Repository layout

| Path | What it is |
|---|---|
| `proto/ocn/v1/` | Protocol Buffers definitions (discovery, group, identity, message, sync, common) |
| `crates/ocn-proto` | Generated protobuf types |
| `crates/ocn-core` | Identity keys, identity cards, MLS group logic, protocol error codes |
| `crates/ocn-store` | SQLite-backed persistent store (messages, invites, sync state) |
| `crates/ocn-net` | libp2p transport, `/ocn/*` protocol names, handshake, frame limits |
| `crates/ocn-relay` | The relay node: storage, gossipsub mesh, anti-entropy, range sync, rate limits, admin API |
| `crates/ocn-client` | The client-side node: dialing, bootstrap, discovery, push subscriptions |
| `crates/ocn-chat` | The chat domain on top of the client: conversations, contacts, invites, key packages |
| `crates/ocn-bench` | Capacity benchmark used to measure relays at scale (orchestrator + worker processes) |
| `apps/ocn-desktop` | Tauri 2 desktop app: Rust shell (`src-tauri`) + SolidJS/TypeScript front end (`src`) |
| `Dockerfile` | Multi-stage image for `ocn-relay` |

## Prerequisites

- Rust 1.80 or newer (`protoc` is not needed — the build vendors it)
- Node.js 20 or newer and npm (for the desktop app)
- The [Tauri 2 platform prerequisites](https://v2.tauri.app/start/prerequisites/) for your OS

## Build and test

```bash
# whole workspace
cargo build --workspace
cargo test --workspace

# a single crate
cargo test -p ocn-relay
cargo test -p ocn-chat

# the desktop app's Rust tests
cargo test -p ocn-desktop --bin ocn-desktop

# the desktop front end
cd apps/ocn-desktop
npm install
npm run typecheck
npm test
```

## Run a relay

```bash
cargo build -p ocn-relay
./target/debug/ocn-relay config init --data-dir ./relay-data   # writes a default config.toml
./target/debug/ocn-relay run --config ./relay-data/config.toml
./target/debug/ocn-relay identity show --data-dir ./relay-data   # this node's PeerId and public key
./target/debug/ocn-relay status --config ./relay-data/config.toml
./target/debug/ocn-relay doctor --config ./relay-data/config.toml
```

Default listeners are `/ip4/0.0.0.0/udp/4001/quic-v1` (QUIC) and `/ip4/0.0.0.0/tcp/4002`. The admin
API binds to `127.0.0.1:9090` and **refuses to start on a non-loopback address**; `status`, `peers`
and `routes` go through it. `config.toml` covers the listener set (`network`), bootstrap nodes
(`discovery`), gossipsub mesh parameters, cache size and TTLs, per-peer and per-route rate limits,
and the admin endpoint. See `ocn-relay/src/config.rs` for every key and its default.

Files and original pictures sent in a chat (up to 20 MB) are stored encrypted on the relays for
24 hours under `[blob]` (on by default: 50 MB per file, 2 GiB in total, 200 MB per route). The
section is optional; an older relay binary rejects it, so upgrade the binary before adding it.

Or with Docker:

```bash
docker build -t ocn-relay .
docker run -d --name ocn-relay -p 4001:4001/udp -p 4002:4002 -v ocn-relay:/var/lib/ocn-relay ocn-relay
```

Running a relay on a public server (systemd unit, the configuration that
matters, verification, the address clients use, identity backup):
[`crates/ocn-relay/README.md`](crates/ocn-relay/README.md).

### Connect the desktop app to your relay

The app learns its bootstrap nodes from, in order:

1. the `OCN_BOOTSTRAP` environment variable — comma-separated multiaddrs, e.g.
   `OCN_BOOTSTRAP=/ip4/203.0.113.10/udp/4001/quic-v1`;
2. a `relays.txt` file in the app's config directory — one multiaddr per line;
3. otherwise a seed relay built into the app.

The first two replace the list outright rather than adding to it. Once the app
reaches any one relay it discovers the rest through it, so only the seed needs
to be known up front.

```bash
cd apps/ocn-desktop
OCN_BOOTSTRAP=/ip4/203.0.113.10/udp/4001/quic-v1 npx tauri dev
```

## How it fits together

- **Identity.** Each device owns an Ed25519 key pair. The private key never leaves the device; the
  desktop app keeps the recovery phrase in the OS keychain. The public half travels as a signed
  *identity card* with a validity tier (short or long), shared as a QR code.
- **Adding a contact.** Scanning a card either sends a group invite (old-style cards) or a friend
  application the other side accepts; both end in a two-member MLS group. Every group member holds
  a pre-issued key package so invites can be prepared offline.
- **Messaging.** Messages are MLS-encrypted per group and submitted to the relays the sender can
  reach. Recipients subscribe to push notifications for their groups and run sync / range-sync
  against relays to fill gaps; a gap that cannot be filled is surfaced to the user rather than
  silently dropped.
- **Relays.** Relays keep encrypted messages for their TTL, gossip them across the mesh, and run
  anti-entropy so a relay that was down catches up. They enforce admission tickets and rate limits
  per peer and per route, and never hold any key that would let them read a message.
- **Local-first.** The client stores everything in a local SQLite database; relays are interchangeable
  and the app works with any reachable set of them.

## Contributing

Code, comments, commit messages and CLI text are English only; user-facing copy lives in
`apps/ocn-desktop/src/i18n.ts` in both zh-CN and en. Every change ships with tests — run the crate's
test suite before opening a pull request.

## License

Released under the GNU General Public License v3.0 — see [LICENSE](LICENSE).
