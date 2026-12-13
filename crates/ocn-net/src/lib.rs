pub mod behaviour;
pub mod codec;
pub mod direct;
pub mod peer_blob;
pub mod protocol;
pub mod redial;
pub mod swarm;

/// docs/13 §9.4: bounds how often the UPnP behaviour is polled (libp2p-upnp
/// 0.3 retries a refused mapping without backoff).
#[cfg(feature = "upnp")]
pub mod throttled;

/// docs/13 §9.2: `libp2p-mdns` under the `mdns` feature, re-exported so the
/// crates above name one version (its `Config` / `Event` types).
#[cfg(feature = "mdns")]
pub use libp2p_mdns as mdns;

/// docs/13 §9.4: `libp2p-upnp` under the `upnp` feature, re-exported so the
/// crates above name one version (its `Event` type).
#[cfg(feature = "upnp")]
pub use libp2p_upnp as upnp;

pub use behaviour::{OcnBehaviour, OcnBehaviourEvent};
pub use behaviour::AutonatOptions;
#[cfg(feature = "mdns")]
pub use behaviour::lan_mdns_config;
pub use redial::Redialer;
pub use swarm::{build_swarm, build_swarm_with, keypair_from_secret, peer_id_from_ed25519, SwarmOptions};
