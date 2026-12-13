//! The LAN direct pull (spec 2026-12-12 §4, §7): one job at a time fetches
//! a file's wire chunks from the sender, writes them into a half file
//! beside a bitmap of what landed, and decrypts in place once the whole
//! cipher stream is checked against the hash the message carries. Nothing
//! here knows the chat: the service hands a `DirectTarget` in and reads
//! `DirectReport`s out.
mod half;
mod hub;
mod pull;

pub use hub::{DirectHub, PullRow};

use std::path::PathBuf;

use libp2p::PeerId;

use crate::attachment::{AttachmentKey, AttachmentMeta, ATTACHMENT_HASH_BYTES};

/// What one pull is for.
#[derive(Clone)]
pub struct DirectTarget {
    pub local_seq: u64,
    pub file_id: String,
    pub sender: PeerId,
    pub cipher_hash: [u8; ATTACHMENT_HASH_BYTES],
    pub meta: AttachmentMeta,
    pub key: AttachmentKey,
    /// The cipher stream while the pull runs: `<file_id>.part`.
    pub part_path: PathBuf,
    /// Which wire chunks are in the part file: `<file_id>.bitmap`.
    pub bitmap_path: PathBuf,
}

/// Why a pull ended before the file was in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectStop {
    /// The sender is not on this LAN, or went away.
    NotOnLan,
    NoSpace,
    /// The sender no longer lets this device have the file.
    NotOffered,
    /// What came back does not add up.
    Corrupt,
    /// The user turned LAN direct transfer off while the pull ran.
    SwitchedOff,
}

/// What a pull tells its owner. `Done` and `Stopped` end a job.
#[derive(Debug)]
pub enum DirectReport {
    Progress { local_seq: u64, transferred_bytes: u64 },
    Done { local_seq: u64, file_id: String },
    Stopped { local_seq: u64, file_id: String, stop: DirectStop },
}
