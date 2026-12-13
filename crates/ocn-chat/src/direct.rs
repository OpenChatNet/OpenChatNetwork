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

use std::path::{Path, PathBuf};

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

/// Whether the rest of `target`'s file fits under `dir` (spec §4.1): what
/// its half file already holds is not asked for again, so a pull cut off
/// by a restart does not need the file's size twice.
pub fn room_for(target: &DirectTarget, dir: &Path) -> bool {
    fits_in(crate::disk::free_bytes(dir), target, dir)
}

/// [`room_for`] where the free bytes are known.
fn fits_in(free: Option<u64>, target: &DirectTarget, dir: &Path) -> bool {
    let on_disk = half::plain_bytes_on_disk(dir, &target.file_id, &target.meta);
    crate::disk::has_room_for(free, target.meta.plain_size, on_disk)
}

/// Why a pull ended before the file was in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectStop {
    /// The sender is not on this LAN, or went away.
    NotOnLan,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attachment::{chunk_count_of, cipher_size_of, ATTACHMENT_CHUNK_BYTES};
    use crate::disk::DIRECT_SPACE_MARGIN_BYTES;
    use crate::ingest::{wire_chunk_count, wire_plain_bytes};

    /// A three-chunk file whose half file in `dir` has every wire chunk
    /// but its last (32 plain bytes still to land).
    fn mostly_landed(dir: &std::path::Path) -> DirectTarget {
        let mut meta = AttachmentMeta::default();
        meta.plain_size = 3 * ATTACHMENT_CHUNK_BYTES as u64;
        meta.chunk_size = ATTACHMENT_CHUNK_BYTES as u32;
        meta.chunk_count = chunk_count_of(meta.plain_size);
        meta.cipher_size = cipher_size_of(meta.plain_size);
        let file_id = "ab".repeat(32);
        let target = DirectTarget {
            local_seq: 7,
            file_id: file_id.clone(),
            sender: PeerId::random(),
            cipher_hash: [0; ATTACHMENT_HASH_BYTES],
            key: AttachmentKey { key: [0; 32], salt: [0; 8] },
            part_path: dir.join(format!("{file_id}.part")),
            bitmap_path: dir.join(format!("{file_id}.bitmap")),
            meta,
        };
        let part = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&target.part_path).unwrap();
        part.set_len(target.meta.cipher_size).unwrap();
        drop(part);
        let chunks = wire_chunk_count(&target.meta);
        let mut bitmap = b"OCNPBM01".to_vec();
        bitmap.resize(8 + chunks.div_ceil(8) as usize, 0);
        bitmap[8] = (1 << (chunks - 1)) - 1;
        std::fs::write(&target.bitmap_path, &bitmap).unwrap();
        target
    }

    #[test]
    fn a_half_file_is_credited_by_the_room_check() {
        let dir = tempfile::tempdir().unwrap();
        let target = mostly_landed(dir.path());
        let on_disk = (0..wire_chunk_count(&target.meta) - 1).map(|index| wire_plain_bytes(&target.meta, index)).sum::<u64>();
        assert_eq!(half::plain_bytes_on_disk(dir.path(), &target.file_id, &target.meta), on_disk);
        // Room for what is still missing, and no more.
        let free = Some(target.meta.plain_size - on_disk + DIRECT_SPACE_MARGIN_BYTES);
        assert!(fits_in(free, &target, dir.path()), "only the missing chunk must fit");

        // The same room, with no half file behind the row.
        std::fs::remove_file(&target.bitmap_path).unwrap();
        std::fs::remove_file(&target.part_path).unwrap();
        assert!(!fits_in(free, &target, dir.path()), "from nothing the whole file must fit");

        // A part file of another shape holds nothing of the file.
        let target = mostly_landed(dir.path());
        let part = std::fs::OpenOptions::new().append(true).open(&target.part_path).unwrap();
        part.set_len(target.meta.cipher_size + 1).unwrap();
        drop(part);
        assert!(!fits_in(free, &target, dir.path()));
    }
}
