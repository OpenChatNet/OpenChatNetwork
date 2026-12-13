//! The half file of a LAN direct pull (spec 2026-12-12 §7.3): the cipher
//! stream under `<file_id>.part`, missing chunks as untouched holes, and
//! `<file_id>.bitmap` naming the wire chunks that landed. A chunk is on
//! disk before the bitmap says so: the worst a crash costs is one chunk
//! pulled again. Power loss is caught by the whole-file hash check.
use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::attachment::{
    open_chunk, plain_len_of, AttachmentError, AttachmentKey, AttachmentMeta, ATTACHMENT_TAG_BYTES,
};
use crate::ingest::{wire_chunk_count, wire_plain_bytes};

/// The bitmap's first bytes: a file of another shape reads as empty.
const BITMAP_MAGIC: &[u8; 8] = b"OCNPBM01";

/// 64 KiB reads: the hash and the decrypt never hold more than a chunk.
const READ_BUFFER_BYTES: usize = 64 * 1024;

pub(super) struct DirectHalf {
    part: File,
    bitmap_path: PathBuf,
    meta: AttachmentMeta,
    /// The wire chunks on disk.
    present: BTreeSet<u32>,
}

impl DirectHalf {
    /// Open (or start over) the half file of `file_id` in `dir`. Answers
    /// the half and the plain bytes already on disk.
    pub(super) fn open(dir: &Path, file_id: &str, meta: &AttachmentMeta) -> std::io::Result<(Self, u64)> {
        let bitmap_path = dir.join(format!("{file_id}.bitmap"));
        let present = landed_chunks(dir, file_id, meta);
        // No part file, or one of another shape: start over.
        if present.is_empty() {
            let _ = std::fs::remove_file(dir.join(format!("{file_id}.part")));
        }
        let part_path = dir.join(format!("{file_id}.part"));
        let part = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(part_path)?;
        part.set_len(meta.cipher_size)?;
        let on_disk = plain_bytes_of(meta, &present);
        Ok((Self { part, bitmap_path, meta: meta.clone(), present }, on_disk))
    }

    pub(super) fn has(&self, index: u32) -> bool {
        self.present.contains(&index)
    }

    /// The wire chunks still to fetch, in order.
    pub(super) fn missing(&self) -> Vec<u32> {
        (0..wire_chunk_count(&self.meta)).filter(|index| !self.has(*index)).collect()
    }

    /// Put one wire chunk at its place in the cipher stream, then record it.
    pub(super) fn store(&mut self, index: u32, cipher: &[u8]) -> Result<(), AttachmentError> {
        let at = u64::from(index) * u64::from(self.meta.chunk_size);
        self.part.seek(SeekFrom::Start(at)).map_err(io_failed)?;
        self.part.write_all(cipher).map_err(io_failed)?;
        self.present.insert(index);
        self.write_bitmap()
    }

    fn write_bitmap(&self) -> Result<(), AttachmentError> {
        let bytes = bitmap_bytes(wire_chunk_count(&self.meta));
        let mut file = Vec::with_capacity(bytes);
        file.extend_from_slice(BITMAP_MAGIC);
        file.resize(bytes, 0);
        for index in &self.present {
            file[BITMAP_MAGIC.len() + (*index / 8) as usize] |= 1 << (index % 8);
        }
        // Written beside, then moved into place: a bitmap is never half old, half new.
        let mut tmp = self.bitmap_path.as_os_str().to_os_string();
        tmp.push(".tmp");
        let tmp = PathBuf::from(tmp);
        std::fs::write(&tmp, &file).map_err(io_failed)?;
        std::fs::rename(&tmp, &self.bitmap_path).map_err(io_failed)
    }

    /// Every chunk is in: check the whole cipher stream against the hash
    /// the message carries, then decrypt it in place. The part file is the
    /// finished plain file afterwards.
    pub(super) fn finish(mut self, key: &AttachmentKey) -> Result<(), AttachmentError> {
        if self.digest()?.as_slice() != self.meta.cipher_hash.as_slice() {
            return Err(AttachmentError::NotOpened);
        }
        self.decrypt_in_place(key)
    }

    fn digest(&mut self) -> Result<[u8; 32], AttachmentError> {
        let mut hasher = Sha256::new();
        let mut buffer = vec![0u8; READ_BUFFER_BYTES];
        self.part.seek(SeekFrom::Start(0)).map_err(io_failed)?;
        loop {
            let read = read_up_to(&mut self.part, &mut buffer).map_err(io_failed)?;
            if read == 0 {
                return Ok(hasher.finalize().into());
            }
            hasher.update(&buffer[..read]);
        }
    }

    /// AEAD chunk `i` sits at cipher offset `i * (chunk_size + tag)`; its
    /// plain goes to `i * chunk_size`, which is always behind the read.
    fn decrypt_in_place(&mut self, key: &AttachmentKey) -> Result<(), AttachmentError> {
        let chunk_size = u64::from(self.meta.chunk_size);
        let span = chunk_size + ATTACHMENT_TAG_BYTES as u64;
        for index in 0..self.meta.chunk_count {
            let len = plain_len_of(self.meta.plain_size, index, self.meta.chunk_count) + ATTACHMENT_TAG_BYTES;
            let mut cipher = vec![0u8; len];
            self.part.seek(SeekFrom::Start(u64::from(index) * span)).map_err(io_failed)?;
            read_up_to(&mut self.part, &mut cipher).map_err(io_failed)?;
            let plain = open_chunk(key, self.meta.plain_size, index, self.meta.chunk_count, &cipher)?;
            self.part.seek(SeekFrom::Start(u64::from(index) * chunk_size)).map_err(io_failed)?;
            self.part.write_all(&plain).map_err(io_failed)?;
        }
        self.part.set_len(self.meta.plain_size).map_err(io_failed)?;
        self.part.sync_all().map_err(io_failed)
    }
}

fn io_failed(_: std::io::Error) -> AttachmentError {
    AttachmentError::Io
}

/// The plain bytes the half file of `file_id` in `dir` already holds:
/// what its bitmap names, while its part file has this file's shape.
/// Nothing when there is no half file or it belongs to another shape.
pub(super) fn plain_bytes_on_disk(dir: &Path, file_id: &str, meta: &AttachmentMeta) -> u64 {
    plain_bytes_of(meta, &landed_chunks(dir, file_id, meta))
}

fn plain_bytes_of(meta: &AttachmentMeta, present: &BTreeSet<u32>) -> u64 {
    present.iter().map(|index| wire_plain_bytes(meta, *index)).sum()
}

/// The wire chunks the half file of `file_id` has on disk.
fn landed_chunks(dir: &Path, file_id: &str, meta: &AttachmentMeta) -> BTreeSet<u32> {
    let mut present = read_bitmap(&dir.join(format!("{file_id}.bitmap")), wire_chunk_count(meta)).unwrap_or_default();
    let shaped = std::fs::metadata(dir.join(format!("{file_id}.part"))).is_ok_and(|known| known.len() == meta.cipher_size);
    if !shaped {
        present.clear();
    }
    present
}

/// The whole length of a bitmap file for `chunk_count` chunks.
fn bitmap_bytes(chunk_count: u32) -> usize {
    BITMAP_MAGIC.len() + chunk_count.div_ceil(8) as usize
}

/// The chunks a bitmap names; None when it cannot be read or has another shape.
fn read_bitmap(path: &Path, chunk_count: u32) -> Option<BTreeSet<u32>> {
    let bytes = std::fs::read(path).ok()?;
    if bytes.len() != bitmap_bytes(chunk_count) || &bytes[..BITMAP_MAGIC.len()] != BITMAP_MAGIC {
        return None;
    }
    Some(
        (0..chunk_count)
            .filter(|index| bytes[BITMAP_MAGIC.len() + (*index / 8) as usize] & (1 << (index % 8)) != 0)
            .collect(),
    )
}

fn read_up_to(part: &mut File, buffer: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buffer.len() {
        match part.read(&mut buffer[filled..])? {
            0 => break,
            read => filled += read,
        }
    }
    Ok(filled)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attachment::{chunk_count_of, cipher_size_of, seal_chunk, ATTACHMENT_CHUNK_BYTES};

    /// `len` plain bytes sealed the way the uploader seals them. The
    /// chunks are the cipher stream cut into wire chunks of
    /// `meta.chunk_size` — what the sender answers to `PeerBlobGet` and
    /// what the bitmap indexes.
    fn sealed(len: usize) -> (AttachmentMeta, AttachmentKey, Vec<Vec<u8>>, Vec<u8>) {
        let key = AttachmentKey { key: [5u8; 32], salt: [6u8; 8] };
        let plain: Vec<u8> = (0..len).map(|n| (n % 251) as u8).collect();
        let mut meta = AttachmentMeta {
            plain_size: len as u64,
            chunk_count: chunk_count_of(len as u64),
            chunk_size: ATTACHMENT_CHUNK_BYTES as u32,
            cipher_size: cipher_size_of(len as u64),
            ..AttachmentMeta::default()
        };
        let mut stream = Vec::new();
        for index in 0..meta.chunk_count {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            let len = plain_len_of(meta.plain_size, index, meta.chunk_count);
            stream.extend(seal_chunk(&key, meta.plain_size, index, meta.chunk_count, &plain[from..from + len]).unwrap());
        }
        meta.cipher_hash = Sha256::digest(&stream).to_vec();
        let chunks: Vec<Vec<u8>> = (0..wire_chunk_count(&meta))
            .map(|index| {
                let from = index as usize * meta.chunk_size as usize;
                let end = (from + meta.chunk_size as usize).min(stream.len());
                stream[from..end].to_vec()
            })
            .collect();
        (meta, key, chunks, plain)
    }

    #[test]
    fn a_finished_half_is_the_plain_file_and_a_tampered_one_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (meta, key, chunks, plain) = sealed(ATTACHMENT_CHUNK_BYTES + 100);
        let (mut half, on_disk) = DirectHalf::open(dir.path(), "abc", &meta).unwrap();
        assert_eq!(on_disk, 0);
        for (index, cipher) in chunks.iter().enumerate() {
            half.store(index as u32, cipher).unwrap();
        }
        half.finish(&key).unwrap();
        assert_eq!(std::fs::read(dir.path().join("abc.part")).unwrap(), plain);

        let (mut half, _) = DirectHalf::open(dir.path(), "next", &meta).unwrap();
        for (index, cipher) in chunks.iter().enumerate() {
            let mut cipher = cipher.clone();
            cipher[0] ^= 1;
            half.store(index as u32, &cipher).unwrap();
        }
        assert!(matches!(half.finish(&key), Err(AttachmentError::NotOpened)), "the hash is checked before anything is decrypted");
    }

    #[test]
    fn the_bitmap_remembers_what_landed_across_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let (meta, key, chunks, plain) = sealed(3 * ATTACHMENT_CHUNK_BYTES);
        let (mut half, on_disk) = DirectHalf::open(dir.path(), "abc", &meta).unwrap();
        assert_eq!((on_disk, half.missing()), (0, vec![0, 1, 2, 3]), "three full AEAD chunks make four wire chunks");
        half.store(2, &chunks[2]).unwrap();
        // A pull cut off here: the half file is dropped without `Finish`.
        drop(half);
        let (mut half, on_disk) = DirectHalf::open(dir.path(), "abc", &meta).unwrap();
        assert!(half.has(2));
        // Wire chunk 2's cipher window holds 16 plain bytes of AEAD chunk
        // 1 (then chunk 1's tag) and 262112 of AEAD chunk 2: 262128, not
        // a full chunk of plain.
        assert_eq!((on_disk, half.missing()), (262_128, vec![0, 1, 3]));
        for index in [0, 1, 3] {
            half.store(index, &chunks[index as usize]).unwrap();
        }
        half.finish(&key).unwrap();
        assert_eq!(std::fs::read(dir.path().join("abc.part")).unwrap(), plain);
    }

    #[test]
    fn a_bitmap_of_another_shape_reads_as_empty() {
        let dir = tempfile::tempdir().unwrap();
        let (meta, _, _, _) = sealed(3 * ATTACHMENT_CHUNK_BYTES);
        std::fs::write(dir.path().join("abc.bitmap"), b"OCNPBM01\xff\xff\xff").unwrap();
        let (_, on_disk) = DirectHalf::open(dir.path(), "abc", &meta).unwrap();
        assert_eq!(on_disk, 0, "a bitmap too long for this file is not trusted");
        std::fs::write(dir.path().join("abc.bitmap"), b"OCNPBM0X\x07").unwrap();
        let (_, on_disk) = DirectHalf::open(dir.path(), "abc", &meta).unwrap();
        assert_eq!(on_disk, 0, "another magic reads as nothing");
    }

    #[test]
    fn a_wrong_sized_part_file_starts_over() {
        let dir = tempfile::tempdir().unwrap();
        let (meta, _, chunks, _) = sealed(3 * ATTACHMENT_CHUNK_BYTES);
        let (mut half, _) = DirectHalf::open(dir.path(), "abc", &meta).unwrap();
        half.store(2, &chunks[2]).unwrap();
        drop(half);
        let file = std::fs::OpenOptions::new().append(true).open(dir.path().join("abc.part")).unwrap();
        file.set_len(meta.cipher_size + 1).unwrap();
        let (half, on_disk) = DirectHalf::open(dir.path(), "abc", &meta).unwrap();
        assert_eq!((on_disk, half.missing()), (0, vec![0, 1, 2, 3]));
    }

    #[test]
    fn the_bitmap_covers_the_last_partial_byte() {
        assert_eq!((bitmap_bytes(0), bitmap_bytes(8), bitmap_bytes(9), bitmap_bytes(10)), (8, 9, 10, 10));
    }
}
