//! Streaming file intake for attachments (spec 2026-12-12 §6 step 1,
//! §13.9): a 4 GiB file is never held in memory whole — not when it is
//! kept, not when one chunk of it is served over the LAN.
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::attachment::{
    new_file_id, plain_len_of, seal_chunk, AttachmentError, AttachmentKey, AttachmentMeta,
    CipherDigest, ATTACHMENT_CHUNK_BYTES, ATTACHMENT_HASH_BYTES, ATTACHMENT_TAG_BYTES,
};

/// A file taken into the attachments directory (docs/15 §6.3, step 1).
#[derive(Debug)]
pub struct Ingested {
    pub file_id: String,
    pub key: AttachmentKey,
    pub plain_size: u64,
    pub cipher_hash: [u8; ATTACHMENT_HASH_BYTES],
}

/// Copy `source` into `dir` as this device's kept copy, under a fresh
/// file id: the plain bytes are what stays on disk, the cipher is hashed
/// on the way, one chunk at a time. The size is checked before a byte is
/// read — `max_plain_bytes` is the caller's, the path's limit (spec
/// 2026-12-12 §6 step 1); anything refused leaves nothing behind.
/// Blocking: the caller runs it on `spawn_blocking`.
pub fn ingest_file(source: &Path, dir: &Path, max_plain_bytes: u64) -> Result<Ingested, AttachmentError> {
    let metadata = std::fs::metadata(source).map_err(|_| AttachmentError::Io)?;
    if !metadata.is_file() {
        return Err(AttachmentError::Io);
    }
    let size = metadata.len();
    if size == 0 {
        return Err(AttachmentError::Empty);
    }
    if size > max_plain_bytes {
        return Err(AttachmentError::TooLarge);
    }
    let chunk_count = crate::attachment::chunk_count_of(size);
    std::fs::create_dir_all(dir).map_err(|_| AttachmentError::Io)?;
    let file_id = new_file_id();
    let part = dir.join(format!("{file_id}.part"));
    let key = AttachmentKey::generate();
    let written = (|| -> Result<[u8; ATTACHMENT_HASH_BYTES], AttachmentError> {
        let mut input = File::open(source).map_err(|_| AttachmentError::Io)?;
        let file = File::create(&part).map_err(|_| AttachmentError::Io)?;
        let mut out = std::io::BufWriter::new(file);
        let mut digest = CipherDigest::new();
        let mut buffer = vec![0u8; ATTACHMENT_CHUNK_BYTES];
        for index in 0..chunk_count {
            let plain_len = plain_len_of(size, index, chunk_count);
            let chunk = &mut buffer[..plain_len];
            input.read_exact(chunk).map_err(|_| AttachmentError::WrongLength)?;
            digest.push(&key, size, index, chunk_count, chunk)?;
            out.write_all(chunk).map_err(|_| AttachmentError::Io)?;
        }
        out.flush().map_err(|_| AttachmentError::Io)?;
        std::fs::rename(&part, dir.join(&file_id)).map_err(|_| AttachmentError::Io)?;
        Ok(digest.finish())
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&part);
    }
    written.map(|cipher_hash| Ingested {
        file_id,
        key,
        plain_size: size,
        cipher_hash,
    })
}

/// How many pieces the cipher stream is cut into on the wire.
pub fn wire_chunk_count(meta: &AttachmentMeta) -> u32 {
    ((meta.cipher_size + u64::from(meta.chunk_size) - 1) / u64::from(meta.chunk_size)) as u32
}

/// The plain bytes wire chunk `index` carries (docs/15 §6.5's count):
/// its window of the cipher stream holds the plain of the AEAD chunks it
/// overlaps, tags excepted. The AEAD chunk `i` starts at cipher offset
/// `i * (chunk_size + tag)` and holds `plain_len_of` plain bytes first.
pub fn wire_plain_bytes(meta: &AttachmentMeta, index: u32) -> u64 {
    let k = u64::from(meta.chunk_size);
    let tag = ATTACHMENT_TAG_BYTES as u64;
    let start = index as u64 * k;
    let end = (start + k).min(meta.cipher_size);
    let mut plain = 0u64;
    let mut i = u32::try_from(start / (k + tag)).unwrap_or(meta.chunk_count);
    while i < meta.chunk_count {
        let at = i as u64 * (k + tag);
        if at >= end {
            break;
        }
        let len = plain_len_of(meta.plain_size, i, meta.chunk_count) as u64;
        let lo = at.max(start);
        let hi = (at + len).min(end);
        if hi > lo {
            plain += hi - lo;
        }
        i += 1;
    }
    plain
}

/// The cipher stream, sealed again from the kept plain file — only the
/// AEAD chunks `first..=last` are read and sealed.
fn sealed_spans(kept_path: &Path, key: &AttachmentKey, meta: &AttachmentMeta, first: u32, last: u32) -> Result<Vec<u8>, AttachmentError> {
    let mut file = File::open(kept_path).map_err(|_| AttachmentError::Io)?;
    file.seek(SeekFrom::Start(u64::from(first) * ATTACHMENT_CHUNK_BYTES as u64))
        .map_err(|_| AttachmentError::Io)?;
    let chunk_count = meta.chunk_count;
    let mut cipher = Vec::with_capacity((last - first + 1) as usize * (ATTACHMENT_CHUNK_BYTES + ATTACHMENT_TAG_BYTES));
    for index in first..=last {
        let plain_len = plain_len_of(meta.plain_size, index, chunk_count);
        let mut plain = vec![0u8; plain_len];
        // Short read: the kept file changed since it was staged.
        file.read_exact(&mut plain).map_err(|_| AttachmentError::WrongLength)?;
        cipher.extend(seal_chunk(key, meta.plain_size, index, chunk_count, &plain)?);
    }
    Ok(cipher)
}

/// Chunk `index` of the cipher stream as `PeerBlobGet` answers it (spec
/// §4.3): the cipher stream cut at `chunk_size` bounds, the same bytes the
/// relay answers to `BlobGet`. The cipher hash was taken when the file was
/// kept and the receiver checks the whole stream, so it is not hashed
/// again here. An index past the stream is `WrongLength`.
pub fn wire_chunk(kept_path: &Path, key: &AttachmentKey, meta: &AttachmentMeta, index: u32) -> Result<Vec<u8>, AttachmentError> {
    let chunk_size = u64::from(meta.chunk_size);
    let start = u64::from(index) * chunk_size;
    if index >= wire_chunk_count(meta) || start >= meta.cipher_size {
        return Err(AttachmentError::WrongLength);
    }
    let end = (start + chunk_size).min(meta.cipher_size);
    let span = (ATTACHMENT_CHUNK_BYTES + ATTACHMENT_TAG_BYTES) as u64;
    let cipher = sealed_spans(kept_path, key, meta, (start / span) as u32, ((end - 1) / span) as u32)?;
    let from = (start % span) as usize;
    let to = from + (end - start) as usize;
    cipher.get(from..to).map(|slice| slice.to_vec()).ok_or(AttachmentError::WrongLength)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attachment::{chunk_count_of, plain_len_of, AttachmentKey, ATTACHMENT_HASH_BYTES};
    use crate::attachment::ATTACHMENT_MAX_PLAIN_BYTES;
    use sha2::{Digest as _, Sha256};

    /// A file and the meta a sender would build for it (as `transfer.rs`'s
    /// `described` does, kept small on purpose).
    fn described(len: usize) -> (AttachmentKey, AttachmentMeta, Vec<u8>) {
        let key = AttachmentKey { key: [7; 32], salt: [8; 8] };
        let plain: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let chunk_count = chunk_count_of(len as u64);
        let mut cipher = Vec::new();
        for index in 0..chunk_count {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            cipher.extend(seal_chunk(&key, len as u64, index, chunk_count, &plain[from..from + plain_len_of(len as u64, index, chunk_count)]).unwrap());
        }
        let cipher_hash: [u8; ATTACHMENT_HASH_BYTES] = Sha256::digest(&cipher).into();
        let meta = AttachmentMeta {
            version: crate::attachment::ATTACHMENT_VERSION,
            name: "a.bin".into(),
            mime: "application/octet-stream".into(),
            plain_size: len as u64,
            cipher_size: cipher.len() as u64,
            cipher_hash: cipher_hash.to_vec(),
            decrypt_key: key.key.to_vec(),
            nonce_salt: key.salt.to_vec(),
            chunk_size: ATTACHMENT_CHUNK_BYTES as u32,
            chunk_count,
            kind: crate::attachment::attachment_kind::FILE,
            thumb: None,
            thumb_mime: String::new(),
            locations: Vec::new(),
            expires_at_ms: 0,
        };
        (key, meta, plain)
    }

    #[test]
    fn a_served_wire_chunk_is_the_slice_of_the_cipher_stream() {
        let dir = tempfile::tempdir().unwrap();
        // Two full AEAD chunks and a short third one, so the last wire
        // chunk is a tag-only tail.
        let (key, meta, plain) = described(2 * ATTACHMENT_CHUNK_BYTES + 5);
        let kept = dir.path().join("kept");
        std::fs::write(&kept, &plain).unwrap();
        let mut cipher = Vec::new();
        for index in 0..meta.chunk_count {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            cipher.extend(seal_chunk(&key, meta.plain_size, index, meta.chunk_count, &plain[from..from + plain_len_of(meta.plain_size, index, meta.chunk_count)]).unwrap());
        }
        assert_eq!(cipher.len() as u64, meta.cipher_size);
        for index in 0..wire_chunk_count(&meta) {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            assert_eq!(wire_chunk(&kept, &key, &meta, index).unwrap(), &cipher[from..(from + ATTACHMENT_CHUNK_BYTES).min(cipher.len())], "wire chunk {index}");
        }
        assert_eq!(wire_chunk(&kept, &key, &meta, wire_chunk_count(&meta)), Err(AttachmentError::WrongLength));
    }

    #[test]
    fn a_wire_chunk_past_the_cipher_size_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (key, meta, plain) = described(1_000_000);
        let kept = dir.path().join("kept");
        std::fs::write(&kept, &plain).unwrap();
        let bogus = AttachmentMeta { cipher_size: 10, ..meta };
        assert_eq!(wire_chunk(&kept, &key, &bogus, 0).unwrap().len(), 10);
        assert_eq!(wire_chunk(&kept, &key, &bogus, 1), Err(AttachmentError::WrongLength));
    }

    #[test]
    fn a_kept_file_that_shrank_is_refused_not_served() {
        let dir = tempfile::tempdir().unwrap();
        let (key, meta, plain) = described(1_000_000);
        let kept = dir.path().join("kept");
        std::fs::write(&kept, &plain[..100]).unwrap();
        assert_eq!(wire_chunk(&kept, &key, &meta, 0), Err(AttachmentError::WrongLength));
    }

    #[test]
    fn an_ingested_file_is_kept_under_its_id_and_hashed() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.bin");
        let (_, _, plain) = described(700_000);
        std::fs::write(&source, &plain).unwrap();

        let ingested =
            ingest_file(&source, &dir.path().join("attachments"), ATTACHMENT_MAX_PLAIN_BYTES).unwrap();
        assert_eq!(ingested.plain_size, 700_000);
        assert!(ingested
            .file_id
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()));
        let kept = dir.path().join("attachments").join(&ingested.file_id);
        assert_eq!(
            std::fs::read(&kept).unwrap(),
            plain,
            "the plain file is what stays on this device"
        );
        let entries: Vec<_> = std::fs::read_dir(dir.path().join("attachments"))
            .unwrap()
            .collect();
        assert_eq!(entries.len(), 1, "nothing half written beside it");

        // What the meta carries is the digest of the whole cipher.
        let chunk_count = chunk_count_of(ingested.plain_size);
        let mut digest = CipherDigest::new();
        for index in 0..chunk_count {
            let from = index as usize * ATTACHMENT_CHUNK_BYTES;
            let end = (from + ATTACHMENT_CHUNK_BYTES).min(700_000);
            digest
                .push(
                    &ingested.key,
                    ingested.plain_size,
                    index,
                    chunk_count,
                    &plain[from..end],
                )
                .unwrap();
        }
        assert_eq!(digest.finish(), ingested.cipher_hash);
    }

    #[test]
    fn an_empty_or_oversized_file_is_refused_and_leaves_nothing_behind() {
        let dir = tempfile::tempdir().unwrap();
        let attachments = dir.path().join("attachments");
        std::fs::create_dir_all(&attachments).unwrap();
        let empty = dir.path().join("empty.bin");
        std::fs::write(&empty, b"").unwrap();
        assert!(matches!(
            ingest_file(&empty, &attachments, ATTACHMENT_MAX_PLAIN_BYTES),
            Err(AttachmentError::Empty)
        ));

        let big = dir.path().join("big.bin");
        std::fs::write(&big, vec![0u8; ATTACHMENT_MAX_PLAIN_BYTES as usize + 1]).unwrap();
        assert!(matches!(
            ingest_file(&big, &attachments, ATTACHMENT_MAX_PLAIN_BYTES),
            Err(AttachmentError::TooLarge)
        ));

        assert!(
            matches!(
                ingest_file(dir.path(), &attachments, ATTACHMENT_MAX_PLAIN_BYTES),
                Err(AttachmentError::Io)
            ),
            "a directory is not a file"
        );
        assert!(matches!(
            ingest_file(&dir.path().join("missing.bin"), &attachments, ATTACHMENT_MAX_PLAIN_BYTES),
            Err(AttachmentError::Io)
        ));
        assert_eq!(
            std::fs::read_dir(&attachments).unwrap().count(),
            0,
            "no kept file, no half file"
        );
    }
}
