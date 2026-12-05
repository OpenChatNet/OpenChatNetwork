//! Inline media validation (V1.3 spec §5): one gate for every picture
//! and voice note, on the send path and again on the receive path. Only
//! file headers are read — the pixels are never decoded here.

use ocn_client::store::{ChatMediaMeta, ChatMediaRow};
use sha2::{Digest, Sha256};

use crate::chat_payload::{media_kind, ChatMedia};
use crate::profile::avatar_dimensions;

/// A compressed photo at most this big; the frontend's ladder aims well under it.
pub const IMAGE_MAX_BYTES: usize = 512 * 1024;
pub const STICKER_MAX_BYTES: usize = 48 * 1024;
pub const VOICE_MAX_BYTES: usize = 512 * 1024;
pub const STICKER_MAX_DIM: u32 = 256;
pub const MEDIA_MAX_DIM: u32 = 4096;
pub const VOICE_MAX_DURATION_MS: u32 = 60_000;
/// The one voice format (spec §0.1): declared in the message, checked by
/// the file's first box.
pub const VOICE_MIME: &str = "audio/mp4";

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MediaError {
    #[error("media over the size limit")]
    TooLarge,
    #[error("media invalid")]
    Invalid,
}

/// A media message's facts without its bytes: what the timeline carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaMeta {
    pub kind: i32,
    pub mime: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub duration_ms: Option<u32>,
}

impl From<ChatMediaMeta> for MediaMeta {
    fn from(row: ChatMediaMeta) -> Self {
        Self {
            kind: row.kind,
            mime: row.mime,
            width: (row.width > 0).then_some(row.width),
            height: (row.height > 0).then_some(row.height),
            duration_ms: (row.duration_ms > 0).then_some(row.duration_ms),
        }
    }
}

/// The stored shape (0 = no such fact) and the wire shape (None), in
/// both directions.
impl From<ChatMediaRow> for ChatMedia {
    fn from(row: ChatMediaRow) -> Self {
        Self {
            kind: row.kind,
            mime: row.mime,
            data: row.bytes,
            width: (row.width > 0).then_some(row.width),
            height: (row.height > 0).then_some(row.height),
            duration_ms: (row.duration_ms > 0).then_some(row.duration_ms),
        }
    }
}

impl From<&ChatMedia> for ChatMediaRow {
    fn from(media: &ChatMedia) -> Self {
        Self {
            kind: media.kind,
            mime: media.mime.clone(),
            width: media.width.unwrap_or(0),
            height: media.height.unwrap_or(0),
            duration_ms: media.duration_ms.unwrap_or(0),
            bytes: media.data.clone(),
        }
    }
}

/// Check one media message in full. The size limit comes first (cheap,
/// and the likeliest complaint); then the kind's shape.
pub fn check_media(media: &ChatMedia) -> Result<(), MediaError> {
    let limit = match media.kind {
        media_kind::IMAGE => IMAGE_MAX_BYTES,
        media_kind::STICKER => STICKER_MAX_BYTES,
        media_kind::VOICE => VOICE_MAX_BYTES,
        _ => return Err(MediaError::Invalid),
    };
    if media.data.len() > limit {
        return Err(MediaError::TooLarge);
    }
    match media.kind {
        media_kind::IMAGE => check_picture(media, MEDIA_MAX_DIM),
        media_kind::STICKER => check_picture(media, STICKER_MAX_DIM),
        _ => check_voice(media),
    }
}

/// A picture: the mime says what the bytes are, the header says how big,
/// and the message must say the same.
fn check_picture(media: &ChatMedia, max_dim: u32) -> Result<(), MediaError> {
    let Some((width, height)) = avatar_dimensions(&media.mime, &media.data) else {
        return Err(MediaError::Invalid);
    };
    if media.width != Some(width) || media.height != Some(height) {
        return Err(MediaError::Invalid);
    }
    if width > max_dim || height > max_dim {
        return Err(MediaError::Invalid);
    }
    if media.duration_ms.is_some() {
        return Err(MediaError::Invalid);
    }
    // A still picture never opens with an extended (VP8X) header's
    // animation flag; an animated one is refused for either kind.
    if media.mime == "image/webp" && webp_is_animated(&media.data) {
        return Err(MediaError::Invalid);
    }
    Ok(())
}

/// A WebP whose first chunk is `VP8X` with the animation flag set. Only a
/// WebP has a flag byte to read.
fn webp_is_animated(bytes: &[u8]) -> bool {
    bytes.get(12..16) == Some(b"VP8X") && bytes.get(20).is_some_and(|flags| flags & 0x02 != 0)
}

/// A voice note: the one format, an MP4 box where one belongs, a duration
/// in range, and no picture facts.
fn check_voice(media: &ChatMedia) -> Result<(), MediaError> {
    let header_ok = media.data.len() >= 12 && &media.data[4..8] == b"ftyp";
    let duration_ok = matches!(media.duration_ms, Some(1..=VOICE_MAX_DURATION_MS));
    if media.mime != VOICE_MIME
        || !header_ok
        || !duration_ok
        || media.width.is_some()
        || media.height.is_some()
    {
        return Err(MediaError::Invalid);
    }
    Ok(())
}

/// The sticker library's key: the same bytes are one sticker, however
/// often they are collected.
pub fn sticker_digest(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chat_payload::{media_kind, ChatMedia};
    use crate::profile::fixtures::{jpeg, webp_lossless};
    use ocn_client::store::ChatMediaRow;

    fn image(w: u16, h: u16) -> ChatMedia {
        ChatMedia {
            kind: media_kind::IMAGE,
            mime: "image/jpeg".into(),
            data: jpeg(w, h),
            width: Some(u32::from(w)),
            height: Some(u32::from(h)),
            duration_ms: None,
        }
    }

    fn sticker(w: u32, h: u32) -> ChatMedia {
        ChatMedia {
            kind: media_kind::STICKER,
            mime: "image/webp".into(),
            data: webp_lossless(w, h),
            width: Some(w),
            height: Some(h),
            duration_ms: None,
        }
    }

    /// An MP4 whose first box is `ftyp`, padded to `len` bytes.
    fn voice(len: usize, ms: Option<u32>) -> ChatMedia {
        let mut data = b"\0\0\0\x18ftypM4A \0\0\0\0M4A mp42isom".to_vec();
        data.resize(len, 0x55);
        ChatMedia {
            kind: media_kind::VOICE,
            mime: "audio/mp4".into(),
            data,
            width: None,
            height: None,
            duration_ms: ms,
        }
    }

    /// A WebP whose first chunk is VP8X with the animation flag set.
    fn webp_animated(w: u32, h: u32) -> Vec<u8> {
        let mut bytes = b"RIFF\x16\x00\x00\x00WEBPVP8X\x0a\x00\x00\x00".to_vec();
        bytes.push(0x02);
        bytes.extend_from_slice(&[0, 0, 0]);
        bytes.extend_from_slice(&(w - 1).to_le_bytes()[..3]);
        bytes.extend_from_slice(&(h - 1).to_le_bytes()[..3]);
        bytes
    }

    #[test]
    fn a_valid_image_sticker_and_voice_pass() {
        assert_eq!(check_media(&image(64, 64)), Ok(()));
        assert_eq!(check_media(&sticker(256, 256)), Ok(()));
        assert_eq!(check_media(&voice(4096, Some(60_000))), Ok(()));
    }

    #[test]
    fn one_byte_over_the_limit_is_too_large_and_the_limit_itself_passes() {
        // The limit counts the whole `data`, fixture header included, so a
        // body resized to exactly the limit passes and one byte more is
        // TooLarge.
        let mut padded = image(64, 64);
        padded.data.resize(IMAGE_MAX_BYTES, 0);
        assert_eq!(check_media(&padded), Ok(()));
        padded.data.push(0);
        assert_eq!(check_media(&padded), Err(MediaError::TooLarge));

        let mut small = sticker(16, 16);
        small.data.resize(STICKER_MAX_BYTES, 0);
        assert_eq!(check_media(&small), Ok(()));
        small.data.push(0);
        assert_eq!(check_media(&small), Err(MediaError::TooLarge));

        assert_eq!(check_media(&voice(VOICE_MAX_BYTES, Some(1))), Ok(()));
        assert_eq!(
            check_media(&voice(VOICE_MAX_BYTES + 1, Some(1))),
            Err(MediaError::TooLarge)
        );
    }

    #[test]
    fn a_kind_the_validator_does_not_know_is_invalid() {
        for kind in [0, 4, -1] {
            let mut unknown = image(64, 64);
            unknown.kind = kind;
            assert_eq!(
                check_media(&unknown),
                Err(MediaError::Invalid),
                "kind {kind}"
            );
        }
    }

    #[test]
    fn the_mime_must_be_whitelisted_and_match_the_magic() {
        let mut png = image(64, 64);
        png.mime = "image/png".into();
        assert_eq!(check_media(&png), Err(MediaError::Invalid));

        let mut crossed = image(64, 64);
        crossed.mime = "image/webp".into();
        assert_eq!(check_media(&crossed), Err(MediaError::Invalid));

        let mut crossed = sticker(64, 64);
        crossed.mime = "image/jpeg".into();
        assert_eq!(check_media(&crossed), Err(MediaError::Invalid));

        let mut webm = voice(4096, Some(5));
        webm.mime = "audio/webm".into();
        assert_eq!(check_media(&webm), Err(MediaError::Invalid));

        // Plain garbage under a whitelisted mime.
        let mut junk = image(64, 64);
        junk.data = vec![0; 64];
        assert_eq!(check_media(&junk), Err(MediaError::Invalid));
    }

    #[test]
    fn the_declared_size_must_be_the_headers() {
        let mut missing = image(64, 64);
        missing.width = None;
        assert_eq!(check_media(&missing), Err(MediaError::Invalid));

        let mut wrong = image(64, 64);
        wrong.height = Some(65);
        assert_eq!(check_media(&wrong), Err(MediaError::Invalid));

        // The fixture's SOF carries the size; a zero there is no picture.
        let mut zero = image(0, 0);
        zero.width = Some(0);
        zero.height = Some(0);
        assert_eq!(check_media(&zero), Err(MediaError::Invalid));

        let mut sized = voice(4096, Some(5));
        sized.width = Some(1);
        assert_eq!(check_media(&sized), Err(MediaError::Invalid));
    }

    #[test]
    fn a_sticker_is_at_most_256_px_and_an_image_4096() {
        assert_eq!(check_media(&sticker(257, 10)), Err(MediaError::Invalid));
        assert_eq!(check_media(&sticker(10, 257)), Err(MediaError::Invalid));
        assert_eq!(check_media(&image(4096, 10)), Ok(()));
        assert_eq!(check_media(&image(4097, 10)), Err(MediaError::Invalid));
        assert_eq!(check_media(&image(10, 4097)), Err(MediaError::Invalid));
    }

    #[test]
    fn an_animated_webp_is_invalid_for_both_picture_kinds() {
        let mut animated = sticker(100, 100);
        animated.data = webp_animated(100, 100);
        assert_eq!(check_media(&animated), Err(MediaError::Invalid));

        let mut animated = image(100, 100);
        animated.mime = "image/webp".into();
        animated.data = webp_animated(100, 100);
        assert_eq!(check_media(&animated), Err(MediaError::Invalid));
    }

    #[test]
    fn a_voice_note_needs_an_mp4_box_and_a_sane_length() {
        let mut no_ftyp = voice(4096, Some(5));
        no_ftyp.data[4] = b'x';
        assert_eq!(check_media(&no_ftyp), Err(MediaError::Invalid));

        assert_eq!(check_media(&voice(11, Some(5))), Err(MediaError::Invalid));
        assert_eq!(check_media(&voice(12, Some(5))), Ok(()));

        assert_eq!(check_media(&voice(4096, None)), Err(MediaError::Invalid));
        assert_eq!(check_media(&voice(4096, Some(0))), Err(MediaError::Invalid));
        assert_eq!(
            check_media(&voice(4096, Some(60_001))),
            Err(MediaError::Invalid)
        );
        assert_eq!(check_media(&voice(4096, Some(60_000))), Ok(()));
    }

    #[test]
    fn a_picture_does_not_carry_a_duration() {
        let mut timed = image(64, 64);
        timed.duration_ms = Some(5);
        assert_eq!(check_media(&timed), Err(MediaError::Invalid));
    }

    #[test]
    fn the_digest_is_sha256_of_the_bytes() {
        assert_eq!(
            sticker_digest(b"abc"),
            [
                0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
                0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
                0xf2, 0x00, 0x15, 0xad,
            ]
        );
    }

    #[test]
    fn media_rows_round_trip_through_the_message_type() {
        let picture: ChatMedia = ChatMediaRow {
            kind: media_kind::STICKER,
            mime: "image/webp".into(),
            width: 100,
            height: 50,
            duration_ms: 0,
            bytes: webp_lossless(100, 50),
        }
        .into();
        assert_eq!(
            (picture.width, picture.height, picture.duration_ms),
            (Some(100), Some(50), None)
        );

        let note: ChatMediaRow = (&voice(4096, Some(2_000))).into();
        assert_eq!(
            (note.kind, note.width, note.height, note.duration_ms),
            (3, 0, 0, 2_000)
        );
        let back: ChatMedia = note.into();
        assert_eq!(
            back,
            voice(4096, Some(2_000)),
            "0 turns back into None where the kind has no such fact"
        );
    }
}
