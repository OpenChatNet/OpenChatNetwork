//! Profile validation (V1.1-B spec §3.2, §8): nickname cleaning and the
//! picture checks both the own-profile setter and the receive path run.
//! Picture checks read file headers only — no image crate.

pub const NICKNAME_MAX_CHARS: usize = 24;
/// What the user may set as the own picture (spec §7 `avatar_too_large`).
pub const OWN_AVATAR_MAX_BYTES: usize = 15 * 1024;
/// What a session may deliver (spec §3.2).
pub const RECEIVE_AVATAR_MAX_BYTES: usize = 16 * 1024;
/// A profile stamped further ahead than this is dropped (spec §3.2).
pub const PROFILE_FUTURE_SLACK_MS: u64 = 24 * 60 * 60 * 1000;
pub const AVATAR_MIME_JPEG: &str = "image/jpeg";
pub const AVATAR_MIME_WEBP: &str = "image/webp";
/// The longest side a picture header may declare (spec §3.2).
pub const AVATAR_MAX_DIM: u32 = 512;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PictureError {
    #[error("the picture is not a usable JPEG or WebP")]
    Invalid,
    #[error("the picture is too large")]
    TooLarge,
}

fn is_stripped(c: char) -> bool {
    matches!(c as u32, 0x00..=0x1F | 0x7F..=0x9F) // C0, C1
        || matches!(c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{200E}' | '\u{200F}') // BiDi
        || matches!(c, '\u{200B}'..='\u{200D}' | '\u{FEFF}') // zero width
}

/// The nickname cleaning without the cap cut (§8.2): control, BiDi and
/// zero-width characters dropped, then trimmed. `clean_group_name`
/// measures this against `NICKNAME_MAX_CHARS` so an over-cap group name
/// is refused instead of silently shortened (V1.2 spec §4.1).
pub fn clean_name_uncut(raw: &str) -> String {
    raw.chars().filter(|c| !is_stripped(*c)).collect::<String>().trim().to_string()
}

/// Spec §8.2, in order: drop control, BiDi and zero-width characters,
/// trim, cut to 24 Unicode scalar values. An empty result means "no
/// nickname".
pub fn clean_nickname(raw: &str) -> String {
    let trimmed = clean_name_uncut(raw);
    let cut: String = trimmed.chars().take(NICKNAME_MAX_CHARS).collect();
    // The cut may have landed on a space: the stored name has no loose ends.
    cut.trim().to_string()
}

/// Spec §3.2 picture checks. Empty bytes with an empty mime is "no
/// picture" and passes; a size over `max_bytes` is TooLarge; anything
/// else wrong is Invalid.
pub fn check_picture(mime: &str, bytes: &[u8], max_bytes: usize) -> Result<(), PictureError> {
    if bytes.is_empty() || mime.is_empty() {
        return if bytes.is_empty() && mime.is_empty() {
            Ok(())
        } else {
            Err(PictureError::Invalid)
        };
    }
    if bytes.len() > max_bytes {
        return Err(PictureError::TooLarge);
    }
    match avatar_dimensions(mime, bytes) {
        Some((width, height)) if width <= AVATAR_MAX_DIM && height <= AVATAR_MAX_DIM => Ok(()),
        _ => Err(PictureError::Invalid),
    }
}

/// Width and height from the file header, or None when the bytes are not
/// what the mime says or declare nothing usable.
pub fn avatar_dimensions(mime: &str, bytes: &[u8]) -> Option<(u32, u32)> {
    match mime {
        AVATAR_MIME_JPEG => jpeg_dimensions(bytes),
        AVATAR_MIME_WEBP => webp_dimensions(bytes),
        _ => None,
    }
}

fn be16(bytes: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_be_bytes([*bytes.get(at)?, *bytes.get(at + 1)?]))
}

fn le16(bytes: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_le_bytes([*bytes.get(at)?, *bytes.get(at + 1)?]))
}

/// JPEG: scan segments to the first SOF (start of frame) marker. Segment
/// payloads are skipped by length, so bytes inside APP/COM segments never
/// pass for a frame.
fn jpeg_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 {
        return None;
    }
    let mut i = 2;
    while i < bytes.len() {
        if bytes[i] != 0xFF {
            return None;
        }
        while i < bytes.len() && bytes[i] == 0xFF {
            i += 1; // fill bytes before the marker
        }
        let marker = *bytes.get(i)?;
        i += 1;
        match marker {
            0x01 | 0xD0..=0xD7 => continue, // standalone markers carry no length
            0xC0..=0xCF if marker != 0xC4 && marker != 0xC8 && marker != 0xCC => {
                let height = u32::from(be16(bytes, i + 3)?);
                let width = u32::from(be16(bytes, i + 5)?);
                return (width > 0 && height > 0).then_some((width, height));
            }
            0xD8 | 0xD9 => return None, // SOI again or EOI before any frame
            _ => {
                let length = usize::from(be16(bytes, i)?);
                i = i.saturating_add(length.max(2));
            }
        }
    }
    None
}

/// WebP: `RIFF` + size + `WEBP`, then the first chunk's header by its
/// fourcc (`VP8 ` lossy, `VP8L` lossless, `VP8X` extended canvas).
fn webp_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.get(0..4)? != b"RIFF" || bytes.get(8..12)? != b"WEBP" {
        return None;
    }
    match bytes.get(12..16)? {
        b"VP8 " => {
            // Frame tag (3), start code, then width and height: 14 bits + 2 scale bits each.
            if bytes.get(23..26)? != [0x9D, 0x01, 0x2A] {
                return None;
            }
            let width = u32::from(le16(bytes, 26)? & 0x3FFF);
            let height = u32::from(le16(bytes, 28)? & 0x3FFF);
            (width > 0 && height > 0).then_some((width, height))
        }
        b"VP8L" => {
            if bytes.get(20)? != &0x2F {
                return None;
            }
            let bits = u32::from_le_bytes(bytes.get(21..25)?.try_into().ok()?);
            let width = (bits & 0x3FFF) + 1;
            let height = ((bits >> 14) & 0x3FFF) + 1;
            Some((width, height))
        }
        b"VP8X" => {
            // 4 flag bytes, then canvas width - 1 and height - 1 as 24-bit little-endian.
            let canvas = bytes.get(24..30)?;
            let width = 1 + u32::from(canvas[0]) + (u32::from(canvas[1]) << 8) + (u32::from(canvas[2]) << 16);
            let height = 1 + u32::from(canvas[3]) + (u32::from(canvas[4]) << 8) + (u32::from(canvas[5]) << 16);
            Some((width, height))
        }
        _ => None,
    }
}

/// Valid picture headers for the crate's tests; the bodies are not real
/// images, which is exactly what the header-only checks never look at.
#[cfg(test)]
pub(crate) mod fixtures {
    pub(crate) fn jpeg(width: u16, height: u16) -> Vec<u8> {
        let mut bytes = vec![
            0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0x00, 0x01, 0x01, 0x00, 0x00,
            0x01, 0x00, 0x01, 0x00, 0x00,
        ];
        // SOF0: length 17, precision 8, height, width, 3 components.
        bytes.extend_from_slice(&[0xFF, 0xC0, 0x00, 0x11, 0x08]);
        bytes.extend_from_slice(&height.to_be_bytes());
        bytes.extend_from_slice(&width.to_be_bytes());
        bytes.extend_from_slice(&[0x03, 0x01, 0x11, 0x00, 0x02, 0x11, 0x01, 0x03, 0x11, 0x01]);
        bytes.extend_from_slice(&[0xFF, 0xD9]);
        bytes
    }

    pub(crate) fn webp_lossless(width: u32, height: u32) -> Vec<u8> {
        let bits = (width - 1) | ((height - 1) << 14);
        let mut chunk = vec![0x2F];
        chunk.extend_from_slice(&bits.to_le_bytes());
        let mut bytes = b"RIFF".to_vec();
        bytes.extend_from_slice(&((8 + chunk.len()) as u32).to_le_bytes());
        bytes.extend_from_slice(b"WEBP");
        bytes.extend_from_slice(b"VP8L");
        bytes.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&chunk);
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::{jpeg, webp_lossless};
    use super::*;

    fn webp(chunk: &[u8]) -> Vec<u8> {
        let mut bytes = b"RIFF".to_vec();
        bytes.extend_from_slice(&((8 + chunk.len() + (chunk.len() & 1)) as u32).to_le_bytes());
        bytes.extend_from_slice(b"WEBP");
        bytes.extend_from_slice(chunk);
        bytes
    }

    fn vp8_lossy(width: u16, height: u16) -> Vec<u8> {
        let mut frame = vec![0x10, 0x02, 0x00, 0x9D, 0x01, 0x2A];
        frame.extend_from_slice(&width.to_le_bytes());
        frame.extend_from_slice(&height.to_le_bytes());
        let mut chunk = b"VP8 ".to_vec();
        chunk.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        chunk.extend_from_slice(&frame);
        webp(&chunk)
    }

    fn vp8_extended(width: u32, height: u32) -> Vec<u8> {
        let mut chunk = b"VP8X".to_vec();
        chunk.extend_from_slice(&[10, 0, 0, 0, 0, 0, 0, 0]);
        chunk.extend_from_slice(&(width - 1).to_le_bytes()[..3].to_vec());
        chunk.extend_from_slice(&(height - 1).to_le_bytes()[..3].to_vec());
        webp(&chunk)
    }

    #[test]
    fn nickname_cleaning_strips_controls_bidi_zero_width_and_trims() {
        assert_eq!(clean_nickname(" \u{202E}Ada\u{200B} \tLovelace\u{0085} "), "Ada Lovelace");
        assert_eq!(clean_nickname("\u{2066}x\u{2069}\u{200F}\u{FEFF}y"), "xy");
    }

    #[test]
    fn nickname_truncates_by_scalar_value() {
        let emoji: String = "\u{1F600}".repeat(30);
        let cut = clean_nickname(&emoji);
        assert_eq!(cut.chars().count(), 24);
        assert_eq!(cut.len(), 24 * 4, "no emoji is split into half");
        let mixed = format!("{}\u{1F600}b", "a".repeat(23));
        assert_eq!(clean_nickname(&mixed), format!("{}\u{1F600}", "a".repeat(23)));
    }

    #[test]
    fn nickname_that_cleans_to_nothing_is_empty() {
        assert_eq!(clean_nickname("\u{200B}\u{202A}\u{0007}"), "");
    }

    #[test]
    fn header_dimensions_come_out_for_every_supported_shape() {
        assert_eq!(avatar_dimensions("image/jpeg", &jpeg(128, 128)), Some((128, 128)));
        assert_eq!(avatar_dimensions("image/jpeg", &jpeg(300, 200)), Some((300, 200)));
        assert_eq!(avatar_dimensions("image/webp", &webp_lossless(64, 32)), Some((64, 32)));
        assert_eq!(avatar_dimensions("image/webp", &vp8_lossy(100, 50)), Some((100, 50)));
        assert_eq!(avatar_dimensions("image/webp", &vp8_extended(511, 512)), Some((511, 512)));
    }

    #[test]
    fn bytes_inside_a_jpeg_segment_are_not_mistaken_for_a_frame() {
        // A COM segment whose payload looks like a SOF0 with 513×513.
        let mut bytes = vec![0xFF, 0xD8, 0xFF, 0xFE, 0x00, 0x0B, 0xFF, 0xC0, 0x00, 0x11, 0x08, 0x02, 0x01, 0x02, 0x01];
        bytes.extend_from_slice(&jpeg(100, 200)[2..]);
        assert_eq!(avatar_dimensions("image/jpeg", &bytes), Some((100, 200)));
    }

    #[test]
    fn the_mime_must_match_the_real_bytes() {
        let png: Vec<u8> = b"\x89PNG\r\n\x1a\n".to_vec();
        assert_eq!(check_picture("image/webp", &png, 1000), Err(PictureError::Invalid));
        assert_eq!(check_picture("image/jpeg", &png, 1000), Err(PictureError::Invalid));
        assert_eq!(check_picture("image/png", &png, 1000), Err(PictureError::Invalid), "svg/png are not allowed");
        let riff_but_wav = b"RIFF\x24\x00\x00\x00WAVEfmt ".to_vec();
        assert_eq!(check_picture("image/webp", &riff_but_wav, 1000), Err(PictureError::Invalid));
        assert_eq!(check_picture("image/jpeg", &webp_lossless(8, 8), 1000), Err(PictureError::Invalid));
    }

    #[test]
    fn a_header_that_declares_nothing_usable_is_invalid() {
        // Truncated right after SOF0's length and precision.
        let truncated = vec![0xFF, 0xD8, 0xFF, 0xC0, 0x00, 0x11, 0x08];
        assert_eq!(check_picture("image/jpeg", &truncated, 1000), Err(PictureError::Invalid));
        // Zero width.
        assert_eq!(check_picture("image/jpeg", &jpeg(0, 10), 1000), Err(PictureError::Invalid));
        // A WebP whose first chunk is something else.
        let unknown = webp(b"ANMF\x00\x00\x00\x00");
        assert_eq!(check_picture("image/webp", &unknown, 1000), Err(PictureError::Invalid));
        // JPEG bytes that end before any frame.
        assert_eq!(check_picture("image/jpeg", &[0xFF, 0xD8], 1000), Err(PictureError::Invalid));
    }

    #[test]
    fn a_side_over_512_is_invalid() {
        assert_eq!(check_picture("image/jpeg", &jpeg(513, 512), 1000), Err(PictureError::Invalid));
        assert_eq!(check_picture("image/jpeg", &jpeg(512, 513), 1000), Err(PictureError::Invalid));
        assert_eq!(check_picture("image/webp", &webp_lossless(600, 100), 1000), Err(PictureError::Invalid));
        assert_eq!(check_picture("image/jpeg", &jpeg(512, 512), 1000), Ok(()));
    }

    #[test]
    fn the_size_limit_is_the_callers() {
        let mut big = jpeg(128, 128);
        big.resize(15 * 1024 + 1, 0x00);
        assert_eq!(check_picture("image/jpeg", &big, OWN_AVATAR_MAX_BYTES), Err(PictureError::TooLarge));
        assert_eq!(check_picture("image/jpeg", &big, RECEIVE_AVATAR_MAX_BYTES), Ok(()));
        let mut huge = jpeg(128, 128);
        huge.resize(16 * 1024 + 1, 0x00);
        assert_eq!(check_picture("image/jpeg", &huge, RECEIVE_AVATAR_MAX_BYTES), Err(PictureError::TooLarge));
        // Size is judged before shape: the error names the fixable cause.
        assert_eq!(check_picture("image/jpeg", &[0u8; 20_000], RECEIVE_AVATAR_MAX_BYTES), Err(PictureError::TooLarge));
    }

    #[test]
    fn no_picture_is_an_empty_mime_with_empty_bytes() {
        assert_eq!(check_picture("", &[], 1000), Ok(()));
        assert_eq!(check_picture("image/jpeg", &[], 1000), Err(PictureError::Invalid));
        assert_eq!(check_picture("", &jpeg(8, 8), 1000), Err(PictureError::Invalid));
    }
}
