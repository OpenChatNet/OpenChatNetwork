//! QR rendering of identity cards: a plain module matrix (0/1) the
//! frontend canvas draws — no image dep. Card bytes cross as lowercase
//! hex (`card_hex`) so the DTO stays self-contained.

use qrcode::{Color, QrCode, Version};

use crate::protocol::{hex, CommandError, QrMatrixDto};

/// Encode the card bytes into a QR matrix DTO. `expires_at_ms`: when the
/// card's invite ticket runs out (spec 2026-11-29 §9). Errors only when
/// the card cannot fit a QR version (data too large) — our 64-200 byte
/// cards fit comfortably.
pub fn qr_matrix(card: &[u8], expires_at_ms: u64) -> Result<QrMatrixDto, CommandError> {
    let code =
        QrCode::new(card).map_err(|e| CommandError::new("qr_encode_failed", e.to_string()))?;
    let size = code.width();
    let cells: Vec<u8> = code
        .to_colors()
        .iter()
        .map(|c| (*c == Color::Dark) as u8)
        .collect();
    let version = match code.version() {
        Version::Normal(v) => v,
        Version::Micro(v) => v,
    } as u16;
    Ok(QrMatrixDto {
        version,
        size: size as u16,
        cells,
        expires_at_ms,
        card_hex: hex(card),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::hex;

    #[test]
    fn qr_matrix_matches_known_card_bytes() {
        let card = vec![0x41u8; 64];
        let dto = qr_matrix(&card, 0).expect("encode");
        assert_eq!(dto.card_hex, hex(&card));
        assert_eq!(dto.cells.len(), (dto.size * dto.size) as usize);
        assert!(dto.cells.iter().all(|&c| c <= 1));
        assert!(dto.size >= 21);
    }
}
