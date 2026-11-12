pub const FINGERPRINT_BYTES: usize = 4;

pub fn fingerprint(bytes: &[u8]) -> String {
    let shown = bytes.len().min(FINGERPRINT_BYTES);
    format!("{}…", hex::encode(&bytes[..shown]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_never_exposes_more_than_four_bytes() {
        let id = [0xAB; 32];
        let shown = fingerprint(&id);
        assert_eq!(shown, "abababab…");
        assert!(!shown.contains(&hex::encode(id)));
    }

    #[test]
    fn fingerprint_of_short_input_shows_all_of_it() {
        assert_eq!(fingerprint(&[1, 2]), "0102…");
        assert_eq!(fingerprint(&[]), "…");
    }
}
