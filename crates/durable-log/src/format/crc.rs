//! Salted CRC-32C (spec 5.1).

/// CRC-32C over `salt.to_le_bytes()`, then each part in order.
pub(crate) fn salted(salt: u64, parts: &[&[u8]]) -> u32 {
    parts.iter().fold(crc32c::crc32c(&salt.to_le_bytes()), |crc, part| crc32c::crc32c_append(crc, part))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_depends_on_salt() {
        let parts: &[&[u8]] = &[b"hello", b"world"];
        assert_ne!(salted(1, parts), salted(2, parts));
        // Parts are a plain concatenation.
        assert_eq!(salted(7, parts), salted(7, &[b"helloworld"]));
        assert_eq!(salted(7, &[]), crc32c::crc32c(&7u64.to_le_bytes()));
    }
}
