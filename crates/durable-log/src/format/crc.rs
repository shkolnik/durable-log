//! Salted CRC-32C (spec 5.1).

/// CRC-32C over `salt.to_le_bytes()`, then each part in order.
pub(crate) fn salted(salt: u64, parts: &[&[u8]]) -> u32 {
    let _ = (salt, parts);
    todo!("G1 unit B")
}
