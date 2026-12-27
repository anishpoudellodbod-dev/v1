use ring::digest;
use ring::pbkdf2;
use ring::rand::{SecureRandom, SystemRandom};
use std::num::NonZeroU32;

const PBKDF2_PREFIX: &str = "pbkdf2_sha256";
const PBKDF2_ITERATIONS: u32 = 100_000;
const SALT_LEN: usize = 16;
const HASH_LEN: usize = 32;

fn bytes_to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn hex_to_bytes_stack<'a>(hex: &str, buf: &'a mut [u8; 64]) -> Option<&'a [u8]> {
    let trimmed = hex.trim().as_bytes();
    if trimmed.len() % 2 != 0 || trimmed.len() / 2 > buf.len() {
        return None;
    }
    let out_len = trimmed.len() / 2;
    for i in 0..out_len {
        let hi = hex_nibble(trimmed[i * 2])?;
        let lo = hex_nibble(trimmed[i * 2 + 1])?;
        buf[i] = (hi << 4) | lo;
    }
    Some(&buf[..out_len])
}

fn hex_to_bytes(hex: &str) -> Option<Vec<u8>> {
    let trimmed = hex.trim();
    if trimmed.len() % 2 != 0 {
        return None;
    }
    let bytes = trimmed.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let mut i = 0;
    while i < bytes.len() {
        let hi = hex_nibble(bytes[i])?;
        let lo = hex_nibble(bytes[i + 1])?;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Some(out)
}

/// Constant-time string comparison.
#[inline]
pub fn constant_time_eq_str(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    let max_len = ab.len().max(bb.len());
    let mut diff = ab.len() ^ bb.len();
    for i in 0..max_len {
        let x = ab.get(i).copied().unwrap_or(0);
        let y = bb.get(i).copied().unwrap_or(0);
        diff |= (x ^ y) as usize;
    }
    diff == 0
}

/// Hashes a password with PBKDF2-HMAC-SHA256 using `ring`.
/// Format: `pbkdf2_sha256$100000$<salt_hex>$<hash_hex>`.
pub fn hash_password_pbkdf2(password: &str) -> Result<String, String> {
    let rng = SystemRandom::new();
    let mut salt = [0u8; SALT_LEN];
    rng.fill(&mut salt)
        .map_err(|_| "Failed to generate password salt".to_string())?;
    let mut derived = [0u8; HASH_LEN];
    let iterations = NonZeroU32::new(PBKDF2_ITERATIONS).unwrap();
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        iterations,
        &salt,
        password.as_bytes(),
        &mut derived,
    );
    Ok(format!(
        "{PBKDF2_PREFIX}${PBKDF2_ITERATIONS}${}${}",
        bytes_to_hex(&salt),
        bytes_to_hex(&derived)
    ))
}

/// Verifies a supplied password against a stored PBKDF2-SHA256 hash,
/// falling back to exact string comparison for legacy plaintext records.
pub fn verify_password(supplied: &str, stored: &str) -> bool {
    if let Some(rest) = stored.strip_prefix("pbkdf2_sha256$") {
        let mut parts = rest.split('$');
        let Some(iters_str) = parts.next() else {
            return false;
        };
        let Some(salt_hex) = parts.next() else {
            return false;
        };
        let Some(hash_hex) = parts.next() else {
            return false;
        };
        if parts.next().is_some() {
            return false;
        }
        let Some(iters) = iters_str.parse::<u32>().ok().and_then(NonZeroU32::new) else {
            return false;
        };
        let mut salt_buf = [0u8; 64];
        let mut expected_buf = [0u8; 64];
        if let (Some(salt), Some(expected)) = (
            hex_to_bytes_stack(salt_hex, &mut salt_buf),
            hex_to_bytes_stack(hash_hex, &mut expected_buf),
        ) {
            return pbkdf2::verify(
                pbkdf2::PBKDF2_HMAC_SHA256,
                iters,
                salt,
                supplied.as_bytes(),
                expected,
            )
            .is_ok();
        }
        let Some(salt) = hex_to_bytes(salt_hex) else {
            return false;
        };
        let Some(expected) = hex_to_bytes(hash_hex) else {
            return false;
        };
        return pbkdf2::verify(
            pbkdf2::PBKDF2_HMAC_SHA256,
            iters,
            &salt,
            supplied.as_bytes(),
            &expected,
        )
        .is_ok();
    }
    constant_time_eq_str(supplied, stored)
}

/// Generates a cryptographically random 32-byte hex password reset token.
pub fn generate_reset_token() -> Result<String, String> {
    let rng = SystemRandom::new();
    let mut raw = [0u8; 32];
    rng.fill(&mut raw)
        .map_err(|_| "Failed to generate reset token".to_string())?;
    Ok(bytes_to_hex(&raw))
}

/// Hashes a password reset token using SHA-256 (hex encoded).
pub fn hash_reset_token(token: &str) -> String {
    let sum = digest::digest(&digest::SHA256, token.trim().as_bytes());
    bytes_to_hex(sum.as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pbkdf2_hash_verify_and_plaintext_fallback() {
        let hash = hash_password_pbkdf2("SecretPass123!").expect("hash");
        assert!(hash.starts_with("pbkdf2_sha256$100000$"));
        assert!(verify_password("SecretPass123!", &hash));
        assert!(!verify_password("WrongPass", &hash));
        assert!(!verify_password("SecretPass123!", "pbkdf2_sha256$bad$zz$yy"));
        // Backwards-compatible legacy plaintext fallback
        assert!(verify_password("Admin@123", "Admin@123"));
        assert!(!verify_password("Admin@124", "Admin@123"));
    }

    #[test]
    fn test_reset_token_generation_and_hash() {
        let t1 = generate_reset_token().expect("t1");
        let t2 = generate_reset_token().expect("t2");
        assert_eq!(t1.len(), 64);
        assert_ne!(t1, t2);
        let h1 = hash_reset_token(&t1);
        let h1_trim = hash_reset_token(&format!("  {t1}  "));
        assert_eq!(h1.len(), 64);
        assert!(constant_time_eq_str(&h1, &h1_trim));
        assert!(!constant_time_eq_str(&h1, &hash_reset_token(&t2)));
    }
}
