use serde_json::Value;
use unicode_normalization::UnicodeNormalization;

/// Extracts a non-empty trimmed string from a JSON String or integer value.
pub fn extract_string_or_int(val: Option<&Value>) -> Option<String> {
    let val = val?;
    val.as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or_else(|| val.as_i64().map(|n| n.to_string()))
        .or_else(|| val.as_u64().map(|n| n.to_string()))
}

/// Converts Devanagari digits `[०-९]` to ASCII digits `[0-9]`.
pub fn normalize_ascii_digits(raw: &str) -> String {
    if raw.is_ascii() {
        return raw.to_string();
    }
    raw.chars()
        .map(|c| match c {
            '०'..='९' => char::from(b'0' + (c as u32 - '०' as u32) as u8),
            _ => c,
        })
        .collect()
}

#[inline]
fn is_zero_width(c: char) -> bool {
    matches!(c, '\u{200B}' | '\u{200C}' | '\u{200D}' | '\u{FEFF}' | '\u{00AD}')
}

/// Canonical report key normalization per `reports-backend-architecture-guide.md`:
/// Devanagari digits -> ASCII digits, Unicode NFKC, strip zero-width chars,
/// lowercase, and collapse whitespace.
pub fn normalize_key(raw: &str) -> String {
    if raw.is_ascii() {
        let mut out = Vec::with_capacity(raw.len());
        let mut pending_space = false;
        for &b in raw.as_bytes() {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0B | 0x0C) {
                if !out.is_empty() {
                    pending_space = true;
                }
                continue;
            }
            if pending_space {
                out.push(b' ');
                pending_space = false;
            }
            out.push(b.to_ascii_lowercase());
        }
        return String::from_utf8(out).unwrap_or_default();
    }

    let mut out = String::with_capacity(raw.len());
    let mut pending_space = false;

    for c in raw.nfkc() {
        if is_zero_width(c) {
            continue;
        }
        let mapped = match c {
            '०'..='९' => char::from(b'0' + (c as u32 - '०' as u32) as u8),
            _ => c,
        };
        if mapped.is_whitespace() {
            if !out.is_empty() {
                pending_space = true;
            }
            continue;
        }
        if pending_space {
            out.push(' ');
            pending_space = false;
        }
        for lc in mapped.to_lowercase() {
            out.push(lc);
        }
    }

    out
}

/// Strips all non-alphanumeric Unicode characters (and normalizes Devanagari digits + NFKC)
/// and lowercases for tolerant candidate search (`normalizeSearchValue`).
pub fn normalize_vehicle_search(raw: &str) -> String {
    if raw.is_ascii() {
        let mut out = Vec::with_capacity(raw.len());
        for &b in raw.as_bytes() {
            if b.is_ascii_alphanumeric() {
                out.push(b.to_ascii_lowercase());
            }
        }
        return String::from_utf8(out).unwrap_or_default();
    }

    let mut out = String::with_capacity(raw.len());
    for c in raw.nfkc() {
        if is_zero_width(c) {
            continue;
        }
        let mapped = match c {
            '०'..='९' => char::from(b'0' + (c as u32 - '०' as u32) as u8),
            _ => c,
        };
        if mapped.is_alphanumeric() {
            for lc in mapped.to_lowercase() {
                out.push(lc);
            }
        }
    }
    out
}

/// Existing canonical vehicle plate key normalization: strips whitespace & ASCII punctuation
/// and uppercases (preserving exact legacy vehicle/dashboard matching behavior).
pub fn normalize_vehicle_number(raw: &str) -> Option<String> {
    let normalized: String = if raw.is_ascii() {
        let mut out = Vec::with_capacity(raw.len());
        for &b in raw.as_bytes() {
            if !b.is_ascii_whitespace() && !b.is_ascii_punctuation() {
                out.push(b.to_ascii_uppercase());
            }
        }
        String::from_utf8(out).unwrap_or_default()
    } else {
        let mut out = String::with_capacity(raw.len());
        for c in raw.chars() {
            if !c.is_whitespace() && !c.is_ascii_punctuation() {
                for uc in c.to_uppercase() {
                    out.push(uc);
                }
            }
        }
        out
    };

    if normalized.is_empty() {
        None
    } else {
        Some(normalized)
    }
}

/// Alphanumeric-only uppercase normalization matching `tqms_integration::normalize_vehicle_num`
/// and `lodbod::normalize_vehicle_number` (strips whitespace, ASCII/Unicode punctuation, and
/// zero-width characters; preserves alphanumeric chars uppercased).
pub fn normalize_vehicle_alnum_upper(raw: &str) -> String {
    if raw.is_ascii() {
        let mut out = Vec::with_capacity(raw.len());
        for &b in raw.as_bytes() {
            if b.is_ascii_alphanumeric() {
                out.push(b.to_ascii_uppercase());
            }
        }
        return String::from_utf8(out).unwrap_or_default();
    }
    let mut out = String::with_capacity(raw.len());
    for c in raw.chars() {
        if c.is_alphanumeric() {
            for uc in c.to_uppercase() {
                out.push(uc);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_key_unicode_and_devanagari() {
        assert_eq!(normalize_key("  २०८३\u{200B} /  ८४  "), "2083 / 84");
        assert_eq!(normalize_key("  Main   Branch "), "main branch");
        assert_eq!(normalize_vehicle_search("BA ०१ KHA १२३४"), "ba01kha1234");
        assert_eq!(
            normalize_vehicle_search("Province-4-15-23-KHA-5555"),
            "province41523kha5555"
        );
    }

    #[test]
    fn test_normalize_vehicle_number() {
        assert_eq!(
            normalize_vehicle_number("lu-548-ga-6236").as_deref(),
            Some("LU548GA6236")
        );
        assert_eq!(normalize_vehicle_number(" -  "), None);
        assert_eq!(
            normalize_vehicle_number("प्र ३-०१-२३-ख-५५५५").as_deref(),
            Some("प्र३०१२३ख५५५५")
        );
    }

    #[test]
    fn test_normalize_key_and_slug_edge_cases() {
        assert_eq!(normalize_key(""), "");
        assert_eq!(normalize_key("   "), "");
        assert_eq!(normalize_key("Loadboard   Sthaniya "), "loadboard sthaniya");
        assert_eq!(
            crate::normalize_tenant_slug("  One Truck Sthaniya! "),
            "one-truck-sthaniya"
        );
        assert!(crate::sangh_branch_token_matches("Loadboard sthaniya", "loadboard-sthaniya"));
        assert!(!crate::sangh_branch_token_matches("", "loadboard-sthaniya"));
    }

    #[test]
    fn perf_narayani_core_hot_paths() {
        let plates = [
            "Province-4-15-23-KHA-5555",
            "BA-01-KHA-1234",
            "लु-५४८-ग-६२३७",
            "NA-6-KHA-5702",
        ];
        let iters = 20_000usize;
        let t0 = std::time::Instant::now();
        let mut sink = 0usize;
        for i in 0..iters {
            let p = plates[i & 3];
            sink = sink.wrapping_add(normalize_key(p).len());
            sink = sink.wrapping_add(normalize_vehicle_search(p).len());
            if let Some(n) = normalize_vehicle_number(p) {
                sink = sink.wrapping_add(n.len());
            }
            sink = sink.wrapping_add(usize::from(crate::sangh_branch_token_matches("Loadboard sthaniya", "loadboard-sthaniya")));
        }
        let elapsed = t0.elapsed();
        assert!(std::hint::black_box(sink) > 0);
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
        let ops_per_sec = iters as f64 / elapsed.as_secs_f64().max(1e-9);
        println!(
            "[PERF][narayani-core] normalize_and_branch iters={iters} total_ms={total_ms:.2} avg_us={avg_us:.3} ops_per_sec={ops_per_sec:.1}"
        );
    }
}
