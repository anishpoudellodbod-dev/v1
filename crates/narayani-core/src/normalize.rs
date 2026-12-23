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

/// Natural alphanumeric comparator that compares ASCII/Devanagari digit runs by
/// numeric value (`"MAIN.2" < "MAIN.10"`, `"ALP-BR1-2" < "ALP-BR1-10"`) and
/// non-digit segments case-insensitively. Empty strings sort first in ascending order.
pub fn natural_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;

    let a_norm = if a.is_ascii() {
        std::borrow::Cow::Borrowed(a.trim())
    } else {
        std::borrow::Cow::Owned(normalize_ascii_digits(a.trim()))
    };
    let b_norm = if b.is_ascii() {
        std::borrow::Cow::Borrowed(b.trim())
    } else {
        std::borrow::Cow::Owned(normalize_ascii_digits(b.trim()))
    };

    if a_norm.is_empty() && b_norm.is_empty() {
        return Ordering::Equal;
    }
    if a_norm.is_empty() {
        return Ordering::Less;
    }
    if b_norm.is_empty() {
        return Ordering::Greater;
    }

    let mut ai = a_norm.chars().peekable();
    let mut bi = b_norm.chars().peekable();

    while let (Some(&ac), Some(&bc)) = (ai.peek(), bi.peek()) {
        let a_dig = ac.is_ascii_digit();
        let b_dig = bc.is_ascii_digit();
        if a_dig && b_dig {
            let mut a_buf = String::new();
            while let Some(&c) = ai.peek() {
                if c.is_ascii_digit() {
                    a_buf.push(c);
                    ai.next();
                } else {
                    break;
                }
            }
            let mut b_buf = String::new();
            while let Some(&c) = bi.peek() {
                if c.is_ascii_digit() {
                    b_buf.push(c);
                    bi.next();
                } else {
                    break;
                }
            }
            let a_trim = a_buf.trim_start_matches('0');
            let b_trim = b_buf.trim_start_matches('0');
            let num_ord = a_trim
                .len()
                .cmp(&b_trim.len())
                .then_with(|| a_trim.cmp(b_trim));
            if num_ord != Ordering::Equal {
                return num_ord;
            }
            // Equal numeric value (e.g. "02" vs "2"): tie-break by raw digit length.
            let len_ord = a_buf.len().cmp(&b_buf.len());
            if len_ord != Ordering::Equal {
                return len_ord;
            }
        } else {
            let ord = ac
                .to_lowercase()
                .cmp(bc.to_lowercase());
            if ord != Ordering::Equal {
                return ord;
            }
            ai.next();
            bi.next();
        }
    }

    match (ai.peek(), bi.peek()) {
        (None, None) => a_norm.cmp(&b_norm),
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        _ => Ordering::Equal,
    }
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
    fn test_natural_cmp() {
        use std::cmp::Ordering;
        assert_eq!(natural_cmp("MAIN.2", "MAIN.10"), Ordering::Less);
        assert_eq!(natural_cmp("MAIN.10", "MAIN.2"), Ordering::Greater);
        assert_eq!(natural_cmp("ALP-BR1-2", "ALP-BR1-10"), Ordering::Less);
        assert_eq!(natural_cmp("MAIN.२", "MAIN.10"), Ordering::Less);
        assert_eq!(natural_cmp("", "ALP-BR1-1"), Ordering::Less);
        assert_eq!(natural_cmp("ALP-BR1-1", ""), Ordering::Greater);
        assert_eq!(natural_cmp("main.2", "MAIN.2"), Ordering::Greater);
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
