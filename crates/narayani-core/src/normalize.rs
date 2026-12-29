use serde_json::Value;
use std::borrow::Cow;
use unicode_normalization::UnicodeNormalization;

/// Extracts a non-empty trimmed string from a JSON String or integer value.
#[inline]
pub fn extract_string_or_int(val: Option<&Value>) -> Option<String> {
    let val = val?;
    val.as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or_else(|| val.as_i64().map(|n| n.to_string()))
        .or_else(|| val.as_u64().map(|n| n.to_string()))
}

/// Converts Devanagari digits `[०-९]` to ASCII digits `[0-9]`, borrowing with zero allocations
/// when the input is already pure ASCII.
#[inline]
pub fn ascii_digits_cow(raw: &str) -> Cow<'_, str> {
    if raw.is_ascii() {
        Cow::Borrowed(raw)
    } else {
        Cow::Owned(normalize_ascii_digits(raw))
    }
}

/// Converts Devanagari digits `[०-९]` to ASCII digits `[0-9]`.
#[inline]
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

#[inline]
fn is_ascii_already_normalized_key(raw: &str) -> bool {
    if !raw.is_ascii() {
        return false;
    }
    let bytes = raw.as_bytes();
    if bytes.is_empty() {
        return true;
    }
    if bytes[0] == b' ' || bytes[bytes.len() - 1] == b' ' {
        return false;
    }
    let mut prev_space = false;
    for &b in bytes {
        if matches!(b, b'\t' | b'\n' | b'\r' | 0x0B | 0x0C) || b.is_ascii_uppercase() {
            return false;
        }
        if b == b' ' {
            if prev_space {
                return false;
            }
            prev_space = true;
        } else {
            prev_space = false;
        }
    }
    true
}

/// Appends the canonical normalized report key into `out` without clearing `out` first.
pub fn normalize_key_into(raw: &str, out: &mut String) {
    if raw.is_ascii() {
        let start_len = out.len();
        out.reserve(raw.len());
        let mut pending_space = false;
        // SAFETY: we only push ASCII bytes (`<= 0x7F`).
        let buf = unsafe { out.as_mut_vec() };
        for &b in raw.as_bytes() {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0B | 0x0C) {
                if buf.len() > start_len {
                    pending_space = true;
                }
                continue;
            }
            if pending_space {
                buf.push(b' ');
                pending_space = false;
            }
            buf.push(b.to_ascii_lowercase());
        }
        return;
    }

    let start_len = out.len();
    out.reserve(raw.len());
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
            if out.len() > start_len {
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
}

/// Zero-alloc `Cow` variant of `normalize_key` that borrows pure-ASCII already-normalized strings.
#[inline]
pub fn normalize_key_cow(raw: &str) -> Cow<'_, str> {
    if is_ascii_already_normalized_key(raw) {
        Cow::Borrowed(raw)
    } else {
        let mut out = String::new();
        normalize_key_into(raw, &mut out);
        Cow::Owned(out)
    }
}

/// Canonical report key normalization per `reports-backend-architecture-guide.md`:
/// Devanagari digits -> ASCII digits, Unicode NFKC, strip zero-width chars,
/// lowercase, and collapse whitespace.
pub fn normalize_key(raw: &str) -> String {
    let mut out = String::new();
    normalize_key_into(raw, &mut out);
    out
}

/// Appends `normalize_vehicle_search(raw)` into `out`.
pub fn normalize_vehicle_search_into(raw: &str, out: &mut String) {
    if raw.is_ascii() {
        out.reserve(raw.len());
        // SAFETY: we only push ASCII alphanumeric lowercase bytes.
        let buf = unsafe { out.as_mut_vec() };
        for &b in raw.as_bytes() {
            if b.is_ascii_alphanumeric() {
                buf.push(b.to_ascii_lowercase());
            }
        }
        return;
    }

    out.reserve(raw.len());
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
}

/// Zero-alloc `Cow` variant of `normalize_vehicle_search` for already-clean ASCII lowercase alphanumeric inputs.
#[inline]
pub fn normalize_vehicle_search_cow(raw: &str) -> Cow<'_, str> {
    if raw.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit()) {
        Cow::Borrowed(raw)
    } else {
        let mut out = String::new();
        normalize_vehicle_search_into(raw, &mut out);
        Cow::Owned(out)
    }
}

/// Strips all non-alphanumeric Unicode characters (and normalizes Devanagari digits + NFKC)
/// and lowercases for tolerant candidate search (`normalizeSearchValue`).
pub fn normalize_vehicle_search(raw: &str) -> String {
    let mut out = String::new();
    normalize_vehicle_search_into(raw, &mut out);
    out
}

/// Appends canonical vehicle plate key normalization into `out`; returns `true` if any byte was written.
pub fn normalize_vehicle_number_into(raw: &str, out: &mut String) -> bool {
    let start_len = out.len();
    if raw.is_ascii() {
        out.reserve(raw.len());
        // SAFETY: we only push ASCII non-whitespace, non-punctuation bytes.
        let buf = unsafe { out.as_mut_vec() };
        for &b in raw.as_bytes() {
            if !b.is_ascii_whitespace() && !b.is_ascii_punctuation() {
                buf.push(b.to_ascii_uppercase());
            }
        }
    } else {
        out.reserve(raw.len());
        for c in raw.chars() {
            if !c.is_whitespace() && !c.is_ascii_punctuation() {
                for uc in c.to_uppercase() {
                    out.push(uc);
                }
            }
        }
    }
    out.len() > start_len
}

/// Zero-alloc `Cow` variant of `normalize_vehicle_number` for pure-ASCII already-normalized uppercase plates.
#[inline]
pub fn normalize_vehicle_number_cow(raw: &str) -> Option<Cow<'_, str>> {
    if raw.is_empty() {
        return None;
    }
    if raw.is_ascii()
        && raw
            .bytes()
            .all(|b| !b.is_ascii_whitespace() && !b.is_ascii_punctuation() && !b.is_ascii_lowercase())
    {
        return Some(Cow::Borrowed(raw));
    }
    let mut out = String::new();
    if normalize_vehicle_number_into(raw, &mut out) {
        Some(Cow::Owned(out))
    } else {
        None
    }
}

/// Existing canonical vehicle plate key normalization: strips whitespace & ASCII punctuation
/// and uppercases (preserving exact legacy vehicle/dashboard matching behavior).
pub fn normalize_vehicle_number(raw: &str) -> Option<String> {
    let mut out = String::new();
    if normalize_vehicle_number_into(raw, &mut out) {
        Some(out)
    } else {
        None
    }
}

/// Appends `normalize_vehicle_alnum_upper(raw)` into `out`.
pub fn normalize_vehicle_alnum_upper_into(raw: &str, out: &mut String) {
    if raw.is_ascii() {
        out.reserve(raw.len());
        // SAFETY: we only push ASCII alphanumeric uppercase bytes.
        let buf = unsafe { out.as_mut_vec() };
        for &b in raw.as_bytes() {
            if b.is_ascii_alphanumeric() {
                buf.push(b.to_ascii_uppercase());
            }
        }
        return;
    }
    out.reserve(raw.len());
    for c in raw.chars() {
        if c.is_alphanumeric() {
            for uc in c.to_uppercase() {
                out.push(uc);
            }
        }
    }
}

/// Zero-alloc `Cow` variant of `normalize_vehicle_alnum_upper` for already-clean ASCII uppercase alphanumeric inputs.
#[inline]
pub fn normalize_vehicle_alnum_upper_cow(raw: &str) -> Cow<'_, str> {
    if raw.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()) {
        Cow::Borrowed(raw)
    } else {
        let mut out = String::new();
        normalize_vehicle_alnum_upper_into(raw, &mut out);
        Cow::Owned(out)
    }
}

/// Alphanumeric-only uppercase normalization matching `tqms_integration::normalize_vehicle_num`
/// and `lodbod::normalize_vehicle_number` (strips whitespace, ASCII/Unicode punctuation, and
/// zero-width characters; preserves alphanumeric chars uppercased).
pub fn normalize_vehicle_alnum_upper(raw: &str) -> String {
    let mut out = String::new();
    normalize_vehicle_alnum_upper_into(raw, &mut out);
    out
}

/// Strict 10-digit ASCII Nepal mobile validator (`^9\d{9}$`), rejecting all-identical
/// dummy numbers (e.g. `9999999999`), landlines, and `977`-prefixed 13-digit inputs.
#[inline]
pub fn is_valid_nepal_mobile_phone(raw: &str) -> bool {
    let b = raw.trim().as_bytes();
    if b.len() != 10 || b[0] != b'9' {
        return false;
    }
    if !b.iter().all(u8::is_ascii_digit) {
        return false;
    }
    !b.iter().all(|&c| c == b[0])
}

#[inline]
fn strip_leading_ascii_zeros(bytes: &[u8]) -> &[u8] {
    let mut idx = 0;
    while idx < bytes.len() && bytes[idx] == b'0' {
        idx += 1;
    }
    &bytes[idx..]
}

#[inline]
fn digit_val(c: char) -> Option<u8> {
    match c {
        '0'..='9' => Some(c as u8 - b'0'),
        '०'..='९' => Some((c as u32 - '०' as u32) as u8),
        _ => None,
    }
}

#[inline]
fn norm_digit_char(c: char) -> char {
    match c {
        '०'..='९' => char::from(b'0' + (c as u32 - '०' as u32) as u8),
        _ => c,
    }
}

#[cold]
#[inline(never)]
fn natural_cmp_unicode(a_trim: &str, b_trim: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;

    let mut ai = a_trim.char_indices().peekable();
    let mut bi = b_trim.char_indices().peekable();

    while let (Some(&(a_idx, ac)), Some(&(b_idx, bc))) = (ai.peek(), bi.peek()) {
        if digit_val(ac).is_some() && digit_val(bc).is_some() {
            let mut a_total = 0usize;
            let mut a_sig_start: Option<usize> = None;
            let mut a_sig_len = 0usize;
            let mut a_end = a_idx;
            while let Some(&(idx, c)) = ai.peek() {
                if let Some(d) = digit_val(c) {
                    a_total += 1;
                    if d != 0 && a_sig_start.is_none() {
                        a_sig_start = Some(idx);
                    }
                    if a_sig_start.is_some() {
                        a_sig_len += 1;
                    }
                    a_end = idx + c.len_utf8();
                    ai.next();
                } else {
                    break;
                }
            }

            let mut b_total = 0usize;
            let mut b_sig_start: Option<usize> = None;
            let mut b_sig_len = 0usize;
            let mut b_end = b_idx;
            while let Some(&(idx, c)) = bi.peek() {
                if let Some(d) = digit_val(c) {
                    b_total += 1;
                    if d != 0 && b_sig_start.is_none() {
                        b_sig_start = Some(idx);
                    }
                    if b_sig_start.is_some() {
                        b_sig_len += 1;
                    }
                    b_end = idx + c.len_utf8();
                    bi.next();
                } else {
                    break;
                }
            }

            let len_cmp = a_sig_len.cmp(&b_sig_len);
            if len_cmp != Ordering::Equal {
                return len_cmp;
            }
            if let (Some(as_), Some(bs_)) = (a_sig_start, b_sig_start) {
                let mut a_digs = a_trim[as_..a_end].chars().filter_map(digit_val);
                let mut b_digs = b_trim[bs_..b_end].chars().filter_map(digit_val);
                for (da, db) in a_digs.by_ref().zip(b_digs.by_ref()) {
                    let ord = da.cmp(&db);
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
            }
            let raw_len_ord = a_total.cmp(&b_total);
            if raw_len_ord != Ordering::Equal {
                return raw_len_ord;
            }
        } else {
            let ac_n = norm_digit_char(ac);
            let bc_n = norm_digit_char(bc);
            let ord = ac_n.to_lowercase().cmp(bc_n.to_lowercase());
            if ord != Ordering::Equal {
                return ord;
            }
            ai.next();
            bi.next();
        }
    }

    match (ai.peek(), bi.peek()) {
        (None, None) => a_trim
            .chars()
            .map(norm_digit_char)
            .cmp(b_trim.chars().map(norm_digit_char)),
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        _ => Ordering::Equal,
    }
}

/// Natural alphanumeric comparator that compares ASCII/Devanagari digit runs by
/// numeric value (`"MAIN.2" < "MAIN.10"`, `"ALP-BR1-2" < "ALP-BR1-10"`) and
/// non-digit segments case-insensitively. Empty strings sort first in ascending order.
/// Zero-allocation over `&[u8]` for ASCII and zero-allocation over `&str` for Unicode.
pub fn natural_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;

    let a_trim = a.trim();
    let b_trim = b.trim();

    if a_trim.is_empty() && b_trim.is_empty() {
        return Ordering::Equal;
    }
    if a_trim.is_empty() {
        return Ordering::Less;
    }
    if b_trim.is_empty() {
        return Ordering::Greater;
    }

    if !a_trim.is_ascii() || !b_trim.is_ascii() {
        return natural_cmp_unicode(a_trim, b_trim);
    }

    let ab = a_trim.as_bytes();
    let bb = b_trim.as_bytes();
    let mut i = 0usize;
    let mut j = 0usize;

    while i < ab.len() && j < bb.len() {
        let ac = ab[i];
        let bc = bb[j];
        if ac.is_ascii_digit() && bc.is_ascii_digit() {
            let a_start = i;
            i += 1;
            while i < ab.len() && ab[i].is_ascii_digit() {
                i += 1;
            }
            let b_start = j;
            j += 1;
            while j < bb.len() && bb[j].is_ascii_digit() {
                j += 1;
            }
            let a_run = &ab[a_start..i];
            let b_run = &bb[b_start..j];
            let a_sig = strip_leading_ascii_zeros(a_run);
            let b_sig = strip_leading_ascii_zeros(b_run);
            let num_ord = a_sig.len().cmp(&b_sig.len()).then_with(|| a_sig.cmp(b_sig));
            if num_ord != Ordering::Equal {
                return num_ord;
            }
            // Equal numeric value (e.g. "02" vs "2"): tie-break by raw digit length.
            let len_ord = a_run.len().cmp(&b_run.len());
            if len_ord != Ordering::Equal {
                return len_ord;
            }
        } else {
            let ord = ac.to_ascii_lowercase().cmp(&bc.to_ascii_lowercase());
            if ord != Ordering::Equal {
                return ord;
            }
            i += 1;
            j += 1;
        }
    }

    match (i < ab.len(), j < bb.len()) {
        (false, false) => a_trim.cmp(b_trim),
        (false, true) => Ordering::Less,
        (true, false) => Ordering::Greater,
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
        // Zero-padding, leading zeros, and Devanagari edge cases
        assert_eq!(natural_cmp("007", "7"), Ordering::Greater);
        assert_eq!(natural_cmp("7", "007"), Ordering::Less);
        assert_eq!(natural_cmp("007", "007"), Ordering::Equal);
        assert_eq!(natural_cmp("000", "0"), Ordering::Greater);
        assert_eq!(natural_cmp("0", "000"), Ordering::Less);
        assert_eq!(natural_cmp("000", "000"), Ordering::Equal);
        assert_eq!(natural_cmp("002", "10"), Ordering::Less);
        assert_eq!(natural_cmp("MAIN.०२", "MAIN.10"), Ordering::Less);
        assert_eq!(natural_cmp("MAIN.२", "MAIN.2"), Ordering::Equal);
        assert_eq!(natural_cmp("MAIN.००७", "MAIN.7"), Ordering::Greater);
        assert_eq!(natural_cmp("A1B20", "A1B3"), Ordering::Greater);
        assert_eq!(natural_cmp("A1B2", "A1B2C"), Ordering::Less);
    }

    #[test]
    fn test_cow_and_into_helpers() {
        assert!(matches!(ascii_digits_cow("BA-01-KHA-1234"), Cow::Borrowed(_)));
        assert_eq!(ascii_digits_cow("०१२३").as_ref(), "0123");

        assert!(matches!(normalize_key_cow("main branch"), Cow::Borrowed("main branch")));
        assert_eq!(normalize_key_cow("  Main   Branch ").as_ref(), "main branch");
        let mut buf = String::from("pre:");
        normalize_key_into("  Main   Branch ", &mut buf);
        assert_eq!(buf, "pre:main branch");

        assert!(matches!(
            normalize_vehicle_number_cow("LU548GA6236"),
            Some(Cow::Borrowed("LU548GA6236"))
        ));
        assert_eq!(
            normalize_vehicle_number_cow("lu-548-ga-6236").as_deref(),
            Some("LU548GA6236")
        );
        assert!(normalize_vehicle_number_cow("  --  ").is_none());

        assert!(matches!(
            normalize_vehicle_search_cow("ba01kha1234"),
            Cow::Borrowed("ba01kha1234")
        ));
        assert!(matches!(
            normalize_vehicle_alnum_upper_cow("BA01KHA1234"),
            Cow::Borrowed("BA01KHA1234")
        ));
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

    #[test]
    fn test_be27_is_valid_nepal_mobile_phone_strict() {
        for valid in ["9841234567", "9701234567"] {
            assert!(
                is_valid_nepal_mobile_phone(valid),
                "expected valid Nepal mobile phone: {valid}"
            );
        }
        for invalid in [
            "9779841234567",
            "+9779841234567",
            "014412345",
            "9999999999",
            "984123456",
        ] {
            assert!(
                !is_valid_nepal_mobile_phone(invalid),
                "expected invalid Nepal mobile phone: {invalid}"
            );
        }
    }
}
