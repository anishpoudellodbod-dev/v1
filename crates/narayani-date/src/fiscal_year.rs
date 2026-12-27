use chrono::{Datelike, NaiveDate};
use narayani_core::{extract_string_or_int, normalize_ascii_digits};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::OnceLock;

/// Compact single-instance AD <-> BS lookup table using packed `yyyymmdd` u32 keys.
/// Uses flat dense lookup tables for O(1) zero-hash queries, with a fallback map for exotic years.
pub struct CompactDateTable {
    ad_min_year: i32,
    ad_table: Vec<u32>,
    ad_fallback: FxHashMap<u32, u32>,
    ad_count: usize,
    bs_min_year: i32,
    bs_table: Vec<u32>,
    bs_fallback: FxHashMap<u32, u32>,
}

impl CompactDateTable {
    const DENSE_STRIDE_YEAR: usize = 12 * 33;

    pub fn shared() -> &'static Self {
        static TABLE: OnceLock<CompactDateTable> = OnceLock::new();
        TABLE.get_or_init(Self::load_from_default_paths)
    }

    #[inline]
    fn pack_ymd(y: i32, m: u32, d: u32) -> Option<u32> {
        if y <= 0 {
            return None;
        }
        Some((y as u32) * 10_000 + m * 100 + d)
    }

    #[inline]
    fn unpack_ymd(packed: u32) -> (i32, u32, u32) {
        let y = (packed / 10_000) as i32;
        let m = (packed / 100) % 100;
        let d = packed % 100;
        (y, m, d)
    }

    #[inline]
    fn dense_index(min_year: i32, year_count: usize, y: i32, m: u32, d: u32) -> Option<usize> {
        if y < min_year || !(1..=12).contains(&m) || !(1..=32).contains(&d) {
            return None;
        }
        let dy = (y - min_year) as usize;
        if dy >= year_count {
            return None;
        }
        Some(dy * Self::DENSE_STRIDE_YEAR + (m as usize - 1) * 33 + (d as usize))
    }

    fn load_from_default_paths() -> Self {
        let mut mapper = crate::DateMapper::empty();
        let candidates = [
            "date_range.json",
            "date_mappings.json",
            "../../date_range.json",
            "../../date_mappings.json",
            concat!(env!("CARGO_MANIFEST_DIR"), "/../../date_range.json"),
            concat!(env!("CARGO_MANIFEST_DIR"), "/../../date_mappings.json"),
        ];
        for path in candidates {
            if mapper.load_from_json_file(path).is_ok() {
                break;
            }
        }
        Self::from_mapper(&mapper)
    }

    pub fn from_mapper(mapper: &crate::DateMapper) -> Self {
        let mut pairs = Vec::with_capacity(mapper.ad_to_bs.len());
        let mut ad_min = i32::MAX;
        let mut ad_max = i32::MIN;
        let mut bs_min = i32::MAX;
        let mut bs_max = i32::MIN;

        for (ad_str, bs_str) in &mapper.ad_to_bs {
            if let (Some((ay, am, ad)), Some((by, bm, bd))) =
                (parse_ymd_parts(ad_str), parse_ymd_parts(bs_str))
            {
                if let (Some(ak), Some(bk)) = (Self::pack_ymd(ay, am, ad), Self::pack_ymd(by, bm, bd))
                {
                    if (1900..=2150).contains(&ay) {
                        ad_min = ad_min.min(ay);
                        ad_max = ad_max.max(ay);
                    }
                    if (1900..=2200).contains(&by) {
                        bs_min = bs_min.min(by);
                        bs_max = bs_max.max(by);
                    }
                    pairs.push(((ay, am, ad, ak), (by, bm, bd, bk)));
                }
            }
        }

        let ad_year_count = if ad_min <= ad_max {
            (ad_max - ad_min + 1) as usize
        } else {
            ad_min = 0;
            0
        };
        let bs_year_count = if bs_min <= bs_max {
            (bs_max - bs_min + 1) as usize
        } else {
            bs_min = 0;
            0
        };

        let mut ad_table = vec![0u32; ad_year_count * Self::DENSE_STRIDE_YEAR];
        let mut bs_table = vec![0u32; bs_year_count * Self::DENSE_STRIDE_YEAR];
        let mut ad_fallback = FxHashMap::default();
        let mut bs_fallback = FxHashMap::default();
        let mut ad_count = 0usize;

        for ((ay, am, ad, ak), (by, bm, bd, bk)) in pairs {
            if let Some(idx) = Self::dense_index(ad_min, ad_year_count, ay, am, ad) {
                if ad_table[idx] == 0 {
                    ad_count += 1;
                }
                ad_table[idx] = bk;
            } else if ad_fallback.insert(ak, bk).is_none() {
                ad_count += 1;
            }

            if let Some(idx) = Self::dense_index(bs_min, bs_year_count, by, bm, bd) {
                bs_table[idx] = ak;
            } else {
                bs_fallback.insert(bk, ak);
            }
        }

        Self {
            ad_min_year: ad_min,
            ad_table,
            ad_fallback,
            ad_count,
            bs_min_year: bs_min,
            bs_table,
            bs_fallback,
        }
    }

    #[inline]
    pub fn lookup_ad_to_bs(&self, year: i32, month: u32, day: u32) -> Option<(i32, u32, u32)> {
        let year_count = self.ad_table.len() / Self::DENSE_STRIDE_YEAR;
        if let Some(idx) = Self::dense_index(self.ad_min_year, year_count, year, month, day) {
            let v = self.ad_table[idx];
            if v != 0 {
                return Some(Self::unpack_ymd(v));
            }
            return None;
        }
        let key = Self::pack_ymd(year, month, day)?;
        self.ad_fallback.get(&key).copied().map(Self::unpack_ymd)
    }

    #[inline]
    pub fn lookup_bs_to_ad(&self, year: i32, month: u32, day: u32) -> Option<(i32, u32, u32)> {
        let year_count = self.bs_table.len() / Self::DENSE_STRIDE_YEAR;
        if let Some(idx) = Self::dense_index(self.bs_min_year, year_count, year, month, day) {
            let v = self.bs_table[idx];
            if v != 0 {
                return Some(Self::unpack_ymd(v));
            }
            return None;
        }
        let key = Self::pack_ymd(year, month, day)?;
        self.bs_fallback.get(&key).copied().map(Self::unpack_ymd)
    }

    pub fn ad_len(&self) -> usize {
        self.ad_count
    }
}

#[inline]
fn parse_ascii_digits_u32(bytes: &[u8]) -> Option<u32> {
    if bytes.is_empty() {
        return None;
    }
    let mut val = 0u32;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val.checked_mul(10)?.checked_add((b - b'0') as u32)?;
    }
    Some(val)
}

#[inline]
fn parse_ymd_parts_from_ascii(s: &str) -> Option<(i32, u32, u32)> {
    let trimmed = s.trim();
    let bytes = trimmed.as_bytes();
    if bytes.len() >= 10
        && (bytes[4] == b'-' || bytes[4] == b'/' || bytes[4] == b'.')
        && (bytes[7] == b'-' || bytes[7] == b'/' || bytes[7] == b'.')
        && (bytes.len() == 10 || bytes[10] == b'T' || bytes[10] == b' ')
    {
        let year = parse_ascii_digits_u32(&bytes[0..4])? as i32;
        let month = parse_ascii_digits_u32(&bytes[5..7])?;
        let day = parse_ascii_digits_u32(&bytes[8..10])?;
        if (1..=12).contains(&month) && (1..=32).contains(&day) {
            return Some((year, month, day));
        }
        return None;
    }

    let date_part = trimmed.split(&['T', ' '][..]).next()?;
    let mut parts = date_part.split(&['-', '/', '.'][..]);
    let p0: i32 = parts.next()?.trim().parse().ok()?;
    let p1: u32 = parts.next()?.trim().parse().ok()?;
    let p2: i32 = parts.next()?.trim().parse().ok()?;

    // Support DD-MM-YYYY / DD/MM/YYYY / DD.MM.YYYY when first token is day and third is 4-digit year.
    let (year, month, day) = if (1..=31).contains(&p0) && p2 >= 1900 {
        (p2, p1, p0 as u32)
    } else {
        (p0, p1, u32::try_from(p2).ok()?)
    };

    if !(1..=12).contains(&month) || !(1..=32).contains(&day) {
        return None;
    }

    Some((year, month, day))
}

/// Converts a Gregorian `(year, month, day)` directly to BS `(year, month, day)` with zero heap allocations.
#[inline]
pub fn ad_ymd_to_bs_ymd(year: i32, month: u32, day: u32) -> Option<(i32, u32, u32)> {
    if (2051..=2095).contains(&year) {
        return Some((year, month, day));
    }

    if (1970..=2050).contains(&year) {
        if let Some(bs_ymd) = CompactDateTable::shared().lookup_ad_to_bs(year, month, day) {
            return Some(bs_ymd);
        }
        // Fallback arithmetic conversion when date_range.json is not present
        let (bs_year, bs_month, bs_day) = if month > 4 || (month == 4 && day >= 14) {
            (year + 57, month - 3, day)
        } else if month <= 3 {
            (year + 56, month + 9, day)
        } else {
            (year + 56, 12, day)
        };
        return Some((bs_year, bs_month, bs_day));
    }

    None
}

/// Converts a Gregorian `NaiveDate` to BS `(year, month, day)` using the compact calendar table.
#[inline]
pub fn ad_to_bs_ymd(ad: NaiveDate) -> Option<(i32, u32, u32)> {
    ad_ymd_to_bs_ymd(ad.year(), ad.month(), ad.day())
}

#[inline]
fn fmt_ymd_owned(year: i32, month: u32, day: u32) -> String {
    let mut s = String::with_capacity(10);
    crate::format_ymd_into(year, month, day, &mut s);
    s
}

/// Parses an AD or BS date string and returns `(ad_yyyy_mm_dd, bs_yyyy_mm_dd)`.
/// Years `>= 2050` are treated as BS and converted BS->AD; years `< 2050` are treated as AD and converted AD->BS.
pub fn normalize_doc_date_pair(raw: &str) -> Option<(String, String)> {
    let (y, m, d) = parse_ymd_parts(raw)?;
    if y >= 2050 {
        let bs_str = fmt_ymd_owned(y, m, d);
        let ad_date = bs_ymd_to_naive_date_fallback(y, m, d)?;
        let ad_str = fmt_ymd_owned(ad_date.year(), ad_date.month(), ad_date.day());
        Some((ad_str, bs_str))
    } else if (1950..2050).contains(&y) {
        let ad_date = NaiveDate::from_ymd_opt(y, m, d)?;
        let ad_str = fmt_ymd_owned(ad_date.year(), ad_date.month(), ad_date.day());
        let (by, bm, bd) = ad_to_bs_ymd(ad_date)?;
        let bs_str = fmt_ymd_owned(by, bm, bd);
        Some((ad_str, bs_str))
    } else {
        None
    }
}

#[inline]
pub fn parse_ymd_parts(raw: &str) -> Option<(i32, u32, u32)> {
    if raw.is_ascii() {
        parse_ymd_parts_from_ascii(raw)
    } else {
        let ascii = normalize_ascii_digits(raw);
        parse_ymd_parts_from_ascii(&ascii)
    }
}

/// Strictly parses a Gregorian `YYYY-MM-DD` (or ISO timestamp prefix) into `NaiveDate`.
#[inline]
pub fn parse_ad_naive_date(raw: &str) -> Option<NaiveDate> {
    let trimmed = raw.trim();
    if trimmed.is_ascii() {
        let bytes = trimmed.as_bytes();
        if bytes.len() >= 10
            && bytes[4] == b'-'
            && bytes[7] == b'-'
            && (bytes.len() == 10 || bytes[10] == b'T' || bytes[10] == b' ')
        {
            let y = parse_ascii_digits_u32(&bytes[0..4])? as i32;
            let m = parse_ascii_digits_u32(&bytes[5..7])?;
            let d = parse_ascii_digits_u32(&bytes[8..10])?;
            return NaiveDate::from_ymd_opt(y, m, d);
        }
        return None;
    }
    let normalized = normalize_ascii_digits(trimmed);
    let date_part = normalized.split(&['T', ' '][..]).next()?;
    let bytes = date_part.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let y = date_part[0..4].parse::<i32>().ok()?;
    let m = date_part[5..7].parse::<u32>().ok()?;
    let d = date_part[8..10].parse::<u32>().ok()?;
    NaiveDate::from_ymd_opt(y, m, d)
}

#[inline]
pub fn ad_date_str_to_bs_ymd(raw: &str) -> Option<(i32, u32, u32)> {
    let (year, month, day) = parse_ymd_parts(raw)?;
    ad_ymd_to_bs_ymd(year, month, day)
}

/// Parses an ISO/AD date string or BS date string (`year >= 2050`, including BS days 29–32 and `/` separators) into a Gregorian `NaiveDate`.
#[inline]
pub fn parse_naive_date_converting_bs_to_ad(raw: &str) -> Option<NaiveDate> {
    if let Some((y, m, d)) = parse_ymd_parts(raw) {
        if y >= 2050 {
            if let Some((ay, am, ad)) = CompactDateTable::shared().lookup_bs_to_ad(y, m, d) {
                if let Some(ad_date) = NaiveDate::from_ymd_opt(ay, am, ad) {
                    return Some(ad_date);
                }
            }
            let approx_year = y - 57;
            return NaiveDate::from_ymd_opt(approx_year, m, d.min(28));
        }
        return NaiveDate::from_ymd_opt(y, m, d);
    }
    parse_ad_naive_date(raw)
}

#[inline]
pub fn bs_ymd_to_ad_date_str(year: i32, month: u32, day: u32) -> Option<String> {
    CompactDateTable::shared()
        .lookup_bs_to_ad(year, month, day)
        .map(|(ay, am, ad)| fmt_ymd_owned(ay, am, ad))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FiscalYearDateRange {
    pub fiscal_year: String,
    pub start_bs: String,
    pub end_bs: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_ad: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_ad: Option<String>,
}

fn bs_ymd_to_naive_date_fallback(year: i32, month: u32, day: u32) -> Option<NaiveDate> {
    for candidate_day in (1..=day.min(32)).rev() {
        if let Some((ay, am, ad)) =
            CompactDateTable::shared().lookup_bs_to_ad(year, month, candidate_day)
        {
            if let Some(d) = NaiveDate::from_ymd_opt(ay, am, ad) {
                return Some(d);
            }
        }
    }
    None
}

/// Computes the exact Nepali BS (and mapped AD) date range for a BS fiscal year
/// starting at `(start_year, start_month, start_day)` (standard Nepali FY = Shrawan 1 = `(4, 1)`).
pub fn compute_bs_fiscal_year_range(
    start_year: i32,
    start_month: u32,
    start_day: u32,
    display: Option<&str>,
) -> FiscalYearDateRange {
    let sm = start_month.clamp(1, 12);
    let sd = start_day.clamp(1, 32);
    let label = display
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| format!("{start_year}/{:02}", (start_year + 1) % 100));

    let start_bs = fmt_ymd_owned(start_year, sm, sd);
    let start_ad_date = bs_ymd_to_naive_date_fallback(start_year, sm, sd);
    let end_ad_date = bs_ymd_to_naive_date_fallback(start_year + 1, sm, sd)
        .and_then(|next_start| next_start.pred_opt());

    let end_bs = end_ad_date
        .and_then(|d| {
            CompactDateTable::shared()
                .lookup_ad_to_bs(d.year(), d.month(), d.day())
                .map(|(by, bm, bd)| fmt_ymd_owned(by, bm, bd))
        })
        .unwrap_or_else(|| {
            if sm == 1 && sd == 1 {
                fmt_ymd_owned(start_year, 12, 30)
            } else {
                let end_month = if sm == 1 { 12 } else { sm - 1 };
                let end_year = if sm == 1 { start_year } else { start_year + 1 };
                fmt_ymd_owned(end_year, end_month, 30)
            }
        });

    FiscalYearDateRange {
        fiscal_year: label,
        start_bs,
        end_bs,
        start_ad: start_ad_date.map(|d| fmt_ymd_owned(d.year(), d.month(), d.day())),
        end_ad: end_ad_date.map(|d| fmt_ymd_owned(d.year(), d.month(), d.day())),
    }
}

fn normalize_bs_and_ad_date(raw: &str) -> Option<(String, Option<NaiveDate>)> {
    let (by, bm, bd) = ad_date_str_to_bs_ymd(raw)?;
    let bs_str = fmt_ymd_owned(by, bm, bd);
    let ad_date = parse_naive_date_converting_bs_to_ad(raw)
        .or_else(|| bs_ymd_to_naive_date_fallback(by, bm, bd));
    Some((bs_str, ad_date))
}

/// Parses a dynamic custom date range from BS (`YYYY-MM-DD`, year >= 2051) or AD (`YYYY-MM-DD`) bounds.
pub fn parse_custom_date_range(
    start_raw: Option<&str>,
    end_raw: Option<&str>,
) -> Option<FiscalYearDateRange> {
    let s_norm = start_raw
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(normalize_bs_and_ad_date);
    let e_norm = end_raw
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(normalize_bs_and_ad_date);

    let (mut start, mut end) = match (s_norm, e_norm) {
        (Some(s), Some(e)) => (s, e),
        (Some(s), None) => (s.clone(), s),
        (None, Some(e)) => (e.clone(), e),
        (None, None) => return None,
    };

    if end.0 < start.0 {
        std::mem::swap(&mut start, &mut end);
    }

    Some(FiscalYearDateRange {
        fiscal_year: format!("{}..{}", start.0, end.0),
        start_bs: start.0,
        end_bs: end.0,
        start_ad: start.1.map(|d| fmt_ymd_owned(d.year(), d.month(), d.day())),
        end_ad: end.1.map(|d| fmt_ymd_owned(d.year(), d.month(), d.day())),
    })
}

#[inline]
pub fn infer_bs_fiscal_year_with_start(
    raw: &str,
    start_month: u32,
    start_day: u32,
) -> Option<String> {
    let (bs_year, bs_month, bs_day) = ad_date_str_to_bs_ymd(raw)?;
    let sm = start_month.clamp(1, 12);
    let sd = start_day.clamp(1, 32);
    let bs_start = if (bs_month, bs_day) >= (sm, sd) {
        bs_year
    } else {
        bs_year - 1
    };
    Some(format!("{bs_start}/{:02}", (bs_start + 1) % 100))
}

#[inline]
pub fn infer_bs_fiscal_year_from_date(
    date: crate::Date,
    start_month: u32,
    start_day: u32,
) -> Option<String> {
    let (bs_year, bs_month, bs_day) = ad_ymd_to_bs_ymd(
        date.date.year,
        date.date.month.max(0) as u32,
        date.date.day.max(0) as u32,
    )?;
    let sm = start_month.clamp(1, 12);
    let sd = start_day.clamp(1, 32);
    let bs_start = if (bs_month, bs_day) >= (sm, sd) {
        bs_year
    } else {
        bs_year - 1
    };
    Some(format!("{bs_start}/{:02}", (bs_start + 1) % 100))
}

#[inline]
pub fn infer_bs_fiscal_year_from_date_str(raw: &str) -> Option<String> {
    infer_bs_fiscal_year_with_start(raw, 4, 1)
}

#[inline]
fn parse_fiscal_year_start_ascii(raw: &str) -> Option<i32> {
    let first = raw.trim().split(&['/', '-'][..]).next()?.trim();
    if first.len() == 4 && first.bytes().all(|b| b.is_ascii_digit()) {
        first.parse::<i32>().ok()
    } else {
        None
    }
}

#[inline]
pub fn parse_fiscal_year_start(raw: &str) -> Option<i32> {
    if raw.is_ascii() {
        parse_fiscal_year_start_ascii(raw)
    } else {
        let ascii = normalize_ascii_digits(raw);
        parse_fiscal_year_start_ascii(&ascii)
    }
}

/// Canonical default BS fiscal year start year (`2083`) used when no `SettingResource`
/// or `BillingRuleResource` specifies an active fiscal year.
pub const DEFAULT_FISCAL_YEAR_START: i32 = 2083;
/// Canonical default BS fiscal year full display string (`"2083/2084"`).
pub const DEFAULT_FISCAL_YEAR_FULL: &str = "2083/2084";
/// Canonical default BS fiscal year short display string (`"2083/84"`).
pub const DEFAULT_FISCAL_YEAR_SHORT: &str = "2083/84";

/// Formats a BS start year into canonical 4-digit `"YYYY/YYYY"` form (e.g. `2083` -> `"2083/2084"`).
#[inline]
pub fn format_bs_fiscal_year_full(start_year: i32) -> String {
    format!("{:04}/{:04}", start_year, start_year + 1)
}

/// Canonicalizes BS fiscal year inputs (`"2083/2084"`, `"2083-84"`, `"२०८३-८४"`, `"2083"`)
/// into `"2083/84"` form. Non-parseable strings are returned trimmed.
pub fn canonical_fiscal_year_short(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(start) = parse_fiscal_year_start(trimmed) {
        format!("{start}/{:02}", (start + 1) % 100)
    } else {
        trimmed.to_string()
    }
}

fn push_fiscal_year_start_aliases(aliases: &mut Vec<String>, start_num: i32) {
    let start = format!("{:04}", start_num);
    let next_year = start_num + 1;
    let expected_short = format!("{:02}", next_year % 100);
    let expected_three = format!("{:03}", next_year % 1000);
    let expected_full = format!("{:04}", next_year);
    if (2000..=2099).contains(&start_num) {
        aliases.push(start.clone());
    }
    aliases.push(format!("{start}/{expected_short}"));
    aliases.push(format!("{start}/{expected_three}"));
    aliases.push(format!("{start}/{expected_full}"));
    aliases.push(format!("{start}-{expected_short}"));
    aliases.push(format!("{start}-{expected_three}"));
    aliases.push(format!("{start}-{expected_full}"));
}

pub fn expand_fiscal_year_aliases(raw: &str) -> Vec<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }

    let ascii = normalize_ascii_digits(trimmed);
    let mut aliases = vec![trimmed.to_lowercase(), ascii.to_lowercase()];
    if let Some((start_str, end_str)) = ascii.split_once(&['/', '-'][..]) {
        let start = start_str.trim();
        let end = end_str.trim();
        if start.len() == 4 && start.chars().all(|c| c.is_ascii_digit()) {
            if let Ok(start_num) = start.parse::<i32>() {
                let next_year = start_num + 1;
                let expected_short = format!("{:02}", next_year % 100);
                let expected_three = format!("{:03}", next_year % 1000);
                let expected_full = format!("{:04}", next_year);
                if end == expected_short || end == expected_three || end == expected_full {
                    push_fiscal_year_start_aliases(&mut aliases, start_num);
                }
            }
        }
    } else if ascii.len() == 4 && ascii.chars().all(|c| c.is_ascii_digit()) {
        if let Ok(start_num) = ascii.parse::<i32>() {
            if (2000..=2099).contains(&start_num) {
                push_fiscal_year_start_aliases(&mut aliases, start_num);
            }
        }
    }

    aliases.sort();
    aliases.dedup();
    aliases
}

pub fn extract_bill_period_start_fiscal_year(inner: &Value) -> Option<String> {
    inner
        .get("periodStart")
        .and_then(Value::as_str)
        .and_then(infer_bs_fiscal_year_from_date_str)
}

pub fn extract_bill_inferred_fiscal_year(inner: &Value) -> Option<String> {
    ["periodStart", "billingDate", "paidAt", "periodEnd"]
        .into_iter()
        .find_map(|key| {
            inner
                .get(key)
                .and_then(Value::as_str)
                .and_then(infer_bs_fiscal_year_from_date_str)
        })
}

#[derive(Debug, Clone)]
pub struct FiscalYearConfig {
    default_fiscal_year: Option<String>,
    default_fy_from_list: bool,
    fallback_fiscal_year: Option<String>,
    billing_rule_fiscal_year: Option<String>,
    /// Start month in Nepali BS calendar (default `4` = Shrawan).
    pub start_month: u32,
    /// Start day in Nepali BS calendar (default `1`).
    pub start_day: u32,
    /// Maps any normalized fiscal year token (UUID, short label, full label) to a canonical group id.
    alias_to_group: FxHashMap<String, usize>,
    /// Maps a canonical group id to its display string and optional chronological order rank.
    group_display: Vec<String>,
    group_rank: Vec<Option<i64>>,
    group_ranges: Vec<Option<FiscalYearDateRange>>,
    /// Maps explicit BS start years from SettingResource to their explicit SettingResource id.
    pub setting_year_to_id: HashMap<i32, String>,
}

impl Default for FiscalYearConfig {
    fn default() -> Self {
        Self {
            default_fiscal_year: None,
            default_fy_from_list: false,
            fallback_fiscal_year: None,
            billing_rule_fiscal_year: None,
            start_month: 4,
            start_day: 1,
            alias_to_group: FxHashMap::default(),
            group_display: Vec::new(),
            group_rank: Vec::new(),
            group_ranges: Vec::new(),
            setting_year_to_id: HashMap::new(),
        }
    }
}

impl FiscalYearConfig {
    pub fn from_settings(settings: &[&narayani_core::DatabaseResource]) -> Self {
        let mut config = Self::default();

        for setting in settings {
            if let Some(inner) = &setting.inner_content {
                config.collect_from_value(inner);
            }
        }

        config
    }

    pub fn with_start_month_day(
        mut self,
        start_month: Option<u32>,
        start_day: Option<u32>,
    ) -> Self {
        if let Some(m) = start_month {
            if (1..=12).contains(&m) {
                self.start_month = m;
            }
        }
        if let Some(d) = start_day {
            if (1..=32).contains(&d) {
                self.start_day = d;
            }
        }
        self
    }

    pub fn apply_billing_rules(&mut self, billing_rules: &[&narayani_core::DatabaseResource]) {
        let mut best: Option<(i32, String)> = None;
        for rule in billing_rules {
            let Some(inner) = rule.inner_content.as_ref() else {
                continue;
            };
            if let Some(status) = inner.get("status").and_then(Value::as_str) {
                if !status.trim().eq_ignore_ascii_case("ACTIVE") {
                    continue;
                }
            }
            let Some(fy_raw) = extract_string_or_int(inner.get("fiscalYear"))
                .or_else(|| extract_string_or_int(inner.get("fiscalYearId")))
            else {
                continue;
            };
            if let Some(start_year) = parse_fiscal_year_start(&fy_raw) {
                self.register_group(&fy_raw, &[fy_raw.as_str()]);
                let should_update = match &best {
                    None => true,
                    Some((best_year, _)) => start_year > *best_year,
                };
                if should_update {
                    best = Some((start_year, fy_raw));
                }
            }
        }

        if let Some((_, best_fy)) = best {
            if self.billing_rule_fiscal_year.is_none() {
                self.billing_rule_fiscal_year = Some(best_fy);
            }
        }
    }

    fn collect_from_value(&mut self, value: &Value) {
        match value {
            Value::Object(map) => {
                if let Some(setting_key) = map.get("key").and_then(Value::as_str).map(str::trim) {
                    match setting_key {
                        "organization-vat"
                        | "billing-sms-phone"
                        | "fiscal-year-selector"
                        | "tqms-sangh-branch-filter" => return,
                        "arrears-list-rules" => {
                            if let Some(monthly_paid) =
                                map.get("monthlyPaid").and_then(Value::as_object)
                            {
                                let enabled = monthly_paid
                                    .get("enabled")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false);
                                if enabled && self.fallback_fiscal_year.is_none() {
                                    if let Some(fy_id) =
                                        extract_string_or_int(monthly_paid.get("fiscalYearId"))
                                            .or_else(|| {
                                                extract_string_or_int(
                                                    monthly_paid.get("fiscalYear"),
                                                )
                                            })
                                    {
                                        self.fallback_fiscal_year = Some(fy_id);
                                    }
                                }
                            }
                            return;
                        }
                        "linked-fee-rules" => {
                            let enabled = map
                                .get("enabled")
                                .and_then(Value::as_bool)
                                .unwrap_or(true);
                            if enabled && self.fallback_fiscal_year.is_none() {
                                if let Some(rules) = map.get("rules").and_then(Value::as_array) {
                                    for rule in rules {
                                        let active = rule
                                            .get("active")
                                            .and_then(Value::as_bool)
                                            .unwrap_or(false);
                                        if active {
                                            if let Some(fy_id) =
                                                extract_string_or_int(rule.get("fiscalYearId"))
                                                    .or_else(|| {
                                                        extract_string_or_int(
                                                            rule.get("fiscalYear"),
                                                        )
                                                    })
                                            {
                                                self.fallback_fiscal_year = Some(fy_id);
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                            return;
                        }
                        _ => {}
                    }
                }

                let billing_obj = map.get("billing").and_then(Value::as_object);
                if let Some(arrears_obj) = billing_obj
                    .and_then(|b| b.get("arrears"))
                    .or_else(|| map.get("arrears"))
                    .and_then(Value::as_object)
                {
                    if let Some(monthly_paid) =
                        arrears_obj.get("monthlyPaid").and_then(Value::as_object)
                    {
                        let enabled = monthly_paid
                            .get("enabled")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        if enabled && self.fallback_fiscal_year.is_none() {
                            if let Some(fy_id) =
                                extract_string_or_int(monthly_paid.get("fiscalYearId")).or_else(
                                    || extract_string_or_int(monthly_paid.get("fiscalYear")),
                                )
                            {
                                self.fallback_fiscal_year = Some(fy_id);
                            }
                        }
                    }
                }

                if let Some(linked_obj) = billing_obj
                    .and_then(|b| b.get("linkedFeeRules"))
                    .or_else(|| map.get("linkedFeeRules"))
                    .and_then(Value::as_object)
                {
                    let enabled = linked_obj
                        .get("enabled")
                        .and_then(Value::as_bool)
                        .unwrap_or(true);
                    if enabled && self.fallback_fiscal_year.is_none() {
                        if let Some(rules) = linked_obj.get("rules").and_then(Value::as_array) {
                            for rule in rules {
                                let active = rule
                                    .get("active")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false);
                                if active {
                                    if let Some(fy_id) =
                                        extract_string_or_int(rule.get("fiscalYearId")).or_else(
                                            || extract_string_or_int(rule.get("fiscalYear")),
                                        )
                                    {
                                        self.fallback_fiscal_year = Some(fy_id);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }

                if let Some(fy_obj) = map.get("fiscalYear").and_then(Value::as_object) {
                    if let Some(m) = fy_obj
                        .get("startMonth")
                        .or_else(|| fy_obj.get("start_month"))
                        .and_then(|v| v.as_u64())
                        .and_then(|m| u32::try_from(m).ok())
                    {
                        if (1..=12).contains(&m) {
                            self.start_month = m;
                        }
                    }
                    if let Some(d) = fy_obj
                        .get("startDay")
                        .or_else(|| fy_obj.get("start_day"))
                        .and_then(|v| v.as_u64())
                        .and_then(|d| u32::try_from(d).ok())
                    {
                        if (1..=32).contains(&d) {
                            self.start_day = d;
                        }
                    }
                    if let Some(active_fys) =
                        fy_obj.get("activeFiscalYears").and_then(Value::as_array)
                    {
                        let mut best_active: Option<(i32, String)> = None;
                        for item in active_fys {
                            if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty())
                            {
                                if let Some(y) = parse_fiscal_year_start(s) {
                                    self.register_group(s, &[s]);
                                    if best_active.as_ref().is_none_or(|(by, _)| y > *by) {
                                        best_active = Some((y, s.to_string()));
                                    }
                                }
                            } else if item.is_object() {
                                self.collect_from_value(item);
                            }
                        }
                        if self.default_fiscal_year.is_none() {
                            if let Some((_, s)) = best_active {
                                self.default_fiscal_year = Some(s);
                            }
                        }
                    }
                    for key in [
                        "selectedFiscalYear",
                        "currentFiscalYear",
                        "currentFiscalYearId",
                        "activeFiscalYear",
                        "active",
                    ] {
                        if let Some(val) = fy_obj.get(key).and_then(Value::as_str).map(str::trim) {
                            if !val.is_empty() {
                                if parse_fiscal_year_start(val).is_some() {
                                    self.register_group(val, &[val]);
                                }
                                if self.default_fiscal_year.is_none() {
                                    self.default_fiscal_year = Some(val.to_string());
                                }
                            }
                        }
                    }
                    if self.default_fiscal_year.is_none() {
                        if let Some(ba) = fy_obj.get("billingAccess").and_then(Value::as_object) {
                            let prev_y = ba
                                .get("previousYear")
                                .and_then(|v| v.get("fiscalYear"))
                                .and_then(Value::as_str)
                                .and_then(|s| parse_fiscal_year_start(s.trim()));
                            let next_y = ba
                                .get("nextYear")
                                .and_then(|v| v.get("fiscalYear"))
                                .and_then(Value::as_str)
                                .and_then(|s| parse_fiscal_year_start(s.trim()));
                            let inferred = match (prev_y, next_y) {
                                (Some(py), _) => Some(py + 1),
                                (None, Some(ny)) => Some(ny - 1),
                                (None, None) => None,
                            };
                            if let Some(y) = inferred {
                                let full = format_bs_fiscal_year_full(y);
                                self.register_group(&full, &[&full]);
                                self.default_fiscal_year = Some(full);
                            }
                        }
                    }
                    for (sub_k, sub_v) in fy_obj {
                        if sub_k != "activeFiscalYears"
                            && sub_k != "selector"
                            && sub_k != "billingAccess"
                            && (sub_v.is_object() || sub_v.is_array())
                        {
                            self.collect_from_value(sub_v);
                        }
                    }
                }

                for key in ["currentFiscalYear", "currentFiscalYearId", "activeFiscalYear"] {
                    if let Some(val) = map.get(key).and_then(Value::as_str).map(str::trim) {
                        if !val.is_empty() && self.default_fiscal_year.is_none() {
                            self.default_fiscal_year = Some(val.to_string());
                        }
                    }
                }

                let is_rule_like = map.contains_key("linkedFeeHeadId")
                    || map.contains_key("sourceFeeHeadId")
                    || map.contains_key("billingRuleId")
                    || map.contains_key("feeHead")
                    || map
                        .get("resourceType")
                        .and_then(Value::as_str)
                        .is_some_and(|t| t.eq_ignore_ascii_case("BILLING_RULE"));

                let id_str = extract_string_or_int(map.get("id"))
                    .or_else(|| extract_string_or_int(map.get("fiscalYearId")));
                let mut label_str = extract_string_or_int(map.get("name"))
                    .or_else(|| extract_string_or_int(map.get("code")))
                    .or_else(|| extract_string_or_int(map.get("label")))
                    .or_else(|| extract_string_or_int(map.get("title")))
                    .or_else(|| extract_string_or_int(map.get("fiscalYear")))
                    .or_else(|| extract_string_or_int(map.get("year")));
                let start_inferred = map
                    .get("startDate")
                    .or_else(|| map.get("start_date"))
                    .or_else(|| map.get("from"))
                    .and_then(Value::as_str)
                    .and_then(infer_bs_fiscal_year_from_date_str);

                if label_str
                    .as_deref()
                    .is_none_or(|l| parse_fiscal_year_start(l).is_none())
                {
                    if let Some(inferred) = start_inferred {
                        label_str = Some(inferred);
                    }
                }

                let is_fy_object = !is_rule_like
                    && (label_str
                        .as_deref()
                        .is_some_and(|l| parse_fiscal_year_start(l).is_some())
                        || map
                            .get("type")
                            .and_then(Value::as_str)
                            .is_some_and(|t| t.eq_ignore_ascii_case("FISCAL_YEAR"))
                        || (id_str.is_some()
                            && (map.contains_key("startDate")
                                || map.contains_key("start_date")
                                || map.contains_key("endDate")
                                || map.contains_key("end_date"))));

                if is_fy_object {
                    if let (Some(id), Some(y)) = (
                        id_str.as_ref(),
                        label_str.as_deref().and_then(parse_fiscal_year_start),
                    ) {
                        self.setting_year_to_id.entry(y).or_insert_with(|| id.clone());
                    }

                    let mut tokens: Vec<&str> = Vec::with_capacity(2);
                    if let Some(ref id) = id_str {
                        tokens.push(id.as_str());
                    }
                    if let Some(ref label) = label_str {
                        tokens.push(label.as_str());
                    }
                    if let Some(display_val) = label_str.as_deref().or(id_str.as_deref()) {
                        let explicit_is_current =
                            map.get("isCurrent").and_then(Value::as_bool) == Some(true);
                        let is_active_or_status =
                            map.get("isActive").and_then(Value::as_bool) == Some(true)
                                || map
                                    .get("status")
                                    .and_then(Value::as_str)
                                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("ACTIVE"));
                        let allow_as_default = explicit_is_current
                            || (is_active_or_status
                                && parse_fiscal_year_start(display_val)
                                    .is_none_or(|y| y >= DEFAULT_FISCAL_YEAR_START));

                        let is_higher_year = parse_fiscal_year_start(display_val)
                            .zip(
                                self.default_fiscal_year
                                    .as_deref()
                                    .and_then(parse_fiscal_year_start),
                            )
                            .is_some_and(|(cand, cur)| cand > cur);
                        if allow_as_default
                            && (self.default_fiscal_year.is_none()
                                || (self.default_fy_from_list && is_higher_year))
                        {
                            self.default_fiscal_year = Some(display_val.to_string());
                            self.default_fy_from_list = true;
                        }

                        let gid = self.register_group(display_val, &tokens);
                        let start_raw = map
                            .get("startDate")
                            .or_else(|| map.get("start_date"))
                            .or_else(|| map.get("from"))
                            .and_then(Value::as_str);
                        let end_raw = map
                            .get("endDate")
                            .or_else(|| map.get("end_date"))
                            .or_else(|| map.get("to"))
                            .and_then(Value::as_str);
                        if start_raw.is_some() || end_raw.is_some() {
                            if let Some(mut range) = parse_custom_date_range(start_raw, end_raw) {
                                range.fiscal_year = display_val.to_string();
                                if let Some(slot) = self.group_ranges.get_mut(gid) {
                                    *slot = Some(range);
                                }
                            }
                        }
                    }
                }

                for (k, v) in map {
                    if matches!(
                        k.as_str(),
                        "billing"
                            | "receipts"
                            | "insurance"
                            | "integrations"
                            | "notifications"
                            | "vehicleManagement"
                            | "billingAccess"
                            | "arrears"
                            | "linkedFeeRules"
                            | "vat"
                            | "smsSettings"
                            | "displacedTagging"
                            | "receiptCancelWindow"
                            | "insuranceEligibility"
                            | "selector"
                    ) || (k == "fiscalYear" && v.is_object())
                    {
                        continue;
                    }
                    if k == "fiscalYears" || k == "fiscal_years" || v.is_array() || v.is_object() {
                        self.collect_from_value(v);
                    }
                }
            }
            Value::Array(arr) => {
                for item in arr {
                    self.collect_from_value(item);
                }
            }
            _ => {}
        }
    }

    pub fn register_group(&mut self, display: &str, tokens: &[impl AsRef<str>]) -> usize {
        let mut all_aliases = Vec::new();
        for token in tokens {
            all_aliases.extend(expand_fiscal_year_aliases(token.as_ref()));
        }

        let mut matching_groups: Vec<usize> = all_aliases
            .iter()
            .filter_map(|a| self.alias_to_group.get(a).copied())
            .collect();
        matching_groups.sort_unstable();
        matching_groups.dedup();

        let parsed_rank = tokens
            .iter()
            .find_map(|t| parse_fiscal_year_start(t.as_ref()));

        let group_id = if matching_groups.is_empty() {
            let gid = self.group_display.len();
            let rank = parsed_rank.map(|y| y as i64);
            self.group_display.push(display.to_string());
            self.group_rank.push(rank);
            self.group_ranges.push(None);
            gid
        } else {
            let primary_gid = matching_groups[0];

            if matching_groups.len() > 1 {
                for mapped_gid in self.alias_to_group.values_mut() {
                    if matching_groups[1..].contains(mapped_gid) {
                        *mapped_gid = primary_gid;
                    }
                }
                for &sec_gid in &matching_groups[1..] {
                    if self.group_rank[primary_gid].is_none() {
                        self.group_rank[primary_gid] = self.group_rank[sec_gid];
                    }
                    if self.group_ranges.get(primary_gid).and_then(|r| r.as_ref()).is_none() {
                        if let Some(sec_range) = self.group_ranges.get(sec_gid).and_then(|r| r.clone()) {
                            self.group_ranges[primary_gid] = Some(sec_range);
                        }
                    }
                    if parse_fiscal_year_start(&self.group_display[primary_gid]).is_none()
                        && parse_fiscal_year_start(&self.group_display[sec_gid]).is_some()
                    {
                        self.group_display[primary_gid] = self.group_display[sec_gid].clone();
                    }
                }
            }

            if self.group_rank[primary_gid].is_none() {
                if let Some(y) = parsed_rank {
                    self.group_rank[primary_gid] = Some(y as i64);
                }
            }
            if parse_fiscal_year_start(&self.group_display[primary_gid]).is_none()
                && parse_fiscal_year_start(display).is_some()
            {
                self.group_display[primary_gid] = display.to_string();
            }

            primary_gid
        };

        for alias in all_aliases {
            self.alias_to_group.insert(alias, group_id);
        }
        group_id
    }

    fn lookup_group_id(&self, trimmed: &str) -> Option<usize> {
        if trimmed.is_empty() {
            return None;
        }
        if let Some(&gid) = self.alias_to_group.get(trimmed) {
            return Some(gid);
        }
        if trimmed.is_ascii() && trimmed.bytes().any(|b| b.is_ascii_uppercase()) {
            if trimmed.len() <= 64 {
                let mut buf = [0u8; 64];
                for (i, &b) in trimmed.as_bytes().iter().enumerate() {
                    buf[i] = b.to_ascii_lowercase();
                }
                // SAFETY: all bytes are ASCII.
                let lower = unsafe { std::str::from_utf8_unchecked(&buf[..trimmed.len()]) };
                if let Some(&gid) = self.alias_to_group.get(lower) {
                    return Some(gid);
                }
            } else {
                let lower = trimmed.to_ascii_lowercase();
                if let Some(&gid) = self.alias_to_group.get(&lower) {
                    return Some(gid);
                }
            }
        }
        if let Some(start) = parse_fiscal_year_start(trimmed) {
            if (1000..=9999).contains(&start) {
                let next = (start + 1) % 100;
                let s = start as u32;
                let n = next as u32;
                let buf = [
                    b'0' + (s / 1000) as u8,
                    b'0' + ((s / 100) % 10) as u8,
                    b'0' + ((s / 10) % 10) as u8,
                    b'0' + (s % 10) as u8,
                    b'/',
                    b'0' + (n / 10) as u8,
                    b'0' + (n % 10) as u8,
                ];
                if let Ok(short) = std::str::from_utf8(&buf) {
                    if let Some(&gid) = self.alias_to_group.get(short) {
                        return Some(gid);
                    }
                }
            }
        }
        expand_fiscal_year_aliases(trimmed)
            .iter()
            .find_map(|a| self.alias_to_group.get(a).copied())
    }

    pub fn has_ranked_group(&self, raw: &str) -> bool {
        self.lookup_group_id(raw.trim())
            .is_some_and(|gid| self.group_rank.get(gid).copied().flatten().is_some())
    }

    pub fn lookup_group_and_rank(&self, raw: &str) -> (Option<usize>, Option<i64>) {
        let trimmed = raw.trim();
        let gid = self.lookup_group_id(trimmed);
        let rank = gid
            .and_then(|g| self.group_rank.get(g).copied().flatten())
            .or_else(|| parse_fiscal_year_start(trimmed).map(|y| y as i64));
        (gid, rank)
    }

    pub fn canonicalize(&mut self, raw: &str) -> (usize, Option<i64>) {
        let trimmed = raw.trim();
        if let Some(gid) = self.lookup_group_id(trimmed) {
            return (gid, self.group_rank[gid]);
        }

        let aliases = expand_fiscal_year_aliases(trimmed);
        let gid = self.group_display.len();
        let rank = parse_fiscal_year_start(trimmed).map(|y| y as i64);
        self.group_display.push(trimmed.to_string());
        self.group_rank.push(rank);
        self.group_ranges.push(None);
        for alias in aliases {
            self.alias_to_group.insert(alias, gid);
        }
        (gid, rank)
    }

    pub fn display_for(&self, raw: &str) -> String {
        let trimmed = raw.trim();
        if let Some(gid) = self.lookup_group_id(trimmed) {
            if let Some(label) = self.group_display.get(gid) {
                return label.clone();
            }
        }
        trimmed.to_string()
    }

    pub fn default_fiscal_year(&self) -> Option<&str> {
        self.default_fiscal_year.as_deref()
    }

    pub fn default_or_fallback(&self) -> String {
        self.resolve_target_fiscal_year(None)
    }

    pub fn resolve_fiscal_year_range(&self, fy_label: &str) -> Option<FiscalYearDateRange> {
        let trimmed = fy_label.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some(gid) = self.lookup_group_id(trimmed) {
            if let Some(Some(range)) = self.group_ranges.get(gid) {
                return Some(range.clone());
            }
        }
        let start_year = parse_fiscal_year_start(trimmed)?;
        Some(compute_bs_fiscal_year_range(
            start_year,
            self.start_month,
            self.start_day,
            Some(trimmed),
        ))
    }

    pub fn infer_fiscal_year_from_date_str(&self, raw: &str) -> Option<String> {
        if self.group_ranges.iter().any(Option::is_some) {
            if let Some((by, bm, bd)) = ad_date_str_to_bs_ymd(raw) {
                let mut stack = [0u8; 10];
                let bs_str = crate::format_ymd_str(by, bm, bd, &mut stack);
                for (gid, range_opt) in self.group_ranges.iter().enumerate() {
                    if let Some(range) = range_opt {
                        if bs_str >= range.start_bs.as_str() && bs_str <= range.end_bs.as_str() {
                            if let Some(label) = self.group_display.get(gid) {
                                return Some(label.clone());
                            }
                        }
                    }
                }
            }
        }
        infer_bs_fiscal_year_with_start(raw, self.start_month, self.start_day)
    }

    pub fn resolve_target_fiscal_year(&self, requested: Option<&str>) -> String {
        let today = chrono::Local::now().date_naive();
        let date = crate::Date::from(crate::DateParams {
            year: today.year(),
            month: today.month() as i32,
            day: today.day() as i32,
        });
        self.resolve_target_fiscal_year_for_date(requested, date)
    }

    pub fn resolve_target_fiscal_year_for_date(
        &self,
        requested: Option<&str>,
        current_date: crate::Date,
    ) -> String {
        if let Some(req) = requested.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(gid) = self.lookup_group_id(req) {
                if let Some(label) = self.group_display.get(gid) {
                    if parse_fiscal_year_start(req).is_some() {
                        return req.to_string();
                    }
                    return label.clone();
                }
            }
            return req.to_string();
        }

        if let Some(def) = self.default_fiscal_year.as_ref() {
            if let Some(gid) = self.lookup_group_id(def.trim()) {
                if let Some(label) = self.group_display.get(gid) {
                    return label.clone();
                }
            }
            return def.clone();
        }

        if let Some(fb) = self.fallback_fiscal_year.as_ref() {
            if self.has_ranked_group(fb) || parse_fiscal_year_start(fb).is_some() {
                if let Some(gid) = self.lookup_group_id(fb.trim()) {
                    if let Some(label) = self.group_display.get(gid) {
                        return label.clone();
                    }
                }
                return fb.clone();
            }
            if let Some(rule_fy) = self.billing_rule_fiscal_year.as_ref() {
                if let Some(gid) = self.lookup_group_id(rule_fy.trim()) {
                    if let Some(label) = self.group_display.get(gid) {
                        return label.clone();
                    }
                }
                return rule_fy.clone();
            }
            return fb.clone();
        }

        if let Some(rule_fy) = self.billing_rule_fiscal_year.as_ref() {
            if let Some(gid) = self.lookup_group_id(rule_fy.trim()) {
                if let Some(label) = self.group_display.get(gid) {
                    return label.clone();
                }
            }
            return rule_fy.clone();
        }

        infer_bs_fiscal_year_from_date(current_date, self.start_month, self.start_day)
            .and_then(|short| {
                parse_fiscal_year_start(&short)
                    .map(|y| format_bs_fiscal_year_full(y.max(DEFAULT_FISCAL_YEAR_START)))
            })
            .unwrap_or_else(|| DEFAULT_FISCAL_YEAR_FULL.to_string())
    }
}

#[inline]
fn extract_str_or_int_cow<'a>(v: Option<&'a Value>) -> Option<std::borrow::Cow<'a, str>> {
    match v? {
        Value::String(s) => {
            let t = s.trim();
            (!t.is_empty()).then_some(std::borrow::Cow::Borrowed(t))
        }
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(std::borrow::Cow::Owned(i.to_string()))
            } else {
                n.as_u64().map(|u| std::borrow::Cow::Owned(u.to_string()))
            }
        }
        _ => None,
    }
}

pub fn resolve_bill_fiscal_year(
    inner: &Value,
    fy_config: &mut FiscalYearConfig,
) -> Option<String> {
    let infer_with_config = |inner: &Value, cfg: &FiscalYearConfig| -> Option<String> {
        ["periodStart", "billingDate", "paidAt", "periodEnd"]
            .into_iter()
            .find_map(|key| {
                inner
                    .get(key)
                    .and_then(Value::as_str)
                    .and_then(|s| cfg.infer_fiscal_year_from_date_str(s))
            })
    };

    let bill_fy_id = extract_str_or_int_cow(inner.get("fiscalYearId"));
    let bill_fy_label = extract_str_or_int_cow(inner.get("fiscalYear"));
    let fy_label_start = bill_fy_label
        .as_deref()
        .and_then(parse_fiscal_year_start);
    let fy_id_start = bill_fy_id.as_deref().and_then(parse_fiscal_year_start);

    if let (Some(fy_id), Some(fy_label)) = (bill_fy_id.as_deref(), bill_fy_label.as_deref()) {
        if !fy_id.eq_ignore_ascii_case(fy_label) {
            let distinct_explicit_years = matches!(
                (fy_id_start, fy_label_start),
                (Some(y1), Some(y2)) if y1 != y2
            );
            if !distinct_explicit_years {
                if let Some(y) = fy_label_start {
                    let conflicting_setting = fy_config
                        .setting_year_to_id
                        .get(&y)
                        .is_some_and(|sid| !sid.eq_ignore_ascii_case(fy_id));
                    if !conflicting_setting {
                        let already_same_group = matches!(
                            (
                                fy_config.lookup_group_id(fy_id),
                                fy_config.lookup_group_id(fy_label),
                            ),
                            (Some(g1), Some(g2)) if g1 == g2
                        );
                        if !already_same_group {
                            fy_config.register_group(fy_label, &[fy_id, fy_label]);
                        }
                    }
                }
            }
        }
    }

    let (bill_fy_raw, raw_start) = match (bill_fy_label, bill_fy_id) {
        (Some(l), _) => (Some(l), fy_label_start),
        (None, Some(i)) => (Some(i), fy_id_start),
        (None, None) => (None, None),
    };

    if let Some(fy) = bill_fy_raw {
        if raw_start.is_some() {
            if !fy_config.has_ranked_group(fy.as_ref()) {
                fy_config.register_group(fy.as_ref(), &[fy.as_ref()]);
            }
            return Some(fy.into_owned());
        }

        if let Some(period_fy) = inner
            .get("periodStart")
            .and_then(Value::as_str)
            .and_then(|s| fy_config.infer_fiscal_year_from_date_str(s))
        {
            let conflicting_setting = parse_fiscal_year_start(&period_fy).is_some_and(|y| {
                fy_config
                    .setting_year_to_id
                    .get(&y)
                    .is_some_and(|sid| !sid.eq_ignore_ascii_case(fy.as_ref()))
            });
            if !conflicting_setting {
                fy_config.register_group(&period_fy, &[fy.as_ref(), period_fy.as_str()]);
            } else {
                fy_config.register_group(&period_fy, &[period_fy.as_str()]);
            }
            return Some(period_fy);
        }

        if !fy_config.has_ranked_group(fy.as_ref()) {
            if let Some(inferred_fy) = infer_with_config(inner, fy_config) {
                let conflicting_setting = parse_fiscal_year_start(&inferred_fy).is_some_and(|y| {
                    fy_config
                        .setting_year_to_id
                        .get(&y)
                        .is_some_and(|sid| !sid.eq_ignore_ascii_case(fy.as_ref()))
                });
                if !conflicting_setting {
                    fy_config.register_group(&inferred_fy, &[fy.as_ref(), inferred_fy.as_str()]);
                }
            }
        }

        return Some(fy.into_owned());
    }

    if let Some(period_fy) = inner
        .get("periodStart")
        .and_then(Value::as_str)
        .and_then(|s| fy_config.infer_fiscal_year_from_date_str(s))
    {
        fy_config.register_group(&period_fy, &[period_fy.as_str()]);
        return Some(period_fy);
    }

    if let Some(inferred_fy) = infer_with_config(inner, fy_config) {
        fy_config.register_group(&inferred_fy, &[inferred_fy.as_str()]);
        return Some(inferred_fy);
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compute_bs_fiscal_year_range_and_custom_ranges() {
        let fy_2082 = compute_bs_fiscal_year_range(2082, 4, 1, Some("2082/83"));
        assert_eq!(fy_2082.fiscal_year, "2082/83");
        assert_eq!(fy_2082.start_bs, "2082-04-01");
        assert_eq!(fy_2082.start_ad.as_deref(), Some("2025-07-17"));
        assert!(fy_2082.end_bs.starts_with("2083-03-"));
        assert!(fy_2082.end_ad.is_some());

        let fy_2083 = compute_bs_fiscal_year_range(2083, 4, 1, Some("2083/84"));
        assert_eq!(fy_2083.start_bs, "2083-04-01");
        assert_eq!(fy_2083.start_ad.as_deref(), Some("2026-07-17"));
        assert!(fy_2083.end_bs.starts_with("2084-03-"));

        let custom = parse_custom_date_range(Some("2083-04-01"), Some("2083-08-15")).unwrap();
        assert_eq!(custom.start_bs, "2083-04-01");
        assert_eq!(custom.end_bs, "2083-08-15");
        assert!(custom.start_ad.is_some());
        assert!(custom.end_ad.is_some());

        let cfg = FiscalYearConfig::default().with_start_month_day(Some(1), Some(1));
        let baisakh_start = cfg.resolve_fiscal_year_range("2083/84").unwrap();
        assert_eq!(baisakh_start.start_bs, "2083-01-01");
        assert!(baisakh_start.end_bs.starts_with("2083-12-"));

        let dyn_target = FiscalYearConfig::default().resolve_target_fiscal_year_for_date(
            None,
            crate::DateParams::from("2027-08-01").into(),
        );
        assert_eq!(dyn_target, "2084/2085");
    }

    #[test]
    fn test_parse_naive_date_converting_bs_to_ad_handles_days_29_to_32_and_slashes() {
        let bs_32 = parse_naive_date_converting_bs_to_ad("2082-02-32");
        assert!(bs_32.is_some(), "BS day 32 must parse instead of returning None");

        let bs_slash = parse_naive_date_converting_bs_to_ad("2082/03/31");
        assert!(bs_slash.is_some(), "BS slash separator date must parse");

        let bs_iso = parse_naive_date_converting_bs_to_ad("2082-04-32T10:15:00Z");
        assert!(bs_iso.is_some(), "BS day 32 with ISO time must parse");

        let ad_ok = parse_naive_date_converting_bs_to_ad("2026-02-28");
        assert_eq!(ad_ok, NaiveDate::from_ymd_opt(2026, 2, 28));
        assert_eq!(parse_naive_date_converting_bs_to_ad("2026-02-30"), None);
    }

    #[test]
    fn test_dense_date_table_april_fallback_and_fast_parsers() {
        let tbl = CompactDateTable::shared();
        if tbl.ad_len() > 0 {
            assert!(tbl.lookup_ad_to_bs(2026, 7, 17).is_some());
        }
        // Empty mapper fallback: April 1..13 must map to Chaitra (month 12), never month 13
        let empty_tbl = CompactDateTable::from_mapper(&crate::DateMapper::empty());
        assert_eq!(empty_tbl.ad_len(), 0);
        assert_eq!(empty_tbl.lookup_ad_to_bs(2026, 4, 10), None);
        if let Some((_, m, _)) = ad_date_str_to_bs_ymd("2026-04-10") {
            assert!((1..=12).contains(&m), "BS month must stay in 1..=12, got {m}");
        }

        // Fast ASCII vs Unicode digit parsing
        assert_eq!(
            parse_ad_naive_date("2026-10-28T11:45:00+05:45"),
            NaiveDate::from_ymd_opt(2026, 10, 28)
        );
        assert_eq!(
            parse_ad_naive_date("२०२६-१०-२८"),
            NaiveDate::from_ymd_opt(2026, 10, 28)
        );
        assert_eq!(parse_ad_naive_date("invalid"), None);

        // Cached group short-circuit in resolve_bill_fiscal_year
        let mut cfg = FiscalYearConfig::default();
        let bill = serde_json::json!({
            "fiscalYearId": "12",
            "fiscalYear": "2083/84",
            "billingDate": "2026-10-28"
        });
        assert_eq!(resolve_bill_fiscal_year(&bill, &mut cfg).as_deref(), Some("2083/84"));
        assert!(cfg.has_ranked_group("2083/84"));
        assert_eq!(resolve_bill_fiscal_year(&bill, &mut cfg).as_deref(), Some("2083/84"));
    }

    #[test]
    fn perf_narayani_date_hot_paths() {
        let mut cfg = FiscalYearConfig::default();
        let bill = serde_json::json!({
            "fiscalYearId": "12",
            "fiscalYear": "2083/84",
            "billingDate": "2026-10-28"
        });
        let iters = 20_000usize;
        let t0 = std::time::Instant::now();
        let mut sink = 0i64;
        for i in 0..iters {
            let ds = if i & 1 == 0 { "2026-10-28" } else { "2025-07-17" };
            if let Some(d) = parse_ad_naive_date(ds) {
                sink = sink.wrapping_add(d.year() as i64);
            }
            if let Some((by, bm, bd)) = ad_date_str_to_bs_ymd(ds) {
                sink = sink.wrapping_add(by as i64 + bm as i64 + bd as i64);
            }
            if let Some(fy) = resolve_bill_fiscal_year(&bill, &mut cfg) {
                sink = sink.wrapping_add(fy.len() as i64);
            }
        }
        let elapsed = t0.elapsed();
        assert!(std::hint::black_box(sink) != 0);
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
        let ops_per_sec = iters as f64 / elapsed.as_secs_f64().max(1e-9);
        println!(
            "[PERF][narayani-date] parse_lookup_resolve iters={iters} total_ms={total_ms:.2} avg_us={avg_us:.3} ops_per_sec={ops_per_sec:.1}"
        );
    }

    #[test]
    fn test_default_fiscal_year_2083_2084_floor_and_settings_keys() {
        // Pre-Shrawan-2083 wall-clock dates must fall back to DEFAULT_FISCAL_YEAR_FULL ("2083/2084"),
        // never "2082/2083", when no SettingResource or BillingRuleResource configures a fiscal year.
        let unconfigured = FiscalYearConfig::default();
        assert_eq!(
            unconfigured.resolve_target_fiscal_year_for_date(
                None,
                crate::DateParams::from("2026-04-19").into(),
            ),
            DEFAULT_FISCAL_YEAR_FULL
        );
        assert_eq!(
            unconfigured.resolve_target_fiscal_year_for_date(
                None,
                crate::DateParams::from("2027-08-01").into(),
            ),
            "2084/2085"
        );

        // Explicit currentFiscalYear / active inside fiscalYear object must populate default_fiscal_year.
        let setting_cur = narayani_core::DatabaseResource {
            id: Some(1),
            resource_name: Some(narayani_core::ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "fiscalYear": { "currentFiscalYear": "2084/85" }
            })),
            external_content: None,
            sangh_branch: None,
        };
        let cfg_cur = FiscalYearConfig::from_settings(&[&setting_cur]);
        assert_eq!(cfg_cur.default_fiscal_year(), Some("2084/85"));
        assert_eq!(
            cfg_cur.resolve_target_fiscal_year_for_date(
                None,
                crate::DateParams::from("2026-10-01").into(),
            ),
            "2084/85"
        );

        let setting_active = narayani_core::DatabaseResource {
            id: Some(2),
            resource_name: Some(narayani_core::ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "fiscalYear": { "active": "2082/2083" }
            })),
            external_content: None,
            sangh_branch: None,
        };
        let cfg_active = FiscalYearConfig::from_settings(&[&setting_active]);
        assert_eq!(cfg_active.default_fiscal_year(), Some("2082/2083"));
        assert_eq!(cfg_active.default_or_fallback(), "2082/2083");

        // Structured billingAccess + legacy 2082/83 fiscal-year-management row preserves UUID group resolution
        // while keeping default_or_fallback at 2083/2084.
        let structured_ba = narayani_core::DatabaseResource {
            id: Some(1),
            resource_name: Some(narayani_core::ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "schemaVersion": 1,
                "fiscalYear": {
                    "billingAccess": {
                        "previousYear": { "fiscalYear": "2082/83", "status": "OPEN" },
                        "nextYear": { "fiscalYear": "2084/85", "status": "CLOSED" }
                    }
                }
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        };
        let legacy_mgmt = narayani_core::DatabaseResource {
            id: Some(2),
            resource_name: Some(narayani_core::ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "key": "fiscal-year-management",
                "fiscalYears": [
                    { "id": "15f21721-50e8-41af-9596-9d8cdb8d6a16", "code": "2082/83", "name": "2082/83", "status": "ACTIVE" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let cfg_combo = FiscalYearConfig::from_settings(&[&legacy_mgmt, &structured_ba]);
        assert_eq!(cfg_combo.default_or_fallback(), "2083/2084");
        assert_eq!(cfg_combo.display_for("15f21721-50e8-41af-9596-9d8cdb8d6a16"), "2082/83");
    }

    #[test]
    fn test_multiple_is_current_fiscal_years_pick_latest_start_year() {
        let setting = narayani_core::DatabaseResource {
            id: Some(2),
            resource_name: Some(narayani_core::ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "key": "fiscal-year-management",
                "fiscalYears": [
                    { "id": "fy-81", "code": "2081/82", "name": "2081/82", "isCurrent": false, "status": "INACTIVE" },
                    { "id": "fy-82", "code": "2082/83", "name": "2082/83", "isCurrent": true, "status": "ACTIVE" },
                    { "id": "fy-84", "code": "2084/85", "name": "2084/85", "isCurrent": false, "status": "INACTIVE" },
                    { "id": "fy-83", "code": "2083/84", "name": "2083/84", "isCurrent": true, "status": "ACTIVE" }
                ]
            })),
            external_content: None,
            sangh_branch: Some("lodbod-sthaniya".into()),
        };
        let cfg = FiscalYearConfig::from_settings(&[&setting]);
        assert_eq!(cfg.default_or_fallback(), "2083/84");
    }
}
