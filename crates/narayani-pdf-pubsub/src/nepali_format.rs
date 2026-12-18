use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, TimeZone, Utc};
use narayani_date::{ad_date_str_to_bs_ymd, CompactDateTable};

/// Nepal Standard Time (`Asia/Kathmandu`, `UTC+05:45`).
pub fn kathmandu_offset() -> FixedOffset {
    FixedOffset::east_opt(5 * 3600 + 45 * 60).expect("valid +05:45 offset")
}

/// Convert ASCII digits `0-9` to Nepali Devanagari digits `०-९`.
pub fn to_nepali_digits(input: &str) -> String {
    input
        .chars()
        .map(|ch| match ch {
            '0'..='9' => char::from_u32(0x0966 + (ch as u32 - '0' as u32)).unwrap_or(ch),
            _ => ch,
        })
        .collect()
}

fn format_nepali_currency_with_sep(amount: f64, sep: char) -> String {
    let is_neg = amount < -0.004;
    let abs = if amount.is_finite() { amount.abs() } else { 0.0 };
    let total_paisa = (abs * 100.0).round() as u64;
    let rupees = total_paisa / 100;
    let paisa = total_paisa % 100;

    let int_str = rupees.to_string();
    let grouped = if int_str.len() <= 3 {
        int_str
    } else {
        let split = int_str.len() - 3;
        let (head, tail) = int_str.split_at(split);
        let head_bytes = head.as_bytes();
        let mut parts = Vec::new();
        let mut end = head_bytes.len();
        while end > 0 {
            let start = end.saturating_sub(2);
            parts.push(&head[start..end]);
            end = start;
        }
        parts.reverse();
        format!("{},{}", parts.join(","), tail)
    };

    let ascii = format!(
        "{}{}{sep}{:02}",
        if is_neg { "-" } else { "" },
        grouped,
        paisa
    );
    to_nepali_digits(&ascii)
}

/// Format numeric amount using Indian digit grouping (`1,23,456.00`), 2 decimal places,
/// Nepali digits, and no currency symbol prefix.
pub fn format_nepali_currency(amount: f64) -> String {
    format_nepali_currency_with_sep(amount, '.')
}

/// Format numeric amount using Indian digit grouping (`१,२३,४५६/००`), `/` rupee/paisa separator,
/// 2 decimal places, Nepali digits, and no currency symbol prefix.
pub fn format_nepali_currency_slash(amount: f64) -> String {
    format_nepali_currency_with_sep(amount, '/')
}

const NEPALI_UNDER_100: [&str; 100] = [
    "शून्य",
    "एक",
    "दुई",
    "तीन",
    "चार",
    "पाँच",
    "छ",
    "सात",
    "आठ",
    "नौ",
    "दश",
    "एघार",
    "बाह्र",
    "तेह्र",
    "चौध",
    "पन्ध्र",
    "सोह्र",
    "सत्र",
    "अठार",
    "उन्नाइस",
    "बीस",
    "एक्काइस",
    "बाइस",
    "तेइस",
    "चौबिस",
    "पच्चिस",
    "छब्बिस",
    "सत्ताइस",
    "अठ्ठाइस",
    "उनन्तीस",
    "तीस",
    "एकतीस",
    "बत्तीस",
    "तेत्तीस",
    "चौंतीस",
    "पैंतीस",
    "छत्तीस",
    "सैंतीस",
    "अठतीस",
    "उनन्चालीस",
    "चालीस",
    "एकचालीस",
    "बयालीस",
    "त्रिचालीस",
    "चवालीस",
    "पैंतालीस",
    "छयालीस",
    "सच्चालीस",
    "अठचालीस",
    "उनन्चास",
    "पचास",
    "एकाउन्न",
    "बाउन्न",
    "त्रिपन्न",
    "चवन्न",
    "पचपन्न",
    "छपन्न",
    "सन्ताउन्न",
    "अन्ठाउन्न",
    "उनन्साठी",
    "साठी",
    "एकसट्ठी",
    "बयसट्ठी",
    "त्रिसट्ठी",
    "चौंसट्ठी",
    "पैंसट्ठी",
    "छयसट्ठी",
    "सतसट्ठी",
    "अठसट्ठी",
    "उनन्सत्तरी",
    "सत्तरी",
    "एकहत्तर",
    "बहत्तर",
    "त्रिहत्तर",
    "चौहत्तर",
    "पचहत्तर",
    "छहत्तर",
    "सतहत्तर",
    "अठहत्तर",
    "उनासी",
    "असी",
    "एकासी",
    "बयासी",
    "त्रियासी",
    "चौरासी",
    "पचासी",
    "छयासी",
    "सतासी",
    "अठासी",
    "उनान्नब्बे",
    "नब्बे",
    "एकानब्बे",
    "बयानब्बे",
    "त्रियान्नब्बे",
    "चौरानब्बे",
    "पन्चानब्बे",
    "छयान्नब्बे",
    "सन्तान्नब्बे",
    "अन्ठानब्बे",
    "उनान्सय",
];

fn convert_integer_to_nepali_words(mut n: u64, out: &mut Vec<&'static str>) {
    if n == 0 {
        out.push(NEPALI_UNDER_100[0]);
        return;
    }
    if n >= 1_000_000_000 {
        let arab = n / 1_000_000_000;
        convert_integer_to_nepali_words(arab, out);
        out.push("अर्ब");
        n %= 1_000_000_000;
    }
    if n >= 10_000_000 {
        let crore = n / 10_000_000;
        convert_integer_to_nepali_words(crore, out);
        out.push("करोड");
        n %= 10_000_000;
    }
    if n >= 100_000 {
        let lakh = n / 100_000;
        out.push(NEPALI_UNDER_100[lakh as usize]);
        out.push("लाख");
        n %= 100_000;
    }
    if n >= 1_000 {
        let hajar = n / 1_000;
        out.push(NEPALI_UNDER_100[hajar as usize]);
        out.push("हजार");
        n %= 1_000;
    }
    if n >= 100 {
        let saya = n / 100;
        out.push(NEPALI_UNDER_100[saya as usize]);
        out.push("सय");
        n %= 100;
    }
    if n > 0 {
        out.push(NEPALI_UNDER_100[n as usize]);
    }
}

/// Convert numeric rupee amount to formal Nepali words ending in `"मात्र"`.
/// E.g., `793.0` -> `"सात सय त्रियान्नब्बे रुपैयाँ मात्र"`.
pub fn amount_to_nepali_words(amount: f64) -> String {
    let abs = if amount.is_finite() { amount.abs() } else { 0.0 };
    let total_paisa = (abs * 100.0).round() as u64;
    let rupees = total_paisa / 100;
    let paisa = total_paisa % 100;

    let mut parts: Vec<&'static str> = Vec::new();
    convert_integer_to_nepali_words(rupees, &mut parts);
    parts.push("रुपैयाँ");
    if paisa > 0 {
        convert_integer_to_nepali_words(paisa, &mut parts);
        parts.push("पैसा");
    }
    parts.push("मात्र");
    parts.join(" ")
}

fn parse_first_ymd_token(raw: &str) -> Option<(i32, u32, u32)> {
    let normalized = narayani_core::normalize_ascii_digits(raw.trim());
    let prefix: String = normalized
        .chars()
        .take(10)
        .map(|c| if c == '/' { '-' } else { c })
        .collect();
    let mut split = prefix.split('-');
    let y: i32 = split.next()?.parse().ok()?;
    let m: u32 = split.next()?.parse().ok()?;
    let d: u32 = split.next()?.parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=32).contains(&d) {
        return None;
    }
    Some((y, m, d))
}

/// Format an AD ISO date or BS date string into Nepali BS `YYYY/MM/DD` with Nepali digits.
pub fn format_ad_or_bs_to_bs_nepali(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some((by, bm, bd)) = ad_date_str_to_bs_ymd(trimmed) {
        return Some(to_nepali_digits(&format!("{by:04}/{bm:02}/{bd:02}")));
    }
    if let Some((y, m, d)) = parse_first_ymd_token(trimmed) {
        if y >= 2050 {
            return Some(to_nepali_digits(&format!("{y:04}/{m:02}/{d:02}")));
        }
    }
    None
}

/// Resolve a BS month `periodId` like `"2083-07"` into `(start_bs_np, end_bs_np)`.
pub fn format_bs_period_id_range(period_id: &str) -> Option<(String, String)> {
    let norm = narayani_core::normalize_ascii_digits(period_id.trim()).replace('/', "-");
    let mut parts = norm.split('-');
    let y: i32 = parts.next()?.parse().ok()?;
    let m: u32 = parts.next()?.parse().ok()?;
    if y < 2000 || !(1..=12).contains(&m) {
        return None;
    }
    let table = CompactDateTable::shared();
    let last_day = (29..=32)
        .rev()
        .find(|&d| table.lookup_bs_to_ad(y, m, d).is_some())
        .unwrap_or(30);
    Some((
        to_nepali_digits(&format!("{y:04}/{m:02}/01")),
        to_nepali_digits(&format!("{y:04}/{m:02}/{last_day:02}")),
    ))
}

fn parse_kathmandu_local_datetime(raw: &str) -> Option<DateTime<FixedOffset>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let kt = kathmandu_offset();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&kt));
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%dT%H:%M:%S") {
        return kt.from_local_datetime(&ndt).single();
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S") {
        return kt.from_local_datetime(&ndt).single();
    }
    if let Ok(nd) = NaiveDate::parse_from_str(&trimmed.chars().take(10).collect::<String>(), "%Y-%m-%d") {
        let ndt = nd.and_hms_opt(0, 0, 0)?;
        return kt.from_local_datetime(&ndt).single();
    }
    None
}

/// Format a timestamp string in `Asia/Kathmandu` (`UTC+05:45`) using 12-hour `H:MM:SS AM/PM`
/// to match the Priority 1 PDF (`11:13:37 AM`).
pub fn format_kathmandu_time_12h(raw: &str) -> Option<String> {
    let local = parse_kathmandu_local_datetime(raw)?;
    Some(local.format("%-I:%M:%S %p").to_string())
}

/// Format a timestamp string in `Asia/Kathmandu` (`UTC+05:45`) as 24-hour `HH:MM:SS`
/// in Nepali digits (`१२:०३:२४`).
pub fn format_kathmandu_time_24h_np(raw: &str) -> Option<String> {
    let local = parse_kathmandu_local_datetime(raw)?;
    Some(to_nepali_digits(&local.format("%H:%M:%S").to_string()))
}

/// Parse timestamp string or return `Utc::now()`.
pub fn parse_timestamp_or_now(raw: Option<&str>) -> DateTime<Utc> {
    if let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
            return dt.with_timezone(&Utc);
        }
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S") {
            if let Some(local) = kathmandu_offset().from_local_datetime(&ndt).single() {
                return local.with_timezone(&Utc);
            }
        }
    }
    Utc::now()
}

/// Format UTC timestamp as English long date in `Asia/Kathmandu` (e.g. `"Monday, November 30, 2026"`).
pub fn format_kathmandu_date_en(dt: DateTime<Utc>) -> String {
    dt.with_timezone(&kathmandu_offset())
        .format("%A, %B %-d, %Y")
        .to_string()
}

/// Format UTC timestamp as 12-hour `H:MM:SS AM/PM` in `Asia/Kathmandu` (e.g. `"11:34:44 AM"`).
pub fn format_kathmandu_time_12h_dt(dt: DateTime<Utc>) -> String {
    dt.with_timezone(&kathmandu_offset())
        .format("%-I:%M:%S %p")
        .to_string()
}

/// Format UTC timestamp as 24-hour `HH:MM:SS` in `Asia/Kathmandu` using Nepali digits (`१२:५१:३८`).
pub fn format_kathmandu_time_24h_np_dt(dt: DateTime<Utc>) -> String {
    let ascii = dt.with_timezone(&kathmandu_offset()).format("%H:%M:%S").to_string();
    to_nepali_digits(&ascii)
}
