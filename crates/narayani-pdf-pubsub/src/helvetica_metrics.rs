/// Standard-14 Adobe AFM character widths (1/1000 em) for Helvetica and Helvetica-Bold
/// with WinAnsiEncoding support.

pub fn encode_winansi_byte(ch: char) -> u8 {
    let cp = ch as u32;
    if (0x20..=0x7E).contains(&cp) {
        return cp as u8;
    }
    match ch {
        '\u{20AC}' => 0x80,
        '\u{201A}' => 0x82,
        '\u{0192}' => 0x83,
        '\u{201E}' => 0x84,
        '\u{2026}' => 0x85,
        '\u{2020}' => 0x86,
        '\u{2021}' => 0x87,
        '\u{02C6}' => 0x88,
        '\u{2030}' => 0x89,
        '\u{0160}' => 0x8A,
        '\u{2039}' => 0x8B,
        '\u{0152}' => 0x8C,
        '\u{017D}' => 0x8E,
        '\u{2018}' => 0x91,
        '\u{2019}' => 0x92,
        '\u{201C}' => 0x93,
        '\u{201D}' => 0x94,
        '\u{2022}' => 0x95,
        '\u{2013}' => 0x96, // en dash
        '\u{2014}' => 0x97, // em dash
        '\u{02DC}' => 0x98,
        '\u{2122}' => 0x99,
        '\u{0161}' => 0x9A,
        '\u{203A}' => 0x9B,
        '\u{0153}' => 0x9C,
        '\u{017E}' => 0x9E,
        '\u{0178}' => 0x9F,
        '\u{00A0}'..='\u{00FF}' => cp as u8,
        _ => b'?',
    }
}

pub(crate) fn write_winansi_hex_into(text: &str, out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    out.reserve(text.len() * 2);
    for ch in text.chars() {
        let b = encode_winansi_byte(ch);
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 0x0F) as usize]);
    }
}

pub fn encode_winansi_hex(text: &str) -> String {
    let mut bytes = Vec::with_capacity(text.chars().count() * 2);
    write_winansi_hex_into(text, &mut bytes);
    // SAFETY: `write_winansi_hex_into` only pushes ASCII hex digits.
    unsafe { String::from_utf8_unchecked(bytes) }
}

/// Official Adobe AFM width (1/1000 em) for Helvetica regular (`0x20..=0x7E`).
#[rustfmt::skip]
const HELVETICA_ASCII_WIDTHS: [u16; 95] = [
    278, 278, 355, 556, 556, 889, 667, 191, 333, 333, 389, 584, 278, 333, 278, 278,
    556, 556, 556, 556, 556, 556, 556, 556, 556, 556, 278, 278, 584, 584, 584, 556,
    1015, 667, 667, 722, 722, 667, 611, 778, 722, 278, 500, 667, 556, 833, 722, 778,
    667, 778, 722, 667, 611, 722, 667, 944, 667, 667, 611, 278, 278, 278, 469, 556,
    333, 556, 556, 500, 556, 556, 278, 556, 556, 222, 222, 500, 222, 833, 556, 556,
    556, 556, 333, 500, 278, 556, 500, 722, 500, 500, 500, 334, 260, 334, 584,
];

/// Official Adobe AFM width (1/1000 em) for Helvetica-Bold (`0x20..=0x7E`).
#[rustfmt::skip]
const HELVETICA_BOLD_ASCII_WIDTHS: [u16; 95] = [
    278, 333, 474, 556, 556, 889, 722, 238, 333, 333, 389, 584, 278, 333, 278, 278,
    556, 556, 556, 556, 556, 556, 556, 556, 556, 556, 333, 333, 584, 584, 584, 611,
    975, 722, 722, 722, 722, 667, 611, 778, 722, 278, 556, 722, 611, 833, 722, 778,
    667, 778, 722, 667, 611, 722, 667, 944, 667, 667, 611, 333, 278, 333, 584, 556,
    333, 556, 611, 556, 611, 556, 333, 611, 611, 278, 278, 556, 278, 889, 611, 611,
    611, 611, 389, 556, 333, 611, 556, 778, 556, 556, 500, 389, 280, 389, 584,
];

pub fn winansi_char_width_1000(ch: char, bold: bool) -> f64 {
    let b = encode_winansi_byte(ch);
    if (0x20..=0x7E).contains(&b) {
        let idx = (b - 0x20) as usize;
        return if bold {
            HELVETICA_BOLD_ASCII_WIDTHS[idx] as f64
        } else {
            HELVETICA_ASCII_WIDTHS[idx] as f64
        };
    }
    match b {
        0x97 => 1000.0, // em dash
        0x96 => 556.0,  // en dash
        0x91 | 0x92 => {
            if bold {
                278.0
            } else {
                222.0
            }
        }
        0x93 | 0x94 => {
            if bold {
                500.0
            } else {
                333.0
            }
        }
        0xA0 => 278.0,
        0x85 => 1000.0,
        _ => 556.0,
    }
}

pub fn measure_helvetica(text: &str, size_pt: f64, bold: bool) -> f64 {
    let units: f64 = text
        .chars()
        .map(|c| winansi_char_width_1000(c, bold))
        .sum();
    units * size_pt / 1000.0
}
