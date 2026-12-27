use rustc_hash::FxHashMap;
use std::collections::{BTreeMap, HashMap};
use std::sync::OnceLock;

/// Embedded Fontasy Himali TT TrueType font extracted from `NarayaniReceiptTemplate.html`.
pub const FONTASY_TTF_BYTES: &[u8] =
    include_bytes!("../templates/loadboard-sthaniya/Fontasy_Himali_TT.ttf");

const REPHA_MARKER: char = '\u{E000}';
const RU_MARKER: char = '\u{E001}';

/// Visual-order / Unicode segment for mixed Devanagari + Latin PDF runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScriptSegment {
    pub devanagari: bool,
    pub text: String,
}

/// Parsed TrueType metrics and cmap lookup for `Fontasy_Himali_TT.ttf`.
pub struct ParsedTtfFont {
    pub units_per_em: u16,
    pub bbox: [i16; 4],
    pub ascent: i16,
    pub descent: i16,
    pub num_glyphs: u16,
    pub widths_1000: Vec<f64>,
    pub cmap_unicode_to_gid: HashMap<u16, u16>,
    latin1_gids: [u16; 256],
}

impl ParsedTtfFont {
    pub fn shared() -> &'static Self {
        static FONT: OnceLock<ParsedTtfFont> = OnceLock::new();
        FONT.get_or_init(|| Self::parse(FONTASY_TTF_BYTES).expect("valid embedded Fontasy TTF"))
    }

    pub fn parse(ttf: &[u8]) -> Result<Self, String> {
        if ttf.len() < 12 {
            return Err("TTF too small".to_string());
        }
        let num_tables = read_u16(ttf, 4)? as usize;
        let mut tables: HashMap<[u8; 4], (usize, usize)> = HashMap::with_capacity(num_tables);
        for i in 0..num_tables {
            let off = 12 + i * 16;
            if off + 16 > ttf.len() {
                return Err("TTF table directory truncated".to_string());
            }
            let tag = [ttf[off], ttf[off + 1], ttf[off + 2], ttf[off + 3]];
            let t_off = read_u32(ttf, off + 8)? as usize;
            let t_len = read_u32(ttf, off + 12)? as usize;
            tables.insert(tag, (t_off, t_len));
        }

        let (head_off, _) = *tables.get(b"head").ok_or("missing head table")?;
        let units_per_em = read_u16(ttf, head_off + 18)?;
        let bbox = [
            read_i16(ttf, head_off + 36)?,
            read_i16(ttf, head_off + 38)?,
            read_i16(ttf, head_off + 40)?,
            read_i16(ttf, head_off + 42)?,
        ];

        let (hhea_off, _) = *tables.get(b"hhea").ok_or("missing hhea table")?;
        let ascent = read_i16(ttf, hhea_off + 4)?;
        let descent = read_i16(ttf, hhea_off + 6)?;
        let num_hmetrics = read_u16(ttf, hhea_off + 34)? as usize;

        let (maxp_off, _) = *tables.get(b"maxp").ok_or("missing maxp table")?;
        let num_glyphs = read_u16(ttf, maxp_off + 4)?;

        let (hmtx_off, _) = *tables.get(b"hmtx").ok_or("missing hmtx table")?;
        let mut widths_1000 = Vec::with_capacity(num_glyphs as usize);
        let mut last_adv: u16 = 0;
        let scale = 1000.0 / (units_per_em.max(1) as f64);
        for g in 0..(num_glyphs as usize) {
            let adv = if g < num_hmetrics {
                let w = read_u16(ttf, hmtx_off + g * 4)?;
                last_adv = w;
                w
            } else {
                last_adv
            };
            widths_1000.push((adv as f64) * scale);
        }

        let (cmap_off, _) = *tables.get(b"cmap").ok_or("missing cmap table")?;
        let n_sub = read_u16(ttf, cmap_off + 2)? as usize;
        let mut cmap_unicode_to_gid = HashMap::new();

        // Prefer Microsoft Symbol/Unicode (platform=3) format 4 subtable, fallback any format 4.
        let mut chosen_sub: Option<usize> = None;
        for i in 0..n_sub {
            let so = cmap_off + 4 + i * 8;
            let platform = read_u16(ttf, so)?;
            let sub_rel = read_u32(ttf, so + 4)? as usize;
            let sub_off = cmap_off + sub_rel;
            let fmt = read_u16(ttf, sub_off)?;
            if fmt == 4 {
                chosen_sub = Some(sub_off);
                if platform == 3 {
                    break;
                }
            }
        }

        if let Some(sub_off) = chosen_sub {
            let seg_count = (read_u16(ttf, sub_off + 6)? / 2) as usize;
            let end_off = sub_off + 14;
            let start_off = end_off + 2 * seg_count + 2;
            let delta_off = start_off + 2 * seg_count;
            let range_off = delta_off + 2 * seg_count;

            for s in 0..seg_count {
                let ec = read_u16(ttf, end_off + 2 * s)?;
                let sc = read_u16(ttf, start_off + 2 * s)?;
                let dl = read_u16(ttf, delta_off + 2 * s)?;
                let ro = read_u16(ttf, range_off + 2 * s)?;
                if sc == 0xFFFF && ec == 0xFFFF {
                    continue;
                }
                for cp in sc..=ec {
                    let gid = if ro == 0 {
                        cp.wrapping_add(dl)
                    } else {
                        let ro_pos = range_off + 2 * s;
                        let gid_pos = ro_pos + (ro as usize) + 2 * ((cp - sc) as usize);
                        let raw = read_u16(ttf, gid_pos)?;
                        if raw != 0 {
                            raw.wrapping_add(dl)
                        } else {
                            0
                        }
                    };
                    if gid != 0 {
                        cmap_unicode_to_gid.insert(cp, gid);
                    }
                }
            }
        }

        let mut latin1_gids = [0u16; 256];
        for (cp, slot) in latin1_gids.iter_mut().enumerate() {
            if let Some(&gid) = cmap_unicode_to_gid.get(&(cp as u16)) {
                *slot = gid;
            }
        }

        Ok(Self {
            units_per_em,
            bbox,
            ascent,
            descent,
            num_glyphs,
            widths_1000,
            cmap_unicode_to_gid,
            latin1_gids,
        })
    }

    #[inline]
    pub fn lookup_gid(&self, ch: char) -> u16 {
        let code = ch as u32;
        if code < 256 {
            return self.latin1_gids[code as usize];
        }
        if code <= 0xFFFF {
            if let Some(&gid) = self.cmap_unicode_to_gid.get(&(code as u16)) {
                return gid;
            }
        }
        0
    }

    #[inline]
    pub fn glyph_width_1000(&self, gid: u16) -> f64 {
        self.widths_1000.get(gid as usize).copied().unwrap_or(500.0)
    }

    #[inline]
    pub fn measure_text(&self, fontasy_text: &str, size_pt: f64) -> f64 {
        let units: f64 = fontasy_text
            .chars()
            .map(|c| self.glyph_width_1000(self.lookup_gid(c)))
            .sum();
        units * size_pt / 1000.0
    }

    pub(crate) fn write_identity_h_hex_into(&self, fontasy_text: &str, out: &mut Vec<u8>) {
        const HEX: &[u8; 16] = b"0123456789ABCDEF";
        out.reserve(fontasy_text.len() * 4);
        for ch in fontasy_text.chars() {
            let gid = self.lookup_gid(ch);
            out.push(HEX[((gid >> 12) & 0xF) as usize]);
            out.push(HEX[((gid >> 8) & 0xF) as usize]);
            out.push(HEX[((gid >> 4) & 0xF) as usize]);
            out.push(HEX[(gid & 0xF) as usize]);
        }
    }

    pub fn encode_identity_h_hex(&self, fontasy_text: &str) -> String {
        let mut bytes = Vec::with_capacity(fontasy_text.chars().count() * 4);
        self.write_identity_h_hex_into(fontasy_text, &mut bytes);
        // SAFETY: `write_identity_h_hex_into` only pushes ASCII hex digits.
        unsafe { String::from_utf8_unchecked(bytes) }
    }

    /// Generate a deterministic Adobe-Identity-UCS `/ToUnicode` CMap stream matching all glyphs.
    pub fn build_tounicode_cmap(&self) -> Vec<u8> {
        // Keep lowest Unicode codepoint when multiple codepoints share a GID, matching ASCII first.
        let mut gid_to_unicode: BTreeMap<u16, u16> = BTreeMap::new();
        let mut entries: Vec<(u16, u16)> = self
            .cmap_unicode_to_gid
            .iter()
            .map(|(&cp, &gid)| (gid, cp))
            .collect();
        entries.sort_by_key(|&(gid, cp)| (gid, cp));
        for (gid, cp) in entries {
            gid_to_unicode.entry(gid).or_insert(cp);
        }

        let mut s = String::from(
            "/CIDInit /ProcSet findresource begin\n\
             12 dict begin\n\
             begincmap\n\
             /CIDSystemInfo <<\n\
               /Registry (Adobe)\n\
               /Ordering (UCS)\n\
               /Supplement 0\n\
             >> def\n\
             /CMapName /Adobe-Identity-UCS def\n\
             /CMapType 2 def\n\
             1 begincodespacerange\n\
             <0000><ffff>\n\
             endcodespacerange\n",
        );

        let pairs: Vec<(u16, u16)> = gid_to_unicode.into_iter().collect();
        for chunk in pairs.chunks(100) {
            s.push_str(&format!("{} beginbfchar\n", chunk.len()));
            for &(gid, cp) in chunk {
                s.push_str(&format!("<{gid:04X}> <{cp:04X}>\n"));
            }
            s.push_str("endbfchar\n");
        }

        s.push_str(
            "endcmap\n\
             CMapName currentdict /CMap defineresource pop\n\
             end\n\
             end\n",
        );
        s.into_bytes()
    }
}

fn read_u16(data: &[u8], off: usize) -> Result<u16, String> {
    if off + 2 > data.len() {
        return Err(format!("TTF read_u16 out of bounds at {off}"));
    }
    Ok(u16::from_be_bytes([data[off], data[off + 1]]))
}

fn read_i16(data: &[u8], off: usize) -> Result<i16, String> {
    if off + 2 > data.len() {
        return Err(format!("TTF read_i16 out of bounds at {off}"));
    }
    Ok(i16::from_be_bytes([data[off], data[off + 1]]))
}

fn read_u32(data: &[u8], off: usize) -> Result<u32, String> {
    if off + 4 > data.len() {
        return Err(format!("TTF read_u32 out of bounds at {off}"));
    }
    Ok(u32::from_be_bytes([
        data[off],
        data[off + 1],
        data[off + 2],
        data[off + 3],
    ]))
}

#[inline]
pub fn is_devanagari_char(ch: char) -> bool {
    matches!(ch, '\u{0900}'..='\u{097F}' | '\u{200C}' | '\u{200D}')
}

#[inline]
fn is_devanagari_consonant(ch: char) -> bool {
    matches!(ch, '\u{0915}'..='\u{0939}' | '\u{0958}'..='\u{095F}')
}

#[inline]
fn is_devanagari_sign(ch: char) -> bool {
    matches!(ch, '\u{0901}'..='\u{0903}' | '\u{093E}'..='\u{094C}')
}

const DEVANAGARI_VIRAMA: char = '\u{094D}';

/// Split Unicode text into contiguous Devanagari vs non-Devanagari runs, matching JS `splitSegments`.
pub fn split_script_segments(text: &str) -> Vec<ScriptSegment> {
    if text.is_empty() {
        return Vec::new();
    }
    let mut result = Vec::with_capacity(4);
    let mut current = String::with_capacity(text.len().min(64));
    let mut is_dev: Option<bool> = None;

    for ch in text.chars() {
        let char_is_dev = is_devanagari_char(ch);
        if let Some(prev) = is_dev {
            if char_is_dev != prev {
                result.push(ScriptSegment {
                    devanagari: prev,
                    text: std::mem::take(&mut current),
                });
            }
        }
        current.push(ch);
        is_dev = Some(char_is_dev);
    }

    if !current.is_empty() {
        result.push(ScriptSegment {
            devanagari: is_dev.unwrap_or(false),
            text: current,
        });
    }
    result
}

const HIMALB_MAP: &[(&str, &str)] = &[
    ("0", "०"),
    ("1", "१"),
    ("2", "२"),
    ("3", "३"),
    ("4", "४"),
    ("5", "५"),
    ("6", "६"),
    ("7", "७"),
    ("8", "८"),
    ("9", "९"),
    ("~", "ञ"),
    ("!", "ज्ञ"),
    ("@", "द्द"),
    ("#", "घ"),
    ("$", "द्ध"),
    ("%", "छ"),
    ("^", "ट"),
    ("&", "ठ"),
    ("*", "ड"),
    ("(", "ढ"),
    (")", "ण्"),
    ("_", ")"),
    ("+", "ं"),
    ("`", "ञ्"),
    ("-", "("),
    ("=", "."),
    ("Q", "त्त"),
    ("W", "ध्"),
    ("E", "भ्"),
    ("R", "च्"),
    ("T", "त्"),
    ("Y", "थ्"),
    ("U", "ग्"),
    ("I", "क्ष्"),
    ("O", "इ"),
    ("P", "ए"),
    ("}", "ै"),
    ("|", "्र"),
    ("q", "त्र"),
    ("w", "ध"),
    ("e", "भ"),
    ("r", "च"),
    ("t", "त"),
    ("y", "थ"),
    ("u", "ग"),
    ("i", "ष्"),
    ("o", "य"),
    ("p", "उ"),
    ("[", "ृ"),
    ("]", "े"),
    ("\\", "्"),
    ("A", "ब्"),
    ("S", "क्"),
    ("D", "म्"),
    ("F", "ा"),
    ("G", "न्"),
    ("H", "ज्"),
    ("J", "व्"),
    ("K", "प्"),
    ("L", "ी"),
    (":", "स्"),
    ("\"", "ू"),
    ("a", "ब"),
    ("s", "क"),
    ("d", "म"),
    ("f", "ा"),
    ("g", "न"),
    ("h", "ज"),
    ("j", "व"),
    ("k", "प"),
    ("l", "ि"),
    (";", "स"),
    ("'", "ु"),
    ("Z", "श्"),
    ("X", "हृ"),
    ("C", "ऋ"),
    ("V", "ख्"),
    ("B", "द्य"),
    ("N", "ल्"),
    ("M", "ः"),
    ("<", "?"),
    (">", "श्र"),
    ("?", "रु"),
    ("z", "श"),
    ("x", "ह"),
    ("c", "अ"),
    ("v", "ख"),
    ("b", "द"),
    ("n", "ल"),
    (",", ","),
    (".", "।"),
    ("/", "र"),
    ("¡", "ज्ञ्"),
    ("¢", "द्घ"),
    ("£", "घ्"),
    ("¤", "ँ"),
    ("¥", "र्\u{200D}"),
    ("§", "ट्ट"),
    ("ª", "ङ"),
    ("«", "्र"),
    ("\u{00AD}", "("),
    ("®", "+"),
    ("°", "ङ्क"),
    ("´", "झ"),
    ("¶", "ठ्ठ"),
    ("¿", "रू"),
    ("Æ", "”"),
    ("Ñ", "ङ"),
    ("Ò", "ू"),
    ("Ô", "क्ष"),
    ("×", "×"),
    ("Ø", "्य"),
    ("Ù", "ह"),
    ("Ú", "ु"),
    ("ß", "द्म"),
    ("å", "द्व"),
    ("æ", "“"),
    ("ç", "ॐ"),
    ("é", "ङ्ग"),
    ("í", "ष"),
    ("÷", "/"),
    ("ø", "य्"),
    ("ú", "ू"),
    ("ì", "त्त्"),
];

const COLLISION_PREFERENCES: &[(&str, &str)] = &[
    ("\u{093E}", "f"),
    ("\u{094D}\u{0930}", "|"),
    ("(", "-"),
    ("\u{0919}", "\u{00AA}"),
    ("\u{0941}", "\""),
    ("\u{0942}", "\u{00D2}"),
    ("\u{0939}", "x"),
];

const MANUAL_REVERSE_ENTRIES: &[(&str, &str)] = &[
    ("\u{0906}", "cf"),
    ("\u{0901}", "+"),
    ("\u{0923}", ")f"),
    ("\u{092B}", "km"),
    ("\u{0930}\u{094D}\u{0915}", "s{"),
    ("\u{092A}\u{094D}\u{0930}", "k|"),
    ("\u{0908}", "O{"),
];

const FONTASY_PHRASE_OVERRIDES: &[(&str, &str)] = &[
    ("d'Vo sf/\u{00D8}fno", "d\"Vo sfof{no"),
    ("sf/\u{00D8}fnox\u{00BF}", "sfof{nox?"),
    ("z'Ns", "z\"Ns"),
    ("a\"\u{00B4}fpg]sf]", "a\"emfpg]sf]"),
    ("a\"l\u{00B4}lng]sf]", "a\"lemlng]sf]"),
    ("a'\u{00B4}fpg]s", "a\"emfpg]sf"),
    ("a'l\u{00B4}lng]s", "a\"lemlng]sf"),
];

fn reverse_table() -> &'static Vec<(Vec<char>, &'static str)> {
    static REVERSE: OnceLock<Vec<(Vec<char>, &'static str)>> = OnceLock::new();
    REVERSE.get_or_init(|| {
        let mut map: FxHashMap<String, &'static str> = FxHashMap::default();
        for &(ascii, unicode) in HIMALB_MAP {
            if unicode.is_empty() {
                continue;
            }
            let pref = COLLISION_PREFERENCES
                .iter()
                .find(|&&(u, _)| u == unicode)
                .map(|&(_, a)| a);
            if !map.contains_key(unicode) || pref.is_some() {
                map.insert(unicode.to_string(), pref.unwrap_or(ascii));
            }
        }
        for &(unicode, ascii) in MANUAL_REVERSE_ENTRIES {
            map.insert(unicode.to_string(), ascii);
        }
        let mut entries: Vec<(Vec<char>, &'static str)> = map
            .into_iter()
            .map(|(u, a)| (u.chars().collect::<Vec<char>>(), a))
            .collect();
        entries.sort_by(|(l, _), (r, _)| r.len().cmp(&l.len()));
        entries
    })
}

fn decompose_vowel_signs(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\u{094B}' => {
                out.push('\u{093E}');
                out.push('\u{0947}');
            }
            '\u{094C}' => {
                out.push('\u{093E}');
                out.push('\u{0948}');
            }
            _ => out.push(ch),
        }
    }
    out
}

fn apply_fontasy_visual_ordering(text: &str) -> String {
    // 1. \u{0930}\u{0942} -> RU_MARKER
    let chars: Vec<char> = text.chars().collect();
    let mut step1 = Vec::with_capacity(chars.len());
    let mut i = 0;
    while i < chars.len() {
        if i + 1 < chars.len() && chars[i] == '\u{0930}' && chars[i + 1] == '\u{0942}' {
            step1.push(RU_MARKER);
            i += 2;
        } else {
            step1.push(chars[i]);
            i += 1;
        }
    }

    // 2. REPHA_PATTERN: \u{0930}\u{094D} ((?:C \u{094D})* C) (SIGN*) -> $1$2 REPHA_MARKER
    let mut step2 = Vec::with_capacity(step1.len());
    let mut i = 0;
    while i < step1.len() {
        if i + 2 < step1.len()
            && step1[i] == '\u{0930}'
            && step1[i + 1] == DEVANAGARI_VIRAMA
            && is_devanagari_consonant(step1[i + 2])
        {
            let mut cluster_end = i + 3;
            while cluster_end + 1 < step1.len()
                && step1[cluster_end] == DEVANAGARI_VIRAMA
                && is_devanagari_consonant(step1[cluster_end + 1])
            {
                cluster_end += 2;
            }
            let mut signs_end = cluster_end;
            while signs_end < step1.len() && is_devanagari_sign(step1[signs_end]) {
                signs_end += 1;
            }
            step2.extend_from_slice(&step1[i + 2..signs_end]);
            step2.push(REPHA_MARKER);
            i = signs_end;
        } else {
            step2.push(step1[i]);
            i += 1;
        }
    }

    // 3. PRE_BASE_I_PATTERN: ((?:C \u{094D})* C) \u{093F} -> \u{093F} $1
    let mut step3 = Vec::with_capacity(step2.len());
    let mut i = 0;
    while i < step2.len() {
        if is_devanagari_consonant(step2[i]) {
            let mut cluster_end = i + 1;
            while cluster_end + 1 < step2.len()
                && step2[cluster_end] == DEVANAGARI_VIRAMA
                && is_devanagari_consonant(step2[cluster_end + 1])
            {
                cluster_end += 2;
            }
            if cluster_end < step2.len() && step2[cluster_end] == '\u{093F}' {
                step3.push('\u{093F}');
                step3.extend_from_slice(&step2[i..cluster_end]);
                i = cluster_end + 1;
                continue;
            }
        }
        step3.push(step2[i]);
        i += 1;
    }

    // 4. \u{091D} -> \u{092D}m
    let mut out = String::with_capacity(step3.len() * 3);
    for ch in step3 {
        if ch == '\u{091D}' {
            out.push('\u{092D}');
            out.push('m');
        } else {
            out.push(ch);
        }
    }
    out
}

/// Convert UTF-8 Unicode Nepali text into Fontasy Himali TT legacy encoding,
/// matching `NarayaniReceiptTemplate.html`'s `fontasyFromUnicode`.
pub fn fontasy_from_unicode(text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }
    let ordered = decompose_vowel_signs(&apply_fontasy_visual_ordering(text));
    let chars: Vec<char> = ordered.chars().collect();
    let table = reverse_table();
    let mut result = String::with_capacity(chars.len() * 2);
    let mut idx = 0;

    while idx < chars.len() {
        match chars[idx] {
            REPHA_MARKER => {
                result.push('{');
                idx += 1;
                continue;
            }
            RU_MARKER => {
                result.push('?');
                idx += 1;
                continue;
            }
            _ => {}
        }

        let mut matched = false;
        let max_len = (chars.len() - idx).min(4);
        for len in (1..=max_len).rev() {
            let slice = &chars[idx..idx + len];
            if let Some((_, ascii)) = table.iter().find(|(u, _)| u.as_slice() == slice) {
                result.push_str(ascii);
                idx += len;
                matched = true;
                break;
            }
        }

        if !matched {
            result.push(chars[idx]);
            idx += 1;
        }
    }

    for &(pat, rep) in FONTASY_PHRASE_OVERRIDES {
        if result.contains(pat) {
            result = result.replace(pat, rep);
        }
    }
    result
}
