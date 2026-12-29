use crate::branch_registry::build_logo_xobject_body;
use crate::fontasy::{
    fontasy_from_unicode, split_script_segments, ParsedTtfFont, ScriptSegment, FONTASY_TTF_BYTES,
};
use crate::helvetica_metrics::{measure_helvetica, write_winansi_hex_into};
use crate::nepali_format::to_nepali_digits;
use crate::receipt_data::ReceiptRenderData;
use flate2::write::ZlibEncoder;
use flate2::Compression;
use std::io::Write as _;

const PAGE_WIDTH: f64 = 595.276;
const PAGE_HEIGHT: f64 = 419.528;
const MARGIN: f64 = 16.914286;
const CONTENT_WIDTH: f64 = 561.447019; // PAGE_WIDTH - 2 * MARGIN
const RIGHT_EDGE: f64 = PAGE_WIDTH - MARGIN; // 578.361714
const CENTER_X: f64 = PAGE_WIDTH / 2.0; // 297.638

const INK_DARK: (f64, f64, f64) = (0.05, 0.05, 0.05);
const INK_BODY: (f64, f64, f64) = (0.08, 0.08, 0.08);
const INK_MUTED: (f64, f64, f64) = (0.20, 0.20, 0.20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextAlign {
    Left,
    Center,
    Right,
}

#[derive(Debug, Clone)]
enum PreparedSegment {
    Fontasy { fontasy: String, width_pt: f64 },
    Latin { text: String, bold: bool, width_pt: f64 },
}

fn prepare_segments(text: &str, size_pt: f64, bold: bool) -> (Vec<PreparedSegment>, f64) {
    let ttf = ParsedTtfFont::shared();
    let raw_segments: Vec<ScriptSegment> = split_script_segments(text);
    let mut prepared = Vec::with_capacity(raw_segments.len());
    let mut total_w = 0.0;

    for seg in raw_segments {
        if seg.devanagari {
            let fontasy = fontasy_from_unicode(&seg.text);
            let width_pt = ttf.measure_text(&fontasy, size_pt);
            total_w += width_pt;
            prepared.push(PreparedSegment::Fontasy { fontasy, width_pt });
        } else {
            let width_pt = measure_helvetica(&seg.text, size_pt, bold);
            total_w += width_pt;
            prepared.push(PreparedSegment::Latin {
                text: seg.text,
                bold,
                width_pt,
            });
        }
    }

    (prepared, total_w)
}

fn measure_mixed_text(text: &str, size_pt: f64, bold: bool) -> f64 {
    let (_, w) = prepare_segments(text, size_pt, bold);
    w
}

fn wrap_mixed_text(text: &str, max_width: f64, size_pt: f64, bold: bool) -> Vec<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return vec![String::new()];
    }
    if measure_mixed_text(trimmed, size_pt, bold) <= max_width {
        return vec![trimmed.to_string()];
    }

    let mut lines = Vec::with_capacity(4);
    let mut current = String::with_capacity(trimmed.len().min(96));

    for word in trimmed.split_whitespace() {
        let prev_len = current.len();
        if prev_len == 0 {
            current.push_str(word);
        } else {
            current.push(' ');
            current.push_str(word);
        }
        if measure_mixed_text(&current, size_pt, bold) <= max_width {
            continue;
        }
        current.truncate(prev_len);
        if current.is_empty() {
            // Single oversized token: split character-by-character.
            let mut chunk = String::new();
            for ch in word.chars() {
                let c_prev = chunk.len();
                chunk.push(ch);
                if measure_mixed_text(&chunk, size_pt, bold) > max_width && c_prev > 0 {
                    chunk.truncate(c_prev);
                    lines.push(std::mem::take(&mut chunk));
                    chunk.push(ch);
                }
            }
            current = chunk;
        } else {
            lines.push(std::mem::replace(&mut current, word.to_string()));
        }
    }

    if !current.is_empty() {
        lines.push(current);
    }
    if lines.is_empty() {
        lines.push(String::new());
    }
    lines
}

#[inline]
fn write_pt(out: &mut Vec<u8>, v: f64) {
    if !v.is_finite() || v.abs() > 1e12 {
        let _ = write!(out, "{v}");
        return;
    }
    let scaled = (v * 1_000_000.0).round() as i64;
    if scaled == 0 {
        out.push(b'0');
        return;
    }
    if scaled < 0 {
        out.push(b'-');
    }
    let abs = scaled.unsigned_abs();
    let int_part = abs / 1_000_000;
    let frac_part = (abs % 1_000_000) as u32;
    let mut ibuf = itoa::Buffer::new();
    out.extend_from_slice(ibuf.format(int_part).as_bytes());
    if frac_part == 0 {
        return;
    }
    let mut frac = [
        b'0' + (frac_part / 100_000) as u8,
        b'0' + ((frac_part / 10_000) % 10) as u8,
        b'0' + ((frac_part / 1_000) % 10) as u8,
        b'0' + ((frac_part / 100) % 10) as u8,
        b'0' + ((frac_part / 10) % 10) as u8,
        b'0' + (frac_part % 10) as u8,
    ];
    let mut len = 6usize;
    while len > 0 && frac[len - 1] == b'0' {
        len -= 1;
    }
    if len > 0 {
        out.push(b'.');
        out.extend_from_slice(&frac[..len]);
    }
    let _ = &mut frac;
}

#[cfg(test)]
fn pt(v: f64) -> String {
    let mut buf = Vec::with_capacity(16);
    write_pt(&mut buf, v);
    // SAFETY: `write_pt` emits only ASCII bytes.
    unsafe { String::from_utf8_unchecked(buf) }
}

fn write_rg_and_tf(
    stream: &mut Vec<u8>,
    rgb: (f64, f64, f64),
    font_res: &[u8],
    size_pt: f64,
    x: f64,
    y: f64,
) {
    stream.extend_from_slice(b"q\nBT\n");
    write_pt(stream, rgb.0);
    stream.push(b' ');
    write_pt(stream, rgb.1);
    stream.push(b' ');
    write_pt(stream, rgb.2);
    stream.extend_from_slice(b" rg\n");
    stream.extend_from_slice(font_res);
    stream.push(b' ');
    write_pt(stream, size_pt);
    stream.extend_from_slice(b" Tf\n1 0 0 1 ");
    write_pt(stream, x);
    stream.push(b' ');
    write_pt(stream, y);
    stream.extend_from_slice(b" Tm\n<");
}

fn draw_mixed_text(
    stream: &mut Vec<u8>,
    text: &str,
    anchor_x: f64,
    baseline_y: f64,
    size_pt: f64,
    bold: bool,
    align: TextAlign,
    rgb: (f64, f64, f64),
) {
    if text.is_empty() {
        return;
    }
    let ttf = ParsedTtfFont::shared();
    let (segments, total_w) = prepare_segments(text, size_pt, bold);
    let mut cursor_x = match align {
        TextAlign::Left => anchor_x,
        TextAlign::Center => anchor_x - total_w / 2.0,
        TextAlign::Right => anchor_x - total_w,
    };

    for seg in segments {
        match seg {
            PreparedSegment::Fontasy { fontasy, width_pt } => {
                write_rg_and_tf(stream, rgb, b"/F3", size_pt, cursor_x, baseline_y);
                let hex_start = stream.len();
                ttf.write_identity_h_hex_into(&fontasy, stream);
                let hex_end = stream.len();
                stream.extend_from_slice(b"> Tj\nET\nQ\n");
                if bold {
                    // Fontasy TTF has a single Regular weight; subtle faux-bold pass matches sample PDF headers.
                    write_rg_and_tf(stream, rgb, b"/F3", size_pt, cursor_x + 0.3, baseline_y);
                    stream.extend_from_within(hex_start..hex_end);
                    stream.extend_from_slice(b"> Tj\nET\nQ\n");
                }
                cursor_x += width_pt;
            }
            PreparedSegment::Latin {
                text,
                bold,
                width_pt,
            } => {
                let font_res: &[u8] = if bold { b"/F2" } else { b"/F1" };
                write_rg_and_tf(stream, rgb, font_res, size_pt, cursor_x, baseline_y);
                write_winansi_hex_into(&text, stream);
                stream.extend_from_slice(b"> Tj\nET\nQ\n");
                cursor_x += width_pt;
            }
        }
    }
}

fn draw_line(stream: &mut Vec<u8>, x1: f64, y1: f64, x2: f64, y2: f64, line_width: f64) {
    stream.extend_from_slice(b"q\n0.12 0.12 0.12 RG\n");
    write_pt(stream, line_width);
    stream.extend_from_slice(b" w\n[] 0 d\n");
    write_pt(stream, x1);
    stream.push(b' ');
    write_pt(stream, y1);
    stream.extend_from_slice(b" m\n");
    write_pt(stream, x2);
    stream.push(b' ');
    write_pt(stream, y2);
    stream.extend_from_slice(b" l\nS\nQ\n");
}

fn draw_rect(stream: &mut Vec<u8>, x: f64, bottom_y: f64, w: f64, h: f64, line_width: f64) {
    stream.extend_from_slice(b"q\n0.12 0.12 0.12 RG\n");
    write_pt(stream, line_width);
    stream.extend_from_slice(b" w\n[] 0 d\n1 0 0 1 ");
    write_pt(stream, x);
    stream.push(b' ');
    write_pt(stream, bottom_y);
    stream.extend_from_slice(b" cm\n0 0 m\n0 ");
    write_pt(stream, h);
    stream.extend_from_slice(b" l\n");
    write_pt(stream, w);
    stream.push(b' ');
    write_pt(stream, h);
    stream.extend_from_slice(b" l\n");
    write_pt(stream, w);
    stream.extend_from_slice(b" 0 l\nh\nS\nQ\n");
}

fn compress_zlib(data: &[u8]) -> Result<Vec<u8>, String> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(data)
        .map_err(|e| format!("zlib write error: {e}"))?;
    encoder
        .finish()
        .map_err(|e| format!("zlib finish error: {e}"))
}

#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug, Clone, Copy)]
struct PdfLayoutMetrics {
    page_height: f64,
    rem_box_bottom: f64,
    sig_line_y: f64,
    extra_h: f64,
}

/// Render a pixel-accurate Narayani Receipt A5 Landscape PDF (`595.276 x 419.528 pt`,
/// expanding page height dynamically when line items would collide with signatures)
/// matching `invoice-cmxslkez20v97o44dklr6b2a1.pdf` layout, colors, typography, and embedded Fontasy font + JPEG logo.
pub fn render_narayani_receipt_pdf(
    data: &ReceiptRenderData,
    logo_jpeg: Option<(&[u8], u32, u32)>,
) -> Result<Vec<u8>, String> {
    let (bytes, _) = render_narayani_receipt_pdf_inner(data, logo_jpeg, None)?;
    Ok(bytes)
}

pub(crate) fn render_narayani_receipt_pdf_with_cached_xobject(
    data: &ReceiptRenderData,
    logo_jpeg: Option<(&[u8], u32, u32)>,
    cached_logo_xobject: Option<&[u8]>,
) -> Result<Vec<u8>, String> {
    let (bytes, _) = render_narayani_receipt_pdf_inner(data, logo_jpeg, cached_logo_xobject)?;
    Ok(bytes)
}

fn render_narayani_receipt_pdf_inner(
    data: &ReceiptRenderData,
    logo_jpeg: Option<(&[u8], u32, u32)>,
    cached_logo_xobject: Option<&[u8]>,
) -> Result<(Vec<u8>, PdfLayoutMetrics), String> {
    // Render body content (header -> remarks box) first so we can dynamically expand
    // page height whenever many rows would collide with the footer signatures.
    let mut body_stream: Vec<u8> = Vec::with_capacity(16 * 1024);

    // ================= HEADER (top 419.528 -> 334.251) =================
    if let Some(ref reg) = data.registration_number {
        let reg_label = format!("द.नं. {reg}");
        draw_mixed_text(
            &mut body_stream,
            &reg_label,
            MARGIN,
            397.68,
            7.068,
            false,
            TextAlign::Left,
            INK_MUTED,
        );
    }

    // Logo fitted within 43.70x43.70 box at left=47.22, bottom=345.53 (yields 43.70x42.91 at y=345.92 for 1120x1100)
    if let Some((_, w, h)) = logo_jpeg {
        let max_dim = 43.695238;
        let scale = (max_dim / (w.max(1) as f64)).min(max_dim / (h.max(1) as f64));
        let draw_w = (w as f64) * scale;
        let draw_h = (h as f64) * scale;
        let logo_x = 47.219048 + (max_dim - draw_w) / 2.0;
        let box_bottom = 345.527559;
        let logo_y = box_bottom + (max_dim - draw_h) / 2.0;
        body_stream.extend_from_slice(b"q\n1 0 0 1 ");
        write_pt(&mut body_stream, logo_x);
        body_stream.push(b' ');
        write_pt(&mut body_stream, logo_y);
        body_stream.extend_from_slice(b" cm\n");
        write_pt(&mut body_stream, draw_w);
        body_stream.extend_from_slice(b" 0 0 ");
        write_pt(&mut body_stream, draw_h);
        body_stream.extend_from_slice(b" 0 0 cm\n/Im1 Do\nQ\n");
    }

    // Top-right contact numbers box (x = 495.20)
    let contacts_x = 495.1994;
    draw_mixed_text(
        &mut body_stream,
        "सम्पर्क नम्बरहरू:",
        contacts_x,
        391.337,
        7.812,
        true,
        TextAlign::Left,
        INK_DARK,
    );
    for (i, cb) in data.contact_branches.iter().enumerate() {
        let cy = 383.585 - (i as f64) * 9.286;
        let line = format!("{}: {}", cb.name, cb.phones);
        draw_mixed_text(
            &mut body_stream,
            &line,
            contacts_x,
            cy,
            7.254,
            false,
            TextAlign::Left,
            INK_BODY,
        );
    }

    // Centered Organization Header
    draw_mixed_text(
        &mut body_stream,
        &data.organization_name,
        CENTER_X,
        390.632,
        16.182,
        true,
        TextAlign::Center,
        INK_DARK,
    );
    draw_mixed_text(
        &mut body_stream,
        &data.office_address,
        CENTER_X,
        379.360,
        9.672,
        true,
        TextAlign::Center,
        INK_DARK,
    );
    draw_mixed_text(
        &mut body_stream,
        &data.regional_office_text,
        CENTER_X,
        366.670,
        7.905,
        false,
        TextAlign::Center,
        INK_BODY,
    );
    draw_mixed_text(
        &mut body_stream,
        &data.organization_purpose,
        CENTER_X,
        353.280,
        10.509,
        false,
        TextAlign::Center,
        INK_DARK,
    );
    draw_mixed_text(
        &mut body_stream,
        &data.receipt_title,
        CENTER_X,
        338.480,
        12.648,
        true,
        TextAlign::Center,
        INK_DARK,
    );

    draw_line(&mut body_stream, MARGIN, 334.251, RIGHT_EDGE, 334.251, 0.9);

    // ================= META STRIP (334.251 -> 318.747) =================
    let bill_label = format!("बिल नं. {}   ({})", data.receipt_number, data.branch_name);
    draw_mixed_text(
        &mut body_stream,
        &bill_label,
        23.26,
        322.78,
        8.556,
        true,
        TextAlign::Left,
        INK_DARK,
    );

    if let Some(ref pan) = data.pan_number {
        let pan_label = format!("पान नं. {pan}");
        draw_mixed_text(
            &mut body_stream,
            &pan_label,
            CENTER_X,
            322.78,
            8.37,
            true,
            TextAlign::Center,
            INK_DARK,
        );
    }

    let date_label = format!("मिति {} ({})", data.billing_date_bs, data.created_time);
    draw_mixed_text(
        &mut body_stream,
        &date_label,
        RIGHT_EDGE - 6.35, // 572.01
        322.78,
        8.37,
        false,
        TextAlign::Right,
        INK_DARK,
    );

    draw_line(&mut body_stream, MARGIN, 318.747, RIGHT_EDGE, 318.747, 0.9);

    // ================= DETAILS BLOCK (starts y = 301.83) =================
    let detail_left_x = 23.96;
    let detail_right_x = 326.0;
    let detail_left_max = detail_right_x - detail_left_x - 8.0;
    let detail_right_max = RIGHT_EDGE - 6.0 - detail_right_x;
    let detail_full_max = RIGHT_EDGE - 6.0 - detail_left_x;
    let detail_step = 13.39;
    let detail_wrap_step = 10.8;

    let mut y_detail = 301.83;

    let party_lines_count: usize;
    if data.is_general_bill {
        let party_text = match &data.phone {
            Some(ph) => format!("सदस्यको नाम: {} ({ph})", data.customer_name),
            None => format!("सदस्यको नाम: {}", data.customer_name),
        };
        let lines = wrap_mixed_text(&party_text, detail_left_max, 8.649, false);
        party_lines_count = lines.len();
        for (li, line) in lines.iter().enumerate() {
            draw_mixed_text(
                &mut body_stream,
                line,
                detail_left_x,
                y_detail - (li as f64) * detail_wrap_step,
                8.649,
                false,
                TextAlign::Left,
                INK_DARK,
            );
        }
    } else {
        let main_party = match &data.phone {
            Some(ph) => format!("सदस्यको नाम: {} ({ph})", data.owner_name),
            None => format!("सदस्यको नाम: {}", data.owner_name),
        };
        let suffix_text = " बाट संघको विधान बमोजिम";
        let main_w = measure_mixed_text(&main_party, 8.649, false);
        let suffix_w = measure_mixed_text(suffix_text, 7.068, false);
        if main_w + suffix_w <= detail_left_max {
            draw_mixed_text(
                &mut body_stream,
                &main_party,
                detail_left_x,
                y_detail,
                8.649,
                false,
                TextAlign::Left,
                INK_DARK,
            );
            draw_mixed_text(
                &mut body_stream,
                suffix_text,
                detail_left_x + main_w,
                y_detail,
                7.068,
                false,
                TextAlign::Left,
                INK_MUTED,
            );
            party_lines_count = 1;
        } else {
            let mut lines = wrap_mixed_text(&main_party, detail_left_max, 8.649, false);
            let last_w = lines
                .last()
                .map(|l| measure_mixed_text(l, 8.649, false))
                .unwrap_or(0.0);
            let last_idx = lines.len().saturating_sub(1);
            for (li, line) in lines.iter().enumerate() {
                draw_mixed_text(
                    &mut body_stream,
                    line,
                    detail_left_x,
                    y_detail - (li as f64) * detail_wrap_step,
                    8.649,
                    false,
                    TextAlign::Left,
                    INK_DARK,
                );
            }
            if last_w + suffix_w <= detail_left_max {
                draw_mixed_text(
                    &mut body_stream,
                    suffix_text,
                    detail_left_x + last_w,
                    y_detail - (last_idx as f64) * detail_wrap_step,
                    7.068,
                    false,
                    TextAlign::Left,
                    INK_MUTED,
                );
                party_lines_count = lines.len();
            } else {
                draw_mixed_text(
                    &mut body_stream,
                    suffix_text.trim_start(),
                    detail_left_x,
                    y_detail - (lines.len() as f64) * detail_wrap_step,
                    7.068,
                    false,
                    TextAlign::Left,
                    INK_MUTED,
                );
                lines.push(String::new());
                party_lines_count = lines.len();
            }
        }
    }

    let addr_text = format!("ठेगाना: {}", data.address);
    let addr_lines = wrap_mixed_text(&addr_text, detail_right_max, 8.556, false);
    for (li, line) in addr_lines.iter().enumerate() {
        draw_mixed_text(
            &mut body_stream,
            line,
            detail_right_x,
            y_detail - (li as f64) * detail_wrap_step,
            8.556,
            false,
            TextAlign::Left,
            INK_DARK,
        );
    }
    let split_extra = party_lines_count.max(addr_lines.len()).saturating_sub(1);
    y_detail -= detail_step + (split_extra as f64) * detail_wrap_step;

    if data.is_general_bill {
        if let Some(ref cpan) = data.customer_pan {
            let line = format!("पान नं.: {cpan}");
            draw_mixed_text(
                &mut body_stream,
                &line,
                detail_left_x,
                y_detail,
                8.649,
                false,
                TextAlign::Left,
                INK_DARK,
            );
            y_detail -= detail_step;
        }
    } else {
        if let Some(ref op) = data.operator_name {
            let op_line = format!("संचालकको नाम: {op}");
            let op_lines = wrap_mixed_text(&op_line, detail_full_max, 8.649, false);
            for (li, line) in op_lines.iter().enumerate() {
                draw_mixed_text(
                    &mut body_stream,
                    line,
                    detail_left_x,
                    y_detail - (li as f64) * detail_wrap_step,
                    8.649,
                    false,
                    TextAlign::Left,
                    INK_DARK,
                );
            }
            y_detail -= detail_step + (op_lines.len().saturating_sub(1) as f64) * detail_wrap_step;
        }

        let veh_line = match &data.vehicle_type {
            Some(vt) => format!("सवारी नं.  {} ({vt})", data.vehicle_number),
            None => format!("सवारी नं.  {}", data.vehicle_number),
        };
        let veh_lines = wrap_mixed_text(&veh_line, detail_full_max, 8.649, false);
        for (li, line) in veh_lines.iter().enumerate() {
            draw_mixed_text(
                &mut body_stream,
                line,
                detail_left_x,
                y_detail - (li as f64) * detail_wrap_step,
                8.649,
                false,
                TextAlign::Left,
                INK_DARK,
            );
        }
        y_detail -= detail_step + (veh_lines.len().saturating_sub(1) as f64) * detail_wrap_step;
    }

    let fy_line = if !data.period_start_bs.is_empty() || !data.period_end_bs.is_empty() {
        if data.is_general_bill {
            format!(
                "आर्थिक वर्ष:  {} को लागि मिति {} देखि {} सम्म",
                data.fiscal_year, data.period_start_bs, data.period_end_bs
            )
        } else {
            format!(
                "आर्थिक वर्ष:  {} को लागि मिति {} देखि {} सम्मको निम्नानुसार रकम प्राप्त भयो",
                data.fiscal_year, data.period_start_bs, data.period_end_bs
            )
        }
    } else if data.is_general_bill {
        format!("आर्थिक वर्ष:  {}", data.fiscal_year)
    } else {
        format!(
            "आर्थिक वर्ष:  {} को लागि निम्नानुसार रकम प्राप्त भयो",
            data.fiscal_year
        )
    };
    let fy_lines = wrap_mixed_text(&fy_line, detail_full_max, 8.277, false);
    for (li, line) in fy_lines.iter().enumerate() {
        draw_mixed_text(
            &mut body_stream,
            line,
            detail_left_x,
            y_detail - (li as f64) * detail_wrap_step,
            8.277,
            false,
            TextAlign::Left,
            INK_BODY,
        );
    }
    let last_detail_y = y_detail - (fy_lines.len().saturating_sub(1) as f64) * detail_wrap_step;

    // ================= ITEMS TABLE (starts at last_detail_y - 4.93 == 270.12 for 3 lines) =================
    let col_widths = [29.600_f64, 361.2946, 54.9714, 62.0190, 53.5620];
    let col_x = [
        MARGIN,
        MARGIN + col_widths[0],
        MARGIN + col_widths[0] + col_widths[1],
        MARGIN + col_widths[0] + col_widths[1] + col_widths[2],
        MARGIN + col_widths[0] + col_widths[1] + col_widths[2] + col_widths[3],
        RIGHT_EDGE,
    ];

    let table_top = last_detail_y - 4.93;
    let mut y_cursor = table_top;

    // Header row (height = 14.095)
    let hdr_h = 14.0952;
    let hdr_bottom = y_cursor - hdr_h;
    let headers = ["सि.नं.", "रसिद विवरण", "रकम दर", "जम्मा रकम", "कैफियत"];
    for c in 0..5 {
        draw_mixed_text(
            &mut body_stream,
            headers[c],
            col_x[c] + col_widths[c] / 2.0,
            hdr_bottom + 4.23,
            8.928,
            true,
            TextAlign::Center,
            INK_DARK,
        );
    }
    draw_line(&mut body_stream, MARGIN, hdr_bottom, RIGHT_EDGE, hdr_bottom, 0.8);
    y_cursor = hdr_bottom;

    // Item rows (no horizontal lines between rows; outer box + full-height column dividers drawn below)
    let single_row_h = if data.items.len() > 6 { 13.5 } else { 18.32 };
    let row_wrap_step = 10.8;
    for item in &data.items {
        let desc_lines = wrap_mixed_text(&item.description, col_widths[1] - 10.0, 8.649, false);
        let rem_lines = wrap_mixed_text(&item.remarks, col_widths[4] - 8.0, 8.091, false);
        let max_lines = desc_lines.len().max(rem_lines.len()).max(1);
        let row_h = if max_lines == 1 {
            single_row_h
        } else {
            (max_lines as f64 * row_wrap_step + 7.5).max(single_row_h)
        };
        let row_bottom = y_cursor - row_h;

        let text_top_y = if max_lines == 1 {
            row_bottom + (row_h - 6.0) / 2.0
        } else {
            y_cursor - 10.5
        };

        draw_mixed_text(
            &mut body_stream,
            &item.sn,
            col_x[0] + col_widths[0] / 2.0,
            text_top_y,
            8.649,
            false,
            TextAlign::Center,
            INK_DARK,
        );
        for (li, line) in desc_lines.iter().enumerate() {
            draw_mixed_text(
                &mut body_stream,
                line,
                col_x[1] + 5.3,
                text_top_y - (li as f64) * row_wrap_step,
                8.649,
                false,
                TextAlign::Left,
                INK_DARK,
            );
        }
        draw_mixed_text(
            &mut body_stream,
            &item.rate,
            col_x[3] - 5.5,
            text_top_y,
            8.649,
            false,
            TextAlign::Right,
            INK_DARK,
        );
        draw_mixed_text(
            &mut body_stream,
            &item.amount,
            col_x[4] - 5.5,
            text_top_y,
            8.649,
            false,
            TextAlign::Right,
            INK_DARK,
        );
        for (li, line) in rem_lines.iter().enumerate() {
            if !line.is_empty() {
                draw_mixed_text(
                    &mut body_stream,
                    line,
                    col_x[4] + col_widths[4] / 2.0,
                    text_top_y - (li as f64) * row_wrap_step,
                    8.091,
                    false,
                    TextAlign::Center,
                    INK_BODY,
                );
            }
        }

        y_cursor = row_bottom;
    }

    // Optional Discount Row (top horizontal rule 0.8 w)
    if data.has_discount {
        draw_line(&mut body_stream, MARGIN, y_cursor, RIGHT_EDGE, y_cursor, 0.8);
        let disc_h = 14.80;
        let disc_bottom = y_cursor - disc_h;
        draw_mixed_text(
            &mut body_stream,
            "छुट:",
            col_x[0] + col_widths[0] / 2.0,
            disc_bottom + 4.5,
            8.091,
            false,
            TextAlign::Center,
            INK_BODY,
        );
        let neg_disc = format!("-{}", data.discount_formatted);
        draw_mixed_text(
            &mut body_stream,
            &neg_disc,
            col_x[3] - 5.5,
            disc_bottom + 4.5,
            8.649,
            false,
            TextAlign::Right,
            INK_DARK,
        );
        draw_mixed_text(
            &mut body_stream,
            &neg_disc,
            col_x[4] - 5.5,
            disc_bottom + 4.5,
            8.649,
            false,
            TextAlign::Right,
            INK_DARK,
        );
        y_cursor = disc_bottom;
    }

    // Optional VAT Row (top horizontal rule 0.8 w)
    if data.has_vat {
        draw_line(&mut body_stream, MARGIN, y_cursor, RIGHT_EDGE, y_cursor, 0.8);
        let vat_h = 14.80;
        let vat_bottom = y_cursor - vat_h;
        let vat_desc = match data.vat_rate_pct {
            Some(pct) => {
                let pct_str = if (pct.fract()).abs() < 1e-6 {
                    format!("{}", pct.round() as i64)
                } else {
                    let s = format!("{pct:.2}");
                    s.trim_end_matches('0').trim_end_matches('.').to_string()
                };
                format!("मू.अ.कर (VAT {}%)", to_nepali_digits(&pct_str))
            }
            None => "मू.अ.कर (VAT)".to_string(),
        };
        draw_mixed_text(
            &mut body_stream,
            "कर:",
            col_x[0] + col_widths[0] / 2.0,
            vat_bottom + 4.5,
            8.091,
            false,
            TextAlign::Center,
            INK_BODY,
        );
        draw_mixed_text(
            &mut body_stream,
            &vat_desc,
            col_x[1] + 5.3,
            vat_bottom + 4.5,
            8.277,
            false,
            TextAlign::Left,
            INK_BODY,
        );
        draw_mixed_text(
            &mut body_stream,
            &data.vat_formatted,
            col_x[4] - 5.5,
            vat_bottom + 4.5,
            8.649,
            false,
            TextAlign::Right,
            INK_DARK,
        );
        y_cursor = vat_bottom;
    }

    // Total Row (top horizontal rule 0.8 w)
    draw_line(&mut body_stream, MARGIN, y_cursor, RIGHT_EDGE, y_cursor, 0.8);
    let route_lines = if !data.is_general_bill && !data.vehicle_route.is_empty() {
        wrap_mixed_text(&data.vehicle_route, col_widths[1] - 10.0, 8.091, false)
    } else {
        vec![]
    };
    let route_line_count = route_lines.len().max(1);
    let total_h = if route_line_count == 1 {
        14.80
    } else {
        (route_line_count as f64 * row_wrap_step + 7.0).max(14.80)
    };
    let total_bottom = y_cursor - total_h;

    let total_base_y = if route_line_count == 1 {
        total_bottom + 4.6
    } else {
        y_cursor - 10.2
    };
    if !data.is_general_bill {
        draw_mixed_text(
            &mut body_stream,
            "रुट:",
            col_x[0] + col_widths[0] / 2.0,
            total_base_y,
            8.091,
            false,
            TextAlign::Center,
            INK_BODY,
        );
        for (li, line) in route_lines.iter().enumerate() {
            draw_mixed_text(
                &mut body_stream,
                line,
                col_x[1] + 5.3,
                total_base_y - (li as f64) * row_wrap_step,
                8.091,
                false,
                TextAlign::Left,
                INK_BODY,
            );
        }
    }
    draw_mixed_text(
        &mut body_stream,
        "जम्मा रु.",
        col_x[2] + col_widths[2] / 2.0,
        total_bottom + 4.46,
        8.835,
        true,
        TextAlign::Center,
        INK_DARK,
    );
    draw_mixed_text(
        &mut body_stream,
        &data.total_formatted,
        col_x[4] - 5.5,
        total_bottom + 4.28,
        9.021,
        true,
        TextAlign::Right,
        INK_DARK,
    );
    if data.show_copy_label {
        let copy_text = format!("प्रतिलिपि {}", data.copy_number_np);
        draw_mixed_text(
            &mut body_stream,
            &copy_text,
            col_x[4] + col_widths[4] / 2.0,
            total_bottom + 4.37,
            8.835,
            data.is_multi_copy,
            TextAlign::Center,
            INK_DARK,
        );
    }
    let table_bottom = total_bottom;
    y_cursor = table_bottom;

    // Outer table border (0.9 w) and internal full-height column dividers (0.7 w)
    draw_rect(
        &mut body_stream,
        MARGIN,
        table_bottom,
        CONTENT_WIDTH,
        table_top - table_bottom,
        0.9,
    );
    for &vx in &col_x[1..=4] {
        draw_line(&mut body_stream, vx, table_bottom, vx, table_top, 0.95);
    }

    // ================= REMARKS BOXES =================
    let rem_top = y_cursor - 4.93;
    let words_text = format!("अक्षरेपी: {} ।", data.amount_in_words_np);
    let words_lines = wrap_mixed_text(&words_text, CONTENT_WIDTH - 12.0, 8.277, false);
    let words_h = if words_lines.len() == 1 {
        12.686
    } else {
        (words_lines.len() as f64 * 10.8 + 4.5).max(12.686)
    };
    let words_bottom = rem_top - words_h;
    let words_y = if words_lines.len() == 1 {
        words_bottom + 3.4
    } else {
        rem_top - 9.5
    };
    for (li, line) in words_lines.iter().enumerate() {
        draw_mixed_text(
            &mut body_stream,
            line,
            23.26,
            words_y - (li as f64) * 10.8,
            8.277,
            false,
            TextAlign::Left,
            INK_BODY,
        );
    }

    let rem_box_text = format!("कैफियत: {}", data.note_or_payment_method);
    let rem_box_lines = wrap_mixed_text(&rem_box_text, CONTENT_WIDTH - 12.0, 8.277, false);
    let rem_box_h = if rem_box_lines.len() == 1 {
        12.686
    } else {
        (rem_box_lines.len() as f64 * 10.8 + 4.5).max(12.686)
    };
    let rem_box_bottom = words_bottom - rem_box_h;
    let rem_box_y = if rem_box_lines.len() == 1 {
        rem_box_bottom + 3.4
    } else {
        words_bottom - 9.5
    };
    for (li, line) in rem_box_lines.iter().enumerate() {
        draw_mixed_text(
            &mut body_stream,
            line,
            23.26,
            rem_box_y - (li as f64) * 10.8,
            8.277,
            false,
            TextAlign::Left,
            INK_BODY,
        );
    }
    draw_rect(
        &mut body_stream,
        MARGIN,
        rem_box_bottom,
        CONTENT_WIDTH,
        rem_top - rem_box_bottom,
        0.95,
    );
    draw_line(
        &mut body_stream,
        MARGIN,
        words_bottom,
        RIGHT_EDGE,
        words_bottom,
        0.95,
    );

    // ================= DYNAMIC PAGE HEIGHT & FOOTER =================
    const MIN_SIG_LINE_Y: f64 = 103.0895;
    const MIN_GAP_ABOVE_SIG: f64 = 20.0;
    let required_bottom = MIN_SIG_LINE_Y + MIN_GAP_ABOVE_SIG;
    let extra_h = if rem_box_bottom < required_bottom {
        required_bottom - rem_box_bottom
    } else {
        0.0
    };
    let page_height = PAGE_HEIGHT + extra_h;
    let sig_line_y = MIN_SIG_LINE_Y;

    let mut stream: Vec<u8> = Vec::with_capacity(body_stream.len() + 2048);

    // 1. Optional VOID watermark behind foreground content (with /GS_VOID 0.55 alpha)
    if data.is_voided {
        stream.extend_from_slice(b"q\n/GS_VOID gs\n");
        draw_mixed_text(
            &mut stream,
            "रद्द",
            CENTER_X,
            185.0 + extra_h / 2.0,
            72.0,
            true,
            TextAlign::Center,
            (0.68, 0.68, 0.68),
        );
        stream.extend_from_slice(b"Q\n");
    }

    // 2. Body shifted up by `extra_h` only when page height expanded
    if extra_h > 0.0 {
        stream.extend_from_slice(b"q\n1 0 0 1 0 ");
        write_pt(&mut stream, extra_h);
        stream.extend_from_slice(b" cm\n");
        stream.extend_from_slice(&body_stream);
        stream.extend_from_slice(b"Q\n");
    } else {
        stream.extend_from_slice(&body_stream);
    }

    // 3. Footer & Signatures anchored cleanly at the bottom of the page
    draw_line(&mut stream, 25.371, sig_line_y, 90.210, sig_line_y, 0.6);
    draw_line(&mut stream, 505.066, sig_line_y, 569.904, sig_line_y, 0.6);

    draw_mixed_text(
        &mut stream,
        "बुझाउनेको सही",
        25.371,
        sig_line_y - 10.571,
        8.277,
        true,
        TextAlign::Left,
        INK_DARK,
    );
    draw_mixed_text(
        &mut stream,
        "बुझिलिनेको सही",
        569.904,
        sig_line_y - 10.571,
        8.277,
        true,
        TextAlign::Right,
        INK_DARK,
    );

    draw_mixed_text(
        &mut stream,
        &data.printed_date_np,
        25.371,
        sig_line_y - 21.848,
        7.068,
        false,
        TextAlign::Left,
        INK_MUTED,
    );
    draw_mixed_text(
        &mut stream,
        &data.printed_time,
        CENTER_X,
        sig_line_y - 21.848,
        7.254,
        false,
        TextAlign::Center,
        INK_MUTED,
    );
    draw_mixed_text(
        &mut stream,
        &data.issued_by,
        569.904,
        sig_line_y - 21.848,
        7.161,
        false,
        TextAlign::Right,
        INK_MUTED,
    );

    let bytes = assemble_pdf_document(&stream, logo_jpeg, cached_logo_xobject, page_height)?;
    Ok((
        bytes,
        PdfLayoutMetrics {
            page_height,
            rem_box_bottom: rem_box_bottom + extra_h,
            sig_line_y,
            extra_h,
        },
    ))
}

struct StaticPdfFontAssets {
    compressed_font_len: usize,
    cid_dict_bytes: Vec<u8>,
    desc_dict_logo_bytes: Vec<u8>,
    desc_dict_no_logo_bytes: Vec<u8>,
    obj9_body: Vec<u8>,
    obj_font_body: Vec<u8>,
}

impl StaticPdfFontAssets {
    fn shared() -> Result<&'static Self, String> {
        static ASSETS: std::sync::OnceLock<Result<StaticPdfFontAssets, String>> =
            std::sync::OnceLock::new();
        ASSETS
            .get_or_init(|| {
                let ttf = ParsedTtfFont::shared();
                let tounicode_cmap = compress_zlib(&ttf.build_tounicode_cmap())?;
                let compressed_font = compress_zlib(FONTASY_TTF_BYTES)?;
                let mut ibuf = itoa::Buffer::new();

                let mut cid_dict_bytes = Vec::with_capacity(ttf.widths_1000.len() * 8 + 256);
                cid_dict_bytes.extend_from_slice(
                    b"<< /Type /Font /Subtype /CIDFontType2 /CIDToGIDMap /Identity /BaseFont /FONTASYHIMALITTNORMAL /CIDSystemInfo << /Registry (Adobe) /Ordering (Identity) /Supplement 0 >> /FontDescriptor 8 0 R /W [ 0 [ ",
                );
                for w in &ttf.widths_1000 {
                    write_pt(&mut cid_dict_bytes, *w);
                    cid_dict_bytes.push(b' ');
                }
                cid_dict_bytes.extend_from_slice(b"] ] >>");

                let scale = 1000.0 / (ttf.units_per_em.max(1) as f64);
                let build_desc_dict = |font_file_obj_num: usize| -> Vec<u8> {
                    let mut d = Vec::with_capacity(320);
                    d.extend_from_slice(b"<< /Type /FontDescriptor /FontName /FONTASYHIMALITTNORMAL /Flags 4 /FontBBox [");
                    write_pt(&mut d, (ttf.bbox[0] as f64) * scale);
                    d.push(b' ');
                    write_pt(&mut d, (ttf.bbox[1] as f64) * scale);
                    d.push(b' ');
                    write_pt(&mut d, (ttf.bbox[2] as f64) * scale);
                    d.push(b' ');
                    write_pt(&mut d, (ttf.bbox[3] as f64) * scale);
                    d.extend_from_slice(b"] /ItalicAngle 0 /Ascent ");
                    write_pt(&mut d, (ttf.ascent as f64) * scale);
                    d.extend_from_slice(b" /Descent ");
                    write_pt(&mut d, (ttf.descent as f64) * scale);
                    d.extend_from_slice(b" /CapHeight ");
                    write_pt(&mut d, (ttf.ascent as f64) * scale);
                    d.extend_from_slice(b" /XHeight 0 /StemV 0 /FontFile2 ");
                    let mut b = itoa::Buffer::new();
                    d.extend_from_slice(b.format(font_file_obj_num).as_bytes());
                    d.extend_from_slice(b" 0 R >>");
                    d
                };
                let desc_dict_logo_bytes = build_desc_dict(12);
                let desc_dict_no_logo_bytes = build_desc_dict(11);

                let mut obj9_body = Vec::with_capacity(tounicode_cmap.len() + 96);
                obj9_body.extend_from_slice(b"<< /Filter /FlateDecode /Length ");
                obj9_body.extend_from_slice(ibuf.format(tounicode_cmap.len()).as_bytes());
                obj9_body.extend_from_slice(b" >>\nstream\n");
                obj9_body.extend_from_slice(&tounicode_cmap);
                obj9_body.extend_from_slice(b"\nendstream");

                let compressed_font_len = compressed_font.len();
                let mut obj_font_body = Vec::with_capacity(compressed_font_len + 128);
                obj_font_body.extend_from_slice(b"<< /Filter /FlateDecode /Length ");
                obj_font_body.extend_from_slice(ibuf.format(compressed_font_len).as_bytes());
                obj_font_body.extend_from_slice(b" /Length1 ");
                obj_font_body.extend_from_slice(ibuf.format(FONTASY_TTF_BYTES.len()).as_bytes());
                obj_font_body.extend_from_slice(b" >>\nstream\n");
                obj_font_body.extend_from_slice(&compressed_font);
                obj_font_body.extend_from_slice(b"\nendstream");

                Ok(StaticPdfFontAssets {
                    compressed_font_len,
                    cid_dict_bytes,
                    desc_dict_logo_bytes,
                    desc_dict_no_logo_bytes,
                    obj9_body,
                    obj_font_body,
                })
            })
            .as_ref()
            .map_err(|e| e.clone())
    }
}

#[inline]
fn push_pdf_obj(pdf: &mut Vec<u8>, offsets: &mut Vec<usize>, num: usize, body: &[u8]) {
    offsets.push(pdf.len());
    let mut ibuf = itoa::Buffer::new();
    pdf.extend_from_slice(ibuf.format(num).as_bytes());
    pdf.extend_from_slice(b" 0 obj\n");
    pdf.extend_from_slice(body);
    pdf.extend_from_slice(b"\nendobj\n");
}

fn assemble_pdf_document(
    content_stream: &[u8],
    logo_jpeg: Option<(&[u8], u32, u32)>,
    cached_logo_xobject: Option<&[u8]>,
    page_height: f64,
) -> Result<Vec<u8>, String> {
    let assets = StaticPdfFontAssets::shared()?;
    let compressed_content = compress_zlib(content_stream)?;
    let mut ibuf = itoa::Buffer::new();

    let has_logo = cached_logo_xobject.is_some() || logo_jpeg.is_some();
    let font_file_obj_num = if has_logo { 12 } else { 11 };
    let logo_extra = cached_logo_xobject
        .map(|b| b.len())
        .or_else(|| logo_jpeg.map(|(j, _, _)| j.len() + 160))
        .unwrap_or(0);

    let mut pdf: Vec<u8> = Vec::with_capacity(
        assets.compressed_font_len + compressed_content.len() + logo_extra + 16 * 1024,
    );
    pdf.extend_from_slice(b"%PDF-1.4\n%\xE2\xE3\xCF\xD3\n");

    let mut offsets: Vec<usize> = Vec::with_capacity(14);
    offsets.push(0); // 1-based later

    // 1: Catalog
    push_pdf_obj(
        &mut pdf,
        &mut offsets,
        1,
        b"<< /Type /Catalog /Pages 2 0 R >>",
    );

    // 2: Pages
    push_pdf_obj(
        &mut pdf,
        &mut offsets,
        2,
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
    );

    // 3: Page
    offsets.push(pdf.len());
    pdf.extend_from_slice(b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 ");
    write_pt(&mut pdf, PAGE_WIDTH);
    pdf.push(b' ');
    write_pt(&mut pdf, page_height);
    pdf.extend_from_slice(b"] /Resources << /Font << /F1 4 0 R /F2 5 0 R /F3 6 0 R >>");
    if has_logo {
        pdf.extend_from_slice(b" /XObject << /Im1 11 0 R >>");
    }
    pdf.extend_from_slice(
        b" /ExtGState << /GS_VOID << /Type /ExtGState /ca 0.55 >> >> >> /Contents 10 0 R >>\nendobj\n",
    );

    // 4: Helvetica
    push_pdf_obj(
        &mut pdf,
        &mut offsets,
        4,
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>",
    );

    // 5: Helvetica-Bold
    push_pdf_obj(
        &mut pdf,
        &mut offsets,
        5,
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold /Encoding /WinAnsiEncoding >>",
    );

    // 6: Fontasy Type0
    push_pdf_obj(
        &mut pdf,
        &mut offsets,
        6,
        b"<< /Type /Font /Subtype /Type0 /BaseFont /FONTASYHIMALITTNORMAL /Encoding /Identity-H /DescendantFonts [7 0 R] /ToUnicode 9 0 R >>",
    );

    // 7: CIDFontType2
    push_pdf_obj(&mut pdf, &mut offsets, 7, &assets.cid_dict_bytes);

    // 8: FontDescriptor
    let desc_bytes = if has_logo {
        &assets.desc_dict_logo_bytes
    } else {
        &assets.desc_dict_no_logo_bytes
    };
    push_pdf_obj(&mut pdf, &mut offsets, 8, desc_bytes);

    // 9: ToUnicode CMap stream
    push_pdf_obj(&mut pdf, &mut offsets, 9, &assets.obj9_body);

    // 10: Content stream
    offsets.push(pdf.len());
    pdf.extend_from_slice(b"10 0 obj\n<< /Filter /FlateDecode /Length ");
    pdf.extend_from_slice(ibuf.format(compressed_content.len()).as_bytes());
    pdf.extend_from_slice(b" >>\nstream\n");
    pdf.extend_from_slice(&compressed_content);
    pdf.extend_from_slice(b"\nendstream\nendobj\n");

    // 11: Logo Image (optional)
    if let Some(xobj_body) = cached_logo_xobject {
        push_pdf_obj(&mut pdf, &mut offsets, 11, xobj_body);
    } else if let Some((jpeg, w, h)) = logo_jpeg {
        let xobj_body = build_logo_xobject_body(jpeg, w, h);
        push_pdf_obj(&mut pdf, &mut offsets, 11, &xobj_body);
    }

    // 12 (or 11): FontFile2 stream
    push_pdf_obj(&mut pdf, &mut offsets, font_file_obj_num, &assets.obj_font_body);

    // Cross-reference table
    let xref_offset = pdf.len();
    let total_objs = offsets.len();
    pdf.extend_from_slice(b"xref\n0 ");
    pdf.extend_from_slice(ibuf.format(total_objs).as_bytes());
    pdf.extend_from_slice(b"\n0000000000 65535 f \n");
    for &off in &offsets[1..] {
        let mut entry = *b"0000000000 00000 n \n";
        let mut n = off;
        for pos in (0..10).rev() {
            entry[pos] = b'0' + (n % 10) as u8;
            n /= 10;
        }
        pdf.extend_from_slice(&entry);
    }
    pdf.extend_from_slice(b"trailer\n<< /Size ");
    pdf.extend_from_slice(ibuf.format(total_objs).as_bytes());
    pdf.extend_from_slice(b" /Root 1 0 R >>\nstartxref\n");
    pdf.extend_from_slice(ibuf.format(xref_offset).as_bytes());
    pdf.extend_from_slice(b"\n%%EOF\n");

    Ok(pdf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::branch_registry::BranchReceiptTemplate;
    use crate::helvetica_metrics::encode_winansi_hex;
    use crate::PdfRenderJob;
    use flate2::read::ZlibDecoder;
    use std::io::Read;

    fn extract_content_stream(pdf: &[u8]) -> String {
        let marker = b"10 0 obj\n";
        let pos = pdf
            .windows(marker.len())
            .position(|w| w == marker)
            .expect("10 0 obj present");
        let after = &pdf[pos + marker.len()..];
        let s_marker = b"stream\n";
        let s_pos = after
            .windows(s_marker.len())
            .position(|w| w == s_marker)
            .expect("stream start")
            + s_marker.len();
        let e_marker = b"\nendstream";
        let e_pos = after[s_pos..]
            .windows(e_marker.len())
            .position(|w| w == e_marker)
            .expect("endstream");
        let mut decoder = ZlibDecoder::new(&after[s_pos..s_pos + e_pos]);
        let mut out = String::new();
        decoder.read_to_string(&mut out).expect("decompress stream");
        out
    }

    fn job_with_payload(bill_payload: serde_json::Value) -> PdfRenderJob {
        PdfRenderJob {
            job_id: "job-pdf-test".to_string(),
            bill_id: 999,
            billing_id: "BILL-999".to_string(),
            lodbod_payment_reference_id: "LB-999".to_string(),
            esewa_transaction_id: "ESW-999".to_string(),
            vehicle_id: "99".to_string(),
            vehicle_number: "BA PRA-06-001-KHA-0903".to_string(),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            receipt_number: "2.999".to_string(),
            paid_amount: "0.00".to_string(),
            currency: "NPR".to_string(),
            processed_at: "2026-12-18T12:03:24+05:45".to_string(),
            bill_payload,
        }
    }

    #[test]
    fn test_vat_row_rendered_and_normal_page_height_unchanged() {
        let branding = BranchReceiptTemplate::loadboard_sthaniya_default()
            .manifest
            .branding;
        let data = ReceiptRenderData::from_job(
            &job_with_payload(serde_json::json!({
                "fiscalYear": "2083/84",
                "items": [{ "title": "सेवा शुल्क", "amount": 1000.0 }],
                "subtotal": 1000.0,
                "vatAmount": 130.0,
                "vatRatePct": 13.0,
                "total": 1130.0,
                "paymentMethod": "नगद",
                "note": "वापसी नहुने"
            })),
            &branding,
        );
        let (bytes, metrics) =
            render_narayani_receipt_pdf_inner(&data, None, None).expect("render PDF with VAT");
        assert!((metrics.page_height - PAGE_HEIGHT).abs() < 1e-6);
        assert_eq!(metrics.extra_h, 0.0);
        assert!(metrics.rem_box_bottom >= metrics.sig_line_y + 20.0 - 1e-4);

        let raw = String::from_utf8_lossy(&bytes);
        assert!(raw.contains("/MediaBox [0 0 595.276 419.528]"));

        let stream = extract_content_stream(&bytes);
        assert!(
            stream.contains(&encode_winansi_hex(" (VAT ")),
            "expected VAT row label in content stream"
        );
        let ttf = ParsedTtfFont::shared();
        let vat_amt_hex = ttf.encode_identity_h_hex(&fontasy_from_unicode("१३०"));
        assert!(
            stream.contains(&format!("<{vat_amt_hex}>")),
            "expected formatted VAT amount in content stream"
        );
        let pm_hex = ttf.encode_identity_h_hex(&fontasy_from_unicode("नगद"));
        assert!(
            stream.contains(&format!("<{pm_hex}>")),
            "expected paymentMethod in remarks box"
        );
        assert!(
            stream.contains(&encode_winansi_hex(" | ")),
            "expected pipe separator in remarks box"
        );
    }

    #[test]
    fn test_many_rows_expand_page_height_without_signature_overlap() {
        let branding = BranchReceiptTemplate::loadboard_sthaniya_default()
            .manifest
            .branding;
        for row_count in [15usize, 25usize] {
            let items: Vec<serde_json::Value> = (1..=row_count)
                .map(|i| {
                    serde_json::json!({
                        "feeHeadId": format!("FH-{i:02}"),
                        "title": format!("शुल्क शीर्षक {i}"),
                        "amount": 100.0 * (i as f64)
                    })
                })
                .collect();
            let data = ReceiptRenderData::from_job(
                &job_with_payload(serde_json::json!({
                    "fiscalYear": "2083/84",
                    "items": items,
                    "vatAmount": 130.0,
                    "vatRatePct": 13.0,
                    "paymentMethod": "नगद",
                    "note": "धेरै पङ्क्ति परीक्षण"
                })),
                &branding,
            );
            let (bytes, metrics) =
                render_narayani_receipt_pdf_inner(&data, None, None).expect("render tall PDF");
            assert!(
                metrics.page_height > PAGE_HEIGHT,
                "expected expanded page height for {row_count} rows, got {}",
                metrics.page_height
            );
            assert!(
                metrics.extra_h > 0.0,
                "expected positive extra_h shift for {row_count} rows"
            );
            assert!(
                metrics.rem_box_bottom >= metrics.sig_line_y + 20.0 - 1e-4,
                "remarks box ({}) collided with signature line ({}) for {row_count} rows",
                metrics.rem_box_bottom,
                metrics.sig_line_y
            );
            assert!(
                metrics.sig_line_y - 21.848 > 0.0,
                "footer printed metadata clipped below page bottom"
            );

            let expected_box = format!(
                "/MediaBox [0 0 {} {}]",
                pt(PAGE_WIDTH),
                pt(metrics.page_height)
            );
            assert!(
                String::from_utf8_lossy(&bytes).contains(&expected_box),
                "PDF MediaBox missing expanded height {expected_box}"
            );
            let stream = extract_content_stream(&bytes);
            assert!(
                stream.contains(&format!("1 0 0 1 0 {} cm", pt(metrics.extra_h))),
                "content stream missing vertical shift for expanded page"
            );
            assert!(stream.contains("103.0895"));
        }
    }

    #[test]
    fn test_write_pt_matches_fixed_point_formatting() {
        assert_eq!(pt(0.0), "0");
        assert_eq!(pt(-0.0), "0");
        assert_eq!(pt(1.0), "1");
        assert_eq!(pt(595.276), "595.276");
        assert_eq!(pt(16.914286), "16.914286");
        assert_eq!(pt(-12.340000), "-12.34");
    }
}
