use crate::fontasy::{
    fontasy_from_unicode, split_script_segments, ParsedTtfFont, ScriptSegment, FONTASY_TTF_BYTES,
};
use crate::helvetica_metrics::{encode_winansi_hex, measure_helvetica};
use crate::receipt_data::ReceiptRenderData;
use flate2::write::ZlibEncoder;
use flate2::Compression;
use std::fmt::Write as _;
use std::io::Write as _;

const PAGE_WIDTH: f64 = 841.89;
const PAGE_HEIGHT: f64 = 595.28;
const MARGIN: f64 = 32.0;
const CONTENT_WIDTH: f64 = 777.89; // 841.89 - 64.0
const RIGHT_EDGE: f64 = PAGE_WIDTH - MARGIN; // 809.89
const CENTER_X: f64 = PAGE_WIDTH / 2.0; // 420.945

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

    let mut lines = Vec::new();
    let mut current = String::new();

    for word in trimmed.split_whitespace() {
        let candidate = if current.is_empty() {
            word.to_string()
        } else {
            format!("{current} {word}")
        };
        if measure_mixed_text(&candidate, size_pt, bold) <= max_width {
            current = candidate;
        } else if current.is_empty() {
            // Single oversized token: split character-by-character.
            let mut chunk = String::new();
            for ch in word.chars() {
                let mut next = chunk.clone();
                next.push(ch);
                if measure_mixed_text(&next, size_pt, bold) > max_width && !chunk.is_empty() {
                    lines.push(chunk);
                    chunk = ch.to_string();
                } else {
                    chunk = next;
                }
            }
            current = chunk;
        } else {
            lines.push(current);
            current = word.to_string();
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

fn pt(v: f64) -> String {
    let rounded = (v * 1_000_000.0).round() / 1_000_000.0;
    if (rounded.fract()).abs() < 1e-6 {
        format!("{}", rounded.round() as i64)
    } else {
        let s = format!("{rounded:.6}");
        s.trim_end_matches('0').trim_end_matches('.').to_string()
    }
}

fn draw_mixed_text(
    stream: &mut String,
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
                let hex = ttf.encode_identity_h_hex(&fontasy);
                let _ = writeln!(
                    stream,
                    "q\nBT\n{} {} {} rg\n/F3 {} Tf\n1 0 0 1 {} {} Tm\n<{hex}> Tj\nET\nQ",
                    pt(rgb.0),
                    pt(rgb.1),
                    pt(rgb.2),
                    pt(size_pt),
                    pt(cursor_x),
                    pt(baseline_y),
                );
                cursor_x += width_pt;
            }
            PreparedSegment::Latin {
                text,
                bold,
                width_pt,
            } => {
                let hex = encode_winansi_hex(&text);
                let font_res = if bold { "/F2" } else { "/F1" };
                let _ = writeln!(
                    stream,
                    "q\nBT\n{} {} {} rg\n{font_res} {} Tf\n1 0 0 1 {} {} Tm\n<{hex}> Tj\nET\nQ",
                    pt(rgb.0),
                    pt(rgb.1),
                    pt(rgb.2),
                    pt(size_pt),
                    pt(cursor_x),
                    pt(baseline_y),
                );
                cursor_x += width_pt;
            }
        }
    }
}

fn draw_line(stream: &mut String, x1: f64, y1: f64, x2: f64, y2: f64, line_width: f64) {
    let _ = writeln!(
        stream,
        "q\n0.12 0.12 0.12 RG\n{} w\n[] 0 d\n{} {} m\n{} {} l\nS\nQ",
        pt(line_width),
        pt(x1),
        pt(y1),
        pt(x2),
        pt(y2)
    );
}

fn draw_rect(stream: &mut String, x: f64, bottom_y: f64, w: f64, h: f64, line_width: f64) {
    let _ = writeln!(
        stream,
        "q\n0.12 0.12 0.12 RG\n{} w\n[] 0 d\n1 0 0 1 {} {} cm\n0 0 m\n0 {} l\n{} {} l\n{} 0 l\nh\nS\nQ",
        pt(line_width),
        pt(x),
        pt(bottom_y),
        pt(h),
        pt(w),
        pt(h),
        pt(w)
    );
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

/// Render a pixel-accurate Narayani Receipt A4 Landscape PDF (`841.89 x 595.28 pt`)
/// matching the Priority 1 reference PDF layout, PAN/reg positioning, and embedded Fontasy font + JPEG logo.
pub fn render_narayani_receipt_pdf(
    data: &ReceiptRenderData,
    logo_jpeg: Option<(&[u8], u32, u32)>,
) -> Result<Vec<u8>, String> {
    let ink = (0.08, 0.08, 0.08);
    let mut stream = String::with_capacity(16 * 1024);

    // 1. Optional VOID watermark behind foreground content (with /GS_VOID 0.55 alpha)
    if data.is_voided {
        stream.push_str("q\n/GS_VOID gs\n");
        draw_mixed_text(
            &mut stream,
            "रद्द",
            CENTER_X,
            269.0,
            100.0,
            true,
            TextAlign::Center,
            (0.68, 0.68, 0.68),
        );
        stream.push_str("Q\n");
    }

    // ================= HEADER (top 595.28 -> 475.28) =================
    if let Some(ref reg) = data.registration_number {
        let reg_label = format!("द.नं. {reg}");
        draw_mixed_text(
            &mut stream,
            &reg_label,
            MARGIN,
            561.78,
            9.5,
            false,
            TextAlign::Left,
            ink,
        );
    }

    // Logo fitted within 62x62 box at left=72, top=552.28 (vertically centered like Priority 1 PDF)
    if let Some((_, w, h)) = logo_jpeg {
        let max_dim = 62.0;
        let scale = (max_dim / (w.max(1) as f64)).min(max_dim / (h.max(1) as f64));
        let draw_w = (w as f64) * scale;
        let draw_h = (h as f64) * scale;
        let logo_x = MARGIN + 40.0 + (max_dim - draw_w) / 2.0; // 72.0 when square-ish
        let box_bottom = 552.28 - max_dim; // 490.28
        let logo_y = box_bottom + (max_dim - draw_h) / 2.0; // 490.833571 for 1120x1100
        let _ = writeln!(
            stream,
            "q\n1 0 0 1 {} {} cm\n{} 0 0 {} 0 0 cm\n/Im1 Do\nQ",
            pt(logo_x),
            pt(logo_y),
            pt(draw_w),
            pt(draw_h)
        );
    }

    // Top-right contact numbers box (x = 689.89)
    let contacts_x = PAGE_WIDTH - MARGIN - 120.0; // 689.89
    draw_mixed_text(
        &mut stream,
        "सम्पर्क नम्बरहरू:",
        contacts_x,
        555.28,
        9.0,
        true,
        TextAlign::Left,
        ink,
    );
    for (i, cb) in data.contact_branches.iter().enumerate() {
        let cy = 541.78 - (i as f64) * 12.0;
        let line = format!("{}: {}", cb.name, cb.phones);
        draw_mixed_text(
            &mut stream,
            &line,
            contacts_x,
            cy,
            8.5,
            false,
            TextAlign::Left,
            ink,
        );
    }

    // Centered Organization Header
    draw_mixed_text(
        &mut stream,
        &data.organization_name,
        CENTER_X,
        554.28,
        19.0,
        true,
        TextAlign::Center,
        ink,
    );
    draw_mixed_text(
        &mut stream,
        &data.office_address,
        CENTER_X,
        538.28,
        11.0,
        true,
        TextAlign::Center,
        ink,
    );
    draw_mixed_text(
        &mut stream,
        &data.regional_office_text,
        CENTER_X,
        523.78,
        9.5,
        false,
        TextAlign::Center,
        ink,
    );
    draw_mixed_text(
        &mut stream,
        &data.organization_purpose,
        CENTER_X,
        506.28,
        11.0,
        false,
        TextAlign::Center,
        ink,
    );
    draw_mixed_text(
        &mut stream,
        &data.receipt_title,
        CENTER_X,
        485.28,
        14.0,
        true,
        TextAlign::Center,
        ink,
    );

    draw_line(&mut stream, MARGIN, 475.28, RIGHT_EDGE, 475.28, 1.0);

    // ================= META STRIP (475.28 -> 448.28) =================
    let bill_label = format!("बिल नं. {} ({})", data.receipt_number, data.branch_name);
    draw_mixed_text(
        &mut stream,
        &bill_label,
        MARGIN + 8.0, // 40.0
        459.28,
        10.0,
        true,
        TextAlign::Left,
        ink,
    );

    if let Some(ref pan) = data.pan_number {
        let pan_label = format!("पान नं. {pan}");
        draw_mixed_text(
            &mut stream,
            &pan_label,
            CENTER_X,
            459.78,
            9.5,
            true,
            TextAlign::Center,
            ink,
        );
    }

    let date_label = format!("मिति {} ({})", data.billing_date_bs, data.created_time);
    draw_mixed_text(
        &mut stream,
        &date_label,
        RIGHT_EDGE - 8.0, // 801.89
        459.78,
        9.5,
        false,
        TextAlign::Right,
        ink,
    );

    draw_line(&mut stream, MARGIN, 448.28, RIGHT_EDGE, 448.28, 0.8);

    // ================= DETAILS BLOCK (starts y = 428.28) =================
    let detail_left_x = MARGIN + 10.0; // 42.0
    let detail_right_x = MARGIN + 10.0 + (CONTENT_WIDTH - 20.0) * 0.54 + 6.0; // 456.06
    let detail_left_max = detail_right_x - detail_left_x - 10.0;
    let detail_right_max = RIGHT_EDGE - 10.0 - detail_right_x;
    let detail_full_max = RIGHT_EDGE - 10.0 - detail_left_x;

    let mut y_detail = 428.28;

    let party_text = if data.is_general_bill {
        match &data.phone {
            Some(ph) => format!("ग्राहकको नाम: {} ({ph})", data.customer_name),
            None => format!("ग्राहकको नाम: {}", data.customer_name),
        }
    } else {
        match &data.phone {
            Some(ph) => format!(
                "सदस्यको नाम: {} ({ph}) बाट संघको विधान बमोजिम",
                data.owner_name
            ),
            None => format!("सदस्यको नाम: {} बाट संघको विधान बमोजिम", data.owner_name),
        }
    };
    let addr_text = format!("ठेगाना: {}", data.address);

    let party_lines = wrap_mixed_text(&party_text, detail_left_max, 10.0, false);
    let addr_lines = wrap_mixed_text(&addr_text, detail_right_max, 10.0, false);
    for (li, line) in party_lines.iter().enumerate() {
        draw_mixed_text(
            &mut stream,
            line,
            detail_left_x,
            y_detail - (li as f64) * 14.0,
            10.0,
            false,
            TextAlign::Left,
            ink,
        );
    }
    for (li, line) in addr_lines.iter().enumerate() {
        draw_mixed_text(
            &mut stream,
            line,
            detail_right_x,
            y_detail - (li as f64) * 14.0,
            10.0,
            false,
            TextAlign::Left,
            ink,
        );
    }
    let split_extra = party_lines.len().max(addr_lines.len()).saturating_sub(1);
    y_detail -= 19.0 + (split_extra as f64) * 14.0;

    if data.is_general_bill {
        if let Some(ref cpan) = data.customer_pan {
            let line = format!("पान नं.: {cpan}");
            draw_mixed_text(
                &mut stream,
                &line,
                detail_left_x,
                y_detail,
                10.0,
                false,
                TextAlign::Left,
                ink,
            );
            y_detail -= 19.0;
        }
    } else {
        if let Some(ref op) = data.operator_name {
            let op_line = format!("संचालकको नाम: {op}");
            for line in wrap_mixed_text(&op_line, detail_full_max, 10.0, false) {
                draw_mixed_text(
                    &mut stream,
                    &line,
                    detail_left_x,
                    y_detail,
                    10.0,
                    false,
                    TextAlign::Left,
                    ink,
                );
                y_detail -= 14.0;
            }
            y_detail -= 5.0;
        }

        let veh_line = match &data.vehicle_type {
            Some(vt) => format!("सवारी नं.: {} ({vt})", data.vehicle_number),
            None => format!("सवारी नं.: {}", data.vehicle_number),
        };
        let veh_lines = wrap_mixed_text(&veh_line, detail_full_max, 10.0, false);
        for (li, line) in veh_lines.iter().enumerate() {
            draw_mixed_text(
                &mut stream,
                line,
                detail_left_x,
                y_detail - (li as f64) * 14.0,
                10.0,
                false,
                TextAlign::Left,
                ink,
            );
        }
        y_detail -= 19.0 + (veh_lines.len().saturating_sub(1) as f64) * 14.0;
    }

    let fy_line = if !data.period_start_bs.is_empty() || !data.period_end_bs.is_empty() {
        if data.is_general_bill {
            format!(
                "आर्थिक वर्ष: {} को लागि मिति {} देखि {} सम्म",
                data.fiscal_year, data.period_start_bs, data.period_end_bs
            )
        } else {
            format!(
                "आर्थिक वर्ष: {} को लागि मिति {} देखि {} सम्म संघको नियमानुसार रकम प्राप्त भयो",
                data.fiscal_year, data.period_start_bs, data.period_end_bs
            )
        }
    } else if data.is_general_bill {
        format!("आर्थिक वर्ष: {}", data.fiscal_year)
    } else {
        format!(
            "आर्थिक वर्ष: {} संघको नियमानुसार रकम प्राप्त भयो",
            data.fiscal_year
        )
    };
    let fy_lines = wrap_mixed_text(&fy_line, detail_full_max, 10.0, false);
    for (li, line) in fy_lines.iter().enumerate() {
        draw_mixed_text(
            &mut stream,
            line,
            detail_left_x,
            y_detail - (li as f64) * 14.0,
            10.0,
            false,
            TextAlign::Left,
            ink,
        );
    }
    let last_detail_y = y_detail - (fy_lines.len().saturating_sub(1) as f64) * 14.0;

    // ================= ITEMS TABLE (starts at last_detail_y - 11.0 == 379.28 for 3 lines) =================
    let col_widths = [42.0_f64, 435.89, 95.0, 95.0, 110.0];
    let col_x = [
        MARGIN,                              // 32.0
        MARGIN + col_widths[0],              // 74.0
        MARGIN + col_widths[0] + col_widths[1], // 509.89
        MARGIN + col_widths[0] + col_widths[1] + col_widths[2], // 604.89
        MARGIN + col_widths[0] + col_widths[1] + col_widths[2] + col_widths[3], // 699.89
        RIGHT_EDGE,                          // 809.89
    ];

    let mut y_cursor = last_detail_y - 11.0;

    // Header row (height = 22.0)
    let hdr_h = 22.0;
    let hdr_bottom = y_cursor - hdr_h;
    let headers = ["सि.नं.", "रसिद विवरण", "रकम दर", "जम्मा रकम", "कैफियत"];
    for c in 0..5 {
        draw_rect(&mut stream, col_x[c], hdr_bottom, col_widths[c], hdr_h, 0.6);
        draw_mixed_text(
            &mut stream,
            headers[c],
            col_x[c] + col_widths[c] / 2.0,
            hdr_bottom + 7.5,
            10.0,
            true,
            TextAlign::Center,
            ink,
        );
    }
    y_cursor = hdr_bottom;

    // Item rows (verticalBordersOnly = true)
    for item in &data.items {
        let desc_lines = wrap_mixed_text(&item.description, col_widths[1] - 12.0, 9.5, false);
        let rem_lines = wrap_mixed_text(&item.remarks, col_widths[4] - 12.0, 9.5, false);
        let max_lines = desc_lines.len().max(rem_lines.len()).max(1);
        let row_h = (max_lines as f64 * 12.5 + 10.5).max(23.0);
        let row_bottom = y_cursor - row_h;

        let text_top_y = if max_lines == 1 {
            row_bottom + 8.25
        } else {
            y_cursor - 13.0
        };

        draw_mixed_text(
            &mut stream,
            &item.sn,
            col_x[0] + col_widths[0] / 2.0,
            text_top_y,
            9.5,
            false,
            TextAlign::Center,
            ink,
        );
        for (li, line) in desc_lines.iter().enumerate() {
            draw_mixed_text(
                &mut stream,
                line,
                col_x[1] + 6.0,
                text_top_y - (li as f64) * 12.5,
                9.5,
                false,
                TextAlign::Left,
                ink,
            );
        }
        draw_mixed_text(
            &mut stream,
            &item.rate,
            col_x[3] - 6.0,
            text_top_y,
            9.5,
            false,
            TextAlign::Right,
            ink,
        );
        draw_mixed_text(
            &mut stream,
            &item.amount,
            col_x[4] - 6.0,
            text_top_y,
            9.5,
            false,
            TextAlign::Right,
            ink,
        );
        for (li, line) in rem_lines.iter().enumerate() {
            if !line.is_empty() {
                draw_mixed_text(
                    &mut stream,
                    line,
                    col_x[4] + col_widths[4] / 2.0,
                    text_top_y - (li as f64) * 12.5,
                    9.5,
                    false,
                    TextAlign::Center,
                    ink,
                );
            }
        }

        // Draw vertical column dividers only
        for &vx in &col_x {
            draw_line(&mut stream, vx, row_bottom, vx, y_cursor, 0.6);
        }

        y_cursor = row_bottom;
    }

    // Optional Discount Row (full cell borders)
    if data.has_discount {
        let disc_h = 23.0;
        let disc_bottom = y_cursor - disc_h;
        for c in 0..5 {
            draw_rect(&mut stream, col_x[c], disc_bottom, col_widths[c], disc_h, 0.6);
        }
        draw_mixed_text(
            &mut stream,
            "छुट:",
            col_x[0] + col_widths[0] / 2.0,
            disc_bottom + 8.25,
            9.5,
            false,
            TextAlign::Center,
            ink,
        );
        let neg_disc = format!("-{}", data.discount_formatted);
        draw_mixed_text(
            &mut stream,
            &neg_disc,
            col_x[3] - 6.0,
            disc_bottom + 8.25,
            9.5,
            false,
            TextAlign::Right,
            ink,
        );
        draw_mixed_text(
            &mut stream,
            &neg_disc,
            col_x[4] - 6.0,
            disc_bottom + 8.25,
            9.5,
            false,
            TextAlign::Right,
            ink,
        );
        y_cursor = disc_bottom;
    }

    // Total Row (full cell borders)
    let route_lines = if !data.is_general_bill && !data.vehicle_route.is_empty() {
        wrap_mixed_text(&data.vehicle_route, col_widths[1] - 12.0, 9.5, false)
    } else {
        vec![]
    };
    let route_line_count = route_lines.len().max(1);
    let total_h = (route_line_count as f64 * 12.5 + 11.5).max(24.0);
    let total_bottom = y_cursor - total_h;
    for c in 0..5 {
        draw_rect(&mut stream, col_x[c], total_bottom, col_widths[c], total_h, 0.6);
    }

    let total_base_y = if route_line_count == 1 {
        total_bottom + 8.75
    } else {
        y_cursor - 13.5
    };
    if !data.is_general_bill {
        draw_mixed_text(
            &mut stream,
            "रुट:",
            col_x[0] + col_widths[0] / 2.0,
            total_base_y,
            9.5,
            false,
            TextAlign::Center,
            ink,
        );
        for (li, line) in route_lines.iter().enumerate() {
            draw_mixed_text(
                &mut stream,
                line,
                col_x[1] + 6.0,
                total_base_y - (li as f64) * 12.5,
                9.5,
                false,
                TextAlign::Left,
                ink,
            );
        }
    }
    draw_mixed_text(
        &mut stream,
        "जम्मा रु.",
        col_x[3] - 6.0,
        total_bottom + 8.75,
        9.5,
        true,
        TextAlign::Right,
        ink,
    );
    draw_mixed_text(
        &mut stream,
        &data.total_formatted,
        col_x[4] - 6.0,
        total_bottom + 8.75,
        9.5,
        true,
        TextAlign::Right,
        ink,
    );
    if data.show_copy_label {
        let copy_text = format!("प्रतिलिपि {}", data.copy_number_np);
        draw_mixed_text(
            &mut stream,
            &copy_text,
            col_x[4] + col_widths[4] / 2.0,
            total_bottom + 8.75,
            9.5,
            data.is_multi_copy,
            TextAlign::Center,
            ink,
        );
    }
    y_cursor = total_bottom;

    // ================= REMARKS BOXES =================
    let words_text = format!("अक्षरमा: {}", data.amount_in_words_np);
    let words_lines = wrap_mixed_text(&words_text, CONTENT_WIDTH - 12.0, 9.5, false);
    let words_h = (words_lines.len() as f64 * 12.5 + 5.5).max(18.0);
    let words_bottom = y_cursor - words_h;
    draw_rect(&mut stream, MARGIN, words_bottom, CONTENT_WIDTH, words_h, 0.6);
    let words_y = if words_lines.len() == 1 {
        words_bottom + 5.5
    } else {
        y_cursor - 12.5
    };
    for (li, line) in words_lines.iter().enumerate() {
        draw_mixed_text(
            &mut stream,
            line,
            MARGIN + 6.0,
            words_y - (li as f64) * 12.5,
            9.5,
            false,
            TextAlign::Left,
            ink,
        );
    }
    y_cursor = words_bottom;

    let rem_box_text = format!("कैफियत: {}", data.note_or_payment_method);
    let rem_box_lines = wrap_mixed_text(&rem_box_text, CONTENT_WIDTH - 12.0, 9.5, false);
    let rem_box_h = (rem_box_lines.len() as f64 * 12.5 + 5.5).max(18.0);
    let rem_box_bottom = y_cursor - rem_box_h;
    draw_rect(
        &mut stream,
        MARGIN,
        rem_box_bottom,
        CONTENT_WIDTH,
        rem_box_h,
        0.6,
    );
    let rem_box_y = if rem_box_lines.len() == 1 {
        rem_box_bottom + 5.5
    } else {
        y_cursor - 12.5
    };
    for (li, line) in rem_box_lines.iter().enumerate() {
        draw_mixed_text(
            &mut stream,
            line,
            MARGIN + 6.0,
            rem_box_y - (li as f64) * 12.5,
            9.5,
            false,
            TextAlign::Left,
            ink,
        );
    }
    y_cursor = rem_box_bottom;

    // ================= FOOTER & SIGNATURES =================
    let sig_line_y = 148.0_f64.min((y_cursor - 24.0).max(52.0));
    draw_line(&mut stream, 42.0, sig_line_y, 134.0, sig_line_y, 0.7);
    draw_line(&mut stream, 717.89, sig_line_y, 809.89, sig_line_y, 0.7);

    draw_mixed_text(
        &mut stream,
        "बुझाउनेको सही",
        42.0,
        sig_line_y - 13.0,
        10.0,
        true,
        TextAlign::Left,
        ink,
    );
    draw_mixed_text(
        &mut stream,
        "बुझिलिनेको सही",
        799.89,
        sig_line_y - 13.0,
        10.0,
        true,
        TextAlign::Right,
        ink,
    );

    draw_mixed_text(
        &mut stream,
        &data.printed_date_en,
        42.0,
        sig_line_y - 29.5,
        8.5,
        false,
        TextAlign::Left,
        ink,
    );
    draw_mixed_text(
        &mut stream,
        &data.printed_time,
        CENTER_X,
        sig_line_y - 30.0,
        9.0,
        false,
        TextAlign::Center,
        ink,
    );
    draw_mixed_text(
        &mut stream,
        &data.issued_by,
        799.89,
        sig_line_y - 29.5,
        8.5,
        false,
        TextAlign::Right,
        ink,
    );

    assemble_pdf_document(stream.as_bytes(), logo_jpeg)
}

struct StaticPdfFontAssets {
    tounicode_cmap: Vec<u8>,
    compressed_font: Vec<u8>,
    widths_str: String,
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
                let mut widths_str = String::from("[ 0 [ ");
                for w in &ttf.widths_1000 {
                    let _ = write!(widths_str, "{} ", pt(*w));
                }
                widths_str.push_str("] ]");
                Ok(StaticPdfFontAssets {
                    tounicode_cmap,
                    compressed_font,
                    widths_str,
                })
            })
            .as_ref()
            .map_err(|e| e.clone())
    }
}

fn assemble_pdf_document(
    content_stream: &[u8],
    logo_jpeg: Option<(&[u8], u32, u32)>,
) -> Result<Vec<u8>, String> {
    let ttf = ParsedTtfFont::shared();
    let assets = StaticPdfFontAssets::shared()?;
    let compressed_content = compress_zlib(content_stream)?;
    let tounicode_cmap = &assets.tounicode_cmap;
    let compressed_font = &assets.compressed_font;
    let widths_str = &assets.widths_str;

    let has_logo = logo_jpeg.is_some();
    let font_file_obj_num = if has_logo { 12 } else { 11 };

    let mut pdf: Vec<u8> = Vec::with_capacity(compressed_font.len() + 64 * 1024);
    pdf.extend_from_slice(b"%PDF-1.4\n%\xE2\xE3\xCF\xD3\n");

    let mut offsets: Vec<usize> = vec![0]; // 1-based later

    let push_obj = |pdf: &mut Vec<u8>, offsets: &mut Vec<usize>, num: usize, body: &[u8]| {
        offsets.push(pdf.len());
        pdf.extend_from_slice(format!("{num} 0 obj\n").as_bytes());
        pdf.extend_from_slice(body);
        pdf.extend_from_slice(b"\nendobj\n");
    };

    // 1: Catalog
    push_obj(
        &mut pdf,
        &mut offsets,
        1,
        b"<< /Type /Catalog /Pages 2 0 R >>",
    );

    // 2: Pages
    push_obj(
        &mut pdf,
        &mut offsets,
        2,
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
    );

    // 3: Page
    let xobject_dict = if has_logo {
        " /XObject << /Im1 11 0 R >>"
    } else {
        ""
    };
    let page_dict = format!(
        "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {} {}] /Resources << /Font << /F1 4 0 R /F2 5 0 R /F3 6 0 R >>{xobject_dict} /ExtGState << /GS_VOID << /Type /ExtGState /ca 0.55 >> >> >> /Contents 10 0 R >>",
        pt(PAGE_WIDTH),
        pt(PAGE_HEIGHT)
    );
    push_obj(&mut pdf, &mut offsets, 3, page_dict.as_bytes());

    // 4: Helvetica
    push_obj(
        &mut pdf,
        &mut offsets,
        4,
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>",
    );

    // 5: Helvetica-Bold
    push_obj(
        &mut pdf,
        &mut offsets,
        5,
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold /Encoding /WinAnsiEncoding >>",
    );

    // 6: Fontasy Type0
    push_obj(
        &mut pdf,
        &mut offsets,
        6,
        b"<< /Type /Font /Subtype /Type0 /BaseFont /FONTASYHIMALITTNORMAL /Encoding /Identity-H /DescendantFonts [7 0 R] /ToUnicode 9 0 R >>",
    );

    // 7: CIDFontType2
    let cid_dict = format!(
        "<< /Type /Font /Subtype /CIDFontType2 /CIDToGIDMap /Identity /BaseFont /FONTASYHIMALITTNORMAL /CIDSystemInfo << /Registry (Adobe) /Ordering (Identity) /Supplement 0 >> /FontDescriptor 8 0 R /W {widths_str} >>"
    );
    push_obj(&mut pdf, &mut offsets, 7, cid_dict.as_bytes());

    // 8: FontDescriptor
    let scale = 1000.0 / (ttf.units_per_em.max(1) as f64);
    let desc_dict = format!(
        "<< /Type /FontDescriptor /FontName /FONTASYHIMALITTNORMAL /Flags 4 /FontBBox [{} {} {} {}] /ItalicAngle 0 /Ascent {} /Descent {} /CapHeight {} /XHeight 0 /StemV 0 /FontFile2 {font_file_obj_num} 0 R >>",
        pt((ttf.bbox[0] as f64) * scale),
        pt((ttf.bbox[1] as f64) * scale),
        pt((ttf.bbox[2] as f64) * scale),
        pt((ttf.bbox[3] as f64) * scale),
        pt((ttf.ascent as f64) * scale),
        pt((ttf.descent as f64) * scale),
        pt((ttf.ascent as f64) * scale),
    );
    push_obj(&mut pdf, &mut offsets, 8, desc_dict.as_bytes());

    // 9: ToUnicode CMap stream
    let mut obj9 = format!(
        "<< /Filter /FlateDecode /Length {} >>\nstream\n",
        tounicode_cmap.len()
    )
    .into_bytes();
    obj9.extend_from_slice(&tounicode_cmap);
    obj9.extend_from_slice(b"\nendstream");
    push_obj(&mut pdf, &mut offsets, 9, &obj9);

    // 10: Content stream
    let mut obj10 = format!(
        "<< /Filter /FlateDecode /Length {} >>\nstream\n",
        compressed_content.len()
    )
    .into_bytes();
    obj10.extend_from_slice(&compressed_content);
    obj10.extend_from_slice(b"\nendstream");
    push_obj(&mut pdf, &mut offsets, 10, &obj10);

    // 11: Logo Image (optional)
    if let Some((jpeg, w, h)) = logo_jpeg {
        let mut obj11 = format!(
            "<< /Type /XObject /Subtype /Image /Width {w} /Height {h} /ColorSpace /DeviceRGB /BitsPerComponent 8 /Filter /DCTDecode /Length {} >>\nstream\n",
            jpeg.len()
        )
        .into_bytes();
        obj11.extend_from_slice(jpeg);
        obj11.extend_from_slice(b"\nendstream");
        push_obj(&mut pdf, &mut offsets, 11, &obj11);
    }

    // 12 (or 11): FontFile2 stream
    let mut obj_font = format!(
        "<< /Filter /FlateDecode /Length {} /Length1 {} >>\nstream\n",
        compressed_font.len(),
        FONTASY_TTF_BYTES.len()
    )
    .into_bytes();
    obj_font.extend_from_slice(&compressed_font);
    obj_font.extend_from_slice(b"\nendstream");
    push_obj(&mut pdf, &mut offsets, font_file_obj_num, &obj_font);

    // Cross-reference table
    let xref_offset = pdf.len();
    let total_objs = offsets.len();
    pdf.extend_from_slice(format!("xref\n0 {total_objs}\n").as_bytes());
    pdf.extend_from_slice(b"0000000000 65535 f \n");
    for &off in &offsets[1..] {
        pdf.extend_from_slice(format!("{off:010} 00000 n \n").as_bytes());
    }
    pdf.extend_from_slice(
        format!(
            "trailer\n<< /Size {total_objs} /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n"
        )
        .as_bytes(),
    );

    Ok(pdf)
}
