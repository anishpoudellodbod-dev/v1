use super::common::sanitize_csv_cell_cow;
use super::fee_head_wise::FeeHeadWiseResponse;
use super::income::AmdaniExportRow;
use super::mahasang::{MahasangRow, MahasangSummary};
use super::member_transactions::MemberTransactionsResponse;
use super::vehicle_category::{VehicleCategoryRow, VehicleCategoryTotals};
use rust_xlsxwriter::{Format, Workbook};
use std::borrow::Cow;
use std::io::Write as _;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportFormat {
    Xlsx,
    Csv,
    Pdf,
}

#[derive(Debug, Clone)]
pub enum ExportError {
    UnsupportedFormat(String),
    PdfNotImplemented,
    GenerationFailed(String),
}

#[derive(Debug, Clone)]
pub struct ExportOutput {
    pub content_type: &'static str,
    pub filename: String,
    pub bytes: Vec<u8>,
}

pub fn parse_export_format(raw: Option<&str>, allow_csv: bool) -> Result<ExportFormat, ExportError> {
    let f = raw.unwrap_or("xlsx").trim().to_ascii_lowercase();
    match f.as_str() {
        "" | "xlsx" => Ok(ExportFormat::Xlsx),
        "csv" if allow_csv => Ok(ExportFormat::Csv),
        "pdf" => Ok(ExportFormat::Pdf),
        other => Err(ExportError::UnsupportedFormat(format!(
            "Unsupported export format '{other}'"
        ))),
    }
}

enum ExportCell<'a> {
    Empty,
    Text(Cow<'a, str>),
    Num(f64),
    Int(i64),
}

struct StackFmtBuf {
    buf: [u8; 64],
    len: usize,
}

impl StackFmtBuf {
    #[inline]
    fn new() -> Self {
        Self {
            buf: [0u8; 64],
            len: 0,
        }
    }

    #[inline]
    fn as_str(&self) -> &str {
        // SAFETY: only ASCII UTF-8 bytes are written via `fmt::Write`/`io::Write`.
        unsafe { std::str::from_utf8_unchecked(&self.buf[..self.len]) }
    }
}

impl std::io::Write for StackFmtBuf {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let avail = self.buf.len() - self.len;
        if data.len() > avail {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "stack fmt buffer full",
            ));
        }
        self.buf[self.len..self.len + data.len()].copy_from_slice(data);
        self.len += data.len();
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn write_csv_bytes(headers: &[&str], rows: &[Vec<String>]) -> Result<Vec<u8>, ExportError> {
    let mut wtr = csv::Writer::from_writer(Vec::with_capacity(rows.len() * 128 + 256));
    wtr.write_record(headers)
        .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
    for row in rows {
        for cell in row {
            let sanitized = sanitize_csv_cell_cow(cell);
            wtr.write_field(sanitized.as_bytes())
                .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
        }
        wtr.write_record(None::<&[u8]>)
            .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
    }
    wtr.into_inner()
        .map_err(|e| ExportError::GenerationFailed(e.to_string()))
}

fn write_csv_typed_bytes(
    headers: &[&str],
    rows: &[Vec<ExportCell<'_>>],
) -> Result<Vec<u8>, ExportError> {
    let mut wtr = csv::Writer::from_writer(Vec::with_capacity(rows.len() * 128 + 256));
    wtr.write_record(headers)
        .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
    let mut ibuf = itoa::Buffer::new();
    for row in rows {
        for cell in row {
            match cell {
                ExportCell::Empty => {
                    wtr.write_field(b"")
                        .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
                }
                ExportCell::Text(s) => {
                    let sanitized = sanitize_csv_cell_cow(s.as_ref());
                    wtr.write_field(sanitized.as_bytes())
                        .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
                }
                ExportCell::Int(n) => {
                    let s = ibuf.format(*n);
                    let sanitized = sanitize_csv_cell_cow(s);
                    wtr.write_field(sanitized.as_bytes())
                        .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
                }
                ExportCell::Num(v) => {
                    let mut sb = StackFmtBuf::new();
                    if write!(&mut sb, "{v:.2}").is_ok() {
                        let sanitized = sanitize_csv_cell_cow(sb.as_str());
                        wtr.write_field(sanitized.as_bytes())
                            .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
                    } else {
                        let s = format!("{v:.2}");
                        let sanitized = sanitize_csv_cell_cow(&s);
                        wtr.write_field(sanitized.as_bytes())
                            .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
                    }
                }
            }
        }
        wtr.write_record(None::<&[u8]>)
            .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
    }
    wtr.into_inner()
        .map_err(|e| ExportError::GenerationFailed(e.to_string()))
}

fn try_parse_excel_number(raw: &str) -> Option<f64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('+') {
        return None;
    }
    let unsigned = trimmed.strip_prefix('-').unwrap_or(trimmed);
    let first = unsigned.as_bytes().first().copied()?;
    if !first.is_ascii_digit() {
        return None;
    }
    if trimmed.contains('.') {
        return trimmed.parse::<f64>().ok().filter(|n| n.is_finite());
    }
    if unsigned.len() <= 7 && (!unsigned.starts_with('0') || unsigned == "0") {
        return trimmed.parse::<f64>().ok().filter(|n| n.is_finite());
    }
    None
}

fn build_xlsx_table(
    sheet_name: &str,
    headers: &[&str],
    rows: &[Vec<String>],
) -> Result<Vec<u8>, ExportError> {
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    let _ = ws.set_name(sheet_name);
    let bold = Format::new().set_bold();

    for (c, h) in headers.iter().enumerate() {
        ws.write_string_with_format(0, c as u16, *h, &bold)
            .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
    }
    for (r_idx, row) in rows.iter().enumerate() {
        let excel_row = (r_idx + 1) as u32;
        for (c_idx, val) in row.iter().enumerate() {
            if let Some(num) = try_parse_excel_number(val) {
                ws.write_number(excel_row, c_idx as u16, num)
                    .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
            } else {
                ws.write_string(excel_row, c_idx as u16, val)
                    .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
            }
        }
    }
    wb.save_to_buffer()
        .map_err(|e| ExportError::GenerationFailed(e.to_string()))
}

#[inline]
fn xlsx_round_half_even_2dp(v: f64) -> Option<f64> {
    if !v.is_finite() {
        return None;
    }
    let mut sb = StackFmtBuf::new();
    if write!(&mut sb, "{v:.2}").is_ok() {
        sb.as_str().parse::<f64>().ok().filter(|n| n.is_finite())
    } else {
        format!("{v:.2}").parse::<f64>().ok().filter(|n| n.is_finite())
    }
}

fn build_xlsx_typed_table(
    sheet_name: &str,
    headers: &[&str],
    rows: &[Vec<ExportCell<'_>>],
) -> Result<Vec<u8>, ExportError> {
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    let _ = ws.set_name(sheet_name);
    let bold = Format::new().set_bold();

    for (c, h) in headers.iter().enumerate() {
        ws.write_string_with_format(0, c as u16, *h, &bold)
            .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
    }
    for (r_idx, row) in rows.iter().enumerate() {
        let excel_row = (r_idx + 1) as u32;
        for (c_idx, cell) in row.iter().enumerate() {
            let col = c_idx as u16;
            match cell {
                ExportCell::Empty => {
                    ws.write_string(excel_row, col, "")
                        .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
                }
                ExportCell::Text(s) => {
                    ws.write_string(excel_row, col, s.as_ref())
                        .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
                }
                ExportCell::Int(n) => {
                    ws.write_number(excel_row, col, *n as f64)
                        .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
                }
                ExportCell::Num(v) => {
                    if let Some(num) = xlsx_round_half_even_2dp(*v) {
                        ws.write_number(excel_row, col, num)
                            .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
                    } else {
                        ws.write_string(excel_row, col, v.to_string())
                            .map_err(|e| ExportError::GenerationFailed(e.to_string()))?;
                    }
                }
            }
        }
    }
    wb.save_to_buffer()
        .map_err(|e| ExportError::GenerationFailed(e.to_string()))
}

fn export_typed_report_bytes(
    fmt: ExportFormat,
    base_name: &str,
    headers: &[&str],
    rows: &[Vec<ExportCell<'_>>],
) -> Result<ExportOutput, ExportError> {
    match fmt {
        ExportFormat::Pdf => Err(ExportError::PdfNotImplemented),
        ExportFormat::Csv => {
            let bytes = write_csv_typed_bytes(headers, rows)?;
            Ok(ExportOutput {
                content_type: "text/csv; charset=utf-8",
                filename: format!("{base_name}.csv"),
                bytes,
            })
        }
        ExportFormat::Xlsx => {
            let bytes = build_xlsx_typed_table(base_name, headers, rows)?;
            Ok(ExportOutput {
                content_type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                filename: format!("{base_name}.xlsx"),
                bytes,
            })
        }
    }
}

pub fn export_report_bytes(
    fmt: ExportFormat,
    base_name: &str,
    headers: &[&str],
    rows: &[Vec<String>],
) -> Result<ExportOutput, ExportError> {
    match fmt {
        ExportFormat::Pdf => Err(ExportError::PdfNotImplemented),
        ExportFormat::Csv => {
            let bytes = write_csv_bytes(headers, rows)?;
            Ok(ExportOutput {
                content_type: "text/csv; charset=utf-8",
                filename: format!("{base_name}.csv"),
                bytes,
            })
        }
        ExportFormat::Xlsx => {
            let bytes = build_xlsx_table(base_name, headers, rows)?;
            Ok(ExportOutput {
                content_type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                filename: format!("{base_name}.xlsx"),
                bytes,
            })
        }
    }
}

/// Extracts trailing digits from a vehicle plate normalized to ASCII `'0'..='9'`.
pub fn extract_final_digits_en(plate: &str) -> String {
    let mut rev: Vec<char> = Vec::with_capacity(6);
    for c in plate.trim().chars().rev() {
        let d = match c {
            '0'..='9' => Some(c),
            '०'..='९' => Some(char::from(b'0' + (c as u32 - '०' as u32) as u8)),
            _ => None,
        };
        match d {
            Some(ch) => rev.push(ch),
            None if !rev.is_empty() => break,
            None => {}
        }
    }
    rev.into_iter().rev().collect()
}

pub fn export_income(
    fmt: ExportFormat,
    rows: &[AmdaniExportRow],
    total_mem: f64,
    total_other: f64,
    total_grand: f64,
) -> Result<ExportOutput, ExportError> {
    if matches!(fmt, ExportFormat::Pdf) {
        return Err(ExportError::PdfNotImplemented);
    }
    let headers = [
        "क्रम संख्या",
        "मिति",
        "रसिद नं.",
        "सवारी नं.",
        "अन्तिम अंक",
        "प्रकार",
        "धनी / संचालकको नाम",
        "फोन नं.",
        "सदस्यता शुल्क",
        "अन्य शुल्क",
        "जम्मा रकम",
        "भुक्तानी माध्यम",
        "शाखा",
        "प्रयोगकर्ता",
        "आर्थिक वर्ष",
        "कैफियत",
    ];
    let mut table_rows: Vec<Vec<ExportCell<'_>>> = Vec::with_capacity(rows.len() + 1);
    for r in rows {
        table_rows.push(vec![
            ExportCell::Int(r.sn as i64),
            ExportCell::Text(Cow::Borrowed(r.date.as_str())),
            ExportCell::Text(Cow::Borrowed(r.receipt_number.as_str())),
            ExportCell::Text(Cow::Borrowed(r.vehicle_number.as_str())),
            ExportCell::Text(Cow::Borrowed(r.final_digits.as_str())),
            ExportCell::Text(Cow::Borrowed(r.vehicle_type.as_str())),
            ExportCell::Text(Cow::Borrowed(r.owner_operator_display.as_str())),
            ExportCell::Text(Cow::Borrowed(r.customer_phone.as_str())),
            ExportCell::Num(r.membership_amount),
            ExportCell::Num(r.other_amount),
            ExportCell::Num(r.receipt_total),
            ExportCell::Text(Cow::Borrowed(r.payment_method.as_str())),
            ExportCell::Text(Cow::Borrowed(r.branch_name.as_str())),
            ExportCell::Text(Cow::Borrowed(r.user_name.as_str())),
            ExportCell::Text(Cow::Borrowed(r.fiscal_year.as_str())),
            ExportCell::Text(Cow::Borrowed(r.note.as_str())),
        ]);
    }
    // Summary footer
    table_rows.push(vec![
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Text(Cow::Owned(format!("कुल संख्या: {}", rows.len()))),
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Text(Cow::Borrowed("जम्मा")),
        ExportCell::Empty,
        ExportCell::Text(Cow::Owned(format!("सदस्यता: {:.2}", total_mem))),
        ExportCell::Text(Cow::Owned(format!("अन्य: {:.2}", total_other))),
        ExportCell::Text(Cow::Owned(format!("जम्मा रू. {:.2}", total_grand))),
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
    ]);
    export_typed_report_bytes(fmt, "income-report", &headers, &table_rows)
}

pub fn export_fee_head_wise(
    fmt: ExportFormat,
    data: &FeeHeadWiseResponse,
) -> Result<ExportOutput, ExportError> {
    if matches!(fmt, ExportFormat::Pdf) {
        return Err(ExportError::PdfNotImplemented);
    }
    let mut headers: Vec<String> = Vec::with_capacity(8 + data.visible_fee_heads.len());
    headers.push("क्रम संख्या".to_string());
    headers.push("मिति".to_string());
    headers.push("रसिद नं.".to_string());
    headers.push("सवारी नं.".to_string());
    headers.push("अन्तिम अंक".to_string());
    headers.push("धनीको नाम".to_string());
    for (idx, fh) in data.visible_fee_heads.iter().enumerate() {
        headers.push(format!("{}. {}", idx + 1, fh.name));
    }
    headers.push("जम्मा रकम".to_string());
    headers.push("कैफियत".to_string());

    let header_refs: Vec<&str> = headers.iter().map(String::as_str).collect();
    let col_count = header_refs.len();
    let mut table_rows: Vec<Vec<ExportCell<'_>>> = Vec::with_capacity(data.rows.len() + 1);
    for (i, r) in data.rows.iter().enumerate() {
        let mut row = Vec::with_capacity(col_count);
        row.push(ExportCell::Int((i + 1) as i64));
        row.push(ExportCell::Text(Cow::Borrowed(r.billing_date.as_str())));
        row.push(ExportCell::Text(Cow::Borrowed(r.receipt_number.as_str())));
        row.push(ExportCell::Text(Cow::Borrowed(r.vehicle_number.as_str())));
        let fd = extract_final_digits_en(if !r.current_vehicle_number.is_empty() {
            &r.current_vehicle_number
        } else {
            &r.vehicle_number
        });
        row.push(ExportCell::Text(Cow::Owned(fd)));
        row.push(ExportCell::Text(Cow::Borrowed(r.customer_name.as_str())));
        for fh in &data.visible_fee_heads {
            let amt = r.amounts.get(&fh.id).copied().unwrap_or(0.0);
            row.push(ExportCell::Num(amt));
        }
        row.push(ExportCell::Num(r.total_amount));
        let b_trim = r.branch_name.trim();
        let n_trim = r.note.trim();
        let remarks: Cow<'_, str> = if !b_trim.is_empty() && !n_trim.is_empty() {
            if n_trim.contains(b_trim) {
                Cow::Borrowed(n_trim)
            } else {
                Cow::Owned(format!("{b_trim} - {n_trim}"))
            }
        } else if !b_trim.is_empty() {
            Cow::Borrowed(b_trim)
        } else {
            Cow::Borrowed(n_trim)
        };
        row.push(ExportCell::Text(remarks));
        table_rows.push(row);
    }

    let mut footer = Vec::with_capacity(col_count);
    footer.push(ExportCell::Empty);
    footer.push(ExportCell::Empty);
    footer.push(ExportCell::Empty);
    footer.push(ExportCell::Empty);
    footer.push(ExportCell::Empty);
    footer.push(ExportCell::Text(Cow::Borrowed("जम्मा")));
    for fh in &data.visible_fee_heads {
        let amt = data.all_totals.amounts.get(&fh.id).copied().unwrap_or(0.0);
        footer.push(ExportCell::Num(amt));
    }
    footer.push(ExportCell::Num(data.all_totals.total));
    footer.push(ExportCell::Empty);
    table_rows.push(footer);

    export_typed_report_bytes(fmt, "fee-head-wise-report", &header_refs, &table_rows)
}

pub fn export_vehicle_category(
    fmt: ExportFormat,
    rows: &[VehicleCategoryRow],
    totals: &VehicleCategoryTotals,
) -> Result<ExportOutput, ExportError> {
    if matches!(fmt, ExportFormat::Pdf) {
        return Err(ExportError::PdfNotImplemented);
    }
    let headers = [
        "क्रम संख्या",
        "रसिद नं.",
        "सवारी नं.",
        "अन्तिम अंक",
        "वर्ग",
        "सवारी प्रकार",
        "रुट",
        "रुट पर्मिट म्याद",
        "धनीको नाम",
        "सदस्यता शुल्क",
        "अन्य शुल्क",
        "जम्मा",
        "बिल मिति",
    ];
    let mut table_rows: Vec<Vec<ExportCell<'_>>> = Vec::with_capacity(rows.len() + 1);
    for (i, r) in rows.iter().enumerate() {
        let fd = extract_final_digits_en(if !r.current_vehicle_number.is_empty() {
            &r.current_vehicle_number
        } else {
            &r.vehicle_number
        });
        table_rows.push(vec![
            ExportCell::Int((i + 1) as i64),
            ExportCell::Text(Cow::Borrowed(r.receipt_number.as_str())),
            ExportCell::Text(Cow::Borrowed(r.vehicle_number.as_str())),
            ExportCell::Text(Cow::Owned(fd)),
            ExportCell::Text(Cow::Borrowed(r.category.as_str())),
            ExportCell::Text(Cow::Borrowed(r.vehicle_type.as_str())),
            ExportCell::Text(Cow::Borrowed(r.route.as_str())),
            ExportCell::Text(Cow::Borrowed(r.route_permit_expiry.as_str())),
            ExportCell::Text(Cow::Borrowed(r.owner_name.as_str())),
            ExportCell::Num(r.membership_income),
            ExportCell::Num(r.other_income),
            ExportCell::Num(r.total),
            ExportCell::Text(Cow::Borrowed(r.billing_date.as_str())),
        ]);
    }
    table_rows.push(vec![
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Text(Cow::Borrowed("जम्मा")),
        ExportCell::Num(totals.membership),
        ExportCell::Num(totals.other),
        ExportCell::Num(totals.total),
        ExportCell::Empty,
    ]);
    export_typed_report_bytes(fmt, "vehicle-category-report", &headers, &table_rows)
}

pub fn export_mahasang(
    fmt: ExportFormat,
    rows: &[MahasangRow],
    summary: &MahasangSummary,
    visible_columns: Option<&[String]>,
) -> Result<ExportOutput, ExportError> {
    if matches!(fmt, ExportFormat::Pdf) {
        return Err(ExportError::PdfNotImplemented);
    }
    let all_cols: &[(&str, &str)] = &[
        ("vehicleNumber", "सवारी नं."),
        ("finalDigits", "अन्तिम अंक"),
        ("previousVehicleNumber", "पुरानो सवारी नं."),
        ("vehicleType", "प्रकार"),
        ("ownerName", "धनीको नाम"),
        ("operatorName", "संचालकको नाम"),
        ("ownerPhone", "फोन नं."),
        ("receiptNumber", "रसिद नं."),
        ("membershipIncome", "सदस्यता"),
        ("otherIncome", "अन्य"),
        ("total", "जम्मा"),
        ("billingDate", "बिल मिति"),
        ("periodStart", "सुरु मिति"),
        ("periodEnd", "समाप्ति मिति"),
        ("note", "कैफियत"),
    ];

    let active_cols: Vec<(&str, &str)> = match visible_columns {
        Some(vis) if !vis.is_empty() => {
            let has_vnum = vis.iter().any(|v| v.eq_ignore_ascii_case("vehicleNumber"));
            let has_fd = vis.iter().any(|v| v.eq_ignore_ascii_case("finalDigits"));
            all_cols
                .iter()
                .copied()
                .filter(|(key, _)| {
                    vis.iter().any(|v| v.eq_ignore_ascii_case(key))
                        || (*key == "finalDigits" && has_vnum && !has_fd)
                })
                .collect()
        }
        _ => all_cols.to_vec(),
    };
    let active_cols = if active_cols.is_empty() {
        all_cols.to_vec()
    } else {
        active_cols
    };

    let headers: Vec<&str> = active_cols.iter().map(|(_, label)| *label).collect();
    let mut table_rows: Vec<Vec<ExportCell<'_>>> = Vec::with_capacity(rows.len() + 1);
    for r in rows {
        let mut row = Vec::with_capacity(active_cols.len());
        for (k, _) in &active_cols {
            row.push(match *k {
                "vehicleNumber" => ExportCell::Text(Cow::Borrowed(r.vehicle_number.as_str())),
                "finalDigits" => {
                    ExportCell::Text(Cow::Owned(extract_final_digits_en(&r.vehicle_number)))
                }
                "previousVehicleNumber" => {
                    ExportCell::Text(Cow::Borrowed(r.previous_vehicle_number.as_str()))
                }
                "vehicleType" => ExportCell::Text(Cow::Borrowed(r.vehicle_type.as_str())),
                "ownerName" => ExportCell::Text(Cow::Borrowed(r.owner_name.as_str())),
                "operatorName" => ExportCell::Text(Cow::Borrowed(r.operator_name.as_str())),
                "ownerPhone" => ExportCell::Text(Cow::Borrowed(r.owner_phone.as_str())),
                "receiptNumber" => ExportCell::Text(Cow::Borrowed(r.receipt_number.as_str())),
                "membershipIncome" => ExportCell::Num(r.membership_income),
                "otherIncome" => ExportCell::Num(r.other_income),
                "total" => ExportCell::Num(r.total),
                "billingDate" => ExportCell::Text(Cow::Borrowed(r.billing_date.as_str())),
                "periodStart" => ExportCell::Text(Cow::Borrowed(r.period_start.as_str())),
                "periodEnd" => ExportCell::Text(Cow::Borrowed(r.period_end.as_str())),
                "note" => ExportCell::Text(Cow::Borrowed(r.note.as_str())),
                _ => ExportCell::Empty,
            });
        }
        table_rows.push(row);
    }

    let mut footer = Vec::with_capacity(active_cols.len());
    for (k, _) in &active_cols {
        footer.push(match *k {
            "receiptNumber" => ExportCell::Text(Cow::Owned(format!("कुल रसिद: {}", summary.total_bills))),
            "membershipIncome" => ExportCell::Num(summary.total_membership),
            "otherIncome" => ExportCell::Num(summary.total_other),
            "total" => ExportCell::Num(summary.total_membership + summary.total_other),
            _ => ExportCell::Empty,
        });
    }
    table_rows.push(footer);

    export_typed_report_bytes(fmt, "mahasang-report", &headers, &table_rows)
}

pub fn export_member_transactions(
    fmt: ExportFormat,
    data: &MemberTransactionsResponse,
) -> Result<ExportOutput, ExportError> {
    if matches!(fmt, ExportFormat::Pdf) {
        return Err(ExportError::PdfNotImplemented);
    }
    let headers = [
        "क्रम संख्या",
        "रसिद नं.",
        "सवारी नं.",
        "अन्तिम अंक",
        "भुक्तानी मिति",
        "सुरु मिति",
        "अन्तिम मिति",
        "महिना",
        "भुक्तानी माध्यम",
        "शाखा",
        "अतिरिक्त रकम",
        "जम्मा रकम",
        "स्थिति",
    ];
    let mut table_rows: Vec<Vec<ExportCell<'_>>> = Vec::with_capacity(data.rows.len() + 1);
    for (i, r) in data.rows.iter().enumerate() {
        let plate = if !r.current_vehicle_number.is_empty() {
            r.current_vehicle_number.as_str()
        } else if !r.vehicle_number.is_empty() {
            r.vehicle_number.as_str()
        } else {
            data.profile.vehicle_number.as_str()
        };
        let fd = extract_final_digits_en(plate);
        table_rows.push(vec![
            ExportCell::Int((i + 1) as i64),
            ExportCell::Text(Cow::Borrowed(r.receipt_number.as_str())),
            ExportCell::Text(Cow::Borrowed(plate)),
            ExportCell::Text(Cow::Owned(fd)),
            ExportCell::Text(Cow::Borrowed(r.payment_date.as_str())),
            ExportCell::Text(Cow::Borrowed(r.period_start.as_str())),
            ExportCell::Text(Cow::Borrowed(r.period_end.as_str())),
            ExportCell::Int(r.billing_months as i64),
            ExportCell::Text(Cow::Borrowed(r.payment_method.as_str())),
            ExportCell::Text(Cow::Borrowed(r.branch_name.as_str())),
            ExportCell::Num(r.extra_amount),
            ExportCell::Num(r.total_amount),
            ExportCell::Text(Cow::Borrowed(r.status.as_str())),
        ]);
    }
    table_rows.push(vec![
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Empty,
        ExportCell::Text(Cow::Borrowed("जम्मा")),
        ExportCell::Num(data.total_extra),
        ExportCell::Num(data.total_paid),
        ExportCell::Empty,
    ]);
    export_typed_report_bytes(fmt, "member-transactions", &headers, &table_rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::common::PaginationMeta;
    use super::super::fee_head_wise::{FeeHeadColumnDto, FeeHeadWiseRow, FeeHeadWiseTotals};
    use std::collections::BTreeMap;

    #[test]
    fn export_fee_head_wise_numbers_headers_and_adds_remarks_column() {
        let mut row1_amounts = BTreeMap::new();
        row1_amounts.insert("10".to_string(), 1000.0);
        row1_amounts.insert("11".to_string(), 200.0);
        let mut row2_amounts = BTreeMap::new();
        row2_amounts.insert("10".to_string(), 500.0);
        let mut all_amounts = BTreeMap::new();
        all_amounts.insert("10".to_string(), 1500.0);
        all_amounts.insert("11".to_string(), 200.0);

        let data = FeeHeadWiseResponse {
            configured_fee_heads: vec![],
            visible_fee_heads: vec![
                FeeHeadColumnDto {
                    id: "10".into(),
                    name: "सदस्यता नविकरण".into(),
                    display_order: 1,
                },
                FeeHeadColumnDto {
                    id: "11".into(),
                    name: "बीमा शुल्क".into(),
                    display_order: 2,
                },
            ],
            rows: vec![
                FeeHeadWiseRow {
                    receipt_id: "1".into(),
                    receipt_number: "MAIN.1".into(),
                    billing_date: "2026-07-20".into(),
                    vehicle_number: "BA-1-PA-1001".into(),
                    current_vehicle_number: "BA-1-PA-1001".into(),
                    vehicle_type: "Truck".into(),
                    billing_category: "ट्रक".into(),
                    tqms_vehicle_type: "Truck".into(),
                    customer_name: "Ram".into(),
                    operator_name: String::new(),
                    phone: String::new(),
                    address: String::new(),
                    note: "छुट टिप्पणी".into(),
                    branch_id: "1".into(),
                    branch_name: "Main Branch".into(),
                    status: "PAID".into(),
                    total_amount: 1200.0,
                    amounts: row1_amounts,
                },
                FeeHeadWiseRow {
                    receipt_id: "2".into(),
                    receipt_number: "CIT.2".into(),
                    billing_date: "2026-07-21".into(),
                    vehicle_number: "BA-1-PA-1002".into(),
                    current_vehicle_number: "BA-1-PA-1002".into(),
                    vehicle_type: "Truck".into(),
                    billing_category: "ट्रक".into(),
                    tqms_vehicle_type: "Truck".into(),
                    customer_name: "Shyam".into(),
                    operator_name: String::new(),
                    phone: String::new(),
                    address: String::new(),
                    note: "   ".into(),
                    branch_id: "3".into(),
                    branch_name: "चितवन".into(),
                    status: "PAID".into(),
                    total_amount: 500.0,
                    amounts: row2_amounts,
                },
            ],
            page_totals: FeeHeadWiseTotals {
                amounts: all_amounts.clone(),
                total: 1700.0,
            },
            all_totals: FeeHeadWiseTotals {
                amounts: all_amounts,
                total: 1700.0,
            },
            pagination: PaginationMeta {
                page: 1,
                page_size: 15,
                total: 2,
                total_pages: 1,
            },
        };

        let csv_out = export_fee_head_wise(ExportFormat::Csv, &data).unwrap();
        let csv_text = String::from_utf8(csv_out.bytes).unwrap();
        let lines: Vec<&str> = csv_text.lines().collect();
        assert_eq!(lines.len(), 4);
        assert!(lines[0].contains("1. सदस्यता नविकरण"));
        assert!(lines[0].contains("2. बीमा शुल्क"));
        assert!(lines[0].ends_with("जम्मा रकम,कैफियत"));
        assert!(lines[1].ends_with("1200.00,Main Branch - छुट टिप्पणी"));
        assert!(lines[2].ends_with("500.00,चितवन"));
        assert!(lines[3].ends_with("1700.00,"));

        let xlsx_out = export_fee_head_wise(ExportFormat::Xlsx, &data).unwrap();
        assert!(xlsx_out.bytes.starts_with(b"PK"));
    }

    #[test]
    fn typed_export_preserves_csv_formatting_and_emits_valid_xlsx() {
        let income_rows = vec![AmdaniExportRow {
            sn: 1,
            date: "2026-11-10".into(),
            receipt_number: "CIT.201".into(),
            vehicle_number: "NA-1-KA-1111".into(),
            current_vehicle_number: "NA-1-KA-1111".into(),
            final_digits: "1111".into(),
            vehicle_type: "Truck".into(),
            billing_category: "ट्रक".into(),
            tqms_vehicle_type: "Truck".into(),
            owner_operator_display: "=cmd|evil".into(),
            customer_phone: "9841000000".into(),
            membership_amount: 1234.5,
            other_amount: -10.25,
            receipt_total: 1224.25,
            payment_method: "CASH".into(),
            branch_name: "चितवन".into(),
            user_name: "Staff".into(),
            fiscal_year: "2082/83".into(),
            note: "".into(),
        }];
        let csv_inc = export_income(ExportFormat::Csv, &income_rows, 1234.5, -10.25, 1224.25).unwrap();
        let csv_text = String::from_utf8(csv_inc.bytes).unwrap();
        assert!(csv_text.contains("1,2026-11-10,CIT.201,NA-1-KA-1111,1111,Truck,'=cmd|evil,9841000000,1234.50,'-10.25,1224.25,CASH,चितवन,Staff,2082/83,"));
        assert!(csv_text.contains("कुल संख्या: 1,,,,जम्मा,,सदस्यता: 1234.50,अन्य: -10.25,जम्मा रू. 1224.25"));

        let xlsx_inc = export_income(ExportFormat::Xlsx, &income_rows, 1234.5, -10.25, 1224.25).unwrap();
        assert!(xlsx_inc.bytes.starts_with(b"PK"));
    }

    #[test]
    fn xlsx_and_csv_half_cent_rounding_parity() {
        assert_eq!(xlsx_round_half_even_2dp(0.125), Some(0.12));
        assert_eq!(xlsx_round_half_even_2dp(-0.125), Some(-0.12));
        assert_eq!(xlsx_round_half_even_2dp(0.375), Some(0.38));
        assert_eq!(xlsx_round_half_even_2dp(0.625), Some(0.62));
        assert_eq!(xlsx_round_half_even_2dp(0.875), Some(0.88));
        assert_eq!(xlsx_round_half_even_2dp(0.015), Some(0.01));
        assert_eq!(xlsx_round_half_even_2dp(0.215), Some(0.21));
        assert_eq!(xlsx_round_half_even_2dp(f64::NAN), None);
        assert_eq!(xlsx_round_half_even_2dp(f64::INFINITY), None);

        for step in 0..=1000 {
            let v = (step as f64) * 0.01 + 0.005;
            for sample in [v, -v] {
                let csv_str = format!("{sample:.2}");
                let legacy_xlsx_num = try_parse_excel_number(&csv_str);
                let typed_xlsx_num = xlsx_round_half_even_2dp(sample);
                assert_eq!(
                    typed_xlsx_num, legacy_xlsx_num,
                    "XLSX vs CSV rounding mismatch for {sample} (csv={csv_str})"
                );
            }
        }

        // Also verify end-to-end export_typed_report_bytes with half-cent rows
        let rows = vec![vec![
            ExportCell::Num(0.015),
            ExportCell::Num(0.125),
            ExportCell::Num(0.215),
            ExportCell::Num(-0.125),
        ]];
        let csv_out = export_typed_report_bytes(
            ExportFormat::Csv,
            "half-cent",
            &["a", "b", "c", "d"],
            &rows,
        )
        .unwrap();
        let csv_text = String::from_utf8(csv_out.bytes).unwrap();
        assert_eq!(csv_text.trim_end(), "a,b,c,d\n0.01,0.12,0.21,'-0.12");

        let xlsx_out = export_typed_report_bytes(
            ExportFormat::Xlsx,
            "half-cent",
            &["a", "b", "c", "d"],
            &rows,
        )
        .unwrap();
        assert!(xlsx_out.bytes.starts_with(b"PK"));
    }
}
