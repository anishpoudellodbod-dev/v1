# Narayani Receipt HTML Rendering Guide (Rust Backend)

Render `NarayaniReceiptTemplate.html` (Tera / MiniJinja / Askama compatible) for a `BillResource` record when serving public receipt URLs (e.g. for LODBOD or external integrations).

> **Note on Fonts:** `Fontasy_Himali_TT.ttf` is already base64-embedded in `NarayaniReceiptTemplate.html` along with the inline Unicode-to-Fontasy converter script. Pass standard **UTF-8 Unicode Nepali** strings into every template variable — do **not** pre-convert to Fontasy ASCII in Rust.

---

## 1. Data Retrieval

1. Fetch the `BillResource` row by `id` (`resource_name == "BillResource"`).
2. Parse `inner_content` as JSON (`content`).
   - Treat `billingType` as `"GENERAL"` if `content.billingType == "GENERAL"` (case-insensitive) or if `content.vehicle` is missing and `content.customer` exists; otherwise `"MEMBERSHIP"`.
   - `is_voided = matches!(content.status.to_uppercase(), "CANCELLED" | "CANCELED")`.
3. Optionally load `logo_url` as a public URL or inline `data:image/jpeg;base64,...` of `narayani-logo.jpeg`.

---

## 2. Field Mapping (`BillResource` → Template Variables)

### Static Organization Branding Defaults
| Template Variable | Value / Source |
| --- | --- |
| `logo_url` | Public URL or `data:image/jpeg;base64,...` for Narayani logo |
| `organization_name` | `"नारायणी यातायात व्यवसायी संघ"` |
| `office_address` | `"मुख्य कार्यालय, हेटौंडा - ४, परिजातपथ"` |
| `regional_office_text` | `"(क्षेत्रीय तथा शाखा कार्यालयहरू: चितवन, परासी, काठमाडौं, पोखरा)"` |
| `organization_purpose` | `"सदस्यता / सदस्यता नवीकरण / हितकोष शुल्क"` |
| `receipt_title` | `"नगदी रसिद"` |
| `registration_number` | `None` (optional `द.नं.`) |
| `pan_number` | `None` (optional org `पान नं.`) |
| `contact_branches` | Default list: `[{name:"हेटौंडा", phones:"०५७ ५२०६७०"}, {name:"चितवन", phones:"०५६ ५९५२०८"}, {name:"बीरगंज", phones:"०५१ ४१९१०१"}, {name:"काठमाडौं", phones:"०१ ५१९५४७७"}, {name:"पथलैया", phones:"९८४५०५९४७५"}]` |

### Header Meta & Status
| Template Variable | Extraction & Fallback Logic |
| --- | --- |
| `receipt_number` | `format!("{}.{}", branch_code, resource.id)` where `branch_code = content.branch.BranchCode ?? branchCode ?? code` (if empty, just `resource.id`) |
| `branch_name` | `content.branch.name` (fallback `"—"`) |
| `billing_date_bs` | Extract `YYYY-MM-DD` from `content.billingDate ?? billing_date ?? paymentDate ?? paidAt ?? resource.createdAt`, convert AD → BS `YYYY/MM/DD`, convert digits `0-9` → `०-९` |
| `created_time` | `resource.createdAt ?? content.paidAt ?? "{billingDate}T00:00:00"` formatted as `HH:MM:SS` in `Asia/Kathmandu` (`UTC+05:45`) with Nepali digits `०-९` |
| `is_voided` | `true` if `content.status` is `"CANCELLED"` / `"CANCELED"`, else `false` |

### Party, Vehicle & Period Details
| Template Variable | Extraction & Fallback Logic |
| --- | --- |
| `is_general_bill` | `billingType == "GENERAL"` |
| `owner_name` | For MEMBERSHIP: `content.vehicle.ownerName` (fallback `operatorName` → `"—"`) |
| `operator_name` | For MEMBERSHIP: `Some(op)` **only if** `content.vehicle.operatorName` is non-empty AND `op.trim().to_lowercase() != owner_name.trim().to_lowercase()`, else `None` |
| `customer_name` | For GENERAL: `content.customer.name ?? content.vehicle.ownerName ?? "—"` |
| `customer_pan` | For GENERAL: `content.customer.panNumber ?? content.customer.pan` (optional) |
| `phone` | `content.customer.phone ?? content.vehicle.smsPhone ?? content.vehicle.phone` (omit if blank) |
| `address` | `content.customer.address ?? content.vehicle.address ?? "—"` |
| `vehicle_number` | `content.vehicle.vehicleNumber` (fallback `"—"`) |
| `vehicle_type` | `content.vehicle.vehicleType` (optional) |
| `vehicle_route` | `content.vehicle.route` (empty string if GENERAL or absent) |
| `fiscal_year` | `content.fiscalYear ?? content.fiscalYearName ?? content.fiscalYearId` (canonical `YYYY/YY`, e.g. `"2083/84"` or `"२०८३/८४"`) |
| `period_start_bs` | `content.periodStart` converted AD → BS `YYYY/MM/DD` in Nepali digits (empty if absent) |
| `period_end_bs` | `content.periodEnd` converted AD → BS `YYYY/MM/DD` in Nepali digits (empty if absent) |

### Items, Totals & Remarks
| Template Variable | Extraction & Fallback Logic |
| --- | --- |
| `items` | Map `content.items` with 1-based index `i`:<br>• `sn`: `to_nepali_digits(i)` (`"१"`, `"२"`, ...)<br>• `description`: if `item.billingMonths >= 1` → `"{item.title} ({to_nepali_digits(item.billingMonths)} महिना)"`, else `item.title`<br>• `rate`: `format_nepali_currency(item.amount)`<br>• `amount`: `format_nepali_currency(item.amount)`<br>• `remarks`: `""` |
| `has_discount` | `discount > 0.0` (from `content.discount`, default `0`) |
| `discount_formatted` | `format_nepali_currency(discount)` |
| `total_formatted` | `total = content.total ?? max(0, subtotal - discount + vatAmount)` → `format_nepali_currency(total)` |
| `amount_in_words_np` | Convert `total` to Nepali words (crore/lakh/hajar/saya + `"रुपैयाँ"` + optional `"<paisa> पैसा"` + `" मात्र"`) |
| `note_or_payment_method` | `content.note` if non-empty, else `content.paymentMethod`, else `"—"` |
| `show_copy_label` | `true` for normal prints (`false` for clean single PDF export if desired) |
| `is_multi_copy` | `copy_count > 1` |
| `copy_number_np` | `to_nepali_digits(copy_number)` (default `"१"`) |

### Footer Metadata
| Template Variable | Extraction & Fallback Logic |
| --- | --- |
| `printed_date_en` | Render timestamp (`now` in `Asia/Kathmandu`) formatted as English long date: e.g. `"Sunday, November 29, 2026"` |
| `printed_time` | Render timestamp (`now` in `Asia/Kathmandu`) formatted as `HH:MM:SS` in Nepali digits |
| `issued_by` | `content.createdBy.name ?? content.createdBy.username ?? content.branch.contactPerson ?? content.branch.name ?? "—"` |

---

## 3. Formatting Rules

1. **Nepali Digits:** Replace `0-9` with `०१२३४५६७८९`.
2. **Currency (`format_nepali_currency`):** Indian grouping (`1,23,456.00`), always 2 decimal places, Nepali digits, **no** `Rs.`/`रू` prefix (header/total row already states `जम्मा रु.`).
   - Example: `1600` → `"१,६००.००"`
3. **Dates:** If input is ISO AD `YYYY-MM-DD`, convert to Bikram Sambat `YYYY/MM/DD` in Nepali digits; if already BS, replace `-` with `/` and convert digits to Nepali.
4. **Timezone:** Always format times/dates in `Asia/Kathmandu` (`UTC+05:45`).
5. **Fallback for pre-archived PDF:** If `content.receiptPdf.url` exists (e.g. `/files/receipt-MAIN.276.pdf`), external callers can either link to the stored PDF directly or render this HTML template dynamically on demand.
