use crate::auth;
use crate::resource::{DatabaseResource, ResourceName};
use crate::ServerData;
use actix_files::NamedFile;
use actix_web::{http::header, web, HttpMessage, HttpRequest, HttpResponse};
use narayani_file_upload::{
    parse_upload_payload, resolve_existing_file_path, save_file_to_disk, FileUploadConfig,
    FileUploadError,
};
use serde_json::Value;
use std::sync::Arc;
use std::time::Instant;

pub use narayani_billing::lodbod::resolve_public_asset_url;

/// Maximum permissible size for a sangh logo image file (5 MiB).
pub const MAX_LOGO_FILE_SIZE_BYTES: usize = 5 * 1024 * 1024;
/// Maximum HTTP request body size for `/api/v1/platform/tenants/logo`
/// (5 MiB logo file + 1 MiB headroom for multipart boundaries and form fields).
pub const MAX_LOGO_REQUEST_PAYLOAD_BYTES: usize = MAX_LOGO_FILE_SIZE_BYTES + 1024 * 1024;

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    for param in content_type.split(';').skip(1) {
        let trimmed = param.trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            if k.trim().eq_ignore_ascii_case("boundary") {
                let boundary = v.trim().trim_matches('"').trim();
                if !boundary.is_empty() {
                    return Some(boundary.to_string());
                }
            }
        }
    }
    None
}

fn parse_disposition_param(header_val: &str, key: &str) -> Option<String> {
    for part in header_val.split(';').skip(1) {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            if k.trim().eq_ignore_ascii_case(key) {
                return Some(v.trim().trim_matches('"').to_string());
            }
        }
    }
    None
}

fn extract_multipart_text_field(
    content_type_header: Option<&str>,
    body: &[u8],
    field_names: &[&str],
) -> Option<String> {
    let ct = content_type_header?;
    if !ct
        .trim()
        .to_ascii_lowercase()
        .starts_with("multipart/form-data")
    {
        return None;
    }
    let boundary = extract_multipart_boundary(ct)?;
    let delimiter = format!("--{boundary}").into_bytes();
    let mut cursor = find_subslice(body, &delimiter)?;
    let mut found: Vec<(usize, String)> = Vec::new();

    loop {
        cursor += delimiter.len();
        if cursor >= body.len() {
            break;
        }
        if body[cursor..].starts_with(b"--") {
            break;
        }
        if body[cursor..].starts_with(b"\r\n") {
            cursor += 2;
        } else if body[cursor..].starts_with(b"\n") {
            cursor += 1;
        }

        let remaining = &body[cursor..];
        let next_delim_rel = find_subslice(remaining, &delimiter)?;
        let part_slice = &remaining[..next_delim_rel];
        cursor += next_delim_rel;

        let (header_bytes, raw_data) = if let Some(pos) = find_subslice(part_slice, b"\r\n\r\n") {
            (&part_slice[..pos], &part_slice[pos + 4..])
        } else if let Some(pos) = find_subslice(part_slice, b"\n\n") {
            (&part_slice[..pos], &part_slice[pos + 2..])
        } else {
            continue;
        };

        let mut data = raw_data;
        if let Some(stripped) = data.strip_suffix(b"\r\n") {
            data = stripped;
        } else if let Some(stripped) = data.strip_suffix(b"\n") {
            data = stripped;
        }

        let headers_str = String::from_utf8_lossy(header_bytes);
        let mut disposition_name: Option<String> = None;
        let mut has_filename = false;

        for line in headers_str.lines() {
            if let Some((name, val)) = line.split_once(':') {
                if name.trim().eq_ignore_ascii_case("content-disposition") {
                    disposition_name = parse_disposition_param(val, "name");
                    if parse_disposition_param(val, "filename").is_some() {
                        has_filename = true;
                    }
                }
            }
        }

        if has_filename {
            continue;
        }
        let Some(name) = disposition_name else {
            continue;
        };
        if let Some(priority) = field_names
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(name.trim()))
        {
            if let Ok(text) = std::str::from_utf8(data) {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    found.push((priority, trimmed.to_string()));
                }
            }
        }
    }

    found.sort_by_key(|(priority, _)| *priority);
    found.into_iter().next().map(|(_, val)| val)
}

fn percent_decode_query_value(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                if let (Some(h), Some(l)) = (hi, lo) {
                    out.push(((h << 4) | l) as u8);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn extract_query_param(query_string: &str, keys: &[&str]) -> Option<String> {
    let mut found: Vec<(usize, String)> = Vec::new();
    for pair in query_string.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        let key_decoded = percent_decode_query_value(k);
        if let Some(priority) = keys
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(key_decoded.trim()))
        {
            let val_decoded = percent_decode_query_value(v);
            let trimmed = val_decoded.trim();
            if !trimmed.is_empty() {
                found.push((priority, trimmed.to_string()));
            }
        }
    }
    found.sort_by_key(|(priority, _)| *priority);
    found.into_iter().next().map(|(_, val)| val)
}

fn detect_image_format(bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some(("image/png", "png"))
    } else if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        Some(("image/jpeg", "jpg"))
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some(("image/gif", "gif"))
    } else if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        Some(("image/webp", "webp"))
    } else {
        None
    }
}

fn ensure_safe_image_filename(original: &str, detected_ext: &str) -> String {
    let base = original.rsplit(['/', '\\']).next().unwrap_or("").trim();
    let stem = if let Some((s, ext)) = base.rsplit_once('.') {
        let lower_ext = ext.trim().to_ascii_lowercase();
        let ext_matches = matches!(
            (detected_ext, lower_ext.as_str()),
            ("png", "png") | ("jpg", "jpg" | "jpeg") | ("gif", "gif") | ("webp", "webp")
        );
        if ext_matches {
            return base.to_string();
        }
        if s.trim().is_empty() {
            "logo"
        } else {
            s
        }
    } else if base.is_empty() {
        "logo"
    } else {
        base
    };
    let clean_stem = stem.trim_matches(['.', ' ']);
    let final_stem = if clean_stem.is_empty() {
        "logo"
    } else {
        clean_stem
    };
    format!("{final_stem}.{detected_ext}")
}

fn encode_base64_bytes(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(((bytes.len() + 2) / 3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn is_pdf_template_setting(inner: &Value) -> bool {
    inner
        .get("key")
        .and_then(Value::as_str)
        .is_some_and(|k| k.trim().eq_ignore_ascii_case("pdf-template"))
        || inner.get("pdfTemplate").is_some()
}

fn setting_matches_branch(res: &DatabaseResource, target_branch: &str) -> bool {
    let Some(candidate) = narayani_core::extract_sangh_branch_from_resource(res) else {
        return false;
    };
    if narayani_core::sangh_branch_list_matches(&candidate, target_branch) {
        return true;
    }
    let target_slug = narayani_core::normalize_tenant_slug(target_branch);
    if !target_slug.is_empty() {
        let candidate_slug = narayani_core::normalize_tenant_slug(&candidate);
        if !candidate_slug.is_empty() && candidate_slug == target_slug {
            return true;
        }
    }
    false
}

/// SuperAdmin endpoint to upload a sangh logo image, store it on disk and in `FileResource`,
/// update the target sangh's general `SettingResource.logoUrl`, and best-effort sync
/// `pdfTemplate.logoBase64` when a matching `pdf-template` setting accepts the image format.
pub async fn upload_sangh_logo_handler(
    req: HttpRequest,
    body: web::Bytes,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = Instant::now();
    let config = resolve_upload_config(&req);

    let content_type_header = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let target_branch = extract_multipart_text_field(
        content_type_header.as_deref(),
        &body,
        &["sanghBranch", "tenantId", "branch"],
    )
    .or_else(|| {
        extract_query_param(req.query_string(), &["sanghBranch", "tenantId", "branch"])
    })
    .or_else(|| {
        req.headers()
            .get("X-Sangh-Branch")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    });

    let Some(target_branch) = target_branch else {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": "Missing target sangh branch (provide sanghBranch, tenantId, or branch via multipart form field, query param, or X-Sangh-Branch header)"
        }));
    };

    let fallback_filename = extract_query_param(req.query_string(), &["filename"])
        .or_else(|| {
            req.headers()
                .get("X-File-Name")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });

    let parsed = match parse_upload_payload(
        content_type_header.as_deref(),
        fallback_filename.as_deref(),
        &body,
    ) {
        Ok(p) => p,
        Err(FileUploadError::EmptyFile) | Err(FileUploadError::InvalidMultipart(_)) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": "Invalid or empty logo upload payload"
            }));
        }
        Err(err) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": err.to_string()
            }));
        }
    };

    if parsed.data.is_empty() {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": "Uploaded logo image is empty"
        }));
    }

    if parsed.data.len() > MAX_LOGO_FILE_SIZE_BYTES {
        return HttpResponse::PayloadTooLarge().json(serde_json::json!({
            "success": false,
            "message": format!(
                "Logo file size ({} bytes) exceeds limit ({MAX_LOGO_FILE_SIZE_BYTES} bytes)",
                parsed.data.len()
            )
        }));
    }

    let Some((detected_content_type, detected_ext)) = detect_image_format(&parsed.data) else {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": "Invalid image payload: only PNG, JPEG, GIF, and WEBP images are supported"
        }));
    };

    let all_settings = match s_data
        .db
        .read_all_resource(ResourceName::SettingResource)
        .await
    {
        Ok(rows) => rows,
        Err(err) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Failed to load SettingResource records: {err}")
            }));
        }
    };

    let general_setting = all_settings
        .iter()
        .filter(|res| {
            let is_pdf = res
                .inner_content
                .as_ref()
                .is_some_and(is_pdf_template_setting);
            !is_pdf && setting_matches_branch(res, &target_branch)
        })
        .max_by_key(|res| res.id.unwrap_or(0))
        .cloned();

    let Some(mut general_setting) = general_setting else {
        return HttpResponse::NotFound().json(serde_json::json!({
            "success": false,
            "message": format!("No general SettingResource found for sangh branch '{target_branch}'")
        }));
    };

    let Some(setting_id) = general_setting.id else {
        return HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": "Matched SettingResource is missing an ID"
        }));
    };

    let matched_branch = narayani_core::extract_sangh_branch_from_resource(&general_setting)
        .unwrap_or_else(|| target_branch.clone());

    let safe_filename = ensure_safe_image_filename(&parsed.filename, detected_ext);
    let uploaded_by = req
        .extensions()
        .get::<auth::Claims>()
        .map(|claims| claims.sub.clone());

    let mut logo_config = config;
    logo_config.max_file_size_bytes = MAX_LOGO_FILE_SIZE_BYTES;

    let meta = match save_file_to_disk(
        &logo_config,
        &safe_filename,
        Some(detected_content_type),
        &parsed.data,
        uploaded_by,
    )
    .await
    {
        Ok(m) => m,
        Err(FileUploadError::EmptyFile) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": "Uploaded logo image is empty"
            }));
        }
        Err(FileUploadError::FileTooLarge {
            size_bytes,
            max_bytes,
        }) => {
            return HttpResponse::PayloadTooLarge().json(serde_json::json!({
                "success": false,
                "message": format!("File size ({size_bytes} bytes) exceeds limit ({max_bytes} bytes)")
            }));
        }
        Err(err) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Failed to save logo file: {err}")
            }));
        }
    };

    let mut file_resource = meta.to_file_resource();
    file_resource.sangh_branch = Some(matched_branch.clone());
    let file_id = match s_data
        .db
        .create_resource(ResourceName::FileResource, &file_resource)
        .await
    {
        Ok(id) => id,
        Err(err) => {
            let _ = tokio::fs::remove_file(&meta.disk_path).await;
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Failed to persist FileResource metadata: {err}")
            }));
        }
    };
    file_resource.id = Some(file_id);
    {
        let mut cache_w = s_data.cache.write().await;
        cache_w.write(ResourceName::FileResource, file_id, file_resource);
    }

    let mut updated_inner = general_setting
        .inner_content
        .take()
        .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
    if !updated_inner.is_object() {
        updated_inner = Value::Object(serde_json::Map::new());
    }
    if let Some(obj) = updated_inner.as_object_mut() {
        obj.insert("logoUrl".to_string(), Value::String(meta.url.clone()));
    }
    if general_setting
        .sangh_branch
        .as_deref()
        .map(str::trim)
        .unwrap_or("")
        .is_empty()
    {
        general_setting.sangh_branch = Some(matched_branch.clone());
    }
    general_setting.inner_content = Some(updated_inner);

    if let Err(err) = s_data
        .db
        .update_resource(ResourceName::SettingResource, setting_id, &general_setting)
        .await
    {
        return HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": format!("Failed to update SettingResource {setting_id} with logoUrl: {err}")
        }));
    }
    {
        let mut cache_w = s_data.cache.write().await;
        cache_w.write(
            ResourceName::SettingResource,
            setting_id,
            general_setting,
        );
    }

    let mut pdf_template_synced = false;
    let pdf_setting = all_settings
        .into_iter()
        .filter(|res| {
            res.id != Some(setting_id)
                && res
                    .inner_content
                    .as_ref()
                    .is_some_and(is_pdf_template_setting)
                && (setting_matches_branch(res, &matched_branch)
                    || setting_matches_branch(res, &target_branch))
        })
        .max_by_key(|res| res.id.unwrap_or(0));

    if let Some(mut pdf_res) = pdf_setting {
        if let (Some(pdf_setting_id), Some(existing_inner)) =
            (pdf_res.id, pdf_res.inner_content.as_ref())
        {
            let mut candidate_inner = existing_inner.clone();
            let b64 = encode_base64_bytes(&parsed.data);
            if let Some(pdf_obj) = candidate_inner
                .get_mut("pdfTemplate")
                .and_then(Value::as_object_mut)
            {
                pdf_obj.insert("logoBase64".to_string(), Value::String(b64));
            } else if let Some(top_obj) = candidate_inner.as_object_mut() {
                top_obj.insert("logoBase64".to_string(), Value::String(b64));
            }

            if let Ok(Some(tpl)) =
                crate::billing_actions::parse_branch_pdf_template_from_setting_inner(
                    &candidate_inner,
                )
            {
                pdf_res.inner_content = Some(candidate_inner);
                if s_data
                    .db
                    .update_resource(ResourceName::SettingResource, pdf_setting_id, &pdf_res)
                    .await
                    .is_ok()
                {
                    {
                        let mut cache_w = s_data.cache.write().await;
                        cache_w.write(ResourceName::SettingResource, pdf_setting_id, pdf_res);
                    }
                    let _ = crate::billing_actions::register_branch_pdf_template(tpl);
                    pdf_template_synced = true;
                }
            }
        }
    }

    let public_logo_url = resolve_public_asset_url(&meta.url);

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::Settings,
        action: crate::audit::AuditAction::Update,
        status_code: actix_web::http::StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("SettingResource".to_string()),
        resource_id: Some(setting_id.to_string()),
        summary: format!(
            "Uploaded logo for sangh branch '{}' (storedName={}, pdfTemplateSynced={})",
            matched_branch, meta.stored_name, pdf_template_synced
        ),
        branch_override: Some(matched_branch.clone()),
        ..Default::default()
    });

    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "sanghBranch": matched_branch,
        "logoUrl": public_logo_url,
        "relativeUrl": meta.url,
        "storedName": meta.stored_name,
        "contentType": meta.content_type,
        "sizeBytes": meta.size_bytes,
        "settingId": setting_id,
        "pdfTemplateSynced": pdf_template_synced,
    }))
}

fn resolve_upload_config(req: &HttpRequest) -> FileUploadConfig {
    req.app_data::<web::Data<FileUploadConfig>>()
        .map(|cfg| cfg.get_ref().clone())
        .unwrap_or_else(FileUploadConfig::from_env)
}

pub async fn upload_file(
    req: HttpRequest,
    body: web::Bytes,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let config = resolve_upload_config(&req);

    let content_type_header = req
        .headers()
        .get(actix_web::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let fallback_filename = req
        .headers()
        .get("X-File-Name")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let uploaded_by = req
        .extensions()
        .get::<auth::Claims>()
        .map(|claims| claims.sub.clone());

    let parsed = match parse_upload_payload(
        content_type_header.as_deref(),
        fallback_filename.as_deref(),
        &body,
    ) {
        Ok(p) => p,
        Err(FileUploadError::EmptyFile) | Err(FileUploadError::InvalidMultipart(_)) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": "Invalid or empty file upload payload"
            }));
        }
        Err(err) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": err.to_string()
            }));
        }
    };

    let metadata = match save_file_to_disk(
        &config,
        &parsed.filename,
        parsed.content_type.as_deref(),
        &parsed.data,
        uploaded_by,
    )
    .await
    {
        Ok(m) => m,
        Err(FileUploadError::EmptyFile) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": "Uploaded file is empty"
            }));
        }
        Err(FileUploadError::FileTooLarge {
            size_bytes,
            max_bytes,
        }) => {
            return HttpResponse::PayloadTooLarge().json(serde_json::json!({
                "success": false,
                "message": format!("File size ({size_bytes} bytes) exceeds limit ({max_bytes} bytes)")
            }));
        }
        Err(err) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Failed to save uploaded file: {err}")
            }));
        }
    };

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    let mut resource = metadata.to_file_resource();
    if let Err(msg) = tenant_ctx.enforce_write_on_resource(&mut resource) {
        let _ = tokio::fs::remove_file(&metadata.disk_path).await;
        let req_b = narayani_core::extract_sangh_branch_from_resource(&resource);
        let body = crate::permissions::build_tenant_denied_body(
            &msg,
            Some("FileResource"),
            Some(crate::permissions::action::CREATE),
            req_b,
            Vec::new(),
            false,
        );
        return crate::permissions::forbidden_response(body);
    }
    let created_id = match s_data
        .db
        .create_resource_scoped(ResourceName::FileResource, &resource, &tenant_ctx)
        .await
    {
        Ok(id) => id,
        Err(err) => {
            let _ = tokio::fs::remove_file(&metadata.disk_path).await;
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Failed to persist FileResource metadata: {err}")
            }));
        }
    };

    resource.id = Some(created_id);
    {
        let mut cache_w = s_data.cache.write().await;
        cache_w.write(ResourceName::FileResource, created_id, resource);
    }

    HttpResponse::Created().json(serde_json::json!({
        "success": true,
        "id": created_id,
        "originalName": metadata.original_name,
        "storedName": metadata.stored_name,
        "contentType": metadata.content_type,
        "sizeBytes": metadata.size_bytes,
        "url": metadata.url,
        "uploadedAt": metadata.uploaded_at,
        "uploadedBy": metadata.uploaded_by,
    }))
}

fn should_force_attachment(filename: &str, content_type: &str) -> bool {
    let lower = filename.trim().to_ascii_lowercase();
    lower.ends_with(".html")
        || lower.ends_with(".htm")
        || lower.ends_with(".svg")
        || content_type.eq_ignore_ascii_case("text/html")
        || content_type.eq_ignore_ascii_case("image/svg+xml")
}

pub async fn serve_public_file(req: HttpRequest, path: web::Path<String>) -> HttpResponse {
    let filename = path.into_inner();
    let config = resolve_upload_config(&req);

    match resolve_existing_file_path(&config, &filename).await {
        Ok((disk_path, content_type)) => {
            let named_res = match tokio::fs::File::open(&disk_path).await {
                Ok(file) => NamedFile::from_file(file.into_std().await, &disk_path),
                Err(err) => Err(err),
            };
            match named_res {
            Ok(named) => {
                let disposition = if should_force_attachment(&filename, content_type) {
                    header::ContentDisposition {
                        disposition: header::DispositionType::Attachment,
                        parameters: vec![header::DispositionParam::Filename(filename.clone())],
                    }
                } else {
                    header::ContentDisposition {
                        disposition: header::DispositionType::Inline,
                        parameters: vec![header::DispositionParam::Filename(filename.clone())],
                    }
                };
                let mut resp = named
                    .set_content_disposition(disposition)
                    .into_response(&req);
                if let Ok(ct) = header::HeaderValue::from_str(content_type) {
                    resp.headers_mut().insert(header::CONTENT_TYPE, ct);
                }
                resp.headers_mut().insert(
                    header::CACHE_CONTROL,
                    header::HeaderValue::from_static("public, max-age=31536000, immutable"),
                );
                resp.headers_mut().insert(
                    header::X_CONTENT_TYPE_OPTIONS,
                    header::HeaderValue::from_static("nosniff"),
                );
                // Prevent Compress middleware from re-compressing binary/image/PDF assets
                resp.headers_mut().insert(
                    header::CONTENT_ENCODING,
                    header::HeaderValue::from_static("identity"),
                );
                resp
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                HttpResponse::NotFound().json(serde_json::json!({
                    "success": false,
                    "message": "File not found"
                }))
            }
            Err(err) => HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Failed to read file: {err}")
            })),
        }
        },
        Err(FileUploadError::InvalidFilename(msg)) => {
            HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": format!("Invalid file name: {msg}")
            }))
        }
        Err(FileUploadError::NotFound(_)) => HttpResponse::NotFound().json(serde_json::json!({
            "success": false,
            "message": "File not found"
        })),
        Err(err) => HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": format!("Failed to read file: {err}")
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
    use crate::middleware::AuthMiddleware;
    use crate::roles::Roles;
    use actix_web::{
        http::{header::AUTHORIZATION, header::CONTENT_TYPE, StatusCode},
        test, App,
    };
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

    #[actix_web::test]
    async fn test_upload_and_public_file_display_without_auth() {
        let temp_dir = std::env::temp_dir().join(format!(
            "narayani_http_upload_test_{}_{}",
            std::process::id(),
            TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let upload_cfg = FileUploadConfig::new(&temp_dir);
        let (s_data, db_state) = create_mock_server_data_with_state(MockDbState::default()).await;

        let app = test::init_service(
            App::new()
                .app_data(s_data.clone())
                .app_data(web::Data::new(upload_cfg))
                .service(
                    web::scope("/api/v1/files")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                        ]))
                        .route("/upload", web::post().to(upload_file)),
                )
                .route("/files/{filename}", web::get().to(serve_public_file))
                .route("/uploads/{filename}", web::get().to(serve_public_file)),
        )
        .await;

        let token = auth::create_jwt_with_tenant_context(
            "admin@narayanisangh.com",
            &Roles::Admin,
            Some(1),
            None,
            Some("loadboard-sthaniya".to_string()),
            Some("Loadboard sthaniya".to_string()),
        )
        .expect("JWT creation should succeed");

        let boundary = "----NarayaniTestBoundary123";
        let file_bytes = b"\x89PNG\r\n\x1a\ntest-image-payload";
        let mut multipart_body = Vec::new();
        multipart_body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"logo.png\"\r\nContent-Type: image/png\r\n\r\n"
            )
            .as_bytes(),
        );
        multipart_body.extend_from_slice(file_bytes);
        multipart_body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        // 1. Upload without token is rejected (401)
        let unauth_upload = test::TestRequest::post()
            .uri("/api/v1/files/upload")
            .insert_header((
                CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            ))
            .set_payload(multipart_body.clone())
            .to_request();
        let unauth_err = test::try_call_service(&app, unauth_upload)
            .await
            .err()
            .expect("unauthenticated upload should return error");
        assert_eq!(
            unauth_err.as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );

        // 2. Authenticated upload succeeds, writes to disk, and saves FileResource to DB & cache
        let upload_req = test::TestRequest::post()
            .uri("/api/v1/files/upload")
            .insert_header((AUTHORIZATION, format!("Bearer {token}")))
            .insert_header((
                CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            ))
            .set_payload(multipart_body)
            .to_request();
        let upload_resp = test::call_service(&app, upload_req).await;
        assert_eq!(upload_resp.status(), StatusCode::CREATED);

        let upload_json: serde_json::Value = test::read_body_json(upload_resp).await;
        assert_eq!(upload_json["success"], true);
        let file_id = upload_json["id"].as_i64().unwrap() as i32;
        let stored_name = upload_json["storedName"].as_str().unwrap().to_string();
        assert_eq!(upload_json["originalName"], "logo.png");
        assert_eq!(upload_json["contentType"], "image/png");
        assert_eq!(upload_json["url"], format!("/files/{stored_name}"));
        assert_eq!(upload_json["uploadedBy"], "admin@narayanisangh.com");

        {
            let guard = db_state.lock().await;
            let rows = guard.tables.get("fileresource").expect("fileresource table");
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0]
                    .inner_content
                    .as_ref()
                    .and_then(|v| v.get("storedName"))
                    .and_then(|v| v.as_str()),
                Some(stored_name.as_str())
            );
        }
        {
            let cache_r = s_data.cache.read().await;
            let cached = cache_r.read(ResourceName::FileResource, file_id);
            assert!(cached.is_some());
        }

        // 3. Public GET /files/{storedName} works WITHOUT any Authorization header/token
        let public_req = test::TestRequest::get()
            .uri(&format!("/files/{stored_name}"))
            .to_request();
        let public_resp = test::call_service(&app, public_req).await;
        assert_eq!(public_resp.status(), StatusCode::OK);
        assert_eq!(
            public_resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("image/png")
        );
        let returned_bytes = test::read_body(public_resp).await;
        assert_eq!(returned_bytes.as_ref(), file_bytes);

        // 4. Alias GET /uploads/{storedName} also works WITHOUT auth
        let alias_req = test::TestRequest::get()
            .uri(&format!("/uploads/{stored_name}"))
            .to_request();
        let alias_resp = test::call_service(&app, alias_req).await;
        assert_eq!(alias_resp.status(), StatusCode::OK);
        assert_eq!(test::read_body(alias_resp).await.as_ref(), file_bytes);

        // 5. Path traversal attempt is rejected (400)
        let traversal_req = test::TestRequest::get()
            .uri("/files/..%2Fsecret.txt")
            .to_request();
        let traversal_resp = test::call_service(&app, traversal_req).await;
        assert_eq!(traversal_resp.status(), StatusCode::BAD_REQUEST);

        // 6. Missing file returns 404
        let missing_req = test::TestRequest::get()
            .uri("/files/does-not-exist.png")
            .to_request();
        let missing_resp = test::call_service(&app, missing_req).await;
        assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);

        let _ = tokio::fs::remove_dir_all(&temp_dir).await;
    }

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn minimal_valid_jpeg() -> Vec<u8> {
        vec![
            0xFF, 0xD8, // SOI
            0xFF, 0xC0, // SOF0
            0x00, 0x0B, // length = 11
            0x08, // precision = 8
            0x00, 0x02, // height = 2
            0x00, 0x04, // width = 4
            0x01, // 1 component
            0x01, 0x11, 0x00, // component spec
            0xFF, 0xD9, // EOI
        ]
    }

    fn build_multipart_logo_body(
        boundary: &str,
        branch_field: Option<(&str, &str)>,
        filename: &str,
        content_type: &str,
        file_bytes: &[u8],
    ) -> Vec<u8> {
        let mut body = Vec::new();
        if let Some((field_name, field_val)) = branch_field {
            body.extend_from_slice(
                format!(
                    "--{boundary}\r\nContent-Disposition: form-data; name=\"{field_name}\"\r\n\r\n{field_val}\r\n"
                )
                .as_bytes(),
            );
        }
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\nContent-Type: {content_type}\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(file_bytes);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        body
    }

    fn sample_pdf_template_setting(id: i32, branch: &str, slug: &str) -> DatabaseResource {
        DatabaseResource {
            id: Some(id),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "key": "pdf-template",
                "sanghBranch": branch,
                "pdfTemplate": {
                    "manifest": {
                        "branchName": branch,
                        "branchSlug": slug,
                        "aliases": [],
                        "layout": "narayani_a4_landscape_v1",
                        "branding": {
                            "organizationName": "Test Sangh",
                            "officeAddress": "Kathmandu",
                            "regionalOfficeText": "Central",
                            "organizationPurpose": "Transport",
                            "receiptTitle": "Receipt",
                            "defaultBranchCode": "01",
                            "defaultBranchName": "Main",
                            "contactBranches": []
                        }
                    }
                }
            })),
            external_content: None,
            sangh_branch: Some(branch.to_string()),
        }
    }

    fn sample_general_setting(id: i32, branch: &str) -> DatabaseResource {
        DatabaseResource {
            id: Some(id),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": branch,
                "sanghCode": format!("SC-{id}"),
                "organizationName": branch
            })),
            external_content: None,
            sangh_branch: Some(branch.to_string()),
        }
    }

    #[core::prelude::v1::test]
    fn test_resolve_public_asset_url() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev = std::env::var("PUBLIC_BASE_URL").ok();

        std::env::remove_var("PUBLIC_BASE_URL");
        assert_eq!(resolve_public_asset_url(""), "");
        assert_eq!(resolve_public_asset_url("   "), "");
        assert_eq!(
            resolve_public_asset_url("/files/logo.png"),
            "/files/logo.png"
        );
        assert_eq!(
            resolve_public_asset_url("files/logo.png"),
            "/files/logo.png"
        );
        assert_eq!(
            resolve_public_asset_url("  https://cdn.example.com/a.png  "),
            "https://cdn.example.com/a.png"
        );
        assert_eq!(
            resolve_public_asset_url("HTTP://cdn.example.com/b.jpg"),
            "HTTP://cdn.example.com/b.jpg"
        );

        std::env::set_var("PUBLIC_BASE_URL", " https://api.narayani.test/// ");
        assert_eq!(
            resolve_public_asset_url("/files/logo.png"),
            "https://api.narayani.test/files/logo.png"
        );
        assert_eq!(
            resolve_public_asset_url("files/logo.png"),
            "https://api.narayani.test/files/logo.png"
        );
        assert_eq!(
            resolve_public_asset_url("https://other.cdn.example.com/logo.png"),
            "https://other.cdn.example.com/logo.png"
        );
        assert_eq!(resolve_public_asset_url(""), "");

        match prev {
            Some(v) => std::env::set_var("PUBLIC_BASE_URL", v),
            None => std::env::remove_var("PUBLIC_BASE_URL"),
        }
    }

    #[core::prelude::v1::test]
    fn test_detect_image_format_and_base64_roundtrip() {
        assert_eq!(
            detect_image_format(b"\x89PNG\r\n\x1a\nrest"),
            Some(("image/png", "png"))
        );
        assert_eq!(
            detect_image_format(&minimal_valid_jpeg()),
            Some(("image/jpeg", "jpg"))
        );
        assert_eq!(detect_image_format(b"GIF87a..."), Some(("image/gif", "gif")));
        assert_eq!(detect_image_format(b"GIF89a..."), Some(("image/gif", "gif")));
        assert_eq!(
            detect_image_format(b"RIFF\x24\x00\x00\x00WEBPVP8 "),
            Some(("image/webp", "webp"))
        );
        assert_eq!(detect_image_format(b"not an image"), None);
        assert_eq!(detect_image_format(b""), None);
        assert_eq!(detect_image_format(b"RIFF1234AVI "), None);

        assert_eq!(ensure_safe_image_filename("brand.jpeg", "jpg"), "brand.jpeg");
        assert_eq!(ensure_safe_image_filename("evil.html", "png"), "evil.png");
        assert_eq!(ensure_safe_image_filename("upload.bin", "jpg"), "upload.jpg");
        assert_eq!(ensure_safe_image_filename("", "webp"), "logo.webp");

        let jpeg = minimal_valid_jpeg();
        let encoded = encode_base64_bytes(&jpeg);
        let decoded = crate::billing_actions::decode_base64_bytes(&encoded)
            .expect("base64 roundtrip should succeed");
        assert_eq!(decoded, jpeg);
    }

    #[actix_web::test]
    async fn test_upload_sangh_logo_end_to_end() {
        let _env_guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev_base_url = std::env::var("PUBLIC_BASE_URL").ok();
        std::env::set_var("PUBLIC_BASE_URL", "https://api.example.test/");

        let temp_dir = std::env::temp_dir().join(format!(
            "narayani_logo_upload_test_{}_{}",
            std::process::id(),
            TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let upload_cfg = FileUploadConfig::new(&temp_dir);

        let mut initial_state = MockDbState::default();
        initial_state
            .next_ids
            .insert("settingresource".to_string(), 10);
        let gen_old = sample_general_setting(1, "Pokhara Sangh");
        let gen_latest = sample_general_setting(5, "Pokhara Sangh");
        let pdf_tpl = sample_pdf_template_setting(6, "Pokhara Sangh", "pokhara-sangh");
        let gen_other = sample_general_setting(7, "Butwal Sangh");
        initial_state.tables.insert(
            "settingresource".to_string(),
            vec![gen_old, gen_latest, pdf_tpl, gen_other],
        );

        let (s_data, db_state) = create_mock_server_data_with_state(initial_state).await;

        let app = test::init_service(
            App::new()
                .app_data(s_data.clone())
                .app_data(web::Data::new(upload_cfg))
                .service(
                    web::scope("/api/v1/platform")
                        .wrap(AuthMiddleware::with_role(Roles::SuperAdmin))
                        .route(
                            "/tenants/logo",
                            web::post().to(upload_sangh_logo_handler),
                        ),
                )
                .route("/files/{filename}", web::get().to(serve_public_file))
                .route("/uploads/{filename}", web::get().to(serve_public_file)),
        )
        .await;

        let superadmin_token =
            auth::create_jwt_with_role("root@narayanisangh.com", &Roles::SuperAdmin)
                .expect("SuperAdmin JWT");
        let admin_token = auth::create_jwt_with_tenant_context(
            "admin@narayanisangh.com",
            &Roles::Admin,
            Some(2),
            None,
            Some("pokhara-sangh".to_string()),
            Some("Pokhara Sangh".to_string()),
        )
        .expect("Admin JWT");

        let boundary = "----LogoTestBoundary987";
        let png_bytes = b"\x89PNG\r\n\x1a\nfake-png-logo-data";
        let jpeg_bytes = minimal_valid_jpeg();

        // 1. Non-SuperAdmin is rejected with 403
        let forbidden_req = test::TestRequest::post()
            .uri("/api/v1/platform/tenants/logo")
            .insert_header((AUTHORIZATION, format!("Bearer {admin_token}")))
            .insert_header((
                CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            ))
            .set_payload(build_multipart_logo_body(
                boundary,
                Some(("sanghBranch", "Pokhara Sangh")),
                "logo.png",
                "image/png",
                png_bytes,
            ))
            .to_request();
        let forbidden_err = test::try_call_service(&app, forbidden_req)
            .await
            .err()
            .expect("non-SuperAdmin should be rejected");
        assert_eq!(
            forbidden_err.as_response_error().status_code(),
            StatusCode::FORBIDDEN
        );

        // 2. Missing sanghBranch returns 400
        let missing_branch_req = test::TestRequest::post()
            .uri("/api/v1/platform/tenants/logo")
            .insert_header((AUTHORIZATION, format!("Bearer {superadmin_token}")))
            .insert_header((
                CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            ))
            .set_payload(build_multipart_logo_body(
                boundary,
                None,
                "logo.png",
                "image/png",
                png_bytes,
            ))
            .to_request();
        let missing_branch_resp = test::call_service(&app, missing_branch_req).await;
        assert_eq!(missing_branch_resp.status(), StatusCode::BAD_REQUEST);

        // 3. Non-image payload returns 400
        let bad_img_req = test::TestRequest::post()
            .uri("/api/v1/platform/tenants/logo?sanghBranch=Pokhara%20Sangh")
            .insert_header((AUTHORIZATION, format!("Bearer {superadmin_token}")))
            .insert_header((CONTENT_TYPE, "text/plain"))
            .set_payload(b"definitely-not-an-image".to_vec())
            .to_request();
        let bad_img_resp = test::call_service(&app, bad_img_req).await;
        assert_eq!(bad_img_resp.status(), StatusCode::BAD_REQUEST);

        // 4. Unknown tenant returns 404
        let unknown_req = test::TestRequest::post()
            .uri("/api/v1/platform/tenants/logo?sanghBranch=NoSuchSangh")
            .insert_header((AUTHORIZATION, format!("Bearer {superadmin_token}")))
            .insert_header((CONTENT_TYPE, "image/png"))
            .set_payload(png_bytes.to_vec())
            .to_request();
        let unknown_resp = test::call_service(&app, unknown_req).await;
        assert_eq!(unknown_resp.status(), StatusCode::NOT_FOUND);

        // 5. SuperAdmin PNG multipart upload succeeds, updates highest-ID general SettingResource (5),
        //    sets pdfTemplateSynced=false without failing upload because pdf-template requires JPEG
        let png_req = test::TestRequest::post()
            .uri("/api/v1/platform/tenants/logo")
            .insert_header((AUTHORIZATION, format!("Bearer {superadmin_token}")))
            .insert_header((
                CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            ))
            .set_payload(build_multipart_logo_body(
                boundary,
                Some(("sanghBranch", "pokhara-sangh")),
                "logo.png",
                "image/png",
                png_bytes,
            ))
            .to_request();
        let png_resp = test::call_service(&app, png_req).await;
        assert_eq!(png_resp.status(), StatusCode::OK);
        let png_json: Value = test::read_body_json(png_resp).await;
        assert_eq!(png_json["success"], true);
        assert_eq!(png_json["sanghBranch"], "Pokhara Sangh");
        assert_eq!(png_json["contentType"], "image/png");
        assert_eq!(png_json["sizeBytes"], png_bytes.len());
        assert_eq!(png_json["settingId"], 5);
        assert_eq!(png_json["pdfTemplateSynced"], false);
        let png_stored = png_json["storedName"].as_str().unwrap().to_string();
        assert_eq!(png_json["relativeUrl"], format!("/files/{png_stored}"));
        assert_eq!(
            png_json["logoUrl"],
            format!("https://api.example.test/files/{png_stored}")
        );

        // Unauthenticated GET /files/{storedName} serves the uploaded PNG bytes
        let get_png_req = test::TestRequest::get()
            .uri(&format!("/files/{png_stored}"))
            .to_request();
        let get_png_resp = test::call_service(&app, get_png_req).await;
        assert_eq!(get_png_resp.status(), StatusCode::OK);
        assert_eq!(test::read_body(get_png_resp).await.as_ref(), png_bytes);

        // 6. SuperAdmin JPEG raw-byte upload with ?sanghBranch= succeeds, updates SettingResource (5),
        //    AND syncs pdf-template (6) with pdfTemplateSynced=true
        let jpg_req = test::TestRequest::post()
            .uri("/api/v1/platform/tenants/logo?sanghBranch=Pokhara%20Sangh&filename=emblem.jpeg")
            .insert_header((AUTHORIZATION, format!("Bearer {superadmin_token}")))
            .insert_header((CONTENT_TYPE, "image/jpeg"))
            .set_payload(jpeg_bytes.clone())
            .to_request();
        let jpg_resp = test::call_service(&app, jpg_req).await;
        assert_eq!(jpg_resp.status(), StatusCode::OK);
        let jpg_json: Value = test::read_body_json(jpg_resp).await;
        assert_eq!(jpg_json["success"], true);
        assert_eq!(jpg_json["sanghBranch"], "Pokhara Sangh");
        assert_eq!(jpg_json["contentType"], "image/jpeg");
        assert_eq!(jpg_json["sizeBytes"], jpeg_bytes.len());
        assert_eq!(jpg_json["settingId"], 5);
        assert_eq!(jpg_json["pdfTemplateSynced"], true);
        let jpg_stored = jpg_json["storedName"].as_str().unwrap().to_string();
        let jpg_rel = format!("/files/{jpg_stored}");
        assert_eq!(jpg_json["relativeUrl"], jpg_rel);
        assert_eq!(
            jpg_json["logoUrl"],
            format!("https://api.example.test{jpg_rel}")
        );

        // Verify DB + cache state: general setting 5 updated with relativeUrl, setting 1 untouched,
        // other tenant 7 untouched, pdf-template 6 updated with logoBase64, registry updated
        {
            let guard = db_state.lock().await;
            let settings = guard
                .tables
                .get("settingresource")
                .expect("settingresource table");
            let s1 = settings.iter().find(|r| r.id == Some(1)).unwrap();
            assert!(s1
                .inner_content
                .as_ref()
                .unwrap()
                .get("logoUrl")
                .is_none());
            let s5 = settings.iter().find(|r| r.id == Some(5)).unwrap();
            assert_eq!(
                s5.inner_content
                    .as_ref()
                    .unwrap()
                    .get("logoUrl")
                    .and_then(Value::as_str),
                Some(jpg_rel.as_str())
            );
            let s6 = settings.iter().find(|r| r.id == Some(6)).unwrap();
            let b64 = s6
                .inner_content
                .as_ref()
                .unwrap()
                .pointer("/pdfTemplate/logoBase64")
                .and_then(Value::as_str)
                .expect("logoBase64 synced into pdfTemplate");
            assert_eq!(
                crate::billing_actions::decode_base64_bytes(b64).unwrap(),
                jpeg_bytes
            );
            let s7 = settings.iter().find(|r| r.id == Some(7)).unwrap();
            assert!(s7
                .inner_content
                .as_ref()
                .unwrap()
                .get("logoUrl")
                .is_none());

            let files = guard.tables.get("fileresource").expect("fileresource table");
            assert_eq!(files.len(), 2);
            assert!(files
                .iter()
                .all(|f| f.sangh_branch.as_deref() == Some("Pokhara Sangh")));
        }

        // Unauthenticated GET /files/{jpg_stored} serves exact JPEG bytes
        let get_jpg_req = test::TestRequest::get()
            .uri(&format!("/files/{jpg_stored}"))
            .to_request();
        let get_jpg_resp = test::call_service(&app, get_jpg_req).await;
        assert_eq!(get_jpg_resp.status(), StatusCode::OK);
        assert_eq!(
            get_jpg_resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("image/jpeg")
        );
        assert_eq!(test::read_body(get_jpg_resp).await.as_ref(), jpeg_bytes.as_slice());

        // Registry also has the updated template with JPEG dimensions (4x2)
        let registered =
            crate::billing_actions::resolve_registered_pdf_template_for_branch("Pokhara Sangh")
                .expect("registered template for Pokhara Sangh");
        let (_, w, h) = registered.logo_jpeg.expect("registered logo JPEG");
        assert_eq!((w, h), (4, 2));

        // 7. Also verify X-Sangh-Branch header and empty PUBLIC_BASE_URL fallback
        std::env::remove_var("PUBLIC_BASE_URL");
        let hdr_req = test::TestRequest::post()
            .uri("/api/v1/platform/tenants/logo")
            .insert_header((AUTHORIZATION, format!("Bearer {superadmin_token}")))
            .insert_header(("X-Sangh-Branch", "Butwal Sangh"))
            .insert_header((CONTENT_TYPE, "image/png"))
            .set_payload(png_bytes.to_vec())
            .to_request();
        let hdr_resp = test::call_service(&app, hdr_req).await;
        assert_eq!(hdr_resp.status(), StatusCode::OK);
        let hdr_json: Value = test::read_body_json(hdr_resp).await;
        assert_eq!(hdr_json["settingId"], 7);
        assert_eq!(hdr_json["pdfTemplateSynced"], false);
        assert_eq!(hdr_json["logoUrl"], hdr_json["relativeUrl"]);

        match prev_base_url {
            Some(v) => std::env::set_var("PUBLIC_BASE_URL", v),
            None => std::env::remove_var("PUBLIC_BASE_URL"),
        }
        let _ = tokio::fs::remove_dir_all(&temp_dir).await;
    }

    #[actix_web::test]
    async fn test_upload_sangh_logo_permits_5_mib_and_rejects_oversized() {
        let temp_dir = std::env::temp_dir().join(format!(
            "narayani_sangh_logo_5mib_test_{}_{}",
            std::process::id(),
            TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        // Even if generic FileUploadConfig has a smaller limit (e.g. 1 MiB),
        // sangh logo uploads must still permit up to 5 MiB.
        let mut upload_cfg = FileUploadConfig::new(&temp_dir);
        upload_cfg.max_file_size_bytes = 1024 * 1024;

        let (s_data, db_state) = create_mock_server_data_with_state(MockDbState::default()).await;
        let setting_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": "Pokhara Sangh",
                "sanghCode": "PKR",
                "activeFiscalYear": "2083/2084"
            })),
            external_content: None,
            sangh_branch: Some("Pokhara Sangh".to_string()),
        };
        let setting_id = s_data
            .db
            .create_resource(ResourceName::SettingResource, &setting_res)
            .await
            .expect("create setting");
        let mut cached_setting = setting_res;
        cached_setting.id = Some(setting_id);
        s_data
            .cache
            .write()
            .await
            .write(ResourceName::SettingResource, setting_id, cached_setting);

        let pdf_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "key": "pdf-template",
                "sanghBranch": "Pokhara Sangh",
                "pdfTemplate": {
                    "branchName": "Pokhara Sangh",
                    "branchSlug": "pokhara-sangh",
                    "branding": {
                        "organizationName": "Pokhara Transport",
                        "officeAddress": "Pokhara",
                        "regionalOfficeText": "Gandaki",
                        "organizationPurpose": "Transport",
                        "receiptTitle": "Receipt"
                    }
                }
            })),
            external_content: None,
            sangh_branch: Some("Pokhara Sangh".to_string()),
        };
        let pdf_id = s_data
            .db
            .create_resource(ResourceName::SettingResource, &pdf_res)
            .await
            .expect("create pdf template setting");
        let mut cached_pdf = pdf_res;
        cached_pdf.id = Some(pdf_id);
        s_data
            .cache
            .write()
            .await
            .write(ResourceName::SettingResource, pdf_id, cached_pdf);

        let app = test::init_service(
            App::new()
                .app_data(s_data.clone())
                .app_data(web::Data::new(upload_cfg))
                .service(
                    web::scope("/api/v1/platform")
                        .wrap(crate::middleware::AuthMiddleware::with_role(
                            Roles::SuperAdmin,
                        ))
                        .service(
                            web::resource("/tenants/logo")
                                .app_data(web::PayloadConfig::new(MAX_LOGO_REQUEST_PAYLOAD_BYTES))
                                .route(web::post().to(upload_sangh_logo_handler)),
                        ),
                )
                .route("/files/{filename}", web::get().to(serve_public_file)),
        )
        .await;

        let superadmin_token = auth::create_jwt_with_tenant_context(
            "superadmin@narayanisangh.com",
            &Roles::SuperAdmin,
            Some(99),
            None,
            None,
            None,
        )
        .expect("SuperAdmin JWT");

        // 1. Exact 5 MiB PNG via multipart (with sanghBranch placed AFTER the file part)
        let mut png_5mib = vec![0u8; MAX_LOGO_FILE_SIZE_BYTES];
        png_5mib[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
        let boundary = "----NarayaniFiveMiBBoundary";
        let mut mp_5mib = Vec::with_capacity(MAX_LOGO_FILE_SIZE_BYTES + 1024);
        mp_5mib.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"big-logo.png\"\r\nContent-Type: image/png\r\n\r\n"
            )
            .as_bytes(),
        );
        mp_5mib.extend_from_slice(&png_5mib);
        mp_5mib.extend_from_slice(
            format!(
                "\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"sanghBranch\"\r\n\r\nPokhara Sangh\r\n--{boundary}--\r\n"
            )
            .as_bytes(),
        );

        let resp_5mib = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/platform/tenants/logo")
                .insert_header((AUTHORIZATION, format!("Bearer {superadmin_token}")))
                .insert_header((
                    CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                ))
                .set_payload(mp_5mib)
                .to_request(),
        )
        .await;
        assert_eq!(resp_5mib.status(), StatusCode::OK);
        let json_5mib: Value = test::read_body_json(resp_5mib).await;
        assert_eq!(json_5mib["success"], true);
        assert_eq!(json_5mib["sizeBytes"], MAX_LOGO_FILE_SIZE_BYTES);
        assert_eq!(json_5mib["contentType"], "image/png");
        let stored_png = json_5mib["storedName"].as_str().unwrap().to_string();

        // Public GET serves the full 5 MiB PNG intact
        let get_png = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/files/{stored_png}"))
                .to_request(),
        )
        .await;
        assert_eq!(get_png.status(), StatusCode::OK);
        let fetched_png = test::read_body(get_png).await;
        assert_eq!(fetched_png.len(), MAX_LOGO_FILE_SIZE_BYTES);
        assert_eq!(fetched_png.as_ref(), png_5mib.as_slice());

        // 2. Exact 5 MiB JPEG via raw body syncs pdf-template cleanly
        let mut jpeg_5mib = vec![0x11u8; MAX_LOGO_FILE_SIZE_BYTES];
        let header_jpeg = minimal_valid_jpeg();
        let hdr_prefix = &header_jpeg[..header_jpeg.len() - 2];
        jpeg_5mib[..hdr_prefix.len()].copy_from_slice(hdr_prefix);
        let tail_pos = MAX_LOGO_FILE_SIZE_BYTES - 2;
        jpeg_5mib[tail_pos..].copy_from_slice(&[0xFF, 0xD9]);

        let resp_jpg = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/platform/tenants/logo?sanghBranch=Pokhara%20Sangh&filename=big.jpg")
                .insert_header((AUTHORIZATION, format!("Bearer {superadmin_token}")))
                .insert_header((CONTENT_TYPE, "image/jpeg"))
                .set_payload(jpeg_5mib.clone())
                .to_request(),
        )
        .await;
        assert_eq!(resp_jpg.status(), StatusCode::OK);
        let json_jpg: Value = test::read_body_json(resp_jpg).await;
        assert_eq!(json_jpg["success"], true);
        assert_eq!(json_jpg["sizeBytes"], MAX_LOGO_FILE_SIZE_BYTES);
        assert_eq!(json_jpg["contentType"], "image/jpeg");
        assert_eq!(json_jpg["pdfTemplateSynced"], true);
        let stored_jpg = json_jpg["storedName"].as_str().unwrap().to_string();

        let registered =
            crate::billing_actions::resolve_registered_pdf_template_for_branch("Pokhara Sangh")
                .expect("registered template");
        let (reg_bytes, w, h) = registered.logo_jpeg.expect("registered logo bytes");
        assert_eq!((w, h), (4, 2));
        assert_eq!(reg_bytes.len(), MAX_LOGO_FILE_SIZE_BYTES);

        // 3. 5 MiB + 1 byte is rejected with 413 Payload Too Large (and does not create FileResource)
        let mut png_over = vec![0u8; MAX_LOGO_FILE_SIZE_BYTES + 1];
        png_over[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
        let resp_over = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/platform/tenants/logo?sanghBranch=Pokhara%20Sangh&filename=too-big.png")
                .insert_header((AUTHORIZATION, format!("Bearer {superadmin_token}")))
                .insert_header((CONTENT_TYPE, "image/png"))
                .set_payload(png_over)
                .to_request(),
        )
        .await;
        assert_eq!(resp_over.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let json_over: Value = test::read_body_json(resp_over).await;
        assert_eq!(json_over["success"], false);

        // 4. 7 MiB exceeds Actix PayloadConfig (6 MiB) -> 413
        let mut png_7mib = vec![0u8; 7 * 1024 * 1024];
        png_7mib[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
        let res_7mib = test::try_call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/platform/tenants/logo?sanghBranch=Pokhara%20Sangh&filename=way-too-big.png")
                .insert_header((AUTHORIZATION, format!("Bearer {superadmin_token}")))
                .insert_header((CONTENT_TYPE, "image/png"))
                .set_payload(png_7mib)
                .to_request(),
        )
        .await;
        let status_7mib = match res_7mib {
            Ok(resp) => resp.status(),
            Err(err) => err.as_response_error().status_code(),
        };
        assert_eq!(status_7mib, StatusCode::PAYLOAD_TOO_LARGE);

        // Only the 2 valid 5 MiB uploads created FileResource records
        {
            let guard = db_state.lock().await;
            let files = guard.tables.get("fileresource").expect("fileresource table");
            assert_eq!(files.len(), 2);
        }

        // Cleanup uploaded files & temp directory
        assert!(temp_dir.join(&stored_png).exists());
        assert!(temp_dir.join(&stored_jpg).exists());
        tokio::fs::remove_dir_all(&temp_dir)
            .await
            .expect("cleanup temp dir");
        assert!(!temp_dir.exists());
    }
}
