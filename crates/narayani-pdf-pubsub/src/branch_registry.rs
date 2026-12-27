use narayani_core::normalize_tenant_slug;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const LOADBOARD_MANIFEST_JSON: &str =
    include_str!("../templates/loadboard-sthaniya/branch_template.json");
const LOADBOARD_LOGO_JPEG: &[u8] =
    include_bytes!("../templates/loadboard-sthaniya/narayani-logo.jpeg");

/// Supported PDF rendering layouts for registered branches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptLayoutKind {
    NarayaniA4LandscapeV1,
}

impl Default for ReceiptLayoutKind {
    fn default() -> Self {
        Self::NarayaniA4LandscapeV1
    }
}

/// Branch phone entry shown in the top-right header contact list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContactBranch {
    pub name: String,
    pub phones: String,
}

/// Organization header branding and defaults bound to a branch sample template.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchBranding {
    pub organization_name: String,
    pub office_address: String,
    pub regional_office_text: String,
    pub organization_purpose: String,
    pub receipt_title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration_number: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pan_number: Option<String>,
    #[serde(default)]
    pub default_branch_code: String,
    #[serde(default)]
    pub default_branch_name: String,
    #[serde(default)]
    pub contact_branches: Vec<ContactBranch>,
}

/// On-disk sample manifest (`branch_template.json`) describing how a branch's receipt PDF should look.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchTemplateManifest {
    pub branch_name: String,
    pub branch_slug: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub layout: ReceiptLayoutKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_pdf_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_html_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec_markdown_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template_html_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logo_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub font_file: Option<String>,
    pub branding: BranchBranding,
}

/// Complete branch template configuration + logo bitmap ready for PDF rendering.
#[derive(Debug, Clone)]
pub struct BranchReceiptTemplate {
    pub manifest: BranchTemplateManifest,
    pub logo_jpeg: Option<(Arc<Vec<u8>>, u32, u32)>,
    pub(crate) logo_xobject_body: Option<Arc<Vec<u8>>>,
}

pub(crate) fn build_logo_xobject_body(jpeg: &[u8], w: u32, h: u32) -> Vec<u8> {
    let mut ibuf = itoa::Buffer::new();
    let mut body = Vec::with_capacity(jpeg.len() + 160);
    body.extend_from_slice(b"<< /Type /XObject /Subtype /Image /Width ");
    body.extend_from_slice(ibuf.format(w).as_bytes());
    body.extend_from_slice(b" /Height ");
    body.extend_from_slice(ibuf.format(h).as_bytes());
    body.extend_from_slice(b" /ColorSpace /DeviceRGB /BitsPerComponent 8 /Filter /DCTDecode /Length ");
    body.extend_from_slice(ibuf.format(jpeg.len()).as_bytes());
    body.extend_from_slice(b" >>\nstream\n");
    body.extend_from_slice(jpeg);
    body.extend_from_slice(b"\nendstream");
    body
}

impl BranchReceiptTemplate {
    pub fn from_manifest_and_logo(
        manifest: BranchTemplateManifest,
        logo_bytes: Option<&[u8]>,
    ) -> Result<Self, String> {
        let (logo_jpeg, logo_xobject_body) = match logo_bytes {
            Some(bytes) if !bytes.is_empty() => {
                let (w, h) = parse_jpeg_dimensions(bytes)
                    .ok_or_else(|| "invalid JPEG logo header".to_string())?;
                let xobj = Arc::new(build_logo_xobject_body(bytes, w, h));
                (Some((Arc::new(bytes.to_vec()), w, h)), Some(xobj))
            }
            _ => (None, None),
        };
        Ok(Self {
            manifest,
            logo_jpeg,
            logo_xobject_body,
        })
    }

    pub fn loadboard_sthaniya_default() -> Self {
        let manifest: BranchTemplateManifest = serde_json::from_str(LOADBOARD_MANIFEST_JSON)
            .expect("valid embedded Loadboard sthaniya branch_template.json");
        Self::from_manifest_and_logo(manifest, Some(LOADBOARD_LOGO_JPEG))
            .expect("valid embedded Loadboard sthaniya narayani-logo.jpeg")
    }
}

/// Extract `(width, height)` from a Baseline/Extended/Progressive JPEG SOF marker.
pub fn parse_jpeg_dimensions(jpeg: &[u8]) -> Option<(u32, u32)> {
    if jpeg.len() < 4 || jpeg[0] != 0xFF || jpeg[1] != 0xD8 {
        return None;
    }
    let mut i = 2usize;
    while i + 3 < jpeg.len() {
        while i < jpeg.len() && jpeg[i] != 0xFF {
            i += 1;
        }
        while i < jpeg.len() && jpeg[i] == 0xFF {
            i += 1;
        }
        if i >= jpeg.len() {
            break;
        }
        let marker = jpeg[i];
        i += 1;
        if marker == 0xD8 || marker == 0xD9 || marker == 0x00 || (0xD0..=0xD7).contains(&marker) {
            continue;
        }
        if i + 1 >= jpeg.len() {
            break;
        }
        let seg_len = u16::from_be_bytes([jpeg[i], jpeg[i + 1]]) as usize;
        if seg_len < 2 || i + seg_len > jpeg.len() {
            break;
        }
        if matches!(marker, 0xC0 | 0xC1 | 0xC2) && seg_len >= 7 {
            let height = u16::from_be_bytes([jpeg[i + 3], jpeg[i + 4]]) as u32;
            let width = u16::from_be_bytes([jpeg[i + 5], jpeg[i + 6]]) as u32;
            if width > 0 && height > 0 {
                return Some((width, height));
            }
        }
        i += seg_len;
    }
    None
}

/// Multi-branch template registry mapping `sanghBranch` values/aliases to branch receipt layouts and assets.
#[derive(Debug, Clone)]
pub struct BranchTemplateRegistry {
    templates: Vec<Option<std::sync::Arc<BranchReceiptTemplate>>>,
    slug_index: FxHashMap<String, usize>,
    default_index: Option<usize>,
    fallback_to_default: bool,
}

impl BranchTemplateRegistry {
    pub fn empty(fallback_to_default: bool) -> Self {
        Self {
            templates: Vec::new(),
            slug_index: FxHashMap::default(),
            default_index: None,
            fallback_to_default,
        }
    }

    /// Registry pre-seeded with the `"Loadboard sthaniya"` sample template as default fallback.
    pub fn default_registry() -> Self {
        let mut reg = Self::empty(true);
        reg.register_as_default(BranchReceiptTemplate::loadboard_sthaniya_default());
        reg
    }

    pub fn register(&mut self, template: BranchReceiptTemplate) -> usize {
        let idx = self.templates.len();
        let mut keys = vec![
            template.manifest.branch_name.clone(),
            template.manifest.branch_slug.clone(),
        ];
        keys.extend(template.manifest.aliases.iter().cloned());

        for key in keys {
            let slug = normalize_tenant_slug(&key);
            if !slug.is_empty() {
                self.slug_index.insert(slug, idx);
            }
        }

        self.templates.push(Some(std::sync::Arc::new(template)));
        if self.default_index.is_none() {
            self.default_index = Some(idx);
        }
        idx
    }

    pub fn register_as_default(&mut self, template: BranchReceiptTemplate) -> usize {
        let idx = self.register(template);
        self.default_index = Some(idx);
        idx
    }

    pub fn register_or_replace(&mut self, template: BranchReceiptTemplate) -> usize {
        let mut keys = vec![
            template.manifest.branch_name.clone(),
            template.manifest.branch_slug.clone(),
        ];
        keys.extend(template.manifest.aliases.iter().cloned());

        let existing_idx = keys.iter().find_map(|k| {
            let slug = normalize_tenant_slug(k);
            if slug.is_empty() {
                None
            } else {
                self.slug_index.get(&slug).copied()
            }
        });

        if let Some(idx) = existing_idx {
            for key in keys {
                let slug = normalize_tenant_slug(&key);
                if !slug.is_empty() {
                    self.slug_index.insert(slug, idx);
                }
            }
            self.templates[idx] = Some(std::sync::Arc::new(template));
            idx
        } else {
            self.register(template)
        }
    }

    pub fn unregister(&mut self, sangh_branch: &str) -> bool {
        let slug = normalize_tenant_slug(sangh_branch);
        if slug.is_empty() {
            return false;
        }
        let Some(idx) = self.slug_index.get(&slug).copied() else {
            return false;
        };
        self.slug_index.retain(|_, &mut mapped| mapped != idx);
        if let Some(slot) = self.templates.get_mut(idx) {
            *slot = None;
        }
        if self.default_index == Some(idx) {
            self.default_index = self.templates.iter().position(|t| t.is_some());
        }
        true
    }

    pub fn get_exact(&self, sangh_branch: &str) -> Option<&BranchReceiptTemplate> {
        let slug = normalize_tenant_slug(sangh_branch);
        if slug.is_empty() {
            return None;
        }
        self.slug_index
            .get(&slug)
            .and_then(|&idx| self.templates.get(idx))
            .and_then(|opt| opt.as_deref())
    }

    pub fn resolve_for_branch(&self, sangh_branch: Option<&str>) -> Option<&BranchReceiptTemplate> {
        if let Some(branch) = sangh_branch.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(exact) = self.get_exact(branch) {
                return Some(exact);
            }
        }
        if self.fallback_to_default {
            self.default_index
                .and_then(|idx| self.templates.get(idx))
                .and_then(|opt| opt.as_deref())
        } else {
            None
        }
    }

    pub fn resolve_arc_for_branch(
        &self,
        sangh_branch: Option<&str>,
    ) -> Option<std::sync::Arc<BranchReceiptTemplate>> {
        if let Some(branch) = sangh_branch.map(str::trim).filter(|s| !s.is_empty()) {
            let slug = normalize_tenant_slug(branch);
            if !slug.is_empty() {
                if let Some(arc) = self
                    .slug_index
                    .get(&slug)
                    .and_then(|&idx| self.templates.get(idx))
                    .and_then(|opt| opt.as_ref())
                {
                    return Some(std::sync::Arc::clone(arc));
                }
            }
        }
        if self.fallback_to_default {
            self.default_index
                .and_then(|idx| self.templates.get(idx))
                .and_then(|opt| opt.as_ref())
                .map(std::sync::Arc::clone)
        } else {
            None
        }
    }

    pub fn registered_branches(&self) -> Vec<&str> {
        self.templates
            .iter()
            .filter_map(|t| t.as_deref())
            .map(|t| t.manifest.branch_name.as_str())
            .collect()
    }
}
