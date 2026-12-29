pub mod branch_registry;
pub mod fontasy;
pub mod helvetica_metrics;
pub mod narayani_pdf;
pub mod nepali_format;
pub mod receipt_data;

pub use branch_registry::{
    parse_jpeg_dimensions, BranchBranding, BranchReceiptTemplate, BranchTemplateManifest,
    BranchTemplateRegistry, ContactBranch, ReceiptLayoutKind,
};
pub use fontasy::{fontasy_from_unicode, split_script_segments, ParsedTtfFont, ScriptSegment};
pub use narayani_pdf::render_narayani_receipt_pdf;
pub use nepali_format::{
    amount_to_nepali_words, format_nepali_currency, format_nepali_currency_slash, to_nepali_digits,
};
pub use receipt_data::{ReceiptItem, ReceiptRenderData};

use narayani_file_upload::{save_file_to_disk_sync, FileMetadata, FileUploadConfig};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use tokio::sync::{broadcast, oneshot};

/// Render lifecycle status published over the PDF pub/sub bus.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PdfRenderStatus {
    GeneratingReceipt,
    Generated,
    Failed,
}

impl PdfRenderStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::GeneratingReceipt => "GENERATING_RECEIPT",
            Self::Generated => "GENERATED",
            Self::Failed => "FAILED",
        }
    }
}

/// Job payload published to the PDF worker pool.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PdfRenderJob {
    pub job_id: String,
    pub bill_id: i32,
    pub billing_id: String,
    pub lodbod_payment_reference_id: String,
    #[serde(alias = "transactionId")]
    pub esewa_transaction_id: String,
    pub vehicle_id: String,
    pub vehicle_number: String,
    pub sangh_branch: Option<String>,
    pub receipt_number: String,
    pub paid_amount: String,
    pub currency: String,
    pub processed_at: String,
    pub bill_payload: Value,
}

/// Lifecycle event emitted both immediately when queued and upon worker completion.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PdfRenderEvent {
    pub job_id: String,
    pub bill_id: i32,
    pub billing_id: String,
    pub receipt_number: String,
    pub status: PdfRenderStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored_filename: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Output bytes produced by a `PdfRenderer`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedPdf {
    pub filename: String,
    pub bytes: Vec<u8>,
    pub content_type: String,
}

/// Trait implemented by concrete PDF renderers (e.g. HTML template renderer supplied later).
pub trait PdfRenderer: Send + Sync + 'static {
    fn render(&self, job: &PdfRenderJob) -> Result<RenderedPdf, String>;
}

/// Placeholder renderer used when testing lightweight non-template rendering.
#[derive(Debug, Default, Clone, Copy)]
pub struct PlaceholderPdfRenderer;

impl PdfRenderer for PlaceholderPdfRenderer {
    fn render(&self, job: &PdfRenderJob) -> Result<RenderedPdf, String> {
        let filename = sanitized_receipt_filename(&job.receipt_number, job.bill_id);
        Ok(RenderedPdf {
            filename,
            bytes: b"%PDF-1.4\n%%EOF\n".to_vec(),
            content_type: "application/pdf".to_string(),
        })
    }
}

fn sanitized_receipt_filename(receipt_number: &str, bill_id: i32) -> String {
    let safe_receipt: String = receipt_number
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if safe_receipt.is_empty() {
        format!("receipt-{bill_id}.pdf")
    } else {
        format!("receipt-{safe_receipt}.pdf")
    }
}

/// Branch-aware production PDF renderer resolving each job's `sanghBranch` to its registered
/// template, branding, and layout assets (defaulting to `"Loadboard sthaniya"`).
#[derive(Debug, Clone)]
pub struct BranchPdfRenderer {
    registry: Arc<std::sync::RwLock<BranchTemplateRegistry>>,
}

impl BranchPdfRenderer {
    pub fn new(registry: Arc<BranchTemplateRegistry>) -> Self {
        Self::new_shared(Arc::new(std::sync::RwLock::new((*registry).clone())))
    }

    pub fn new_shared(registry: Arc<std::sync::RwLock<BranchTemplateRegistry>>) -> Self {
        Self { registry }
    }

    pub fn default_renderer() -> Self {
        Self::new_shared(Arc::new(std::sync::RwLock::new(
            BranchTemplateRegistry::default_registry(),
        )))
    }

    pub fn register_template(&self, template: BranchReceiptTemplate) -> Result<usize, String> {
        let mut guard = self
            .registry
            .write()
            .map_err(|_| "PDF template registry lock poisoned".to_string())?;
        Ok(guard.register_or_replace(template))
    }

    pub fn registry_handle(&self) -> &Arc<std::sync::RwLock<BranchTemplateRegistry>> {
        &self.registry
    }
}

impl PdfRenderer for BranchPdfRenderer {
    fn render(&self, job: &PdfRenderJob) -> Result<RenderedPdf, String> {
        let template = {
            let guard = self
                .registry
                .read()
                .map_err(|_| "PDF template registry lock poisoned".to_string())?;
            guard
                .resolve_arc_for_branch(job.sangh_branch.as_deref())
                .ok_or_else(|| {
                    format!(
                        "No receipt PDF template registered for sanghBranch {:?}",
                        job.sangh_branch
                    )
                })?
        };

        let data = ReceiptRenderData::from_job(job, &template.manifest.branding);
        let logo_ref = template
            .logo_jpeg
            .as_ref()
            .map(|(bytes, w, h)| (bytes.as_slice(), *w, *h));
        let cached_xobj = template.logo_xobject_body.as_deref().map(Vec::as_slice);

        let bytes = match template.manifest.layout {
            ReceiptLayoutKind::NarayaniA4LandscapeV1 => {
                narayani_pdf::render_narayani_receipt_pdf_with_cached_xobject(
                    &data,
                    logo_ref,
                    cached_xobj,
                )?
            }
        };

        let ascii_receipt_number = narayani_core::normalize_ascii_digits(&data.receipt_number);
        let filename = sanitized_receipt_filename(&ascii_receipt_number, job.bill_id);
        Ok(RenderedPdf {
            filename,
            bytes,
            content_type: "application/pdf".to_string(),
        })
    }
}

/// Metadata returned after persisting a rendered PDF.
#[derive(Debug, Clone)]
pub struct StoredPdfInfo {
    pub receipt_url: String,
    pub stored_filename: String,
    pub metadata: Option<FileMetadata>,
}

/// Persistence backend for rendered PDF outputs.
pub trait PdfStorageHandler: Send + Sync + 'static {
    fn store(&self, job: &PdfRenderJob, pdf: RenderedPdf) -> Result<StoredPdfInfo, String>;
}

/// Stores rendered PDFs on disk using `narayani-file-upload` configuration so `/files/{name}` serves them publicly.
#[derive(Debug, Clone)]
pub struct FileUploadPdfStorage {
    config: FileUploadConfig,
}

impl FileUploadPdfStorage {
    pub fn from_env() -> Self {
        Self {
            config: FileUploadConfig::from_env(),
        }
    }

    pub fn new(config: FileUploadConfig) -> Self {
        Self { config }
    }
}

impl PdfStorageHandler for FileUploadPdfStorage {
    fn store(&self, _job: &PdfRenderJob, pdf: RenderedPdf) -> Result<StoredPdfInfo, String> {
        let meta = save_file_to_disk_sync(
            &self.config,
            &pdf.filename,
            Some(&pdf.content_type),
            &pdf.bytes,
            Some("pdf-pubsub-worker".to_string()),
        )
        .map_err(|e| e.to_string())?;

        Ok(StoredPdfInfo {
            receipt_url: meta.url.clone(),
            stored_filename: meta.stored_name.clone(),
            metadata: Some(meta),
        })
    }
}

struct QueuedJob {
    job: PdfRenderJob,
    completion_tx: oneshot::Sender<PdfRenderEvent>,
}

struct QueueState {
    queue: VecDeque<QueuedJob>,
    shutdown: bool,
}

/// Per-job subscription handle returned by `PdfPubSubBroker::publish`.
pub struct PdfJobSubscription {
    pub job_id: String,
    completion_rx: oneshot::Receiver<PdfRenderEvent>,
}

impl PdfJobSubscription {
    pub async fn recv(self) -> Option<PdfRenderEvent> {
        self.completion_rx.await.ok()
    }
}

/// Non-blocking Pub/Sub broker dispatching PDF rendering jobs to a dedicated OS thread worker pool.
pub struct PdfPubSubBroker {
    queue: Arc<(Mutex<QueueState>, Condvar)>,
    events_tx: broadcast::Sender<PdfRenderEvent>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl PdfPubSubBroker {
    /// Spawns `worker_count` dedicated OS worker threads immediately without blocking the caller.
    pub fn start_workers(
        worker_count: usize,
        renderer: Arc<dyn PdfRenderer>,
        storage: Arc<dyn PdfStorageHandler>,
    ) -> Self {
        let count = worker_count.max(1);
        let queue = Arc::new((
            Mutex::new(QueueState {
                queue: VecDeque::new(),
                shutdown: false,
            }),
            Condvar::new(),
        ));
        let (events_tx, _) = broadcast::channel(512);
        let mut handles = Vec::with_capacity(count);

        for idx in 0..count {
            let q = Arc::clone(&queue);
            let r = Arc::clone(&renderer);
            let s = Arc::clone(&storage);
            let tx = events_tx.clone();

            let builder = std::thread::Builder::new().name(format!("narayani-pdf-worker-{idx}"));
            let handle = builder
                .spawn(move || worker_loop(q, r, s, tx))
                .expect("failed to spawn PDF worker thread");
            handles.push(handle);
        }

        Self {
            queue,
            events_tx,
            workers: Mutex::new(handles),
        }
    }

    /// Spawns one subscriber worker thread per available CPU core (min 2) without blocking.
    pub fn start_workers_per_core(
        renderer: Arc<dyn PdfRenderer>,
        storage: Arc<dyn PdfStorageHandler>,
    ) -> Self {
        let count = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
            .max(2);
        Self::start_workers(count, renderer, storage)
    }

    pub fn worker_count(&self) -> usize {
        self.workers.lock().map(|w| w.len()).unwrap_or(0)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<PdfRenderEvent> {
        self.events_tx.subscribe()
    }

    /// Enqueues a job without blocking, emits the initial `GENERATING_RECEIPT` event
    /// (with `receipt_url: None`), and returns a per-job completion subscription.
    pub fn publish(&self, job: PdfRenderJob) -> Result<PdfJobSubscription, String> {
        let (completion_tx, completion_rx) = oneshot::channel();
        let initial_event = PdfRenderEvent {
            job_id: job.job_id.clone(),
            bill_id: job.bill_id,
            billing_id: job.billing_id.clone(),
            receipt_number: job.receipt_number.clone(),
            status: PdfRenderStatus::GeneratingReceipt,
            receipt_url: None,
            stored_filename: None,
            error: None,
        };
        let job_id = job.job_id.clone();

        {
            let (lock, cvar) = &*self.queue;
            let mut state = lock
                .lock()
                .map_err(|_| "PDF broker queue lock poisoned".to_string())?;
            if state.shutdown {
                return Err("PDF broker is shut down".to_string());
            }
            let _ = self.events_tx.send(initial_event);
            state.queue.push_back(QueuedJob { job, completion_tx });
            cvar.notify_one();
        }

        Ok(PdfJobSubscription {
            job_id,
            completion_rx,
        })
    }

    pub fn shutdown(&self) {
        let (lock, cvar) = &*self.queue;
        if let Ok(mut state) = lock.lock() {
            state.shutdown = true;
            cvar.notify_all();
        }
        if let Ok(mut handles) = self.workers.lock() {
            for handle in handles.drain(..) {
                let _ = handle.join();
            }
        }
    }
}

impl Drop for PdfPubSubBroker {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn worker_loop(
    queue: Arc<(Mutex<QueueState>, Condvar)>,
    renderer: Arc<dyn PdfRenderer>,
    storage: Arc<dyn PdfStorageHandler>,
    events_tx: broadcast::Sender<PdfRenderEvent>,
) {
    let (lock, cvar) = &*queue;
    loop {
        let next_item = {
            let mut state = match lock.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            while state.queue.is_empty() && !state.shutdown {
                state = match cvar.wait(state) {
                    Ok(g) => g,
                    Err(_) => return,
                };
            }
            if state.shutdown && state.queue.is_empty() {
                return;
            }
            state.queue.pop_front()
        };

        let Some(QueuedJob { job, completion_tx }) = next_item else {
            continue;
        };

        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let pdf = renderer.render(&job)?;
            storage.store(&job, pdf)
        }));

        let final_event = match outcome {
            Ok(Ok(stored)) => PdfRenderEvent {
                job_id: job.job_id.clone(),
                bill_id: job.bill_id,
                billing_id: job.billing_id.clone(),
                receipt_number: job.receipt_number.clone(),
                status: PdfRenderStatus::Generated,
                receipt_url: Some(stored.receipt_url),
                stored_filename: Some(stored.stored_filename),
                error: None,
            },
            Ok(Err(err)) => PdfRenderEvent {
                job_id: job.job_id.clone(),
                bill_id: job.bill_id,
                billing_id: job.billing_id.clone(),
                receipt_number: job.receipt_number.clone(),
                status: PdfRenderStatus::Failed,
                receipt_url: None,
                stored_filename: None,
                error: Some(err),
            },
            Err(_) => PdfRenderEvent {
                job_id: job.job_id.clone(),
                bill_id: job.bill_id,
                billing_id: job.billing_id.clone(),
                receipt_number: job.receipt_number.clone(),
                status: PdfRenderStatus::Failed,
                receipt_url: None,
                stored_filename: None,
                error: Some("PDF worker panicked during rendering".to_string()),
            },
        };

        let _ = events_tx.send(final_event.clone());
        let _ = completion_tx.send(final_event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn unique_temp_dir(label: &str) -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        std::env::temp_dir().join(format!("narayani_pdf_pubsub_{label}_{nanos}"))
    }

    fn sample_job(bill_id: i32, receipt_number: &str) -> PdfRenderJob {
        PdfRenderJob {
            job_id: format!("job-{bill_id}"),
            bill_id,
            billing_id: format!("BILL-{bill_id}"),
            lodbod_payment_reference_id: "LB-PAY-1100".to_string(),
            esewa_transaction_id: "ESEWA-11021".to_string(),
            vehicle_id: "34119".to_string(),
            vehicle_number: "Ko Pra-09-009-GHA-9090".to_string(),
            sangh_branch: Some("Lumbini Truck Yatayat Byawasayi Sangh".to_string()),
            receipt_number: receipt_number.to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            processed_at: "2026-10-28T11:30:00+05:45".to_string(),
            bill_payload: serde_json::json!({ "total": 2000.0 }),
        }
    }

    #[tokio::test]
    async fn test_pubsub_workers_emit_generating_then_generated_with_url_and_no_html() {
        let dir = unique_temp_dir("ok");
        let cfg = FileUploadConfig {
            upload_dir: dir.clone(),
            ..FileUploadConfig::default()
        };
        let broker = PdfPubSubBroker::start_workers(
            3,
            Arc::new(PlaceholderPdfRenderer),
            Arc::new(FileUploadPdfStorage::new(cfg)),
        );
        assert_eq!(broker.worker_count(), 3);

        let mut broadcast_rx = broker.subscribe();

        let sub1 = broker.publish(sample_job(1, "ONL-000001")).unwrap();
        let sub2 = broker.publish(sample_job(2, "ONL-000002")).unwrap();

        let ev1 = sub1.recv().await.expect("job 1 completion");
        let ev2 = sub2.recv().await.expect("job 2 completion");

        assert_eq!(ev1.status, PdfRenderStatus::Generated);
        assert!(ev1.receipt_url.as_deref().unwrap().starts_with("/files/"));
        let stored1 = ev1.stored_filename.as_deref().unwrap();
        let bytes1 = std::fs::read(dir.join(stored1)).expect("pdf stored on disk");
        let text1 = String::from_utf8_lossy(&bytes1);
        assert!(text1.starts_with("%PDF-"));
        assert!(!text1.contains("<html"));

        assert_eq!(ev2.status, PdfRenderStatus::Generated);
        assert!(ev2.receipt_url.as_deref().unwrap().starts_with("/files/"));

        let mut saw_generating_without_url = 0;
        let mut saw_generated_with_url = 0;
        while let Ok(ev) = broadcast_rx.try_recv() {
            if ev.status == PdfRenderStatus::GeneratingReceipt {
                assert!(ev.receipt_url.is_none());
                saw_generating_without_url += 1;
            } else if ev.status == PdfRenderStatus::Generated {
                assert!(ev.receipt_url.is_some());
                saw_generated_with_url += 1;
            }
        }
        assert_eq!(saw_generating_without_url, 2);
        assert_eq!(saw_generated_with_url, 2);

        broker.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    struct FailingRenderer(AtomicUsize);

    impl PdfRenderer for FailingRenderer {
        fn render(&self, job: &PdfRenderJob) -> Result<RenderedPdf, String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Err(format!("render failed for {}", job.job_id))
        }
    }

    #[tokio::test]
    async fn test_pubsub_worker_handles_renderer_error_without_blocking_or_panicking() {
        let dir = unique_temp_dir("err");
        let cfg = FileUploadConfig {
            upload_dir: dir.clone(),
            ..FileUploadConfig::default()
        };
        let broker = PdfPubSubBroker::start_workers(
            2,
            Arc::new(FailingRenderer(AtomicUsize::new(0))),
            Arc::new(FileUploadPdfStorage::new(cfg)),
        );

        let sub = broker.publish(sample_job(99, "ONL-000099")).unwrap();
        let ev = sub.recv().await.expect("failure event delivered");
        assert_eq!(ev.status, PdfRenderStatus::Failed);
        assert!(ev.receipt_url.is_none());
        assert_eq!(ev.error.as_deref(), Some("render failed for job-99"));

        broker.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn extract_pdf_content_stream(pdf: &[u8]) -> String {
        use flate2::read::ZlibDecoder;
        use std::io::Read;
        // Find obj 10 stream bytes (Page Content stream in assemble_pdf_document)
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
        let compressed = &after[s_pos..s_pos + e_pos];
        let mut decoder = ZlibDecoder::new(compressed);
        let mut out = String::new();
        decoder
            .read_to_string(&mut out)
            .expect("decompress PDF content stream");
        out
    }

    #[test]
    fn test_fontasy_converter_matches_sample_pdf_words() {
        let ttf = ParsedTtfFont::shared();
        let cases = [
            ("द", "b"),
            ("नं", "g+"),
            ("सम्पर्क", ";Dks{"),
            ("नम्बरहरू", "gDa/x?"),
            ("हेटौंडा", "x]^f}+*f"),
            ("नारायणी", "gf/fo)fL"),
            ("यातायात", "oftfoft"),
            ("व्यवसायी", "Joj;foL"),
            ("संघ", ";+#"),
            ("मुख्य", "d\"Vo"),
            ("कार्यालय", "sfof{no"),
            ("हितकोष", "lxtsf]í"),
            ("शुल्क", "z\"Ns"),
            ("नगदी", "gubL"),
            ("रसिद", "/l;b"),
            ("आर्थिक", "cfly{s"),
            ("वर्ष", "jí{"),
            ("नियमानुसार", "lgodfg\";f/"),
            ("प्राप्त", "k|fKt"),
            ("भयो", "eof]"),
            ("त्रियान्नब्बे", "lqofGgAa]"),
            ("रुपैयाँ", "?k}of+"),
            ("प्रतिलिपि", "k|ltlnlk"),
            ("बुझाउनेको सही", "a\"emfpg]sf] ;xL"),
            ("बुझिलिनेको सही", "a\"lemlng]sf] ;xL"),
        ];

        for (unicode, expected_fontasy) in cases {
            let mut actual = String::new();
            for seg in split_script_segments(unicode) {
                if seg.devanagari {
                    let conv = fontasy_from_unicode(&seg.text);
                    for ch in conv.chars() {
                        let gid = ttf.lookup_gid(ch);
                        assert_ne!(
                            gid, 0,
                            "Fontasy char '{ch}' (U+{:04X}) from '{unicode}' missing in TTF cmap",
                            ch as u32
                        );
                    }
                    actual.push_str(&conv);
                } else {
                    actual.push_str(&seg.text);
                }
            }
            assert_eq!(actual, expected_fontasy, "mismatch for '{unicode}'");
        }
    }

    #[test]
    fn test_nepali_currency_and_amount_in_words() {
        assert_eq!(format_nepali_currency(700.0), "७००.००");
        assert_eq!(format_nepali_currency(793.0), "७९३.००");
        assert_eq!(format_nepali_currency(1600.0), "१,६००.००");
        assert_eq!(format_nepali_currency(123456.5), "१,२३,४५६.५०");
        assert_eq!(
            amount_to_nepali_words(793.0),
            "सात सय त्रियान्नब्बे रुपैयाँ मात्र"
        );
        assert_eq!(
            amount_to_nepali_words(1600.0),
            "एक हजार छ सय रुपैयाँ मात्र"
        );
        assert_eq!(
            amount_to_nepali_words(2000.0),
            "दुई हजार रुपैयाँ मात्र"
        );
        assert_eq!(
            amount_to_nepali_words(125.50),
            "एक सय पच्चिस रुपैयाँ पचास पैसा मात्र"
        );
    }

    #[test]
    fn test_loadboard_sthaniya_branch_registry_and_custom_branch() {
        let mut reg = BranchTemplateRegistry::default_registry();
        let lb = reg
            .resolve_for_branch(Some("Loadboard sthaniya"))
            .expect("Loadboard sthaniya template");
        assert_eq!(lb.manifest.branch_slug, "loadboard-sthaniya");
        assert_eq!(lb.manifest.branding.pan_number.as_deref(), Some("601168051"));
        assert_eq!(
            lb.manifest.branding.registration_number.as_deref(),
            Some("8/038.039")
        );
        let (_, w, h) = lb.logo_jpeg.as_ref().expect("embedded JPEG logo");
        assert_eq!((*w, *h), (1120, 1100));

        // Slug/case insensitive match
        let lb_alias = reg
            .resolve_for_branch(Some("LOADBOARD-STHANIYA"))
            .expect("alias match");
        assert_eq!(lb_alias.manifest.branch_slug, "loadboard-sthaniya");

        // Unregistered branch falls back to default Loadboard sthaniya
        let fallback = reg
            .resolve_for_branch(Some("Some Other Branch"))
            .expect("default fallback");
        assert_eq!(fallback.manifest.branch_slug, "loadboard-sthaniya");

        // Register a second branch with its own branding
        let mut custom_branding = lb.manifest.branding.clone();
        custom_branding.pan_number = Some("999888777".to_string());
        custom_branding.default_branch_code = "CHW".to_string();
        let custom = BranchReceiptTemplate::from_manifest_and_logo(
            BranchTemplateManifest {
                branch_name: "Chitwan Branch".to_string(),
                branch_slug: "chitwan-branch".to_string(),
                aliases: vec!["chitwan".to_string()],
                layout: ReceiptLayoutKind::NarayaniA4LandscapeV1,
                sample_pdf_file: None,
                preview_html_file: None,
                spec_markdown_file: None,
                template_html_file: None,
                logo_file: None,
                font_file: None,
                branding: custom_branding,
            },
            None,
        )
        .unwrap();
        reg.register(custom);

        let resolved_chitwan = reg.resolve_for_branch(Some("Chitwan")).unwrap();
        assert_eq!(
            resolved_chitwan.manifest.branding.pan_number.as_deref(),
            Some("999888777")
        );
    }

    #[test]
    fn test_render_sample_pdf_matches_priority1_geometry_fonts_pan_and_logo() {
        let renderer = BranchPdfRenderer::default_renderer();
        let job = PdfRenderJob {
            job_id: "job-296".to_string(),
            bill_id: 296,
            billing_id: "BILL-296".to_string(),
            lodbod_payment_reference_id: "LB-296".to_string(),
            esewa_transaction_id: "ESW-296".to_string(),
            vehicle_id: "56".to_string(),
            vehicle_number: "GA-56-GHA-56".to_string(),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            receipt_number: "MAIN.296".to_string(),
            paid_amount: "793.00".to_string(),
            currency: "NPR".to_string(),
            processed_at: "2026-11-30T11:13:37+05:45".to_string(),
            bill_payload: serde_json::json!({
                "id": 296,
                "branch": { "BranchCode": "MAIN", "name": "Main Branch" },
                "billingDate": "2026-11-30T11:13:37+05:45",
                "createdAt": "2026-11-30T11:13:37+05:45",
                "printedAt": "2026-11-30T11:34:44+05:45",
                "fiscalYear": "2083/84",
                "periodStart": "2026-11-30",
                "periodEnd": "2026-11-30",
                "vehicle": {
                    "ownerName": "Raja Thapa Owner",
                    "phone": "9800770000",
                    "address": "Bagmati Province (P3), Nuwakot, Thali, Thali",
                    "vehicleNumber": "GA-56-GHA-56",
                    "vehicleType": "nabinaa",
                    "route": ""
                },
                "items": [
                    { "title": "विलम्ब वापत", "amount": 700.0 }
                ],
                "total": 793.0,
                "note": "test tippani",
                "copyNumber": 1,
                "createdBy": { "name": "System Administrator" }
            }),
        };

        let rendered = renderer.render(&job).expect("render sample receipt PDF");
        assert_eq!(rendered.filename, "receipt-MAIN.296.pdf");
        assert_eq!(rendered.content_type, "application/pdf");
        assert!(rendered.bytes.starts_with(b"%PDF-1.4\n"));
        assert!(rendered.bytes.ends_with(b"%%EOF\n"));

        let raw_text = String::from_utf8_lossy(&rendered.bytes);
        assert!(raw_text.contains("/MediaBox [0 0 595.276 419.528]"));
        assert!(raw_text.contains("/Width 1120 /Height 1100"));
        assert!(raw_text.contains("/Filter /DCTDecode"));
        assert!(raw_text.contains("/FONTASYHIMALITTNORMAL"));

        let stream = extract_pdf_content_stream(&rendered.bytes);
        assert!(stream.contains("334.251"));
        assert!(stream.contains("318.747"));
        assert!(stream.contains("103.0895"));

        // Verify Latin/English segments appear as exact WinAnsi hex in content stream
        let winansi_checks = [
            ". MAIN.",
            ": Raja Thapa Owner (9800770000)",
            ": Bagmati Province (P3), Nuwakot, Thali, Thali",
            ".  GA-56-GHA-56 (nabinaa)",
            ": test tippani",
            "System Administrator",
        ];
        for expected in winansi_checks {
            let hex = helvetica_metrics::encode_winansi_hex(expected);
            assert!(
                stream.contains(&format!("<{hex}>")),
                "content stream missing WinAnsi text '{expected}' (<{hex}>)"
            );
        }

        // Verify BE-09 Nepali BS printed date renders via Fontasy Identity-H instead of English WinAnsi
        let en_hex = helvetica_metrics::encode_winansi_hex("Monday, November 30, 2026");
        assert!(
            !stream.contains(&format!("<{en_hex}>")),
            "content stream should no longer emit English printed date"
        );
        let printed_dt = chrono::DateTime::parse_from_rfc3339("2026-11-30T11:34:44+05:45")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let expected_bs_np = nepali_format::format_kathmandu_date_bs_np(printed_dt);
        let ttf = ParsedTtfFont::shared();
        for seg in expected_bs_np.split('/').filter(|s| !s.is_empty()) {
            let bs_fontasy = fontasy_from_unicode(seg);
            let bs_gid_hex = ttf.encode_identity_h_hex(&bs_fontasy);
            assert!(
                stream.contains(&format!("<{bs_gid_hex}>")),
                "content stream missing Fontasy BS printed date segment '{seg}' from '{expected_bs_np}'"
            );
        }

        // Verify exact Fontasy Identity-H GID sequences for signatures, Nepali numbers & labels
        for np in [
            "त्रियान्नब्बे",
            "बुझाउनेको",
            "बुझिलिनेको",
            "अक्षरेपी",
            "निम्नानुसार",
            "६०११६८०५१",
            "७००",
            "११",
            "३४",
            "४४",
        ] {
            let fontasy = fontasy_from_unicode(np);
            let gid_hex = ttf.encode_identity_h_hex(&fontasy);
            assert!(
                stream.contains(&format!("<{gid_hex}>")),
                "content stream missing Fontasy GIDs for '{np}' ({fontasy} -> <{gid_hex}>)"
            );
        }
    }

    #[test]
    fn test_receipt_items_group_ten_month_payment_yearly_and_count_without_mutating_data() {
        let branding = BranchReceiptTemplate::loadboard_sthaniya_default()
            .manifest
            .branding;

        let mut raw_items = Vec::new();
        for m in 1..=10 {
            raw_items.push(serde_json::json!({
                "ruleId": "FEE-01",
                "title": "स दु हितकोष सहयोग",
                "periodId": format!("2083-{m:02}"),
                "billingPeriodType": "MONTH",
                "amount": 2000.0
            }));
        }
        raw_items.push(serde_json::json!({
            "ruleId": "FEE-02",
            "title": "सदस्यता नविकरण शूल्क",
            "billingPeriodType": "YEAR",
            "amount": 0.0
        }));
        raw_items.push(serde_json::json!({
            "ruleId": "FEE-03",
            "title": "नामसरी तथा नम्बर परिवर्तन वापत",
            "amount": 500.0
        }));

        let job = PdfRenderJob {
            job_id: "job-10mo".to_string(),
            bill_id: 4839,
            billing_id: "BILL-4839".to_string(),
            lodbod_payment_reference_id: "LB-4839".to_string(),
            esewa_transaction_id: "ESW-4839".to_string(),
            vehicle_id: "903".to_string(),
            vehicle_number: "BA PRA-06-001-KHA-0903".to_string(),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            receipt_number: "2.4839".to_string(),
            paid_amount: "20500.00".to_string(),
            currency: "NPR".to_string(),
            processed_at: "2026-12-18T12:03:24+05:45".to_string(),
            bill_payload: serde_json::json!({
                "id": 4839,
                "branch": { "BranchCode": "2", "name": "चितवन" },
                "billingDate": "2026-12-18T12:03:24+05:45",
                "createdAt": "2026-12-18T12:03:24+05:45",
                "printedAt": "2026-12-18T12:51:38+05:45",
                "fiscalYear": "2083/84",
                "periodStart": "2027-01-15",
                "periodEnd": "2027-07-16",
                "vehicle": {
                    "ownerName": "Chiranjibi Kumar Kalwar",
                    "phone": "9855082645",
                    "address": "Bagmati Province (P3), Chitwan, ,",
                    "vehicleNumber": "BA PRA-06-001-KHA-0903",
                    "vehicleType": "Mini Truck 6 wheel 8 Ton"
                },
                "items": raw_items,
                "total": 20500.0,
                "note": "नगद | बा.प्र.०१.००६ख १९०२ बाट नं परिवर्तन भएको",
                "copyNumber": 2,
                "createdBy": { "name": "श्याम बहादुर गुरुङ" }
            }),
        };

        let data = ReceiptRenderData::from_job(&job, &branding);

        // Stored BillResource items in job.bill_payload must remain completely untouched
        assert_eq!(
            job.bill_payload["items"].as_array().unwrap().len(),
            12,
            "original bill items array must not be mutated"
        );

        // Aggregated render rows: 3 rows total (10 months + yearly + one-time)
        assert_eq!(data.items.len(), 3);
        assert_eq!(data.items[0].sn, "०१");
        assert_eq!(data.items[0].description, "स दु हितकोष सहयोग (१० महिना)");
        assert_eq!(data.items[0].rate, "२,०००/००");
        assert_eq!(data.items[0].amount, "२०,०००/००");
        assert_eq!(data.items[0].remarks, "");

        assert_eq!(data.items[1].sn, "०२");
        assert_eq!(data.items[1].description, "सदस्यता नविकरण शूल्क (वार्षिक)");
        assert_eq!(data.items[1].rate, "०/००");
        assert_eq!(data.items[1].amount, "०/००");
        assert_eq!(data.items[1].remarks, "२०८३/८४");

        assert_eq!(data.items[2].sn, "०३");
        assert_eq!(data.items[2].description, "नामसरी तथा नम्बर परिवर्तन वापत");
        assert_eq!(data.items[2].rate, "५००/००");
        assert_eq!(data.items[2].amount, "५००/००");

        assert_eq!(data.total_formatted, "२०,५००/००");
        assert_eq!(data.receipt_number, "२.४८३९");
        assert_eq!(data.created_time, "१२:०३:२४");
        assert_eq!(data.printed_time, "१२:५१:३८");
        assert_eq!(data.copy_number_np, "२");

        let renderer = BranchPdfRenderer::default_renderer();
        let pdf = renderer.render(&job).expect("render 10-month receipt PDF");
        assert!(pdf.bytes.starts_with(b"%PDF-1.4\n"));
        assert!(String::from_utf8_lossy(&pdf.bytes).contains("/MediaBox [0 0 595.276 419.528]"));

        // Verify pre-aggregated billingMonths item & repeated one-time items
        let mut pre_agg_job = job.clone();
        pre_agg_job.bill_payload["items"] = serde_json::json!([
            {
                "ruleId": "FEE-01",
                "title": "स दु हितकोष सहयोग",
                "billingMonths": 6,
                "amount": 12000.0
            },
            {
                "ruleId": "FEE-04",
                "title": "स्टिकर शुल्क",
                "amount": 250.0
            },
            {
                "ruleId": "FEE-04",
                "title": "स्टिकर शुल्क",
                "amount": 250.0
            }
        ]);
        let pre_data = ReceiptRenderData::from_job(&pre_agg_job, &branding);
        assert_eq!(pre_data.items.len(), 2);
        assert_eq!(pre_data.items[0].description, "स दु हितकोष सहयोग (६ महिना)");
        assert_eq!(pre_data.items[0].rate, "२,०००/००");
        assert_eq!(pre_data.items[0].amount, "१२,०००/००");
        assert_eq!(pre_data.items[1].description, "स्टिकर शुल्क (२)");
        assert_eq!(pre_data.items[1].rate, "२५०/००");
        assert_eq!(pre_data.items[1].amount, "५००/००");
    }

    #[tokio::test]
    async fn test_general_bill_discount_void_watermark_and_pubsub_end_to_end() {
        let dir = unique_temp_dir("narayani_rendered");
        let cfg = FileUploadConfig {
            upload_dir: dir.clone(),
            ..FileUploadConfig::default()
        };
        let broker = PdfPubSubBroker::start_workers(
            2,
            Arc::new(BranchPdfRenderer::default_renderer()),
            Arc::new(FileUploadPdfStorage::new(cfg)),
        );

        let mut job = sample_job(501, "MAIN.501");
        job.sangh_branch = Some("Loadboard sthaniya".to_string());
        job.bill_payload = serde_json::json!({
            "id": 501,
            "billingType": "GENERAL",
            "status": "CANCELLED",
            "branch": { "BranchCode": "MAIN", "name": "Main Branch" },
            "billingDate": "2026-11-30",
            "createdAt": "2026-11-30T09:15:00+05:45",
            "printedAt": "2026-11-30T11:45:00+05:45",
            "fiscalYear": "2083/84",
            "customer": {
                "name": "Sita Traders",
                "phone": "9811223344",
                "address": "Hetauda-4",
                "panNumber": "302211445"
            },
            "items": [
                { "title": "सेवा शुल्क", "amount": 1000.0, "billingMonths": 2 }
            ],
            "discount": 100.0,
            "total": 900.0,
            "paymentMethod": "नगद",
            "copyNumber": 2
        });

        let sub = broker.publish(job).unwrap();
        let ev = sub.recv().await.expect("completion event");
        assert_eq!(ev.status, PdfRenderStatus::Generated);
        assert!(ev.receipt_url.as_deref().unwrap().starts_with("/files/"));

        let stored = ev.stored_filename.as_deref().unwrap();
        let bytes = std::fs::read(dir.join(stored)).expect("stored PDF on disk");
        assert!(bytes.len() > 250_000, "expected full PDF with logo & font");
        assert!(bytes.starts_with(b"%PDF-1.4\n"));

        let stream = extract_pdf_content_stream(&bytes);
        assert!(stream.contains("/GS_VOID gs"), "expected void watermark");
        assert!(
            stream.contains(&helvetica_metrics::encode_winansi_hex(": Sita Traders (9811223344)")),
            "expected customer details"
        );
        let ttf = ParsedTtfFont::shared();
        let cpan_hex = ttf.encode_identity_h_hex(&fontasy_from_unicode("३०२२११४४५"));
        assert!(
            stream.contains(&format!("<{cpan_hex}>")),
            "expected customer PAN"
        );
        let disc_hex = ttf.encode_identity_h_hex(&fontasy_from_unicode("छुट"));
        assert!(stream.contains(&format!("<{disc_hex}>")), "expected discount row");

        broker.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_branch_pdf_renderer_hot_registers_and_replaces_templates() {
        let renderer = BranchPdfRenderer::default_renderer();
        let mut custom = BranchReceiptTemplate::loadboard_sthaniya_default();
        custom.manifest.branch_name = "Custom Tenant Sangh".to_string();
        custom.manifest.branch_slug = "custom-tenant-sangh".to_string();
        custom.manifest.aliases = vec!["custom".to_string()];
        custom.manifest.branding.organization_name = "Custom Sangh Ltd".to_string();
        renderer.register_template(custom).expect("register template");

        let mut job = sample_job(601, "C.601");
        job.sangh_branch = Some("Custom Tenant Sangh".to_string());
        let pdf = renderer.render(&job).expect("render with registered template");
        assert!(pdf.bytes.starts_with(b"%PDF-1.4\n"));
    }

    #[test]
    fn perf_narayani_pdf_pubsub_hot_paths() {
        let renderer = BranchPdfRenderer::default_renderer();
        let job = sample_job(701, "C.701");
        let iters = 200usize;
        let t0 = std::time::Instant::now();
        let mut total_bytes = 0usize;
        for _ in 0..iters {
            let pdf = renderer.render(&job).expect("render");
            total_bytes += pdf.bytes.len();
        }
        let elapsed = t0.elapsed();
        assert!(total_bytes > 0);
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
        let ops_per_sec = iters as f64 / elapsed.as_secs_f64().max(1e-9);
        println!(
            "[PERF][narayani-pdf-pubsub] receipt_pdf_render iters={iters} total_ms={total_ms:.2} avg_us={avg_us:.3} ops_per_sec={ops_per_sec:.1}"
        );
    }
}
