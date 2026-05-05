//! Ingestion-pipeline orchestrator with a `Step` trait.
//!
//! Walks an ingestion job through an ordered list of `Step`s, persisting
//! progress through `JobStore` and broadcasting events via
//! `merk_events::EventBus<JobEvent>`. Step implementations are pluggable —
//! wire whichever PDF/OCR/LLM backends you have available.
//!
//! Stub steps (PdfParseStub, OcrStub, …) are included for development so
//! the admin UI can flow against real subscription transport before the
//! real ingestion pipeline is built.

use async_trait::async_trait;
use merk_events::{EventBus, JobEvent};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::{info, warn};

#[derive(Debug, Error)]
pub enum IngestError {
    #[error("step failed: {step}: {source_msg}")]
    Step { step: String, source_msg: String },
    #[error("storage failed: {0}")]
    Storage(String),
    #[error("blob store failed: {0}")]
    BlobStore(String),
}

/// Persistence interface for the orchestrator. Implement against your DB.
#[async_trait]
pub trait JobStore: Send + Sync {
    async fn set_status(&self, job_id: &str, status: &str) -> Result<(), IngestError>;
    async fn set_stage(&self, job_id: &str, stage: i64) -> Result<(), IngestError>;
    async fn update_step(
        &self,
        job_id: &str,
        n: i64,
        status: &str,
        detail: Option<String>,
    ) -> Result<(), IngestError>;
    async fn append_log(
        &self,
        job_id: &str,
        level: &str,
        message: &str,
    ) -> Result<(), IngestError>;
}

/// One stage of the pipeline.
#[async_trait]
pub trait Step: Send + Sync {
    /// Step number — must be unique and stable for a given pipeline.
    fn n(&self) -> i64;
    /// Human-readable label shown in admin UIs and logs.
    fn label(&self) -> &str;
    /// Stage to set on the job before this step runs (1=Upload, 2=Process,
    /// 3=Review, 4=Edit, 5=Publish per the merk schema).
    fn stage(&self) -> i64;
    async fn run(&self, ctx: &StepContext) -> Result<Option<String>, IngestError>;
}

/// Context handed to every step. Holds the bus + store handles + the
/// current job id so step implementations stay simple.
pub struct StepContext {
    pub job_id: String,
    pub bus: Arc<EventBus<JobEvent>>,
    pub jobs: Arc<dyn JobStore>,
}

pub struct Orchestrator {
    pub steps: Vec<Box<dyn Step>>,
}

impl Orchestrator {
    pub fn new(steps: Vec<Box<dyn Step>>) -> Self {
        Self { steps }
    }

    /// Run the configured pipeline for `job_id`. Returns Err on the first
    /// step that fails; the job's `status` will already be set to "failed"
    /// and a `PipelineCompleted` event published.
    pub async fn run(
        &self,
        job_id: &str,
        bus: Arc<EventBus<JobEvent>>,
        jobs: Arc<dyn JobStore>,
    ) -> Result<(), IngestError> {
        info!(%job_id, "pipeline starting");
        jobs.set_status(job_id, "running").await?;
        jobs.append_log(job_id, "info", "Pipeline started").await?;

        let ctx = StepContext {
            job_id: job_id.to_string(),
            bus: bus.clone(),
            jobs: jobs.clone(),
        };

        let mut current_stage: Option<i64> = None;
        for step in &self.steps {
            if current_stage != Some(step.stage()) {
                jobs.set_stage(job_id, step.stage()).await?;
                current_stage = Some(step.stage());
            }
            jobs.update_step(job_id, step.n(), "running", None).await?;
            jobs.append_log(job_id, "info", &format!("{} — running", step.label()))
                .await?;

            match step.run(&ctx).await {
                Ok(detail) => {
                    jobs.update_step(job_id, step.n(), "done", detail.clone())
                        .await?;
                    jobs.append_log(
                        job_id,
                        "ok",
                        &format!(
                            "{} — done{}",
                            step.label(),
                            detail.map(|d| format!(": {d}")).unwrap_or_default()
                        ),
                    )
                    .await?;
                }
                Err(e) => {
                    let msg = e.to_string();
                    jobs.update_step(job_id, step.n(), "failed", Some(msg.clone()))
                        .await?;
                    jobs.append_log(job_id, "err", &format!("{} — failed: {msg}", step.label()))
                        .await?;
                    jobs.set_status(job_id, "failed").await?;
                    bus.publish(JobEvent::PipelineCompleted {
                        job_id: job_id.to_string(),
                        status: "failed".into(),
                    });
                    return Err(e);
                }
            }
        }

        jobs.set_status(job_id, "paused").await?;
        bus.publish(JobEvent::PipelineCompleted {
            job_id: job_id.to_string(),
            status: "paused".into(),
        });
        Ok(())
    }
}

/// Spawn `Orchestrator::run` on a tokio task.
pub fn spawn(
    orchestrator: Arc<Orchestrator>,
    job_id: String,
    bus: Arc<EventBus<JobEvent>>,
    jobs: Arc<dyn JobStore>,
) {
    tokio::spawn(async move {
        if let Err(e) = orchestrator.run(&job_id, bus, jobs).await {
            warn!(?e, %job_id, "pipeline failed");
        }
    });
}

// ── Stub step implementations ───────────────────────────────────────────────
//
// Useful for dev + tests against the real subscription transport. Replace
// each with a real implementation as it lands.

pub mod stubs {
    use super::*;

    pub struct Sleep {
        pub n: i64,
        pub label: String,
        pub stage: i64,
        pub for_: Duration,
        pub detail: Option<String>,
    }

    #[async_trait]
    impl Step for Sleep {
        fn n(&self) -> i64 {
            self.n
        }
        fn label(&self) -> &str {
            &self.label
        }
        fn stage(&self) -> i64 {
            self.stage
        }
        async fn run(&self, _ctx: &StepContext) -> Result<Option<String>, IngestError> {
            tokio::time::sleep(self.for_).await;
            Ok(self.detail.clone())
        }
    }

    /// Build the seven-stage stub pipeline used during development.
    pub fn default_pipeline() -> Vec<Box<dyn Step>> {
        vec![
            Box::new(Sleep {
                n: 1,
                label: "Parsing PDF".into(),
                stage: 2,
                for_: Duration::from_millis(800),
                detail: Some("128 pages parsed".into()),
            }),
            Box::new(Sleep {
                n: 2,
                label: "Running OCR (Urdu)".into(),
                stage: 2,
                for_: Duration::from_millis(1500),
                detail: Some("Average OCR confidence 0.92".into()),
            }),
            Box::new(Sleep {
                n: 3,
                label: "Detecting chapter boundaries".into(),
                stage: 3,
                for_: Duration::from_millis(1200),
                detail: Some("Detected 3 chapters".into()),
            }),
            Box::new(Sleep {
                n: 4,
                label: "Summarizing chapters".into(),
                stage: 3,
                for_: Duration::from_millis(1500),
                detail: Some("Summaries generated".into()),
            }),
            Box::new(Sleep {
                n: 5,
                label: "Generating embeddings".into(),
                stage: 3,
                for_: Duration::from_millis(1800),
                detail: Some("0 chunks (placeholder)".into()),
            }),
            Box::new(Sleep {
                n: 6,
                label: "Generating cover variants".into(),
                stage: 3,
                for_: Duration::from_millis(1000),
                detail: Some("Skipped — no image generator wired".into()),
            }),
            Box::new(Sleep {
                n: 7,
                label: "QA gate".into(),
                stage: 3,
                for_: Duration::from_millis(500),
                detail: Some("All chapters within tolerance".into()),
            }),
        ]
    }
}
