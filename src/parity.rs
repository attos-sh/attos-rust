use std::future::Future;
use std::io::Write;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, Notify, Semaphore};

use crate::generated::{
    BalancesCheckReq, BalancesCheckResponse, BalancesTrackReq, BalancesTrackResponse,
};
use crate::http::AttosError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParityKind {
    Check,
    Track,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ParityObservation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParityTraceRecord {
    pub request_id: String,
    pub kind: ParityKind,
    pub request: serde_json::Value,
    pub primary: ParityObservation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate: Option<ParityObservation>,
}

pub type ParityRecordSink = Arc<
    dyn Fn(String, ParityTraceRecord) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;
pub type DropCallback = Arc<dyn Fn(ParityTraceRecord) + Send + Sync>;
pub type ErrorCallback = Arc<dyn Fn(&str) + Send + Sync>;
pub type IdFactory = Arc<dyn Fn() -> String + Send + Sync>;

pub fn format_parity_trace_line(record: &ParityTraceRecord) -> Result<String, serde_json::Error> {
    serde_json::to_string(record)
}

pub fn jsonl_file_sink(file_path: impl Into<PathBuf>) -> ParityRecordSink {
    let path = file_path.into();
    let lock = Arc::new(Mutex::new(()));
    Arc::new(move |line: String, _record: ParityTraceRecord| {
        let path = path.clone();
        let lock = lock.clone();
        Box::pin(async move {
            let _guard = lock.lock().await;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .map_err(|e| e.to_string())?;
            writeln!(f, "{line}").map_err(|e| e.to_string())
        })
    })
}

pub struct ShadowParityOptions {
    pub sink: ParityRecordSink,
    pub max_in_flight: usize,
    pub on_error: Option<ErrorCallback>,
    pub on_drop: Option<DropCallback>,
    pub id_factory: Option<IdFactory>,
}

pub struct ShadowParityClient {
    sink: ParityRecordSink,
    sem: Arc<Semaphore>,
    in_flight: Arc<AtomicUsize>,
    flush_notify: Arc<Notify>,
    on_error: Option<ErrorCallback>,
    on_drop: Option<DropCallback>,
    id_factory: IdFactory,
}

impl ShadowParityClient {
    pub fn new(opts: ShadowParityOptions) -> Self {
        let max_in_flight = opts.max_in_flight.max(1);
        let counter = Arc::new(AtomicU64::new(1));
        let id_factory = opts.id_factory.unwrap_or_else(|| {
            let counter = counter.clone();
            Arc::new(move || format!("req-{}", counter.fetch_add(1, Ordering::Relaxed)))
        });
        Self {
            sink: opts.sink,
            sem: Arc::new(Semaphore::new(max_in_flight)),
            in_flight: Arc::new(AtomicUsize::new(0)),
            flush_notify: Arc::new(Notify::new()),
            on_error: opts.on_error,
            on_drop: opts.on_drop,
            id_factory,
        }
    }

    pub async fn shadow_check<Fut1, Fut2>(
        &self,
        req: BalancesCheckReq,
        primary_fut: Fut1,
        candidate_fut: Fut2,
    ) -> Result<BalancesCheckResponse, AttosError>
    where
        Fut1: Future<Output = Result<BalancesCheckResponse, AttosError>>,
        Fut2: Future<Output = Result<BalancesCheckResponse, AttosError>> + Send + 'static,
    {
        self.run_shadow(
            ParityKind::Check,
            req,
            primary_fut,
            candidate_fut,
            extract_check_observation,
        )
        .await
    }

    pub async fn shadow_track<Fut1, Fut2>(
        &self,
        req: BalancesTrackReq,
        primary_fut: Fut1,
        candidate_fut: Fut2,
    ) -> Result<BalancesTrackResponse, AttosError>
    where
        Fut1: Future<Output = Result<BalancesTrackResponse, AttosError>>,
        Fut2: Future<Output = Result<BalancesTrackResponse, AttosError>> + Send + 'static,
    {
        self.run_shadow(
            ParityKind::Track,
            req,
            primary_fut,
            candidate_fut,
            extract_track_observation,
        )
        .await
    }

    async fn run_shadow<Req, Resp, Fut1, Fut2>(
        &self,
        kind: ParityKind,
        req: Req,
        primary_fut: Fut1,
        candidate_fut: Fut2,
        map_obs: fn(&Resp) -> ParityObservation,
    ) -> Result<Resp, AttosError>
    where
        Req: Serialize,
        Resp: Send + 'static,
        Fut1: Future<Output = Result<Resp, AttosError>>,
        Fut2: Future<Output = Result<Resp, AttosError>> + Send + 'static,
    {
        let request_id = (self.id_factory)();
        let req_val = serde_json::to_value(&req)?;

        let Ok(permit) = self.sem.clone().try_acquire_owned() else {
            drop(candidate_fut);
            let primary_res = primary_fut.await;
            if let Some(cb) = &self.on_drop {
                let primary_obs = match &primary_res {
                    Ok(ok) => map_obs(ok),
                    Err(err) => ParityObservation {
                        status_code: Some(error_to_status(err)),
                        ..Default::default()
                    },
                };
                cb(ParityTraceRecord {
                    request_id,
                    kind,
                    request: req_val,
                    primary: primary_obs,
                    candidate: None,
                });
            }
            return primary_res;
        };

        let cand_handle = tokio::spawn(candidate_fut);
        let primary_res = primary_fut.await;
        let primary_obs = match &primary_res {
            Ok(ok) => map_obs(ok),
            Err(err) => ParityObservation {
                status_code: Some(error_to_status(err)),
                ..Default::default()
            },
        };

        self.in_flight.fetch_add(1, Ordering::AcqRel);
        let sink = self.sink.clone();
        let in_flight = self.in_flight.clone();
        let flush_notify = self.flush_notify.clone();
        let on_error = self.on_error.clone();

        tokio::spawn(async move {
            let cand_obs = match cand_handle.await {
                Ok(Ok(res)) => map_obs(&res),
                Ok(Err(err)) => ParityObservation {
                    status_code: Some(error_to_status(&err)),
                    ..Default::default()
                },
                Err(_) => ParityObservation {
                    status_code: Some(500),
                    ..Default::default()
                },
            };
            let record = ParityTraceRecord {
                request_id,
                kind,
                request: req_val,
                primary: primary_obs,
                candidate: Some(cand_obs),
            };
            match format_parity_trace_line(&record) {
                Ok(line) => {
                    if let Err(err) = sink(line, record).await {
                        if let Some(cb) = &on_error {
                            cb(&err);
                        }
                    }
                }
                Err(err) => {
                    if let Some(cb) = &on_error {
                        cb(&err.to_string());
                    }
                }
            }
            drop(permit);
            if in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
                flush_notify.notify_waiters();
            }
        });

        primary_res
    }

    pub async fn flush(&self) {
        loop {
            let notified = self.flush_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.in_flight.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }
}

fn error_to_status(err: &AttosError) -> u16 {
    match err {
        AttosError::Api { status, .. } => *status,
        _ => 500,
    }
}

fn extract_check_observation(res: &BalancesCheckResponse) -> ParityObservation {
    ParityObservation {
        allowed: Some(res.allowed),
        remaining: Some(res.remaining.clone()),
        usage: Some(res.usage.clone()),
        status_code: Some(200),
    }
}

fn extract_track_observation(res: &BalancesTrackResponse) -> ParityObservation {
    ParityObservation {
        remaining: Some(res.remaining_after.clone()),
        status_code: Some(200),
        ..Default::default()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MigrationPhase {
    Shadow = 0,
    Cutover = 1,
}

impl MigrationPhase {
    fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Cutover,
            _ => Self::Shadow,
        }
    }
}

pub struct MigrationShadowBridgeOptions {
    pub parity: ShadowParityOptions,
    pub phase: MigrationPhase,
    pub shadow_legacy_on_cutover: bool,
}

/// Two-phase migration wrapper over [`ShadowParityClient`].
///
/// - [`MigrationPhase::Shadow`]: legacy is authoritative and Attos runs in shadow.
/// - [`MigrationPhase::Cutover`]: Attos is authoritative and legacy is skipped unless
///   `shadow_legacy_on_cutover` is `true`.
pub struct MigrationShadowBridge {
    parity: ShadowParityClient,
    phase: AtomicU8,
    shadow_legacy_on_cutover: bool,
}

impl MigrationShadowBridge {
    pub fn new(opts: MigrationShadowBridgeOptions) -> Self {
        Self {
            parity: ShadowParityClient::new(opts.parity),
            phase: AtomicU8::new(opts.phase as u8),
            shadow_legacy_on_cutover: opts.shadow_legacy_on_cutover,
        }
    }

    pub fn phase(&self) -> MigrationPhase {
        MigrationPhase::from_u8(self.phase.load(Ordering::Acquire))
    }

    pub fn set_phase(&self, next: MigrationPhase) {
        self.phase.store(next as u8, Ordering::Release);
    }

    pub async fn check<Fut1, Fut2>(
        &self,
        req: BalancesCheckReq,
        legacy_fut: Fut1,
        attos_fut: Fut2,
    ) -> Result<BalancesCheckResponse, AttosError>
    where
        Fut1: Future<Output = Result<BalancesCheckResponse, AttosError>> + Send + 'static,
        Fut2: Future<Output = Result<BalancesCheckResponse, AttosError>> + Send + 'static,
    {
        if self.phase() == MigrationPhase::Shadow {
            return self.parity.shadow_check(req, legacy_fut, attos_fut).await;
        }
        if self.shadow_legacy_on_cutover {
            return self.parity.shadow_check(req, attos_fut, legacy_fut).await;
        }
        drop(legacy_fut);
        attos_fut.await
    }

    pub async fn track<Fut1, Fut2>(
        &self,
        req: BalancesTrackReq,
        legacy_fut: Fut1,
        attos_fut: Fut2,
    ) -> Result<BalancesTrackResponse, AttosError>
    where
        Fut1: Future<Output = Result<BalancesTrackResponse, AttosError>> + Send + 'static,
        Fut2: Future<Output = Result<BalancesTrackResponse, AttosError>> + Send + 'static,
    {
        if self.phase() == MigrationPhase::Shadow {
            return self.parity.shadow_track(req, legacy_fut, attos_fut).await;
        }
        if self.shadow_legacy_on_cutover {
            return self.parity.shadow_track(req, attos_fut, legacy_fut).await;
        }
        drop(legacy_fut);
        attos_fut.await
    }

    pub async fn flush(&self) {
        self.parity.flush().await;
    }
}
