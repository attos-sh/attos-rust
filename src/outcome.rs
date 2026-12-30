use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::client::AttosClient;
use crate::generated::{
    BalancesCheckReq, BalancesCheckResponse, BalancesFinalizeReq, BalancesFinalizeResponse,
    BalancesReserveReq, BalancesReserveResponse, BalancesTrackResponse, BalancesTrackTokensReq,
    FinalizeLockAction, LockTimeoutAction, OverageBehavior, PropertiesMap,
};
use crate::http::{AttosError, RequestOptions};

#[derive(Debug)]
pub enum OutcomeError<E> {
    Denied(BalancesCheckResponse),
    Attos(AttosError),
    Work(E),
}

impl<E: fmt::Display> fmt::Display for OutcomeError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Denied(chk) => write!(
                f,
                "outcome precheck denied (remaining={}, granted={})",
                chk.remaining, chk.granted
            ),
            Self::Attos(err) => write!(f, "attos API error: {err}"),
            Self::Work(err) => write!(f, "{err}"),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for OutcomeError<E> {}

impl<E> From<AttosError> for OutcomeError<E> {
    fn from(err: AttosError) -> Self {
        Self::Attos(err)
    }
}

#[derive(Debug, Clone)]
pub struct OutcomeOptions {
    pub customer_id: String,
    pub entity_id: Option<String>,
    pub feature_id: String,
    pub lock_key: String,
    pub required: String,
    pub ttl_ms: i64,
    pub on_timeout: LockTimeoutAction,
    pub overage_behavior: Option<OverageBehavior>,
    pub properties: Option<PropertiesMap>,
    pub precheck: bool,
    pub idempotency_key_prefix: Option<String>,
}

impl OutcomeOptions {
    pub fn new(
        customer_id: impl Into<String>,
        feature_id: impl Into<String>,
        lock_key: impl Into<String>,
        required: impl Into<String>,
    ) -> Self {
        Self {
            customer_id: customer_id.into(),
            entity_id: None,
            feature_id: feature_id.into(),
            lock_key: lock_key.into(),
            required: required.into(),
            ttl_ms: 60_000,
            on_timeout: "release".to_string(),
            overage_behavior: None,
            properties: None,
            precheck: false,
            idempotency_key_prefix: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct OutcomeWorkResult<T> {
    pub value: T,
    pub billable: bool,
    pub action: Option<FinalizeLockAction>,
    pub override_value: Option<String>,
}

impl<T> OutcomeWorkResult<T> {
    pub fn confirm(value: T) -> Self {
        Self {
            value,
            billable: true,
            action: Some("confirm".to_string()),
            override_value: None,
        }
    }

    pub fn release(value: T) -> Self {
        Self {
            value,
            billable: false,
            action: Some("release".to_string()),
            override_value: None,
        }
    }
}

pub struct OutcomeContext<'a> {
    client: &'a AttosClient,
    opts: &'a OutcomeOptions,
    prefix: String,
    pub reservation: BalancesReserveResponse,
    token_seq: AtomicU64,
    token_usages: Arc<Mutex<Vec<BalancesTrackResponse>>>,
}

impl<'a> OutcomeContext<'a> {
    pub async fn track_tokens(
        &self,
        mut req: BalancesTrackTokensReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BalancesTrackResponse, AttosError> {
        let seq = self.token_seq.fetch_add(1, Ordering::Relaxed) + 1;
        if req.customer_id.is_empty() {
            req.customer_id = self.opts.customer_id.clone();
        }
        if req.entity_id.is_none() {
            req.entity_id = self.opts.entity_id.clone();
        }
        if req.feature_id.is_empty() {
            req.feature_id = self.opts.feature_id.clone();
        }
        if req.overage_behavior.is_none() {
            req.overage_behavior = self.opts.overage_behavior.clone();
        }
        let mut merged = opts.cloned().unwrap_or_default();
        if merged.idempotency_key.is_none() {
            merged.idempotency_key = Some(format!("{}:tokens:{seq}", self.prefix));
        }
        let res = self.client.track_tokens(&req, Some(&merged)).await?;
        self.token_usages.lock().expect("token_usages lock").push(res.clone());
        Ok(res)
    }

    pub fn token_usages(&self) -> Vec<BalancesTrackResponse> {
        self.token_usages
            .lock()
            .expect("token_usages lock")
            .clone()
    }
}

#[derive(Debug, Clone)]
pub struct OutcomeReceipt<T> {
    pub value: T,
    pub reservation: BalancesReserveResponse,
    pub finalization: BalancesFinalizeResponse,
    pub token_usages: Vec<BalancesTrackResponse>,
}

pub async fn run_outcome<'a, T, E, F, Fut>(
    client: &'a AttosClient,
    opts: &'a OutcomeOptions,
    f: F,
) -> Result<OutcomeReceipt<T>, OutcomeError<E>>
where
    F: FnOnce(OutcomeContext<'a>) -> Fut,
    Fut: Future<Output = Result<OutcomeWorkResult<T>, E>>,
{
    let prefix = opts
        .idempotency_key_prefix
        .clone()
        .unwrap_or_else(|| format!("outcome:{}", opts.lock_key));
    let ttl_ms = if opts.ttl_ms > 0 { opts.ttl_ms } else { 60_000 };
    let on_timeout = if opts.on_timeout.is_empty() {
        "release".to_string()
    } else {
        opts.on_timeout.clone()
    };

    if opts.precheck {
        let chk = client
            .check(
                &BalancesCheckReq {
                    customer_id: opts.customer_id.clone(),
                    entity_id: opts.entity_id.clone(),
                    feature_id: opts.feature_id.clone(),
                    required: opts.required.clone(),
                    overage_behavior: opts.overage_behavior.clone(),
                    properties: opts.properties.clone(),
                    ..Default::default()
                },
                None,
            )
            .await?;
        if !chk.allowed {
            return Err(OutcomeError::Denied(chk));
        }
    }

    let reserve_opts = RequestOptions {
        idempotency_key: Some(format!("{prefix}:reserve")),
        ..Default::default()
    };
    let reservation = client
        .reserve(
            &BalancesReserveReq {
                customer_id: opts.customer_id.clone(),
                entity_id: opts.entity_id.clone(),
                feature_id: opts.feature_id.clone(),
                lock_key: opts.lock_key.clone(),
                required: opts.required.clone(),
                expires_at_ms: client.current_time_ms().saturating_add(ttl_ms),
                on_timeout,
                overage_behavior: opts.overage_behavior.clone(),
                properties: opts.properties.clone(),
            },
            Some(&reserve_opts),
        )
        .await?;

    let token_usages = Arc::new(Mutex::new(Vec::new()));
    let ctx = OutcomeContext {
        client,
        opts,
        prefix: prefix.clone(),
        reservation: reservation.clone(),
        token_seq: AtomicU64::new(0),
        token_usages: token_usages.clone(),
    };

    let finalize_opts = RequestOptions {
        idempotency_key: Some(format!("{prefix}:finalize")),
        ..Default::default()
    };

    let work_res = match f(ctx).await {
        Ok(ok) => ok,
        Err(work_err) => {
            let _ = client
                .finalize(
                    &BalancesFinalizeReq {
                        customer_id: opts.customer_id.clone(),
                        lock_key: opts.lock_key.clone(),
                        action: "release".to_string(),
                        override_value: None,
                    },
                    Some(&finalize_opts),
                )
                .await;
            return Err(OutcomeError::Work(work_err));
        }
    };

    let action = work_res.action.unwrap_or_else(|| {
        if work_res.billable {
            "confirm".to_string()
        } else {
            "release".to_string()
        }
    });
    let override_value = if action == "confirm" {
        work_res.override_value
    } else {
        None
    };

    let finalization = client
        .finalize(
            &BalancesFinalizeReq {
                customer_id: opts.customer_id.clone(),
                lock_key: opts.lock_key.clone(),
                action,
                override_value,
            },
            Some(&finalize_opts),
        )
        .await?;

    let recorded_token_usages = token_usages
        .lock()
        .expect("token_usages lock")
        .clone();
    Ok(OutcomeReceipt {
        value: work_res.value,
        reservation,
        finalization,
        token_usages: recorded_token_usages,
    })
}
