use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::{
    client::IntoClientRequest, http::header::AUTHORIZATION, http::HeaderValue, Message,
};

use crate::cache::CustomerStreamCache;
use crate::generated::{
    StreamClientFrame, StreamRequestFrame, StreamServerFrame, StreamSubscribeFrame,
    StreamUnsubscribeFrame,
};
use crate::http::AttosError;

pub const MAX_WS_FRAME_BYTES: usize = 256 * 1024;
pub const DEFAULT_MAX_IN_FLIGHT_RPCS: usize = 64;

#[derive(Debug)]
pub enum WsRpcOutcome {
    NotSent,
    Response {
        status: u16,
        body: serde_json::Value,
    },
    Disconnected(String),
}

pub struct WsTransport {
    pub outbound_tx: mpsc::UnboundedSender<String>,
    pub inbound_rx: mpsc::UnboundedReceiver<Option<String>>,
}

pub type WsConnectFuture = Pin<Box<dyn Future<Output = Result<WsTransport, String>> + Send>>;
pub type WsConnector = Arc<dyn Fn(String, String) -> WsConnectFuture + Send + Sync>;
pub type ErrorCallback = Arc<dyn Fn(&str) + Send + Sync>;

pub struct StreamConnectionOptions {
    pub base_url: String,
    pub api_key: String,
    pub cache: Arc<CustomerStreamCache>,
    pub connector: Option<WsConnector>,
    pub reconnect_base_ms: u64,
    pub reconnect_max_ms: u64,
    pub on_error: Option<ErrorCallback>,
}

#[derive(Debug)]
enum StreamControl {
    Subscribe {
        customer_ids: Vec<String>,
        min_seq: Option<u64>,
    },
    Unsubscribe {
        customer_ids: Vec<String>,
    },
    Request {
        id: String,
        payload: String,
        reply_tx: oneshot::Sender<WsRpcOutcome>,
    },
    CancelRequest {
        id: String,
    },
    Close,
}

struct PendingCancelGuard {
    id: Option<String>,
    ctrl_tx: mpsc::UnboundedSender<StreamControl>,
}

impl Drop for PendingCancelGuard {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            let _ = self.ctrl_tx.send(StreamControl::CancelRequest { id });
        }
    }
}

pub fn default_ws_connector(url: String, api_key: String) -> WsConnectFuture {
    Box::pin(async move {
        let mut request = url.into_client_request().map_err(|e| e.to_string())?;
        let auth_val =
            HeaderValue::from_str(&format!("Bearer {api_key}")).map_err(|e| e.to_string())?;
        request.headers_mut().insert(AUTHORIZATION, auth_val);

        let (ws_stream, _) = tokio_tungstenite::connect_async(request)
            .await
            .map_err(|e| e.to_string())?;
        let (mut write, mut read) = ws_stream.split();

        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel::<String>();
        let (inbound_tx, inbound_rx) = mpsc::unbounded_channel::<Option<String>>();

        tokio::spawn(async move {
            while let Some(txt) = outbound_rx.recv().await {
                if write.send(Message::Text(txt)).await.is_err() {
                    break;
                }
            }
            let _ = write.close().await;
        });

        tokio::spawn(async move {
            while let Some(msg) = read.next().await {
                match msg {
                    Ok(Message::Text(txt)) => {
                        if inbound_tx.send(Some(txt)).is_err() {
                            break;
                        }
                    }
                    Ok(Message::Close(_)) | Err(_) => break,
                    Ok(_) => {}
                }
            }
            let _ = inbound_tx.send(None);
        });

        Ok(WsTransport {
            outbound_tx,
            inbound_rx,
        })
    })
}

pub struct StreamConnection {
    ws_base_url: String,
    api_key: String,
    cache: Arc<CustomerStreamCache>,
    connector: WsConnector,
    reconnect_base_ms: u64,
    reconnect_max_ms: u64,
    on_error: Option<ErrorCallback>,
    closed: Arc<AtomicBool>,
    rpc_ready: Arc<AtomicBool>,
    next_req_id: AtomicU64,
    ctrl_tx: Mutex<Option<mpsc::UnboundedSender<StreamControl>>>,
}

impl StreamConnection {
    pub fn new(opts: StreamConnectionOptions) -> Self {
        let trimmed = opts.base_url.trim_end_matches('/');
        let ws_base_url = if let Some(rest) = trimmed.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = trimmed.strip_prefix("http://") {
            format!("ws://{rest}")
        } else {
            trimmed.to_string()
        };
        Self {
            ws_base_url,
            api_key: opts.api_key,
            cache: opts.cache,
            connector: opts
                .connector
                .unwrap_or_else(|| Arc::new(default_ws_connector)),
            reconnect_base_ms: if opts.reconnect_base_ms == 0 {
                250
            } else {
                opts.reconnect_base_ms
            },
            reconnect_max_ms: if opts.reconnect_max_ms == 0 {
                30_000
            } else {
                opts.reconnect_max_ms
            },
            on_error: opts.on_error,
            closed: Arc::new(AtomicBool::new(false)),
            rpc_ready: Arc::new(AtomicBool::new(false)),
            next_req_id: AtomicU64::new(0),
            ctrl_tx: Mutex::new(None),
        }
    }

    pub fn is_rpc_ready(&self) -> bool {
        !self.closed.load(Ordering::Acquire) && self.rpc_ready.load(Ordering::Acquire)
    }

    pub fn ensure_connected(&self) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let mut guard = self.ctrl_tx.lock().expect("ctrl_tx lock");
        if guard.is_some() {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (tx, rx) = mpsc::unbounded_channel();
        *guard = Some(tx);

        let ws_base_url = self.ws_base_url.clone();
        let api_key = self.api_key.clone();
        let cache = self.cache.clone();
        let connector = self.connector.clone();
        let reconnect_base_ms = self.reconnect_base_ms;
        let reconnect_max_ms = self.reconnect_max_ms;
        let on_error = self.on_error.clone();
        let closed = self.closed.clone();
        let rpc_ready = self.rpc_ready.clone();

        handle.spawn(async move {
            run_stream_manager(
                ws_base_url,
                api_key,
                cache,
                connector,
                reconnect_base_ms,
                reconnect_max_ms,
                on_error,
                closed,
                rpc_ready,
                rx,
            )
            .await;
        });
    }

    pub async fn send_request(
        &self,
        path: &str,
        body: serde_json::Value,
        idempotency_key: Option<String>,
        timeout: Duration,
    ) -> Result<WsRpcOutcome, AttosError> {
        if !self.is_rpc_ready() {
            return Ok(WsRpcOutcome::NotSent);
        }
        let id = format!("r_{}", self.next_req_id.fetch_add(1, Ordering::Relaxed) + 1);
        let frame = StreamClientFrame::Request(StreamRequestFrame {
            id: id.clone(),
            path: path.to_string(),
            body,
            idempotency_key,
        });
        let payload = serde_json::to_string(&frame)?;
        if payload.len() > MAX_WS_FRAME_BYTES {
            return Ok(WsRpcOutcome::NotSent);
        }

        let tx = {
            let guard = self.ctrl_tx.lock().expect("ctrl_tx lock");
            guard.clone()
        };
        let Some(tx) = tx else {
            return Ok(WsRpcOutcome::NotSent);
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        let mut cancel_guard = PendingCancelGuard {
            id: Some(id.clone()),
            ctrl_tx: tx.clone(),
        };
        if tx
            .send(StreamControl::Request {
                id,
                payload,
                reply_tx,
            })
            .is_err()
        {
            cancel_guard.id.take();
            return Ok(WsRpcOutcome::NotSent);
        }

        let res = if timeout.is_zero() {
            reply_rx.await
        } else {
            match tokio::time::timeout(timeout, reply_rx).await {
                Ok(inner) => inner,
                Err(_) => {
                    return Err(AttosError::WebSocket(format!(
                        "websocket rpc timed out after {}ms ({path})",
                        timeout.as_millis()
                    )));
                }
            }
        };

        cancel_guard.id.take();
        match res {
            Ok(outcome) => Ok(outcome),
            Err(_) => Ok(WsRpcOutcome::Disconnected(
                "websocket stream manager stopped".to_string(),
            )),
        }
    }

    pub fn send_subscribe(&self, customer_ids: Vec<String>, min_seq: Option<u64>) {
        if customer_ids.is_empty() || self.closed.load(Ordering::Acquire) {
            return;
        }
        if let Some(tx) = self.ctrl_tx.lock().expect("ctrl_tx lock").as_ref() {
            let _ = tx.send(StreamControl::Subscribe {
                customer_ids,
                min_seq,
            });
        }
    }

    pub fn send_unsubscribe(&self, customer_ids: Vec<String>) {
        if customer_ids.is_empty() || self.closed.load(Ordering::Acquire) {
            return;
        }
        if let Some(tx) = self.ctrl_tx.lock().expect("ctrl_tx lock").as_ref() {
            let _ = tx.send(StreamControl::Unsubscribe { customer_ids });
        }
    }

    pub fn handle_text_frame(&self, text: &str) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        apply_incoming_text(&self.cache, self.on_error.as_ref(), text)
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.rpc_ready.store(false, Ordering::Release);
        if let Some(tx) = self.ctrl_tx.lock().expect("ctrl_tx lock").take() {
            let _ = tx.send(StreamControl::Close);
        }
        self.cache.mark_disconnected();
    }
}

fn apply_incoming_text(
    cache: &CustomerStreamCache,
    on_error: Option<&ErrorCallback>,
    text: &str,
) -> bool {
    let frame: StreamServerFrame = match serde_json::from_str(text) {
        Ok(f) => f,
        Err(err) => {
            if let Some(cb) = on_error {
                cb(&format!("stream frame decode error: {err}"));
            }
            return false;
        }
    };
    cache.apply_server_frame(&frame);
    cache.is_connected()
        && matches!(
            frame,
            StreamServerFrame::ResyncRequired(_) | StreamServerFrame::CatalogChanged(_)
        )
}

fn send_subscribe_chunks(
    cache: &CustomerStreamCache,
    tx: &mpsc::UnboundedSender<String>,
    customer_ids: &[String],
    min_seq: Option<u64>,
) {
    for chunk in cache.subscribe_chunks(Some(customer_ids)) {
        let frame = StreamClientFrame::Subscribe(StreamSubscribeFrame {
            customer_ids: chunk,
            min_seq,
        });
        if let Ok(encoded) = serde_json::to_string(&frame) {
            let _ = tx.send(encoded);
        }
    }
}

fn send_unsubscribe_chunks(
    cache: &CustomerStreamCache,
    tx: &mpsc::UnboundedSender<String>,
    customer_ids: &[String],
) {
    for chunk in cache.subscribe_chunks(Some(customer_ids)) {
        let frame = StreamClientFrame::Unsubscribe(StreamUnsubscribeFrame {
            customer_ids: chunk,
        });
        if let Ok(encoded) = serde_json::to_string(&frame) {
            let _ = tx.send(encoded);
        }
    }
}

fn disconnect_stream(
    rpc_ready: &AtomicBool,
    pending: &mut HashMap<String, oneshot::Sender<WsRpcOutcome>>,
    cache: &CustomerStreamCache,
    reason: &str,
) {
    rpc_ready.store(false, Ordering::Release);
    for (_, reply_tx) in pending.drain() {
        let _ = reply_tx.send(WsRpcOutcome::Disconnected(reason.to_string()));
    }
    cache.mark_disconnected();
}

fn next_jitter_fraction(rng_state: &mut u64) -> u64 {
    if *rng_state == 0 {
        *rng_state = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9e37_79b9_7f4a_7c15)
            | 1;
    }
    let mut x = *rng_state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *rng_state = x;
    x % 200
}

#[allow(clippy::too_many_arguments)]
async fn run_stream_manager(
    ws_base_url: String,
    api_key: String,
    cache: Arc<CustomerStreamCache>,
    connector: WsConnector,
    reconnect_base_ms: u64,
    reconnect_max_ms: u64,
    on_error: Option<ErrorCallback>,
    closed: Arc<AtomicBool>,
    rpc_ready: Arc<AtomicBool>,
    mut ctrl_rx: mpsc::UnboundedReceiver<StreamControl>,
) {
    let mut attempts: u32 = 0;
    let mut rng_state: u64 = 0;
    let mut pending: HashMap<String, oneshot::Sender<WsRpcOutcome>> = HashMap::new();

    while !closed.load(Ordering::Acquire) {
        rpc_ready.store(false, Ordering::Release);
        let query = cache.reconnect_query();
        let url = if query.is_empty() {
            format!("{ws_base_url}/v1/stream")
        } else {
            format!("{ws_base_url}/v1/stream?{query}")
        };

        let dial_fut = connector(url, api_key.clone());
        tokio::pin!(dial_fut);
        let maybe_transport = loop {
            tokio::select! {
                res = &mut dial_fut => match res {
                    Ok(t) => break Some(t),
                    Err(err) => {
                        if let Some(cb) = &on_error {
                            cb(&err);
                        }
                        if wait_backoff(
                            reconnect_base_ms,
                            reconnect_max_ms,
                            &mut attempts,
                            &mut rng_state,
                            &closed,
                            &mut ctrl_rx,
                        )
                        .await
                        {
                            return;
                        }
                        break None;
                    }
                },
                ctrl = ctrl_rx.recv() => match ctrl {
                    Some(StreamControl::Close) | None => return,
                    Some(StreamControl::Request { reply_tx, .. }) => {
                        let _ = reply_tx.send(WsRpcOutcome::NotSent);
                    }
                    Some(_) => {}
                }
            }
        };
        let Some(transport) = maybe_transport else {
            continue;
        };

        attempts = 0;
        let mut rpc_enabled = false;
        let mut max_in_flight = DEFAULT_MAX_IN_FLIGHT_RPCS;
        let WsTransport {
            outbound_tx,
            mut inbound_rx,
        } = transport;

        let watched = cache.watched_ids();
        if !watched.is_empty() {
            send_subscribe_chunks(&cache, &outbound_tx, &watched, None);
        }

        loop {
            if closed.load(Ordering::Acquire) {
                disconnect_stream(
                    &rpc_ready,
                    &mut pending,
                    &cache,
                    "AttosClient WebSocket closed while request was in flight",
                );
                return;
            }
            tokio::select! {
                inbound = inbound_rx.recv() => match inbound {
                    Some(Some(text)) => {
                        match serde_json::from_str::<StreamServerFrame>(&text) {
                            Ok(StreamServerFrame::Response(resp)) => {
                                if let Some(reply_tx) = pending.remove(&resp.id) {
                                    let status = u16::try_from(resp.status).unwrap_or(500);
                                    let _ = reply_tx.send(WsRpcOutcome::Response {
                                        status,
                                        body: resp.body,
                                    });
                                }
                            }
                            Ok(frame) => {
                                if let StreamServerFrame::Hello(ref h) = frame {
                                    rpc_enabled = h.rpc_enabled == Some(true);
                                    max_in_flight = h
                                        .max_in_flight_requests
                                        .and_then(|v| usize::try_from(v).ok())
                                        .filter(|&v| v > 0)
                                        .unwrap_or(DEFAULT_MAX_IN_FLIGHT_RPCS);
                                    rpc_ready.store(rpc_enabled, Ordering::Release);
                                }
                                cache.apply_server_frame(&frame);
                                if cache.is_connected()
                                    && matches!(
                                        frame,
                                        StreamServerFrame::ResyncRequired(_)
                                            | StreamServerFrame::CatalogChanged(_)
                                    )
                                {
                                    let ids = cache.watched_ids();
                                    if !ids.is_empty() {
                                        send_subscribe_chunks(&cache, &outbound_tx, &ids, None);
                                    }
                                }
                            }
                            Err(err) => {
                                if let Some(cb) = &on_error {
                                    cb(&format!("stream frame decode error: {err}"));
                                }
                            }
                        }
                    }
                    Some(None) | None => {
                        disconnect_stream(
                            &rpc_ready,
                            &mut pending,
                            &cache,
                            "WebSocket stream closed while request was in flight",
                        );
                        break;
                    }
                },
                ctrl = ctrl_rx.recv() => match ctrl {
                    Some(StreamControl::Subscribe { customer_ids, min_seq }) => {
                        send_subscribe_chunks(&cache, &outbound_tx, &customer_ids, min_seq);
                    }
                    Some(StreamControl::Unsubscribe { customer_ids }) => {
                        send_unsubscribe_chunks(&cache, &outbound_tx, &customer_ids);
                    }
                    Some(StreamControl::Request { id, payload, reply_tx }) => {
                        if !rpc_enabled || pending.len() >= max_in_flight {
                            let _ = reply_tx.send(WsRpcOutcome::NotSent);
                        } else if outbound_tx.send(payload).is_err() {
                            let _ = reply_tx.send(WsRpcOutcome::Disconnected(
                                "WebSocket outbound channel closed".to_string(),
                            ));
                        } else {
                            pending.insert(id, reply_tx);
                        }
                    }
                    Some(StreamControl::CancelRequest { id }) => {
                        pending.remove(&id);
                    }
                    Some(StreamControl::Close) | None => {
                        disconnect_stream(
                            &rpc_ready,
                            &mut pending,
                            &cache,
                            "AttosClient WebSocket closed while request was in flight",
                        );
                        return;
                    }
                }
            }
        }

        drop(outbound_tx);
        if wait_backoff(
            reconnect_base_ms,
            reconnect_max_ms,
            &mut attempts,
            &mut rng_state,
            &closed,
            &mut ctrl_rx,
        )
        .await
        {
            break;
        }
    }
}

async fn wait_backoff(
    base_ms: u64,
    max_ms: u64,
    attempts: &mut u32,
    rng_state: &mut u64,
    closed: &AtomicBool,
    ctrl_rx: &mut mpsc::UnboundedReceiver<StreamControl>,
) -> bool {
    if closed.load(Ordering::Acquire) {
        return true;
    }
    let shift = (*attempts).min(16);
    let exp = max_ms.min(base_ms.saturating_mul(1_u64 << shift));
    *attempts = attempts.saturating_add(1);
    let jitter_permille = next_jitter_fraction(rng_state);
    let delay_ms = max_ms.min(exp.saturating_add(exp.saturating_mul(jitter_permille) / 1_000));

    let sleep = tokio::time::sleep(Duration::from_millis(delay_ms));
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            () = &mut sleep => return closed.load(Ordering::Acquire),
            ctrl = ctrl_rx.recv() => match ctrl {
                Some(StreamControl::Close) | None => return true,
                Some(StreamControl::Request { reply_tx, .. }) => {
                    let _ = reply_tx.send(WsRpcOutcome::NotSent);
                }
                Some(_) => {}
            }
        }
    }
}
