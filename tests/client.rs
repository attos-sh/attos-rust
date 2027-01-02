use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::SinkExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use attos_sdk::{
    jsonl_file_sink, AnalyticsErpJournalRequest, AnalyticsReceivablesReq,
    AnalyticsRoutingSavingsRequest, AttosClient, AttosClientOptions, AttosError,
    CustomerBillingProfileSetRequest, OrgRoutingPolicy, OrgRoutingSetRequest,
    OrgRoutingSimulateRequest, OrgSettlementConnectRequest, OrgSettlementDisconnectRequest,
    OrgSettlementSettingsSetRequest,
    BalancesCheckReq, BalancesTrackReq, BillingAdjustmentCreateReq, BillingAdjustmentListReq,
    BillingAttachReq, BillingCheckoutSessionReq, BillingPortalSessionReq,
    BillingPreviewChangePlanReq, BillingTrustTiersSetReq, ClientCacheOptions, CustomerGetReq,
    CustomersSessionTokenReq, CustomerStreamCache, FreeTrialReq, InvoicesSettleReq,
    OrgWebhookCreateReq, OrgWebhookDeleteReq, OrgWebhookDeliveriesReq, ParityKind,
    ParityTraceRecord, RequestOptions, ShadowParityClient,
    ShadowParityOptions, StreamBalance, StreamCacheOptions, StreamConnection,
    StreamConnectionOptions, StreamCustomerSnapshot, StreamHelloFrame, StreamServerFrame,
    StreamSnapshotFrame, WsConnector, WsTransport,
};

#[derive(Debug, Clone)]
struct RecordedHttpCall {
    path: String,
    headers: BTreeMap<String, String>,
    body: Option<serde_json::Value>,
}

async fn start_mock_http_server() -> (String, Arc<Mutex<Vec<RecordedHttpCall>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock http");
    let addr = listener.local_addr().expect("local addr");
    let calls = Arc::new(Mutex::new(Vec::<RecordedHttpCall>::new()));
    let calls_bg = calls.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let calls_conn = calls_bg.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0_u8; 4096];
                let header_end;
                loop {
                    let n = stream.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = pos + 4;
                        break;
                    }
                }

                let head_str = String::from_utf8_lossy(&buf[..header_end]);
                let mut lines = head_str.split("\r\n");
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let _method = parts.next().unwrap_or("");
                let path = parts.next().unwrap_or("/").to_string();

                let mut headers = BTreeMap::new();
                let mut content_len: usize = 0;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        let kl = k.trim().to_ascii_lowercase();
                        let val = v.trim().to_string();
                        if kl == "content-length" {
                            content_len = val.parse().unwrap_or(0);
                        }
                        headers.insert(kl, val);
                    }
                }

                while buf.len() < header_end + content_len {
                    let n = stream.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }

                let body_bytes = &buf[header_end..buf.len().min(header_end + content_len)];
                let body: Option<serde_json::Value> = if body_bytes.is_empty() {
                    None
                } else {
                    serde_json::from_slice(body_bytes).ok()
                };

                calls_conn.lock().expect("calls lock").push(RecordedHttpCall {
                    path: path.clone(),
                    headers,
                    body: body.clone(),
                });

                let (status, resp_json) = match path.as_str() {
                    "/v1/balances.check" => {
                        let cid = body
                            .as_ref()
                            .and_then(|v| v.get("customer_id"))
                            .and_then(|v| v.as_str());
                        if cid == Some("rejected") {
                            (
                                402,
                                r#"{"error":"command_rejected","reason_code":3003,"detail_code":7}"#
                                    .to_string(),
                            )
                        } else if cid == Some("denied") {
                            (
                                200,
                                r#"{"allowed":false,"unlimited":false,"granted":"0","usage":"0","remaining":"0","credit_system_idx":0,"replayed":false,"event_seq":10}"#
                                    .to_string(),
                            )
                        } else {
                            let send_ev = body
                                .as_ref()
                                .and_then(|v| v.get("send_event"))
                                .and_then(|v| v.as_bool())
                                .unwrap_or(false);
                            let seq = if send_ev { 11 } else { 10 };
                            (
                                200,
                                format!(
                                    r#"{{"allowed":true,"unlimited":false,"granted":"100","usage":"0","remaining":"100","credit_system_idx":0,"replayed":false,"event_seq":{seq}}}"#
                                ),
                            )
                        }
                    }
                    "/v1/balances.reserve" => {
                        let req_amt = body
                            .as_ref()
                            .and_then(|v| v.get("required"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("10");
                        let exp = body
                            .as_ref()
                            .and_then(|v| v.get("expires_at_ms"))
                            .and_then(|v| v.as_i64())
                            .unwrap_or(100_000);
                        (
                            200,
                            format!(
                                r#"{{"lock_id":9,"credited_feature_idx":1,"reserved_grant":"{req_amt}","expires_at_ms":{exp},"replayed":false,"event_seq":11}}"#
                            ),
                        )
                    }
                    "/v1/balances.track_tokens" => (
                        200,
                        r#"{"credited_feature_idx":1,"deducted":"2","remaining_after":"98","replayed":false,"event_seq":12}"#
                            .to_string(),
                    ),
                    "/v1/balances.finalize" => {
                        let action = body
                            .as_ref()
                            .and_then(|v| v.get("action"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("confirm");
                        let override_val = body
                            .as_ref()
                            .and_then(|v| v.get("override_value"))
                            .and_then(|v| v.as_str());
                        if action == "release" {
                            (
                                200,
                                r#"{"lock_id":9,"reason":"released","credited_feature_idx":1,"confirmed_grant":"0","released_grant":"10","replayed":false,"event_seq":13}"#
                                    .to_string(),
                            )
                        } else {
                            let confirmed = override_val.unwrap_or("10");
                            (
                                200,
                                format!(
                                    r#"{{"lock_id":9,"reason":"confirmed","credited_feature_idx":1,"confirmed_grant":"{confirmed}","released_grant":"0","replayed":false,"event_seq":13}}"#
                                ),
                            )
                        }
                    }
                    "/v1/balances.track" => {
                        let leased = body
                            .as_ref()
                            .and_then(|v| v.get("consistency"))
                            .and_then(|v| v.as_str())
                            == Some("leased")
                            || body
                                .as_ref()
                                .and_then(|v| v.get("lease"))
                                .and_then(|v| v.as_bool())
                                == Some(true);
                        let is_lease_cust = body
                            .as_ref()
                            .and_then(|v| v.get("customer_id"))
                            .and_then(|v| v.as_str())
                            == Some("c_lease");
                        if leased {
                            (
                                200,
                                r#"{"credited_feature_idx":1,"deducted":"5","remaining":"95","remaining_after":"95","replayed":false,"event_seq":0,"lease_id":"edge_lease:edge-1:1:1:1:0:1:1","lease_pending":true,"served_by":"edge_lease"}"#
                                    .to_string(),
                            )
                        } else if is_lease_cust {
                            (
                                200,
                                r#"{"credited_feature_idx":1,"deducted":"5","remaining_after":"90","replayed":false,"event_seq":42}"#
                                    .to_string(),
                            )
                        } else {
                            (
                                200,
                                r#"{"credited_feature_idx":1,"deducted":"15","remaining_after":"85","replayed":false,"event_seq":12}"#
                                    .to_string(),
                            )
                        }
                    }
                    "/v1/customers.get" => (
                        200,
                        r#"{"customer_idx":100,"id":"c2","updated_event_seq":10,"subscriptions":[],"grants":[],"invoices":[{"id":9,"sub_idx":1,"invoice_digest_hex":"aa","stripe_invoice_id":null,"total_amount":"49","event_seq":5,"line_items":[]}]}"#
                            .to_string(),
                    ),
                    "/v1/billing.attach" => (
                        200,
                        r#"{"sub_idx":1,"intent_id":2,"status":"active","customer_revision":1,"replayed":false,"event_seq":13}"#
                            .to_string(),
                    ),
                    _ => (
                        404,
                        r#"{"error":"not_found","message":"unknown"}"#.to_string(),
                    ),
                };

                let reply = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_json}",
                    resp_json.len()
                );
                let _ = stream.write_all(reply.as_bytes()).await;
            });
        }
    });

    (format!("http://{addr}"), calls)
}

#[derive(Clone)]
struct FakeSocketHandle {
    url: String,
    api_key: String,
    outbound_rx: Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<String>>>,
    inbound_tx: mpsc::UnboundedSender<Option<String>>,
}

impl FakeSocketHandle {
    fn emit(&self, frame: &StreamServerFrame) {
        let txt = serde_json::to_string(frame).expect("encode server frame");
        let _ = self.inbound_tx.send(Some(txt));
    }

    async fn drain_sent(&self) -> Vec<serde_json::Value> {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut rx = self.outbound_rx.lock().await;
        let mut out = Vec::new();
        while let Ok(txt) = rx.try_recv() {
            out.push(serde_json::from_str(&txt).expect("parse sent json"));
        }
        out
    }
}

fn fake_connector() -> (WsConnector, Arc<Mutex<Vec<FakeSocketHandle>>>) {
    let sockets = Arc::new(Mutex::new(Vec::<FakeSocketHandle>::new()));
    let sockets_cb = sockets.clone();
    let conn: WsConnector = Arc::new(move |url, api_key| {
        let sockets_inner = sockets_cb.clone();
        Box::pin(async move {
            let (outbound_tx, outbound_rx) = mpsc::unbounded_channel();
            let (inbound_tx, inbound_rx) = mpsc::unbounded_channel();
            sockets_inner.lock().expect("sockets").push(FakeSocketHandle {
                url,
                api_key,
                outbound_rx: Arc::new(tokio::sync::Mutex::new(outbound_rx)),
                inbound_tx,
            });
            Ok(WsTransport {
                outbound_tx,
                inbound_rx,
            })
        })
    });
    (conn, sockets)
}

fn make_snapshot(event_seq: u64, valid_until_ms: Option<i64>, remaining: &str) -> StreamCustomerSnapshot {
    StreamCustomerSnapshot {
        recording_id: Some(7),
        event_seq,
        customer_idx: 100,
        id: "c1".to_string(),
        fingerprint: None,
        stripe_customer_id: None,
        updated_event_seq: event_seq,
        valid_until_ms,
        subscriptions: Vec::new(),
        entities: Vec::new(),
        grants: Vec::new(),
        balances: vec![StreamBalance {
            feature_idx: 1,
            feature_id: Some("api_calls".to_string()),
            entity_idx: 0,
            entity_id: None,
            local_check_eligible: true,
            ineligible_reason: None,
            granted: "100".to_string(),
            usage: "0".to_string(),
            held: "0".to_string(),
            remaining: remaining.to_string(),
        }],
    }
}

async fn wait_until<F: FnMut() -> bool>(mut pred: F) {
    for _ in 0..200 {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition timed out");
}

#[tokio::test]
async fn client_lazy_cache_ryow_tristate_and_error_decoding() {
    let (base_url, calls) = start_mock_http_server().await;
    let (ws_conn, sockets) = fake_connector();
    let now_ms = Arc::new(AtomicI64::new(1_000));
    let now_cb = now_ms.clone();

    let client = AttosClient::new(AttosClientOptions {
        base_url,
        api_key: Some("sk_live_test".to_string()),
        timeout: None,
        http_client: None,
        now_ms: Some(Arc::new(move || now_cb.load(Ordering::Relaxed))),
        ws_connector: Some(ws_conn),
        ws_rpc: None,
        cache: ClientCacheOptions {
            max_customers: Some(2),
            reconnect_base_ms: 25,
            reconnect_max_ms: 100,
            ..Default::default()
        },
    });

    let first = client
        .check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "5".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("first check");
    assert!(first.allowed);

    wait_until(|| sockets.lock().expect("sockets").len() == 1).await;
    let ws = sockets.lock().expect("sockets")[0].clone();
    assert!(ws.url.starts_with("ws://127.0.0.1:") && ws.url.ends_with("/v1/stream"));
    assert_eq!(ws.api_key, "sk_live_test");

    ws.emit(&StreamServerFrame::Hello(StreamHelloFrame {
        protocol_version: 1,
        org_idx: 1,
        env: "live".to_string(),
        recording_id: Some(7),
        event_seq: 10,
        max_watched_customers: 10_000,
        rpc_enabled: None,
        max_in_flight_requests: None,
    }));
    ws.emit(&StreamServerFrame::Snapshot(StreamSnapshotFrame {
        customer: make_snapshot(10, Some(5_000), "100"),
    }));
    wait_until(|| client.get_cached_customer("c1", None).is_some()).await;

    let hit = client
        .check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "100".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("cache hit");
    assert_eq!(hit.served_by.as_deref(), Some("cache"));
    assert_eq!(calls.lock().expect("calls").len(), 1);

    client
        .check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                send_event: Some(true),
                ..Default::default()
            },
            Some(&RequestOptions {
                api_key: None,
                idempotency_key: Some("idem-1".to_string()),
            }),
        )
        .await
        .expect("send_event check");

    client
        .check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("ryow check");

    client
        .check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                send_event: Some(true),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("send_event skip consistency");

    client
        .check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                consistency: Some("strong".to_string()),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("strong check");

    {
        let c = calls.lock().expect("calls");
        assert_eq!(c[0].path, "/v1/balances.check");
        assert_eq!(c[1].headers.get("idempotency-key").map(String::as_str), Some("idem-1"));
        let b2 = c[2].body.as_ref().expect("b2");
        assert_eq!(b2["consistency"], "eventual");
        assert_eq!(b2["min_seq"], 11);
        let b3 = c[3].body.as_ref().expect("b3");
        assert!(b3.get("consistency").is_none());
        let b4 = c[4].body.as_ref().expect("b4");
        assert!(b4.get("min_seq").is_none());
        assert_eq!(b4["consistency"], "strong");
    }

    client
        .track(
            &BalancesTrackReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                value: "15".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("track");

    ws.emit(&StreamServerFrame::Snapshot(StreamSnapshotFrame {
        customer: make_snapshot(12, Some(5_000), "85"),
    }));
    wait_until(|| client.get_cached_customer("c1", None).is_some_and(|s| s.event_seq == 12)).await;

    let hit2 = client
        .check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "85".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("hit after track");
    assert_eq!(hit2.served_by.as_deref(), Some("cache"));
    assert_eq!(hit2.remaining, "85");

    now_ms.store(5_000, Ordering::Relaxed);
    client
        .check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("expired fallback");

    let cust = client
        .get_customer(&CustomerGetReq {
            id: "c2".to_string(),
            ..Default::default()
        })
        .await
        .expect("get customer");
    assert_eq!(cust.invoices.len(), 1);

    client.watch(&["c3".to_string()], None);
    assert_eq!(client.cache.watched_ids(), vec!["c2", "c3"]);
    let sent = ws.drain_sent().await;
    assert!(sent.iter().any(|v| v["type"] == "unsubscribe"));

    // Tri-state free_trial serialization on billing.attach.
    client
        .attach_billing(
            &BillingAttachReq {
                customer_id: "c2".to_string(),
                plan_id: "pro".to_string(),
                mode: "immediate".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("attach omit trial");
    client
        .attach_billing(
            &BillingAttachReq {
                customer_id: "c2".to_string(),
                plan_id: "pro".to_string(),
                mode: "immediate".to_string(),
                free_trial: Some(None),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("attach null trial");
    client
        .attach_billing(
            &BillingAttachReq {
                customer_id: "c2".to_string(),
                plan_id: "pro".to_string(),
                mode: "immediate".to_string(),
                free_trial: Some(Some(FreeTrialReq {
                    duration_length: 14,
                    duration_type: "day".to_string(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("attach override trial");

    {
        let c = calls.lock().expect("calls");
        let n = c.len();
        assert!(c[n - 3].body.as_ref().unwrap().get("free_trial").is_none());
        assert_eq!(c[n - 2].body.as_ref().unwrap().get("free_trial"), Some(&serde_json::Value::Null));
        assert_eq!(c[n - 1].body.as_ref().unwrap()["free_trial"]["duration_length"], 14);
    }

    let err = client
        .check(
            &BalancesCheckReq {
                customer_id: "rejected".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                consistency: Some("strong".to_string()),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("expected command_rejected");
    match err {
        AttosError::Api {
            status,
            code,
            reason_code,
            detail_code,
            ..
        } => {
            assert_eq!(status, 402);
            assert_eq!(code, "command_rejected");
            assert_eq!(reason_code, Some(3003));
            assert_eq!(detail_code, Some(7));
        }
        other => panic!("unexpected error variant: {other}"),
    }

    client.close();
}

#[tokio::test]
async fn stream_chunking_resync_overflow_and_loopback_handshake() {
    let overflow = CustomerStreamCache::new(StreamCacheOptions {
        max_customers: Some(2),
        max_min_seq_entries: None,
    });
    let (added, evicted) = overflow.watch(&[
        "c_old".to_string(),
        "c_keep1".to_string(),
        "c_keep2".to_string(),
    ]);
    assert_eq!(added, vec!["c_keep1", "c_keep2"]);
    assert!(evicted.is_empty());

    let cache = Arc::new(CustomerStreamCache::new(StreamCacheOptions {
        max_customers: Some(500),
        max_min_seq_entries: None,
    }));
    let ids: Vec<String> = (0..300).map(|i| format!("c_{i}")).collect();
    cache.watch(&ids);

    let (ws_conn, sockets) = fake_connector();
    let conn = StreamConnection::new(StreamConnectionOptions {
        base_url: "https://api.example.com".to_string(),
        api_key: "sk_live_chunk".to_string(),
        cache: cache.clone(),
        connector: Some(ws_conn),
        reconnect_base_ms: 25,
        reconnect_max_ms: 100,
        on_error: None,
    });
    conn.ensure_connected();
    wait_until(|| sockets.lock().expect("sockets").len() == 1).await;
    let ws = sockets.lock().expect("sockets")[0].clone();
    assert_eq!(ws.url, "wss://api.example.com/v1/stream");

    let initial = ws.drain_sent().await;
    assert_eq!(initial.len(), 2);
    assert_eq!(initial[0]["customer_ids"].as_array().unwrap().len(), 256);
    assert_eq!(initial[1]["customer_ids"].as_array().unwrap().len(), 44);

    ws.emit(&StreamServerFrame::Hello(StreamHelloFrame {
        protocol_version: 1,
        org_idx: 1,
        env: "live".to_string(),
        recording_id: Some(7),
        event_seq: 1,
        max_watched_customers: 10_000,
        rpc_enabled: None,
        max_in_flight_requests: None,
    }));
    wait_until(|| cache.is_connected()).await;

    ws.emit(&serde_json::from_value(serde_json::json!({"type":"catalog_changed","recording_id":7,"event_seq":2})).unwrap());
    let cc_subs = ws.drain_sent().await;
    assert_eq!(cc_subs.len(), 2);

    ws.emit(&serde_json::from_value(serde_json::json!({"type":"resync_required","reason":"replica_unavailable","recording_id":7,"event_seq":2})).unwrap());
    wait_until(|| !cache.is_connected()).await;

    ws.emit(&serde_json::from_value(serde_json::json!({"type":"resync_required","reason":"replica_recovered","recording_id":7,"event_seq":4})).unwrap());
    wait_until(|| cache.is_connected()).await;
    let rec_subs = ws.drain_sent().await;
    assert_eq!(rec_subs.len(), 2);

    conn.send_unsubscribe((0..300).map(|i| format!("u_{i}")).collect());
    let unsubs = ws.drain_sent().await;
    assert_eq!(unsubs.len(), 2);
    assert_eq!(unsubs[0]["type"], "unsubscribe");
    assert_eq!(unsubs[0]["customer_ids"].as_array().unwrap().len(), 256);
    assert_eq!(unsubs[1]["customer_ids"].as_array().unwrap().len(), 44);

    conn.close();
    assert!(!conn.handle_text_frame(r#"{"type":"hello","protocol_version":1,"org_idx":1,"env":"live","recording_id":7,"event_seq":5,"max_watched_customers":10000}"#));

    // Real RFC 6455 loopback handshake using tokio-tungstenite.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let addr = listener.local_addr().expect("ws addr");
    let received_auth = Arc::new(Mutex::new(None::<String>));
    let auth_cb = received_auth.clone();

    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let ws_stream = tokio_tungstenite::accept_hdr_async(
                stream,
                move |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
                    let hdr = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    *auth_cb.lock().expect("auth") = hdr;
                    Ok(resp)
                },
            )
            .await
            .expect("accept ws");
            let (mut write, _read) = futures_util::StreamExt::split(ws_stream);
            let _ = write
                .send(Message::Text(
                    r#"{"type":"hello","protocol_version":1,"org_idx":1,"env":"sandbox","recording_id":1,"event_seq":1,"max_watched_customers":10000}"#
                        .to_string(),
                ))
                .await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });

    let real_cache = Arc::new(CustomerStreamCache::default());
    let real_conn = StreamConnection::new(StreamConnectionOptions {
        base_url: format!("http://{addr}"),
        api_key: "sk_test_ws_hdr".to_string(),
        cache: real_cache.clone(),
        connector: None,
        reconnect_base_ms: 25,
        reconnect_max_ms: 100,
        on_error: None,
    });
    real_conn.ensure_connected();
    wait_until(|| real_cache.is_connected()).await;
    assert_eq!(
        received_auth.lock().expect("auth").as_deref(),
        Some("Bearer sk_test_ws_hdr")
    );
    real_conn.close();
}

#[tokio::test]
async fn shadow_parity_client_nonblocking_jsonl() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let trace_path = std::env::temp_dir().join(format!("attos-parity-rust-{unique}.jsonl"));
    let parity = ShadowParityClient::new(ShadowParityOptions {
        sink: jsonl_file_sink(&trace_path),
        max_in_flight: 16,
        on_error: None,
        on_drop: None,
        id_factory: Some(Arc::new(|| "req-fixed".to_string())),
    });

    let cand_done = Arc::new(AtomicBool::new(false));
    let cand_done_bg = cand_done.clone();

    let got = parity
        .shadow_check(
            BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "5".to_string(),
                ..Default::default()
            },
            async {
                Ok(attos_sdk::BalancesCheckResponse {
                    allowed: true,
                    unlimited: false,
                    granted: "100".to_string(),
                    usage: "10".to_string(),
                    remaining: "90.0".to_string(),
                    credit_system_idx: 0,
                    exposure_band: None,
                    amount_owed: None,
                    replayed: false,
                    event_seq: 5,
                    served_by: None,
                })
            },
            async move {
                tokio::time::sleep(Duration::from_millis(40)).await;
                cand_done_bg.store(true, Ordering::Release);
                Err(AttosError::Api {
                    status: 503,
                    code: "service_unavailable".to_string(),
                    message: "down".to_string(),
                    reason_code: None,
                    detail_code: None,
                    body: serde_json::Value::Null,
                })
            },
        )
        .await
        .expect("shadow check");

    assert_eq!(got.remaining, "90.0");
    assert!(!cand_done.load(Ordering::Acquire));

    parity
        .shadow_track(
            BalancesTrackReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                value: "5".to_string(),
                ..Default::default()
            },
            async {
                Ok(attos_sdk::BalancesTrackResponse {
                    credited_feature_idx: 1,
                    deducted: "5".to_string(),
                    remaining_after: "85".to_string(),
                    replayed: false,
                    event_seq: 6,
                    ..Default::default()
                })
            },
            async {
                Ok(attos_sdk::BalancesTrackResponse {
                    credited_feature_idx: 1,
                    deducted: "5".to_string(),
                    remaining_after: "85.000".to_string(),
                    replayed: false,
                    event_seq: 6,
                    ..Default::default()
                })
            },
        )
        .await
        .expect("shadow track");

    parity.flush().await;
    let raw = std::fs::read_to_string(&trace_path).expect("read trace");
    let _ = std::fs::remove_file(&trace_path);

    let records: Vec<ParityTraceRecord> = raw
        .lines()
        .map(|l| serde_json::from_str(l).expect("parse trace line"))
        .collect();
    assert_eq!(records.len(), 2);
    let check_rec = records
        .iter()
        .find(|r| r.kind == ParityKind::Check)
        .expect("check record");
    assert_eq!(check_rec.request_id, "req-fixed");
    assert_eq!(check_rec.candidate.as_ref().unwrap().status_code, Some(503));

    // Saturation with max_in_flight=1 triggers on_drop without polling the dropped candidate future.
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
    let drops = Arc::new(AtomicUsize::new(0));
    let drops_cb = drops.clone();
    let dropped_cand_ran = Arc::new(AtomicBool::new(false));
    let dropped_cand_cb = dropped_cand_ran.clone();

    let sat = ShadowParityClient::new(ShadowParityOptions {
        sink: Arc::new(|_, _| Box::pin(async { Ok(()) })),
        max_in_flight: 1,
        on_error: None,
        on_drop: Some(Arc::new(move |_| {
            drops_cb.fetch_add(1, Ordering::Relaxed);
        })),
        id_factory: None,
    });

    sat.shadow_track(
        BalancesTrackReq {
            customer_id: "s1".to_string(),
            feature_id: "api_calls".to_string(),
            value: "1".to_string(),
            ..Default::default()
        },
        async {
            Ok(attos_sdk::BalancesTrackResponse {
                credited_feature_idx: 1,
                deducted: "1".to_string(),
                remaining_after: "1".to_string(),
                replayed: false,
                event_seq: 1,
                ..Default::default()
            })
        },
        async move {
            let _ = gate_rx.await;
            Ok(attos_sdk::BalancesTrackResponse {
                credited_feature_idx: 1,
                deducted: "1".to_string(),
                remaining_after: "1".to_string(),
                replayed: false,
                event_seq: 1,
                ..Default::default()
            })
        },
    )
    .await
    .expect("first sat");

    sat.shadow_track(
        BalancesTrackReq {
            customer_id: "s2".to_string(),
            feature_id: "api_calls".to_string(),
            value: "1".to_string(),
            ..Default::default()
        },
        async {
            Ok(attos_sdk::BalancesTrackResponse {
                credited_feature_idx: 1,
                deducted: "1".to_string(),
                remaining_after: "0".to_string(),
                replayed: false,
                event_seq: 2,
                ..Default::default()
            })
        },
        async move {
            dropped_cand_cb.store(true, Ordering::Release);
            Ok(attos_sdk::BalancesTrackResponse {
                credited_feature_idx: 1,
                deducted: "1".to_string(),
                remaining_after: "0".to_string(),
                replayed: false,
                event_seq: 2,
                ..Default::default()
            })
        },
    )
    .await
    .expect("second sat");

    let _ = gate_tx.send(());
    sat.flush().await;
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    assert!(!dropped_cand_ran.load(Ordering::Acquire));
}

#[tokio::test]
async fn leased_track_zero_seq_does_not_advance_min_seq() {
    let (base_url, calls) = start_mock_http_server().await;

    let client = AttosClient::new(AttosClientOptions {
        base_url,
        api_key: Some("sk_live_test".to_string()),
        timeout: None,
        http_client: None,
        now_ms: None,
        ws_connector: None,
        ws_rpc: None,
        cache: ClientCacheOptions {
            enabled: Some(false),
            ..Default::default()
        },
    });

    let leased_res = client
        .track(
            &BalancesTrackReq {
                customer_id: "c_lease".to_string(),
                feature_id: "api_calls".to_string(),
                value: "5".to_string(),
                consistency: Some("leased".to_string()),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("leased track");
    assert_eq!(leased_res.event_seq, 0);
    assert_eq!(leased_res.lease_pending, Some(true));
    assert_eq!(client.cache.required_min_seq("c_lease", None), 0);

    client
        .check(
            &BalancesCheckReq {
                customer_id: "c_lease".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("check after leased track");

    {
        let recorded = calls.lock().expect("calls");
        assert!(recorded[1]
            .body
            .as_ref()
            .and_then(|v| v.get("min_seq"))
            .is_none());
    }

    let raft_res = client
        .track(
            &BalancesTrackReq {
                customer_id: "c_lease".to_string(),
                feature_id: "api_calls".to_string(),
                value: "5".to_string(),
                consistency: Some("strong".to_string()),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("sequenced track");
    assert_eq!(raft_res.event_seq, 42);
    assert_eq!(client.cache.required_min_seq("c_lease", None), 42);

    client
        .check(
            &BalancesCheckReq {
                customer_id: "c_lease".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("check after sequenced track");

    let recorded = calls.lock().expect("calls");
    assert_eq!(
        recorded[3]
            .body
            .as_ref()
            .and_then(|v| v.get("min_seq"))
            .and_then(|v| v.as_u64()),
        Some(42)
    );
    assert_eq!(
        recorded[3]
            .body
            .as_ref()
            .and_then(|v| v.get("consistency"))
            .and_then(|v| v.as_str()),
        Some("eventual")
    );
}

#[tokio::test]
async fn ws_rpc_multiplexing_concurrency_drop_cleanup_and_disconnect_safety() {
    let (base_url, calls) = start_mock_http_server().await;
    let (ws_conn, sockets) = fake_connector();

    let client = Arc::new(AttosClient::new(AttosClientOptions {
        base_url: base_url.clone(),
        api_key: Some("sk_live_ws_rpc".to_string()),
        timeout: Some(Duration::from_millis(250)),
        http_client: None,
        now_ms: None,
        ws_connector: Some(ws_conn),
        ws_rpc: None,
        cache: ClientCacheOptions {
            eager_connect: true,
            reconnect_base_ms: 20,
            reconnect_max_ms: 50,
            ..Default::default()
        },
    }));

    wait_until(|| sockets.lock().expect("sockets").len() == 1).await;
    let ws = sockets.lock().expect("sockets")[0].clone();
    ws.emit(&StreamServerFrame::Hello(StreamHelloFrame {
        protocol_version: 1,
        org_idx: 1,
        env: "live".to_string(),
        recording_id: Some(7),
        event_seq: 10,
        max_watched_customers: 10_000,
        rpc_enabled: Some(true),
        max_in_flight_requests: Some(2),
    }));
    wait_until(|| client.is_ws_rpc_ready()).await;

    // 1. Pipelined concurrent requests + max_in_flight_requests=2 HTTP overflow.
    let c1 = client.clone();
    let h1 = tokio::spawn(async move {
        c1.check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "5".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
    });
    let c2 = client.clone();
    let h2 = tokio::spawn(async move {
        c2.track(
            &BalancesTrackReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                value: "3".to_string(),
                ..Default::default()
            },
            Some(&RequestOptions {
                api_key: None,
                idempotency_key: Some("rs-idem-1".to_string()),
            }),
        )
        .await
    });

    let mut req_frames = Vec::new();
    wait_until(|| {
        let mut rx = ws.outbound_rx.try_lock().ok();
        if let Some(ref mut rx) = rx {
            while let Ok(txt) = rx.try_recv() {
                let v: serde_json::Value = serde_json::from_str(&txt).unwrap();
                if v["type"] == "request" {
                    req_frames.push(v);
                }
            }
        }
        req_frames.len() == 2
    })
    .await;

    // 3rd request overflows max_in_flight_requests=2 and goes directly to HTTP.
    let overflow = client
        .check(
            &BalancesCheckReq {
                customer_id: "c2".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("overflow check");
    assert!(overflow.allowed);
    assert_eq!(calls.lock().expect("calls").len(), 1);

    let track_req = req_frames
        .iter()
        .find(|f| f["path"] == "/v1/balances.track")
        .expect("track req");
    let check_req = req_frames
        .iter()
        .find(|f| f["path"] == "/v1/balances.check")
        .expect("check req");
    assert_eq!(track_req["idempotency_key"], "rs-idem-1");

    ws.emit(
        &serde_json::from_value(serde_json::json!({
            "type": "response",
            "id": track_req["id"],
            "status": 200,
            "body": {
                "credited_feature_idx": 1,
                "deducted": "3",
                "remaining_after": "97",
                "replayed": false,
                "event_seq": 14
            }
        }))
        .unwrap(),
    );
    ws.emit(
        &serde_json::from_value(serde_json::json!({
            "type": "response",
            "id": check_req["id"],
            "status": 200,
            "body": {
                "allowed": true,
                "unlimited": false,
                "granted": "100",
                "usage": "0",
                "remaining": "100",
                "credit_system_idx": 0,
                "replayed": false,
                "event_seq": 10,
                "served_by": "replica"
            }
        }))
        .unwrap(),
    );

    let check_res = h1.await.unwrap().expect("ws check");
    let track_res = h2.await.unwrap().expect("ws track");
    assert!(check_res.allowed);
    assert_eq!(track_res.remaining_after, "97");
    assert_eq!(client.cache.required_min_seq("c1", None), 14);
    assert_eq!(calls.lock().expect("calls").len(), 1);

    // 2. command_rejected decoding over WS RPC.
    let c_rej = client.clone();
    let h_rej = tokio::spawn(async move {
        c_rej
            .track(
                &BalancesTrackReq {
                    customer_id: "c1".to_string(),
                    feature_id: "api_calls".to_string(),
                    value: "999".to_string(),
                    ..Default::default()
                },
                None,
            )
            .await
    });
    let rej_sent = {
        let mut out = Vec::new();
        wait_until(|| {
            if let Ok(mut rx) = ws.outbound_rx.try_lock() {
                while let Ok(txt) = rx.try_recv() {
                    let v: serde_json::Value = serde_json::from_str(&txt).unwrap();
                    if v["type"] == "request" {
                        out.push(v);
                    }
                }
            }
            !out.is_empty()
        })
        .await;
        out.pop().unwrap()
    };
    ws.emit(
        &serde_json::from_value(serde_json::json!({
            "type": "response",
            "id": rej_sent["id"],
            "status": 402,
            "body": {"error": "command_rejected", "reason_code": 3003, "detail_code": 9}
        }))
        .unwrap(),
    );
    let rej_err = h_rej.await.unwrap().unwrap_err();
    match rej_err {
        AttosError::Api {
            status,
            code,
            reason_code,
            detail_code,
            ..
        } => {
            assert_eq!(status, 402);
            assert_eq!(code, "command_rejected");
            assert_eq!(reason_code, Some(3003));
            assert_eq!(detail_code, Some(9));
        }
        other => panic!("unexpected err: {other:?}"),
    }

    // 3. 429 ws_in_flight_limit triggers HTTP fallback.
    let c_lim = client.clone();
    let h_lim = tokio::spawn(async move {
        c_lim
            .check(
                &BalancesCheckReq {
                    customer_id: "c1".to_string(),
                    feature_id: "api_calls".to_string(),
                    required: "1".to_string(),
                    ..Default::default()
                },
                None,
            )
            .await
    });
    let lim_sent = {
        let mut out = Vec::new();
        wait_until(|| {
            if let Ok(mut rx) = ws.outbound_rx.try_lock() {
                while let Ok(txt) = rx.try_recv() {
                    let v: serde_json::Value = serde_json::from_str(&txt).unwrap();
                    if v["type"] == "request" {
                        out.push(v);
                    }
                }
            }
            !out.is_empty()
        })
        .await;
        out.pop().unwrap()
    };
    ws.emit(
        &serde_json::from_value(serde_json::json!({
            "type": "response",
            "id": lim_sent["id"],
            "status": 429,
            "body": {"error": "ws_in_flight_limit", "message": "busy"}
        }))
        .unwrap(),
    );
    let lim_res = h_lim.await.unwrap().expect("ws_in_flight_limit fallback");
    assert!(lim_res.allowed);
    assert_eq!(calls.lock().expect("calls").len(), 2);

    // 4. Oversized frame falls back to HTTP.
    let mut big_props = BTreeMap::new();
    big_props.insert("big".to_string(), "x".repeat(260 * 1024));
    client
        .check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                properties: Some(big_props),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("oversized fallback");
    assert_eq!(calls.lock().expect("calls").len(), 3);

    // 5. Future drop / timeout cancellation cleans up pending entry so max_in_flight=2 stays free.
    {
        let timed_out = client
            .check(
                &BalancesCheckReq {
                    customer_id: "c1".to_string(),
                    feature_id: "api_calls".to_string(),
                    required: "1".to_string(),
                    ..Default::default()
                },
                None,
            )
            .await;
        assert!(matches!(timed_out, Err(AttosError::WebSocket(_))));
        let _ = ws.drain_sent().await;
    }

    // 6. replica_unavailable disables cache but keeps WS RPC active.
    ws.emit(
        &serde_json::from_value(serde_json::json!({
            "type": "resync_required",
            "reason": "replica_unavailable",
            "recording_id": 7,
            "event_seq": 14
        }))
        .unwrap(),
    );
    wait_until(|| !client.cache.is_connected()).await;
    assert!(client.is_ws_rpc_ready());

    // 7. Mid-flight disconnect safety: read + keyed retry; un-keyed fails closed.
    let c_rd = client.clone();
    let h_rd = tokio::spawn(async move {
        c_rd.check(
            &BalancesCheckReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                required: "1".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
    });
    let c_kd = client.clone();
    let h_kd = tokio::spawn(async move {
        c_kd.track(
            &BalancesTrackReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                value: "1".to_string(),
                ..Default::default()
            },
            Some(&RequestOptions {
                api_key: None,
                idempotency_key: Some("rs-safe-retry".to_string()),
            }),
        )
        .await
    });

    let mut disc_reqs = 0;
    wait_until(|| {
        if let Ok(mut rx) = ws.outbound_rx.try_lock() {
            while let Ok(txt) = rx.try_recv() {
                let v: serde_json::Value = serde_json::from_str(&txt).unwrap();
                if v["type"] == "request" {
                    disc_reqs += 1;
                }
            }
        }
        disc_reqs == 2
    })
    .await;
    let _ = ws.inbound_tx.send(None);
    let rd_res = h_rd.await.unwrap().expect("read disconnect retry");
    let kd_res = h_kd.await.unwrap().expect("keyed disconnect retry");
    assert!(rd_res.allowed);
    assert_eq!(kd_res.event_seq, 12);
    assert_eq!(calls.lock().expect("calls").len(), 5);

    wait_until(|| sockets.lock().expect("sockets").len() >= 2).await;
    let ws2 = sockets.lock().expect("sockets")[1].clone();
    ws2.emit(&StreamServerFrame::Hello(StreamHelloFrame {
        protocol_version: 1,
        org_idx: 1,
        env: "live".to_string(),
        recording_id: Some(7),
        event_seq: 15,
        max_watched_customers: 10_000,
        rpc_enabled: Some(true),
        max_in_flight_requests: None,
    }));
    wait_until(|| client.is_ws_rpc_ready()).await;

    let c_uk = client.clone();
    let h_uk = tokio::spawn(async move {
        c_uk.track(
            &BalancesTrackReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                value: "2".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
    });
    wait_until(|| {
        if let Ok(mut rx) = ws2.outbound_rx.try_lock() {
            while let Ok(txt) = rx.try_recv() {
                let v: serde_json::Value = serde_json::from_str(&txt).unwrap();
                if v["type"] == "request" {
                    return true;
                }
            }
        }
        false
    })
    .await;
    let _ = ws2.inbound_tx.send(None);
    let uk_err = h_uk.await.unwrap().unwrap_err();
    assert!(matches!(uk_err, AttosError::WebSocket(_)));
    assert_eq!(calls.lock().expect("calls").len(), 5);

    // 8. Explicit per-call api_key override always uses HTTP.
    wait_until(|| sockets.lock().expect("sockets").len() >= 3).await;
    let ws3 = sockets.lock().expect("sockets")[2].clone();
    ws3.emit(&StreamServerFrame::Hello(StreamHelloFrame {
        protocol_version: 1,
        org_idx: 1,
        env: "live".to_string(),
        recording_id: Some(7),
        event_seq: 15,
        max_watched_customers: 10_000,
        rpc_enabled: Some(true),
        max_in_flight_requests: None,
    }));
    wait_until(|| client.is_ws_rpc_ready()).await;
    client
        .track(
            &BalancesTrackReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                value: "1".to_string(),
                ..Default::default()
            },
            Some(&RequestOptions {
                api_key: Some("sk_override".to_string()),
                idempotency_key: None,
            }),
        )
        .await
        .expect("override key http track");
    assert_eq!(calls.lock().expect("calls").len(), 6);
    assert_eq!(
        calls.lock().expect("calls").last().unwrap().headers.get("authorization").map(String::as_str),
        Some("Bearer sk_override")
    );
    client.close();

    // 9. ws_rpc: Some(false) opt-out vs cache.enabled: Some(false), ws_rpc: Some(true) opt-in.
    let (oo_conn, oo_sockets) = fake_connector();
    let opt_out = AttosClient::new(AttosClientOptions {
        base_url: base_url.clone(),
        api_key: Some("sk_opt_out".to_string()),
        timeout: None,
        http_client: None,
        now_ms: None,
        ws_connector: Some(oo_conn),
        ws_rpc: Some(false),
        cache: ClientCacheOptions {
            eager_connect: true,
            ..Default::default()
        },
    });
    wait_until(|| oo_sockets.lock().expect("sockets").len() == 1).await;
    oo_sockets.lock().expect("sockets")[0].emit(&StreamServerFrame::Hello(StreamHelloFrame {
        protocol_version: 1,
        org_idx: 1,
        env: "live".to_string(),
        recording_id: Some(7),
        event_seq: 1,
        max_watched_customers: 10_000,
        rpc_enabled: Some(true),
        max_in_flight_requests: None,
    }));
    wait_until(|| opt_out.cache.is_connected()).await;
    assert!(!opt_out.is_ws_rpc_ready());
    let before_oo = calls.lock().expect("calls").len();
    opt_out
        .track(
            &BalancesTrackReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                value: "1".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("opt-out http track");
    assert_eq!(calls.lock().expect("calls").len(), before_oo + 1);
    opt_out.close();

    // 10. Real RFC 6455 loopback WS RPC with tokio-tungstenite.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws rpc");
    let addr = listener.local_addr().expect("ws addr");
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let ws_stream = tokio_tungstenite::accept_async(stream)
                .await
                .expect("accept ws rpc");
            let (mut write, mut read) = futures_util::StreamExt::split(ws_stream);
            let _ = write
                .send(Message::Text(
                    r#"{"type":"hello","protocol_version":1,"org_idx":1,"env":"sandbox","recording_id":1,"event_seq":1,"max_watched_customers":10000,"rpc_enabled":true,"max_in_flight_requests":64}"#
                        .to_string(),
                ))
                .await;
            while let Some(Ok(msg)) = futures_util::StreamExt::next(&mut read).await {
                if let Message::Text(txt) = msg {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                        if v["type"] == "request" {
                            let reply = serde_json::json!({
                                "type": "response",
                                "id": v["id"],
                                "status": 200,
                                "body": {
                                    "credited_feature_idx": 1,
                                    "deducted": "4",
                                    "remaining_after": "96",
                                    "replayed": false,
                                    "event_seq": 77
                                }
                            });
                            let _ = write.send(Message::Text(reply.to_string())).await;
                        }
                    }
                }
            }
        }
    });

    let real_client = AttosClient::new(AttosClientOptions {
        base_url: format!("http://{addr}"),
        api_key: Some("sk_test_rs_loop_rpc".to_string()),
        timeout: None,
        http_client: None,
        now_ms: None,
        ws_connector: None,
        ws_rpc: Some(true),
        cache: ClientCacheOptions {
            enabled: Some(false),
            eager_connect: true,
            reconnect_base_ms: 25,
            reconnect_max_ms: 100,
            ..Default::default()
        },
    });
    wait_until(|| real_client.is_ws_rpc_ready()).await;
    let res = real_client
        .track(
            &BalancesTrackReq {
                customer_id: "c_loop".to_string(),
                feature_id: "api_calls".to_string(),
                value: "4".to_string(),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("real loopback ws rpc");
    assert_eq!(res.deducted, "4");
    assert_eq!(res.event_seq, 77);
    assert!(real_client.cache.watched_ids().is_empty());
    real_client.close();
}

#[tokio::test]
async fn outcome_middleware_and_analytics_methods_work_end_to_end() {
    use attos_sdk::{
        AnalyticsBacktestReq, AnalyticsMarginReq, AnalyticsRateUpsertItem,
        AnalyticsRatesListReq, AnalyticsRatesUpsertReq, AnalyticsRunwayReq,
        BalancesTrackTokensReq, OutcomeError, OutcomeOptions, OutcomeWorkResult,
    };

    let (base_url, calls) = start_mock_http_server().await;
    let client = AttosClient::new(AttosClientOptions {
        base_url,
        api_key: Some("sk_test_rs_outcome".to_string()),
        timeout: None,
        http_client: None,
        now_ms: None,
        ws_connector: None,
        ws_rpc: None,
        cache: ClientCacheOptions {
            enabled: Some(false),
            ..Default::default()
        },
    });

    let mut opts = OutcomeOptions::new("c1", "ai_credits", "lk_rs_1", "10");
    opts.precheck = true;
    let receipt = client
        .with_reservation(&opts, |ctx| async move {
            ctx.track_tokens(
                BalancesTrackTokensReq {
                    model_id: "gpt-4o".to_string(),
                    input_tokens: Some(100),
                    ..Default::default()
                },
                None,
            )
            .await
            .map_err(|e| e.to_string())?;
            Ok::<_, String>("resolved")
        })
        .await
        .expect("with_reservation");
    assert_eq!(receipt.value, "resolved");
    assert_eq!(receipt.token_usages.len(), 1);

    {
        let c = calls.lock().unwrap();
        let recorded: Vec<(&str, Option<&str>)> = c
            .iter()
            .map(|r| (r.path.as_str(), r.headers.get("idempotency-key").map(String::as_str)))
            .collect();
        assert_eq!(
            recorded,
            vec![
                ("/v1/balances.check", None),
                ("/v1/balances.reserve", Some("outcome:lk_rs_1:reserve")),
                ("/v1/balances.track_tokens", Some("outcome:lk_rs_1:tokens:1")),
                ("/v1/balances.finalize", Some("outcome:lk_rs_1:finalize")),
            ]
        );
        assert_eq!(c[3].body.as_ref().unwrap()["action"], "confirm");
    }

    // Override value and non-billable release via run_outcome.
    let before_ov = calls.lock().unwrap().len();
    let opts_ov = OutcomeOptions::new("c1", "ai_credits", "lk_rs_ov", "10");
    let ov_receipt = client
        .run_outcome(&opts_ov, |_ctx| async move {
            let mut r = OutcomeWorkResult::confirm("custom");
            r.override_value = Some("4".to_string());
            Ok::<_, String>(r)
        })
        .await
        .expect("override run_outcome");
    assert_eq!(ov_receipt.finalization.confirmed_grant, "4");

    let opts_rel = OutcomeOptions::new("c1", "ai_credits", "lk_rs_rel", "10");
    let rel_receipt = client
        .run_outcome(&opts_rel, |_ctx| async move {
            Ok::<_, String>(OutcomeWorkResult::release("escalated"))
        })
        .await
        .expect("non-billable release");
    assert_eq!(rel_receipt.value, "escalated");
    assert_eq!(rel_receipt.finalization.reason, "released");
    assert!(calls.lock().unwrap().len() >= before_ov + 4);

    // Work error triggers best-effort release finalize.
    let before_err = calls.lock().unwrap().len();
    let err = client
        .run_outcome(&opts, |_| async move {
            Err::<OutcomeWorkResult<()>, _>("boom")
        })
        .await
        .expect_err("expected work error");
    assert!(matches!(err, OutcomeError::Work("boom")));
    {
        let c = calls.lock().unwrap();
        let fin = c.iter().skip(before_err).last().expect("finalize on err");
        assert_eq!(fin.path, "/v1/balances.finalize");
        assert_eq!(fin.body.as_ref().unwrap()["action"], "release");
    }

    // Precheck denial fails with OutcomeError::Denied without calling reserve.
    let before_denied = calls.lock().unwrap().len();
    let mut denied_opts = OutcomeOptions::new("denied", "ai_credits", "lk_rs_denied", "10");
    denied_opts.precheck = true;
    let denied_err = client
        .with_reservation(&denied_opts, |_ctx| async move { Ok::<_, String>("unreachable") })
        .await
        .expect_err("expected precheck denial");
    assert!(matches!(denied_err, OutcomeError::Denied(_)));
    assert_eq!(calls.lock().unwrap().len(), before_denied + 1);

    // Verify analytics and credit client methods serialize and call expected routes cleanly
    // (mock server returns 404/default for unknown paths, so assert request path recording).
    let before = calls.lock().unwrap().len();
    let _ = client
        .upsert_analytics_rates(&AnalyticsRatesUpsertReq {
            rates: vec![AnalyticsRateUpsertItem {
                kind: "provider_cost".to_string(),
                feature_id: "tokens".to_string(),
                unit_amount: "0.5".to_string(),
                ..Default::default()
            }],
        })
        .await;
    let _ = client
        .list_analytics_rates(&AnalyticsRatesListReq::default())
        .await;
    let _ = client
        .query_margin(&AnalyticsMarginReq {
            from_ms: 1,
            to_ms: 2,
            ..Default::default()
        })
        .await;
    let _ = client.query_runway(&AnalyticsRunwayReq::default()).await;
    let _ = client
        .run_backtest(&AnalyticsBacktestReq {
            candidates: Vec::new(),
            ..Default::default()
        })
        .await;
    let _ = client
        .preview_change_plan(&BillingPreviewChangePlanReq {
            customer_id: "c1".to_string(),
            sub_idx: 1,
            plan_id: "pro".to_string(),
            ..Default::default()
        })
        .await;
    let _ = client
        .settle_invoice(
            &InvoicesSettleReq {
                customer_id: "c1".to_string(),
                invoice_id: Some(42),
                settlement_rail: Some("ach".to_string()),
                settlement_reference: Some("ACH-123".to_string()),
                ..Default::default()
            },
            None,
        )
        .await;
    let _ = client.get_trust_tiers().await;
    let _ = client
        .set_trust_tiers(&BillingTrustTiersSetReq {
            enabled: true,
            ..Default::default()
        })
        .await;
    let _ = client
        .receivables(&AnalyticsReceivablesReq { limit: Some(10) })
        .await;
    let _ = client.list_settlement_providers().await;
    let _ = client
        .connect_settlement_provider(&OrgSettlementConnectRequest {
            provider: "showback".to_string(),
            config: std::collections::BTreeMap::from([(
                "auto_settle_showback".to_string(),
                serde_json::json!(true),
            )]),
            ..Default::default()
        })
        .await;
    let _ = client
        .disconnect_settlement_provider(&OrgSettlementDisconnectRequest {
            provider: "showback".to_string(),
        })
        .await;
    let _ = client
        .set_settlement_settings(&OrgSettlementSettingsSetRequest {
            default_provider: Some("stripe".to_string()),
            ..Default::default()
        })
        .await;
    let _ = client
        .set_customer_billing_profile(&CustomerBillingProfileSetRequest {
            customer_id: "c1".to_string(),
            settlement_provider: Some("invoice_bank".to_string()),
            ..Default::default()
        })
        .await;
    let _ = client
        .export_erp_journal(&AnalyticsErpJournalRequest {
            from_ms: 0,
            to_ms: 1000,
            ..Default::default()
        })
        .await;
    let _ = client.get_routing_policy().await;
    let _ = client
        .set_routing_policy(&OrgRoutingSetRequest {
            policy: OrgRoutingPolicy {
                enabled: true,
                shadow_mode: None,
                shadow_providers: None,
                objective: "max_net_revenue".to_string(),
                failover_enabled: true,
                max_failover_attempts: 2,
                default_auth_rate_bps: 9600,
                auth_rate_prior_weight: 20,
                rules: vec![],
                fee_schedules: vec![],
                fallback_order: vec!["stripe".into(), "whop".into(), "adyen".into(), "invoice_bank".into()],
                updated_at_ms: None,
            },
        })
        .await;
    let _ = client
        .simulate_routing(&OrgRoutingSimulateRequest {
            amount: "50".to_string(),
            currency: Some("USD".to_string()),
            rail: Some("card".to_string()),
            ..Default::default()
        })
        .await;
    let _ = client
        .routing_savings(&AnalyticsRoutingSavingsRequest {
            limit: Some(10),
            ..Default::default()
        })
        .await;
    let _ = client
        .create_checkout_session(
            &BillingCheckoutSessionReq {
                customer_id: "c1".to_string(),
                mode: "subscription".to_string(),
                success_url: "https://app.example.com/ok".to_string(),
                cancel_url: "https://app.example.com/cancel".to_string(),
                ..Default::default()
            },
            None,
        )
        .await;
    let _ = client
        .create_portal_session(
            &BillingPortalSessionReq {
                customer_id: "c1".to_string(),
                return_url: "https://app.example.com/billing".to_string(),
            },
            None,
        )
        .await;
    let _ = client
        .create_customer_session_token(&CustomersSessionTokenReq {
            customer_id: "c1".to_string(),
            ..Default::default()
        })
        .await;
    let _ = client.list_webhooks().await;
    let _ = client
        .create_webhook(&OrgWebhookCreateReq {
            url: "https://example.com/hook".to_string(),
            events: vec!["invoice.settled".to_string()],
            ..Default::default()
        })
        .await;
    let _ = client
        .delete_webhook(&OrgWebhookDeleteReq {
            webhook_id: "whk_1".to_string(),
        })
        .await;
    let _ = client
        .list_webhook_deliveries(&OrgWebhookDeliveriesReq::default())
        .await;
    let _ = client
        .create_adjustment(
            &BillingAdjustmentCreateReq {
                customer_id: "c1".to_string(),
                feature_id: "ai_credits".to_string(),
                kind: "credit_memo".to_string(),
                amount: "10".to_string(),
                reason: "SLA credit".to_string(),
                ..Default::default()
            },
            None,
        )
        .await;
    let _ = client
        .list_adjustments(&BillingAdjustmentListReq::default())
        .await;

    let analytics_paths: Vec<String> = calls
        .lock()
        .unwrap()
        .iter()
        .skip(before)
        .map(|c| c.path.clone())
        .collect();
    assert_eq!(
        analytics_paths,
        vec![
            "/v1/analytics.rates.upsert",
            "/v1/analytics.rates.list",
            "/v1/analytics.margin",
            "/v1/analytics.runway",
            "/v1/analytics.backtest",
            "/v1/billing.preview_change_plan",
            "/v1/invoices.settle",
            "/v1/billing.trust_tiers.get",
            "/v1/billing.trust_tiers.set",
            "/v1/analytics.receivables",
            "/v1/org.settlement.list",
            "/v1/org.settlement.connect",
            "/v1/org.settlement.disconnect",
            "/v1/org.settlement.settings.set",
            "/v1/customers.billing_profile.set",
            "/v1/analytics.erp_journal",
            "/v1/org.routing.get",
            "/v1/org.routing.set",
            "/v1/org.routing.simulate",
            "/v1/analytics.routing_savings",
            "/v1/billing.checkout_session",
            "/v1/billing.portal_session",
            "/v1/customers.session_token",
            "/v1/org.webhooks.list",
            "/v1/org.webhooks.create",
            "/v1/org.webhooks.delete",
            "/v1/org.webhooks.deliveries",
            "/v1/billing.adjustments.create",
            "/v1/billing.adjustments.list",
        ]
    );
}
