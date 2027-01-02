use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use attos_sdk::{
    BalancesCheckReq, BalancesCheckResponse, BalancesTrackReq, BalancesTrackResponse,
    MigrationPhase, MigrationShadowBridge, MigrationShadowBridgeOptions, ParityTraceRecord,
    ShadowParityOptions,
};
use tokio::sync::Mutex;

#[tokio::test]
async fn migration_shadow_bridge_switches_phases_cleanly() {
    let records: Arc<Mutex<Vec<ParityTraceRecord>>> = Arc::new(Mutex::new(Vec::new()));
    let records_sink = records.clone();
    let bridge = MigrationShadowBridge::new(MigrationShadowBridgeOptions {
        parity: ShadowParityOptions {
            sink: Arc::new(move |_line, rec| {
                let records_sink = records_sink.clone();
                Box::pin(async move {
                    records_sink.lock().await.push(rec);
                    Ok(())
                })
            }),
            max_in_flight: 16,
            on_error: None,
            on_drop: None,
            id_factory: Some(Arc::new(|| "req-1".to_string())),
        },
        phase: MigrationPhase::Shadow,
        shadow_legacy_on_cutover: false,
    });

    let req = BalancesCheckReq {
        customer_id: "c1".to_string(),
        feature_id: "api_calls".to_string(),
        required: "1".to_string(),
        ..Default::default()
    };
    let legacy_res = BalancesCheckResponse {
        allowed: true,
        unlimited: false,
        granted: "100".to_string(),
        usage: "10".to_string(),
        remaining: "90".to_string(),
        event_seq: 1,
        ..Default::default()
    };
    let attos_res = BalancesCheckResponse {
        allowed: true,
        unlimited: false,
        granted: "100".to_string(),
        usage: "12".to_string(),
        remaining: "88".to_string(),
        event_seq: 2,
        ..Default::default()
    };

    assert_eq!(bridge.phase(), MigrationPhase::Shadow);
    let got = bridge
        .check(req.clone(), {
            let l = legacy_res.clone();
            async move { Ok(l) }
        }, {
            let a = attos_res.clone();
            async move { Ok(a) }
        })
        .await
        .unwrap();
    bridge.flush().await;
    assert_eq!(got.remaining, "90");

    let legacy_calls = Arc::new(AtomicUsize::new(0));
    bridge.set_phase(MigrationPhase::Cutover);
    let cutover = bridge
        .check(req, {
            let calls = legacy_calls.clone();
            let l = legacy_res.clone();
            async move {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(l)
            }
        }, {
            let a = attos_res.clone();
            async move { Ok(a) }
        })
        .await
        .unwrap();
    assert_eq!(cutover.remaining, "88");
    assert_eq!(legacy_calls.load(Ordering::Relaxed), 0);

    let rb_records = records.clone();
    let rb = MigrationShadowBridge::new(MigrationShadowBridgeOptions {
        parity: ShadowParityOptions {
            sink: Arc::new(move |_line, rec| {
                let rb_records = rb_records.clone();
                Box::pin(async move {
                    rb_records.lock().await.push(rec);
                    Ok(())
                })
            }),
            max_in_flight: 16,
            on_error: None,
            on_drop: None,
            id_factory: Some(Arc::new(|| "req-2".to_string())),
        },
        phase: MigrationPhase::Cutover,
        shadow_legacy_on_cutover: true,
    });
    let track = rb
        .track(
            BalancesTrackReq {
                customer_id: "c1".to_string(),
                feature_id: "api_calls".to_string(),
                value: "1".to_string(),
                ..Default::default()
            },
            async {
                Ok(BalancesTrackResponse {
                    credited_feature_idx: 1,
                    deducted: "1".to_string(),
                    remaining_after: "89".to_string(),
                    event_seq: 3,
                    ..Default::default()
                })
            },
            async {
                Ok(BalancesTrackResponse {
                    credited_feature_idx: 1,
                    deducted: "1".to_string(),
                    remaining_after: "87".to_string(),
                    event_seq: 4,
                    ..Default::default()
                })
            },
        )
        .await
        .unwrap();
    rb.flush().await;
    assert_eq!(track.remaining_after, "87");

    let guard = records.lock().await;
    assert_eq!(guard.len(), 2);
    assert_eq!(guard[0].primary.remaining.as_deref(), Some("90"));
    assert_eq!(guard[0].candidate.as_ref().and_then(|c| c.remaining.as_deref()), Some("88"));
    assert_eq!(guard[1].primary.remaining.as_deref(), Some("87"));
    assert_eq!(guard[1].candidate.as_ref().and_then(|c| c.remaining.as_deref()), Some("89"));
}
