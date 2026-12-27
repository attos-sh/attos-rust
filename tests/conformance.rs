use std::path::Path;

use serde::Deserialize;

use attos_sdk::{
    parse_quanta, BalancesCheckReq, CustomerStreamCache, StreamCacheOptions, StreamServerFrame,
};

#[derive(Deserialize)]
struct QuantaCases {
    valid: Vec<[String; 2]>,
    invalid: Vec<String>,
}

#[derive(Deserialize)]
struct ConformanceScenario {
    name: String,
    max_customers: usize,
    steps: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
struct ConformanceSuite {
    version: u32,
    quanta_cases: QuantaCases,
    scenarios: Vec<ConformanceScenario>,
}

fn load_suite() -> ConformanceSuite {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let local = manifest_dir.join("conformance/stream-cache.json");
    let path = if local.exists() {
        local
    } else {
        manifest_dir.join("../conformance/stream-cache.json")
    };
    let raw = std::fs::read_to_string(path).expect("read conformance/stream-cache.json");
    serde_json::from_str(&raw).expect("parse conformance/stream-cache.json")
}

#[test]
fn conformance_quanta_cases() {
    let suite = load_suite();
    assert_eq!(suite.version, 1);
    for [raw, expected_scaled] in &suite.quanta_cases.valid {
        let expected: i128 = expected_scaled.parse().expect("parse expected i128");
        assert_eq!(parse_quanta(raw), Some(expected), "valid quanta '{raw}'");
    }
    for bad in &suite.quanta_cases.invalid {
        assert_eq!(parse_quanta(bad), None, "invalid quanta '{bad}'");
    }
}

#[test]
fn conformance_scenarios() {
    let suite = load_suite();
    for scenario in suite.scenarios {
        let cache = CustomerStreamCache::new(StreamCacheOptions {
            max_customers: Some(scenario.max_customers),
            max_min_seq_entries: None,
        });

        for (idx, step) in scenario.steps.iter().enumerate() {
            let op = step["op"].as_str().expect("step op");
            let ctx = format!("{} step[{idx}] ({op})", scenario.name);
            match op {
                "frame" => {
                    let frame: StreamServerFrame =
                        serde_json::from_value(step["frame"].clone()).expect("decode frame");
                    cache.apply_server_frame(&frame);
                }
                "watch" => {
                    let ids: Vec<String> =
                        serde_json::from_value(step["customer_ids"].clone()).expect("customer_ids");
                    let (_added, evicted) = cache.watch(&ids);
                    if !step["expect_evicted"].is_null() {
                        let expect: Vec<String> =
                            serde_json::from_value(step["expect_evicted"].clone())
                                .expect("expect_evicted");
                        assert_eq!(evicted, expect, "{ctx}");
                    }
                }
                "watch_range" => {
                    let prefix = step["prefix"].as_str().expect("prefix");
                    let count = step["count"].as_u64().expect("count");
                    let ids: Vec<String> = (0..count).map(|i| format!("{prefix}{i}")).collect();
                    cache.watch(&ids);
                }
                "mutation" => {
                    let cid = step["customer_id"].as_str().expect("customer_id");
                    let seq = step["event_seq"].as_u64().expect("event_seq");
                    cache.note_mutation_seq(cid, seq);
                }
                "check" => {
                    let req: BalancesCheckReq =
                        serde_json::from_value(step["request"].clone()).expect("check request");
                    let now_ms = step["now_ms"].as_i64().expect("now_ms");
                    let idem = step["idempotency_key"].as_str();
                    let got = cache.evaluate_local_check(&req, idem, now_ms);
                    let exp = &step["expect"];
                    if !exp["hit"].as_bool().expect("hit") {
                        assert!(got.is_none(), "{ctx}: expected cache miss");
                    } else {
                        let res = got.unwrap_or_else(|| panic!("{ctx}: expected cache hit"));
                        assert_eq!(res.allowed, exp["allowed"].as_bool().unwrap(), "{ctx}");
                        assert_eq!(res.remaining, exp["remaining"].as_str().unwrap(), "{ctx}");
                        assert_eq!(res.event_seq, exp["event_seq"].as_u64().unwrap(), "{ctx}");
                        assert_eq!(res.served_by.as_deref(), Some("cache"), "{ctx}");
                    }
                }
                "get_cached" => {
                    let cid = step["customer_id"].as_str().expect("customer_id");
                    let now_ms = step["now_ms"].as_i64().expect("now_ms");
                    let expect_hit = step["expect_hit"].as_bool().expect("expect_hit");
                    let hit = cache.get_cached_customer(cid, now_ms, None).is_some();
                    assert_eq!(hit, expect_hit, "{ctx}");
                }
                "expect_watched" => {
                    let expect: Vec<String> =
                        serde_json::from_value(step["customer_ids"].clone()).expect("customer_ids");
                    assert_eq!(cache.watched_ids(), expect, "{ctx}");
                }
                "expect_min_seq" => {
                    let cid = step["customer_id"].as_str().expect("customer_id");
                    let min_seq = step["min_seq"].as_u64().expect("min_seq");
                    assert_eq!(cache.required_min_seq(cid, None), min_seq, "{ctx}");
                }
                "expect_subscribe_chunks" => {
                    let sizes: Vec<usize> =
                        serde_json::from_value(step["sizes"].clone()).expect("sizes");
                    let first = step["first"].as_str().expect("first");
                    let last = step["last"].as_str().expect("last");
                    let chunks = cache.subscribe_chunks(None);
                    let got_sizes: Vec<usize> = chunks.iter().map(|c| c.len()).collect();
                    assert_eq!(got_sizes, sizes, "{ctx}");
                    assert_eq!(chunks.first().and_then(|c| c.first()).map(String::as_str), Some(first), "{ctx}");
                    assert_eq!(chunks.last().and_then(|c| c.last()).map(String::as_str), Some(last), "{ctx}");
                }
                "disconnect" => cache.mark_disconnected(),
                "expect_reconnect_query" => {
                    let query = step["query"].as_str().expect("query");
                    assert_eq!(cache.reconnect_query(), query, "{ctx}");
                }
                other => panic!("{ctx}: unknown op '{other}'"),
            }
        }
    }
}
