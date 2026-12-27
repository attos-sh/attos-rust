# Attos Rust SDK (`attos-sdk`)

Deterministic sub-millisecond credit, entitlement, and usage metering client for [Attos](https://attos.sh) (`#![forbid(unsafe_code)]`, MSRV `1.80`, checked `i128` `10^9` quanta math, WebSocket `CustomerStreamCache`, and fail-closed HTTP fallback).

- Docs & Agent Reference: https://attos.sh · https://docs.attos.sh/sdks/rust/ · https://attos.sh/llms.txt
- Source Mirror: https://github.com/attos-sh/attos-rust

## Install

```toml
[dependencies]
attos-sdk = { version = "0.1.0", features = ["wss"] }
```

## Quickstart

```rust,no_run
use attos_sdk::{AttosClient, AttosClientOptions, BalancesCheckReq, BalancesTrackReq};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("ATTOS_API_KEY")?;
    let client = AttosClient::new(AttosClientOptions::new("https://api.attos.sh", api_key));

    let access = client.check(&BalancesCheckReq {
        customer_id: "cust_123".into(),
        feature_id: "api_calls".into(),
        required: "1".into(),
        ..Default::default()
    }, None).await?;

    if access.allowed {
        client.track(&BalancesTrackReq {
            customer_id: "cust_123".into(),
            feature_id: "api_calls".into(),
            value: "1".into(),
            ..Default::default()
        }, None).await?;
    }

    client.close();
    Ok(())
}
```
