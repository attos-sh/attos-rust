# Attos Rust SDK (`attos-sdk`)

Deterministic sub-millisecond credit, entitlement, and usage metering client for [Attos](https://attos.sh) (`#![forbid(unsafe_code)]`, MSRV `1.80`, checked `i128` `10^9` quanta math, WebSocket `CustomerStreamCache`, and fail-closed HTTP fallback).

- Docs & Agent Reference: https://attos.sh · https://docs.attos.sh/sdks/rust/ · https://attos.sh/llms.txt
- Source Mirror: https://github.com/attos-sh/attos-rust

## Install

```toml
[dependencies]
attos-sdk = { version = "0.2.0", features = ["wss"] }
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

## Outcome Holds, Credit Lines & Settlement Rails

- **Atomic reservations & outcomes:** `with_reservation`, `run_outcome` (see [docs.attos.sh/sdks/rust](https://docs.attos.sh/sdks/rust/)).
- **Credit lines, invoicing & receivables:** `preview_change_plan`, `settle_invoice`, `get_trust_tiers`, `set_trust_tiers`, `receivables`.
- **Multi-rail settlement & ERP exports:** `list_settlement_providers`, `connect_settlement_provider`, `disconnect_settlement_provider`, `set_settlement_settings`, `set_customer_billing_profile`, `export_erp_journal`.
