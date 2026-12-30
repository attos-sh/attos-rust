#![forbid(unsafe_code)]

pub mod cache;
pub mod client;
pub mod generated;
pub mod http;
pub mod outcome;
pub mod parity;
pub mod quanta;
pub mod stream;

pub use cache::{
    CustomerStreamCache, StreamCacheOptions, DEFAULT_MAX_CACHED_CUSTOMERS,
    MAX_SUBSCRIBE_IDS_PER_FRAME, SERVED_BY_CACHE,
};
pub use client::{
    ClientCacheOptions, AttosClient, AttosClientOptions, ReadFallbackConsistency,
};
pub use generated::*;
pub use http::{HttpTransport, AttosError, RequestOptions};
pub use outcome::{
    run_outcome, OutcomeContext, OutcomeError, OutcomeOptions, OutcomeReceipt, OutcomeWorkResult,
};
pub use parity::{
    format_parity_trace_line, jsonl_file_sink, MigrationPhase, MigrationShadowBridge,
    MigrationShadowBridgeOptions, ParityKind, ParityObservation, ParityRecordSink,
    ParityTraceRecord, ShadowParityClient, ShadowParityOptions,
};
pub use quanta::{parse_quanta, QUANTA_SCALE};
pub use stream::{
    StreamConnection, StreamConnectionOptions, WsConnector, WsRpcOutcome, WsTransport,
    DEFAULT_MAX_IN_FLIGHT_RPCS, MAX_WS_FRAME_BYTES,
};
