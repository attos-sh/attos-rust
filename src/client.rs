use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{de::DeserializeOwned, Serialize};

use crate::cache::{CustomerStreamCache, StreamCacheOptions};
use crate::generated::{
    AgentCompleteClaimReq, AgentCompleteClaimResponse, AgentProvisionReq, AgentProvisionResponse,
    AgentStartClaimReq, AgentStartClaimResponse, AnalyticsBacktestReq, AnalyticsBacktestResponse,
    AnalyticsMarginReq, AnalyticsMarginResponse, AnalyticsRatesListReq,
    AnalyticsRatesListResponse, AnalyticsRatesUpsertReq, AnalyticsRatesUpsertResponse,
    AnalyticsErpJournalRequest, AnalyticsErpJournalResponse, AnalyticsReceivablesReq,
    AnalyticsReceivablesResponse, AnalyticsRunwayReq, CustomerBillingProfileResponse,
    CustomerBillingProfileSetRequest, OrgSettlementConnectRequest, OrgSettlementConnectResponse,
    OrgSettlementDisconnectRequest, OrgSettlementDisconnectResponse, OrgSettlementListResponse,
    OrgSettlementSettingsResponse, OrgSettlementSettingsSetRequest,
    OrgRoutingGetResponse, OrgRoutingSetRequest, OrgRoutingSetResponse,
    OrgRoutingSimulateRequest, OrgRoutingSimulateResponse,
    AnalyticsRoutingSavingsRequest, AnalyticsRoutingSavingsResponse,
    ContractsCommitCancelReq, ContractsCommitCancelResponse, ContractsCommitCreateReq,
    ContractsCommitCreateResponse, ContractsCommitListReq, ContractsCommitListResponse,
    CustomerRateCardGetReq, CustomerRateCardGetResponse, CustomerRateCardSetReq,
    CustomerRateCardSetResponse,
    AnalyticsRunwayResponse, BalancesCheckReq, BalancesCheckResponse,
    BalancesCreateReq, BalancesCreateResponse, BalancesFinalizeReq, BalancesFinalizeResponse,
    BalancesReserveReq, BalancesReserveResponse, BalancesTrackReq, BalancesTrackResponse,
    BalancesTrackTokensReq, BillingAdjustmentCreateReq, BillingAdjustmentListReq,
    BillingAdjustmentListResponse, BillingAdjustmentResponse, BillingAttachReq,
    BillingAttachResponse, BillingCheckoutSessionReq, BillingCheckoutSessionResponse,
    BillingControlsSetReq, BillingControlsSetResponse, BillingPortalSessionReq,
    BillingPortalSessionResponse, BillingPreviewAttachResponse, BillingPreviewChangePlanReq,
    BillingPreviewChangePlanResponse, BillingTrustTiersResponse, BillingTrustTiersSetReq,
    CustomerGetOrCreateReq, CustomerGetOrCreateResponse, CustomerGetReq, CustomerGetResponse,
    CustomersSessionTokenReq, CustomersSessionTokenResponse, EntitiesCreateReq,
    EntitiesCreateResponse, EntitiesDeleteResponse, EntitiesKeyReq, EntityGetReq,
    EntityGetResponse, FeaturesCreateReq, FeaturesCreateResponse, HealthzResponse,
    InvoicesSettleReq, InvoicesSettleResponse, LedgerListReq, LedgerListResponse,
    ModelsPricingUpsertReq, ModelsPricingUpsertResponse, OrgWebhookCreateReq,
    OrgWebhookCreateResponse, OrgWebhookDeleteReq, OrgWebhookDeleteResponse,
    OrgWebhookDeliveriesReq, OrgWebhookDeliveriesResponse, OrgWebhooksListResponse, OrgsUpsertReq,
    OrgsUpsertResponse, PlansCreateReq, PlansCreateResponse, StreamCustomerSnapshot, UsageQueryReq,
    UsageQueryResponse,
};
use crate::http::{decode_gateway_response, HttpTransport, AttosError, RequestOptions};
use crate::stream::{
    ErrorCallback, StreamConnection, StreamConnectionOptions, WsConnector, WsRpcOutcome,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReadFallbackConsistency {
    Strong,
    #[default]
    Eventual,
}

#[derive(Clone, Default)]
pub struct ClientCacheOptions {
    pub enabled: Option<bool>,
    pub max_customers: Option<usize>,
    pub max_min_seq_entries: Option<usize>,
    pub eager_connect: bool,
    pub fallback_consistency: ReadFallbackConsistency,
    pub reconnect_base_ms: u64,
    pub reconnect_max_ms: u64,
    pub on_error: Option<ErrorCallback>,
}

#[derive(Clone)]
pub struct AttosClientOptions {
    pub base_url: String,
    pub api_key: Option<String>,
    pub timeout: Option<Duration>,
    pub http_client: Option<reqwest::Client>,
    pub now_ms: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    pub ws_connector: Option<WsConnector>,
    pub ws_rpc: Option<bool>,
    pub cache: ClientCacheOptions,
}

impl AttosClientOptions {
    pub fn new(base_url: impl Into<String>, api_key: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            api_key: Some(api_key.into()),
            timeout: None,
            http_client: None,
            now_ms: None,
            ws_connector: None,
            ws_rpc: None,
            cache: ClientCacheOptions::default(),
        }
    }
}

fn default_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn has_idempotency_key(opts: Option<&RequestOptions>) -> bool {
    opts.and_then(|o| o.idempotency_key.as_deref())
        .is_some_and(|s| !s.trim().is_empty())
}

fn is_ws_in_flight_limit(body: &serde_json::Value) -> bool {
    body.as_object()
        .and_then(|m| m.get("error"))
        .and_then(|v| v.as_str())
        == Some("ws_in_flight_limit")
}

pub struct AttosClient {
    http: HttpTransport,
    now_ms: Arc<dyn Fn() -> i64 + Send + Sync>,
    cache_enabled: bool,
    ws_rpc_enabled: bool,
    fallback_consistency: ReadFallbackConsistency,
    pub cache: Arc<CustomerStreamCache>,
    stream: Option<StreamConnection>,
}

impl AttosClient {
    pub fn new(opts: AttosClientOptions) -> Self {
        let http = HttpTransport::new(
            opts.base_url.clone(),
            opts.api_key.clone(),
            opts.timeout,
            opts.http_client,
        );
        let has_key = opts.api_key.as_deref().is_some_and(|k| !k.is_empty());
        let cache_enabled = opts.cache.enabled.unwrap_or(has_key);
        let ws_rpc_enabled = opts.ws_rpc.unwrap_or(cache_enabled) && has_key;
        let cache = Arc::new(CustomerStreamCache::new(StreamCacheOptions {
            max_customers: opts.cache.max_customers,
            max_min_seq_entries: opts.cache.max_min_seq_entries,
        }));

        let stream = if cache_enabled || ws_rpc_enabled {
            if let Some(api_key) = opts.api_key.filter(|k| !k.is_empty()) {
                let conn = StreamConnection::new(StreamConnectionOptions {
                    base_url: opts.base_url,
                    api_key,
                    cache: cache.clone(),
                    connector: opts.ws_connector,
                    reconnect_base_ms: opts.cache.reconnect_base_ms,
                    reconnect_max_ms: opts.cache.reconnect_max_ms,
                    on_error: opts.cache.on_error,
                });
                if opts.cache.eager_connect {
                    conn.ensure_connected();
                }
                Some(conn)
            } else {
                None
            }
        } else {
            None
        };

        Self {
            http,
            now_ms: opts.now_ms.unwrap_or_else(|| Arc::new(default_now_ms)),
            cache_enabled,
            ws_rpc_enabled,
            fallback_consistency: opts.cache.fallback_consistency,
            cache,
            stream,
        }
    }

    pub fn is_ws_rpc_ready(&self) -> bool {
        self.ws_rpc_enabled
            && self
                .stream
                .as_ref()
                .is_some_and(|stream| stream.is_rpc_ready())
    }

    pub async fn healthz(&self) -> Result<HealthzResponse, AttosError> {
        self.http.get("/healthz", Some(&empty_auth_opts())).await
    }

    pub async fn provision_sandbox(
        &self,
        req: Option<AgentProvisionReq>,
    ) -> Result<AgentProvisionResponse, AttosError> {
        let body = req.unwrap_or_default();
        self.http
            .post("/v1/agent.provision", &body, Some(&empty_auth_opts()))
            .await
    }

    pub async fn start_agent_claim(
        &self,
        req: &AgentStartClaimReq,
    ) -> Result<AgentStartClaimResponse, AttosError> {
        self.http
            .post("/v1/agent.start_claim", req, Some(&empty_auth_opts()))
            .await
    }

    pub async fn complete_agent_claim(
        &self,
        req: &AgentCompleteClaimReq,
    ) -> Result<AgentCompleteClaimResponse, AttosError> {
        self.http
            .post("/v1/agent.complete_claim", req, Some(&empty_auth_opts()))
            .await
    }

    pub async fn upsert_org(
        &self,
        req: &OrgsUpsertReq,
        admin_token: impl Into<String>,
    ) -> Result<OrgsUpsertResponse, AttosError> {
        let opts = RequestOptions {
            api_key: Some(admin_token.into()),
            ..Default::default()
        };
        self.http.post("/v1/orgs.upsert", req, Some(&opts)).await
    }

    pub async fn upsert_model_pricing(
        &self,
        req: &ModelsPricingUpsertReq,
        admin_token: impl Into<String>,
    ) -> Result<ModelsPricingUpsertResponse, AttosError> {
        let opts = RequestOptions {
            api_key: Some(admin_token.into()),
            ..Default::default()
        };
        self.http
            .post("/v1/models.pricing.upsert", req, Some(&opts))
            .await
    }

    pub async fn create_feature(
        &self,
        req: &FeaturesCreateReq,
    ) -> Result<FeaturesCreateResponse, AttosError> {
        self.post_rpc("/v1/features.create", req, None, false).await
    }

    pub async fn create_plan(
        &self,
        req: &PlansCreateReq,
    ) -> Result<PlansCreateResponse, AttosError> {
        self.post_rpc("/v1/plans.create", req, None, false).await
    }

    pub async fn get_or_create_customer(
        &self,
        req: &CustomerGetOrCreateReq,
    ) -> Result<CustomerGetOrCreateResponse, AttosError> {
        self.post_mutation(
            "/v1/customers.get_or_create",
            req,
            &req.id,
            |r: &CustomerGetOrCreateResponse| r.event_seq,
            None,
            false,
        )
        .await
    }

    pub async fn get_customer(
        &self,
        req: &CustomerGetReq,
    ) -> Result<CustomerGetResponse, AttosError> {
        if self.cache_enabled {
            self.watch(std::slice::from_ref(&req.id), req.min_seq);
        }
        let mut payload = req.clone();
        self.apply_read_consistency(
            &req.id,
            &mut payload.consistency,
            &mut payload.min_seq,
            payload.max_wait_ms,
        );
        self.post_rpc("/v1/customers.get", &payload, None, true)
            .await
    }

    pub async fn set_billing_controls(
        &self,
        req: &BillingControlsSetReq,
    ) -> Result<BillingControlsSetResponse, AttosError> {
        self.post_mutation(
            "/v1/customers.billing_controls.set",
            req,
            &req.customer_id,
            |r: &BillingControlsSetResponse| r.event_seq,
            None,
            false,
        )
        .await
    }

    pub async fn create_entity(
        &self,
        req: &EntitiesCreateReq,
    ) -> Result<EntitiesCreateResponse, AttosError> {
        self.post_mutation(
            "/v1/entities.create",
            req,
            &req.customer_id,
            |r: &EntitiesCreateResponse| r.event_seq,
            None,
            false,
        )
        .await
    }

    pub async fn delete_entity(
        &self,
        req: &EntitiesKeyReq,
    ) -> Result<EntitiesDeleteResponse, AttosError> {
        self.post_mutation(
            "/v1/entities.delete",
            req,
            &req.customer_id,
            |r: &EntitiesDeleteResponse| r.event_seq,
            None,
            false,
        )
        .await
    }

    pub async fn get_entity(&self, req: &EntityGetReq) -> Result<EntityGetResponse, AttosError> {
        let mut payload = req.clone();
        self.apply_read_consistency(
            &req.customer_id,
            &mut payload.consistency,
            &mut payload.min_seq,
            payload.max_wait_ms,
        );
        self.post_rpc("/v1/entities.get", &payload, None, true)
            .await
    }

    pub async fn check(
        &self,
        req: &BalancesCheckReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BalancesCheckResponse, AttosError> {
        let idem = opts.and_then(|o| o.idempotency_key.as_deref());
        if self.cache_enabled {
            if let Some(hit) = self
                .cache
                .evaluate_local_check(req, idem, (self.now_ms)())
            {
                return Ok(hit);
            }
            self.watch(std::slice::from_ref(&req.customer_id), req.min_seq);
        }

        let send_event = req.send_event == Some(true);
        let mut payload = req.clone();
        if !send_event {
            self.apply_read_consistency(
                &req.customer_id,
                &mut payload.consistency,
                &mut payload.min_seq,
                payload.max_wait_ms,
            );
        }
        let retry_on_disconnect = !send_event || has_idempotency_key(opts);
        let res: BalancesCheckResponse = self
            .post_rpc("/v1/balances.check", &payload, opts, retry_on_disconnect)
            .await?;
        if send_event && res.event_seq > 0 {
            self.cache.note_mutation_seq(&req.customer_id, res.event_seq);
        }
        Ok(res)
    }

    fn committed_track_seq(r: &BalancesTrackResponse) -> u64 {
        if r.event_seq > 0 && !r.lease_pending.unwrap_or(false) {
            r.event_seq
        } else {
            0
        }
    }

    pub async fn track(
        &self,
        req: &BalancesTrackReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BalancesTrackResponse, AttosError> {
        self.post_mutation(
            "/v1/balances.track",
            req,
            &req.customer_id,
            Self::committed_track_seq,
            opts,
            true,
        )
        .await
    }

    pub async fn track_tokens(
        &self,
        req: &BalancesTrackTokensReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BalancesTrackResponse, AttosError> {
        self.post_mutation(
            "/v1/balances.track_tokens",
            req,
            &req.customer_id,
            Self::committed_track_seq,
            opts,
            true,
        )
        .await
    }

    pub async fn reserve(
        &self,
        req: &BalancesReserveReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BalancesReserveResponse, AttosError> {
        self.post_mutation(
            "/v1/balances.reserve",
            req,
            &req.customer_id,
            |r: &BalancesReserveResponse| r.event_seq,
            opts,
            true,
        )
        .await
    }

    pub async fn finalize(
        &self,
        req: &BalancesFinalizeReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BalancesFinalizeResponse, AttosError> {
        self.post_mutation(
            "/v1/balances.finalize",
            req,
            &req.customer_id,
            |r: &BalancesFinalizeResponse| r.event_seq,
            opts,
            true,
        )
        .await
    }

    pub async fn create_balance(
        &self,
        req: &BalancesCreateReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BalancesCreateResponse, AttosError> {
        self.post_mutation(
            "/v1/balances.create",
            req,
            &req.customer_id,
            |r: &BalancesCreateResponse| r.event_seq,
            opts,
            true,
        )
        .await
    }

    pub async fn attach_billing(
        &self,
        req: &BillingAttachReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BillingAttachResponse, AttosError> {
        self.post_mutation(
            "/v1/billing.attach",
            req,
            &req.customer_id,
            |r: &BillingAttachResponse| r.event_seq,
            opts,
            true,
        )
        .await
    }

    pub async fn preview_attach(
        &self,
        req: &BillingAttachReq,
    ) -> Result<BillingPreviewAttachResponse, AttosError> {
        self.post_rpc("/v1/billing.preview_attach", req, None, true)
            .await
    }

    pub async fn query_usage(
        &self,
        req: &UsageQueryReq,
    ) -> Result<UsageQueryResponse, AttosError> {
        self.post_rpc("/v1/usage.query", req, None, true).await
    }

    pub async fn list_ledger(
        &self,
        req: &LedgerListReq,
    ) -> Result<LedgerListResponse, AttosError> {
        self.post_rpc("/v1/ledger.list", req, None, true).await
    }

    pub async fn upsert_analytics_rates(
        &self,
        req: &AnalyticsRatesUpsertReq,
    ) -> Result<AnalyticsRatesUpsertResponse, AttosError> {
        self.post_rpc("/v1/analytics.rates.upsert", req, None, true)
            .await
    }

    pub async fn list_analytics_rates(
        &self,
        req: &AnalyticsRatesListReq,
    ) -> Result<AnalyticsRatesListResponse, AttosError> {
        self.post_rpc("/v1/analytics.rates.list", req, None, true)
            .await
    }

    pub async fn query_margin(
        &self,
        req: &AnalyticsMarginReq,
    ) -> Result<AnalyticsMarginResponse, AttosError> {
        self.post_rpc("/v1/analytics.margin", req, None, true)
            .await
    }

    pub async fn query_runway(
        &self,
        req: &AnalyticsRunwayReq,
    ) -> Result<AnalyticsRunwayResponse, AttosError> {
        self.post_rpc("/v1/analytics.runway", req, None, true)
            .await
    }

    pub async fn run_backtest(
        &self,
        req: &AnalyticsBacktestReq,
    ) -> Result<AnalyticsBacktestResponse, AttosError> {
        self.post_rpc("/v1/analytics.backtest", req, None, true)
            .await
    }

    pub async fn preview_change_plan(
        &self,
        req: &BillingPreviewChangePlanReq,
    ) -> Result<BillingPreviewChangePlanResponse, AttosError> {
        self.post_rpc("/v1/billing.preview_change_plan", req, None, true)
            .await
    }

    pub async fn create_checkout_session(
        &self,
        req: &BillingCheckoutSessionReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BillingCheckoutSessionResponse, AttosError> {
        self.post_rpc("/v1/billing.checkout_session", req, opts, false)
            .await
    }

    pub async fn create_portal_session(
        &self,
        req: &BillingPortalSessionReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BillingPortalSessionResponse, AttosError> {
        self.post_rpc("/v1/billing.portal_session", req, opts, false)
            .await
    }

    pub async fn settle_invoice(
        &self,
        req: &InvoicesSettleReq,
        opts: Option<&RequestOptions>,
    ) -> Result<InvoicesSettleResponse, AttosError> {
        self.post_mutation(
            "/v1/invoices.settle",
            req,
            &req.customer_id,
            |r: &InvoicesSettleResponse| r.event_seq,
            opts,
            true,
        )
        .await
    }

    pub async fn get_trust_tiers(&self) -> Result<BillingTrustTiersResponse, AttosError> {
        self.post_rpc(
            "/v1/billing.trust_tiers.get",
            &serde_json::json!({}),
            None,
            true,
        )
        .await
    }

    pub async fn set_trust_tiers(
        &self,
        req: &BillingTrustTiersSetReq,
    ) -> Result<BillingTrustTiersResponse, AttosError> {
        self.post_rpc("/v1/billing.trust_tiers.set", req, None, true)
            .await
    }

    pub async fn receivables(
        &self,
        req: &AnalyticsReceivablesReq,
    ) -> Result<AnalyticsReceivablesResponse, AttosError> {
        self.post_rpc("/v1/analytics.receivables", req, None, true)
            .await
    }

    pub async fn list_settlement_providers(
        &self,
    ) -> Result<OrgSettlementListResponse, AttosError> {
        self.post_rpc(
            "/v1/org.settlement.list",
            &serde_json::json!({}),
            None,
            true,
        )
        .await
    }

    pub async fn connect_settlement_provider(
        &self,
        req: &OrgSettlementConnectRequest,
    ) -> Result<OrgSettlementConnectResponse, AttosError> {
        self.post_rpc("/v1/org.settlement.connect", req, None, true)
            .await
    }

    pub async fn disconnect_settlement_provider(
        &self,
        req: &OrgSettlementDisconnectRequest,
    ) -> Result<OrgSettlementDisconnectResponse, AttosError> {
        self.post_rpc("/v1/org.settlement.disconnect", req, None, true)
            .await
    }

    pub async fn set_settlement_settings(
        &self,
        req: &OrgSettlementSettingsSetRequest,
    ) -> Result<OrgSettlementSettingsResponse, AttosError> {
        self.post_rpc("/v1/org.settlement.settings.set", req, None, true)
            .await
    }

    pub async fn set_customer_billing_profile(
        &self,
        req: &CustomerBillingProfileSetRequest,
    ) -> Result<CustomerBillingProfileResponse, AttosError> {
        self.post_rpc("/v1/customers.billing_profile.set", req, None, true)
            .await
    }

    pub async fn export_erp_journal(
        &self,
        req: &AnalyticsErpJournalRequest,
    ) -> Result<AnalyticsErpJournalResponse, AttosError> {
        self.post_rpc("/v1/analytics.erp_journal", req, None, true)
            .await
    }

    pub async fn get_routing_policy(&self) -> Result<OrgRoutingGetResponse, AttosError> {
        self.post_rpc(
            "/v1/org.routing.get",
            &serde_json::json!({}),
            None,
            true,
        )
        .await
    }

    pub async fn set_routing_policy(
        &self,
        req: &OrgRoutingSetRequest,
    ) -> Result<OrgRoutingSetResponse, AttosError> {
        self.post_rpc("/v1/org.routing.set", req, None, true).await
    }

    pub async fn simulate_routing(
        &self,
        req: &OrgRoutingSimulateRequest,
    ) -> Result<OrgRoutingSimulateResponse, AttosError> {
        self.post_rpc("/v1/org.routing.simulate", req, None, true)
            .await
    }

    pub async fn routing_savings(
        &self,
        req: &AnalyticsRoutingSavingsRequest,
    ) -> Result<AnalyticsRoutingSavingsResponse, AttosError> {
        self.post_rpc("/v1/analytics.routing_savings", req, None, true)
            .await
    }

    pub async fn create_commit(
        &self,
        req: &ContractsCommitCreateReq,
        opts: Option<&RequestOptions>,
    ) -> Result<ContractsCommitCreateResponse, AttosError> {
        self.post_mutation(
            "/v1/contracts.commits.create",
            req,
            &req.customer_id,
            |r: &ContractsCommitCreateResponse| r.event_seq,
            opts,
            true,
        )
        .await
    }

    pub async fn cancel_commit(
        &self,
        req: &ContractsCommitCancelReq,
        opts: Option<&RequestOptions>,
    ) -> Result<ContractsCommitCancelResponse, AttosError> {
        self.post_mutation(
            "/v1/contracts.commits.cancel",
            req,
            &req.customer_id,
            |r: &ContractsCommitCancelResponse| r.event_seq,
            opts,
            true,
        )
        .await
    }

    pub async fn list_commits(
        &self,
        req: &ContractsCommitListReq,
    ) -> Result<ContractsCommitListResponse, AttosError> {
        self.post_rpc("/v1/contracts.commits.list", req, None, true)
            .await
    }

    pub async fn set_customer_rate_card(
        &self,
        req: &CustomerRateCardSetReq,
    ) -> Result<CustomerRateCardSetResponse, AttosError> {
        self.post_mutation(
            "/v1/customers.rate_card.set",
            req,
            &req.customer_id,
            |r: &CustomerRateCardSetResponse| r.event_seq,
            None,
            false,
        )
        .await
    }

    pub async fn get_customer_rate_card(
        &self,
        req: &CustomerRateCardGetReq,
    ) -> Result<CustomerRateCardGetResponse, AttosError> {
        self.post_rpc("/v1/customers.rate_card.get", req, None, true)
            .await
    }

    pub async fn create_customer_session_token(
        &self,
        req: &CustomersSessionTokenReq,
    ) -> Result<CustomersSessionTokenResponse, AttosError> {
        self.post_rpc("/v1/customers.session_token", req, None, false)
            .await
    }

    pub async fn list_webhooks(&self) -> Result<OrgWebhooksListResponse, AttosError> {
        self.post_rpc(
            "/v1/org.webhooks.list",
            &serde_json::json!({}),
            None,
            true,
        )
        .await
    }

    pub async fn create_webhook(
        &self,
        req: &OrgWebhookCreateReq,
    ) -> Result<OrgWebhookCreateResponse, AttosError> {
        self.post_rpc("/v1/org.webhooks.create", req, None, false)
            .await
    }

    pub async fn delete_webhook(
        &self,
        req: &OrgWebhookDeleteReq,
    ) -> Result<OrgWebhookDeleteResponse, AttosError> {
        self.post_rpc("/v1/org.webhooks.delete", req, None, true)
            .await
    }

    pub async fn list_webhook_deliveries(
        &self,
        req: &OrgWebhookDeliveriesReq,
    ) -> Result<OrgWebhookDeliveriesResponse, AttosError> {
        self.post_rpc("/v1/org.webhooks.deliveries", req, None, true)
            .await
    }

    pub async fn create_adjustment(
        &self,
        req: &BillingAdjustmentCreateReq,
        opts: Option<&RequestOptions>,
    ) -> Result<BillingAdjustmentResponse, AttosError> {
        self.post_mutation(
            "/v1/billing.adjustments.create",
            req,
            &req.customer_id,
            |r: &BillingAdjustmentResponse| r.event_seq,
            opts,
            true,
        )
        .await
    }

    pub async fn list_adjustments(
        &self,
        req: &BillingAdjustmentListReq,
    ) -> Result<BillingAdjustmentListResponse, AttosError> {
        self.post_rpc("/v1/billing.adjustments.list", req, None, true)
            .await
    }

    pub(crate) fn current_time_ms(&self) -> i64 {
        (self.now_ms)()
    }

    pub async fn run_outcome<'a, T, E, F, Fut>(
        &'a self,
        opts: &'a crate::outcome::OutcomeOptions,
        f: F,
    ) -> Result<crate::outcome::OutcomeReceipt<T>, crate::outcome::OutcomeError<E>>
    where
        F: FnOnce(crate::outcome::OutcomeContext<'a>) -> Fut,
        Fut: std::future::Future<Output = Result<crate::outcome::OutcomeWorkResult<T>, E>>,
    {
        crate::outcome::run_outcome(self, opts, f).await
    }

    pub async fn with_reservation<'a, T, E, F, Fut>(
        &'a self,
        opts: &'a crate::outcome::OutcomeOptions,
        f: F,
    ) -> Result<crate::outcome::OutcomeReceipt<T>, crate::outcome::OutcomeError<E>>
    where
        F: FnOnce(crate::outcome::OutcomeContext<'a>) -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        crate::outcome::run_outcome(self, opts, move |ctx| async move {
            f(ctx).await.map(crate::outcome::OutcomeWorkResult::confirm)
        })
        .await
    }

    pub fn get_cached_customer(
        &self,
        customer_id: &str,
        explicit_min_seq: Option<u64>,
    ) -> Option<StreamCustomerSnapshot> {
        self.cache
            .get_cached_customer(customer_id, (self.now_ms)(), explicit_min_seq)
    }

    pub fn watch(&self, customer_ids: &[String], min_seq: Option<u64>) {
        let (added, evicted) = self.cache.watch(customer_ids);
        let Some(stream) = &self.stream else {
            return;
        };
        stream.ensure_connected();
        if !evicted.is_empty() {
            stream.send_unsubscribe(evicted);
        }
        if !added.is_empty() {
            stream.send_subscribe(added, min_seq);
        }
    }

    pub fn unwatch(&self, customer_ids: &[String]) {
        let removed = self.cache.unwatch(customer_ids);
        if !removed.is_empty() {
            if let Some(stream) = &self.stream {
                stream.send_unsubscribe(removed);
            }
        }
    }

    pub fn close(&self) {
        if let Some(stream) = &self.stream {
            stream.close();
        }
    }

    async fn post_rpc<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        path: &str,
        req: &Req,
        opts: Option<&RequestOptions>,
        retry_on_disconnect: bool,
    ) -> Result<Resp, AttosError> {
        if !self.ws_rpc_enabled || opts.and_then(|o| o.api_key.as_ref()).is_some() {
            return self.http.post(path, req, opts).await;
        }
        let Some(stream) = &self.stream else {
            return self.http.post(path, req, opts).await;
        };
        stream.ensure_connected();

        let body_val = serde_json::to_value(req)?;
        let idem = opts.and_then(|o| o.idempotency_key.clone());
        match stream
            .send_request(path, body_val, idem, self.http.timeout())
            .await?
        {
            WsRpcOutcome::NotSent => self.http.post(path, req, opts).await,
            WsRpcOutcome::Response { status, body } => {
                if status == 429 && is_ws_in_flight_limit(&body) {
                    self.http.post(path, req, opts).await
                } else {
                    decode_gateway_response(status, body)
                }
            }
            WsRpcOutcome::Disconnected(msg) => {
                if retry_on_disconnect {
                    self.http.post(path, req, opts).await
                } else {
                    Err(AttosError::WebSocket(msg))
                }
            }
        }
    }

    async fn post_mutation<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        path: &str,
        req: &Req,
        customer_id: &str,
        seq_of: fn(&Resp) -> u64,
        opts: Option<&RequestOptions>,
        supports_idempotency: bool,
    ) -> Result<Resp, AttosError> {
        let retry_on_disconnect = supports_idempotency && has_idempotency_key(opts);
        let res: Resp = self
            .post_rpc(path, req, opts, retry_on_disconnect)
            .await?;
        let seq = seq_of(&res);
        if seq > 0 {
            self.cache.note_mutation_seq(customer_id, seq);
        }
        Ok(res)
    }

    fn apply_read_consistency(
        &self,
        customer_id: &str,
        consistency: &mut Option<String>,
        min_seq: &mut Option<u64>,
        max_wait_ms: Option<u64>,
    ) {
        if consistency.as_deref() == Some("strong") {
            return;
        }
        let required = self.cache.required_min_seq(customer_id, *min_seq);
        if required == 0 {
            return;
        }
        let caller_eventual = consistency.as_deref() == Some("eventual")
            || min_seq.is_some()
            || max_wait_ms.is_some();
        if !caller_eventual && self.fallback_consistency != ReadFallbackConsistency::Eventual {
            return;
        }
        if consistency.is_none() {
            *consistency = Some("eventual".to_string());
        }
        *min_seq = Some(required);
    }
}

fn empty_auth_opts() -> RequestOptions {
    RequestOptions {
        api_key: Some(String::new()),
        ..Default::default()
    }
}
