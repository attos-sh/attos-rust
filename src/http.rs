use std::fmt;
use std::time::Duration;

use serde::{de::DeserializeOwned, Serialize};

#[derive(Debug, Clone, Default)]
pub struct RequestOptions {
    pub api_key: Option<String>,
    pub idempotency_key: Option<String>,
}

#[derive(Debug)]
pub enum AttosError {
    Api {
        status: u16,
        code: String,
        message: String,
        reason_code: Option<i64>,
        detail_code: Option<i64>,
        body: serde_json::Value,
    },
    Transport(reqwest::Error),
    WebSocket(String),
    Json(serde_json::Error),
}

impl fmt::Display for AttosError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Api { message, .. } => write!(f, "{message}"),
            Self::Transport(err) => write!(f, "http transport error: {err}"),
            Self::WebSocket(msg) => write!(f, "websocket transport error: {msg}"),
            Self::Json(err) => write!(f, "json error: {err}"),
        }
    }
}

impl std::error::Error for AttosError {}

impl From<reqwest::Error> for AttosError {
    fn from(value: reqwest::Error) -> Self {
        Self::Transport(value)
    }
}

impl From<serde_json::Error> for AttosError {
    fn from(value: serde_json::Error) -> Self {
        Self::Json(value)
    }
}

pub(crate) fn decode_gateway_response<Resp: DeserializeOwned>(
    status: u16,
    parsed: serde_json::Value,
) -> Result<Resp, AttosError> {
    if (200..300).contains(&status) {
        return Ok(serde_json::from_value(parsed)?);
    }

    let obj = parsed.as_object();
    if let Some(map) = obj {
        if map.get("error").and_then(|v| v.as_str()) == Some("command_rejected") {
            if let Some(reason_code) = map.get("reason_code").and_then(|v| v.as_i64()) {
                let detail_code = map
                    .get("detail_code")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                return Err(AttosError::Api {
                    status,
                    code: "command_rejected".to_string(),
                    message: format!(
                        "command_rejected (reason_code={reason_code}, detail_code={detail_code})"
                    ),
                    reason_code: Some(reason_code),
                    detail_code: Some(detail_code),
                    body: parsed,
                });
            }
        }
    }
    let code = obj
        .and_then(|m| m.get("error"))
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| format!("http_{status}"));
    let message = obj
        .and_then(|m| m.get("message"))
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .or_else(|| {
            obj.and_then(|m| m.get("raw"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| format!("HTTP {status}"));
    Err(AttosError::Api {
        status,
        code,
        message,
        reason_code: None,
        detail_code: None,
        body: parsed,
    })
}

#[derive(Clone)]
pub struct HttpTransport {
    base_url: String,
    default_api_key: Option<String>,
    timeout: Duration,
    client: reqwest::Client,
}

impl HttpTransport {
    pub fn new(
        base_url: impl Into<String>,
        api_key: Option<String>,
        timeout: Option<Duration>,
        client: Option<reqwest::Client>,
    ) -> Self {
        let resolved_timeout = timeout.unwrap_or_else(|| Duration::from_secs(10));
        let client = client.unwrap_or_else(|| {
            reqwest::Client::builder()
                .timeout(resolved_timeout)
                .tcp_nodelay(true)
                .pool_max_idle_per_host(16)
                .pool_idle_timeout(Duration::from_secs(90))
                .build()
                .expect("build default reqwest client")
        });
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            default_api_key: api_key,
            timeout: resolved_timeout,
            client,
        }
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    pub async fn get<Resp: DeserializeOwned>(
        &self,
        path: &str,
        opts: Option<&RequestOptions>,
    ) -> Result<Resp, AttosError> {
        self.request::<(), Resp>(reqwest::Method::GET, path, None, opts)
            .await
    }

    pub async fn post<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        path: &str,
        body: &Req,
        opts: Option<&RequestOptions>,
    ) -> Result<Resp, AttosError> {
        self.request(reqwest::Method::POST, path, Some(body), opts)
            .await
    }

    async fn request<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Req>,
        opts: Option<&RequestOptions>,
    ) -> Result<Resp, AttosError> {
        let url = format!("{}{}", self.base_url, path);
        let mut req = self.client.request(method.clone(), url);

        let bearer = opts
            .and_then(|o| o.api_key.as_deref())
            .or(self.default_api_key.as_deref());
        if let Some(tok) = bearer.filter(|s| !s.is_empty()) {
            req = req.header("authorization", format!("Bearer {tok}"));
        }
        if let Some(idem) = opts.and_then(|o| o.idempotency_key.as_deref()) {
            req = req.header("idempotency-key", idem);
        }
        if method == reqwest::Method::POST {
            if let Some(b) = body {
                req = req.json(b);
            }
        }

        let resp = req.send().await?;
        let status = resp.status().as_u16();
        let bytes = resp.bytes().await?;
        if (200..300).contains(&status) {
            if bytes.is_empty() {
                return Ok(serde_json::from_value(serde_json::Value::Null)?);
            }
            return Ok(serde_json::from_slice(&bytes)?);
        }

        let parsed: serde_json::Value = if bytes.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap_or_else(|_| {
                let raw = String::from_utf8_lossy(&bytes).into_owned();
                serde_json::json!({ "raw": raw })
            })
        };

        decode_gateway_response(status, parsed)
    }
}
