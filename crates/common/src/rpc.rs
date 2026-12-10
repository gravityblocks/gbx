use std::{
    fmt,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use async_trait::async_trait;
use reqwest::{StatusCode, Url};
use solana_commitment_config::CommitmentConfig;
use solana_rpc_client::{
    http_sender::HttpSender,
    nonblocking::rpc_client::RpcClient,
    rpc_client::RpcClientConfig,
    rpc_sender::{RpcSender, RpcTransportStats},
};
use solana_rpc_client_api::{
    client_error::{Error as ClientError, ErrorKind, Result as ClientResult},
    request::{RpcError, RpcRequest},
};

use crate::SecretString;

#[derive(Clone)]
pub struct RpcEndpoint {
    base_url: Url,
    api_key: Option<SecretString>,
}

impl RpcEndpoint {
    pub fn new(base_url: &str, api_key: Option<SecretString>) -> anyhow::Result<Self> {
        let base_url = Url::parse(base_url)?;
        anyhow::ensure!(base_url.username().is_empty(), "RPC URL must not contain a username");
        anyhow::ensure!(base_url.password().is_none(), "RPC URL must not contain a password");
        anyhow::ensure!(base_url.query().is_none(), "RPC URL must not contain query parameters");
        anyhow::ensure!(base_url.fragment().is_none(), "RPC URL must not contain a fragment");
        Ok(Self { base_url, api_key })
    }

    fn request_url(&self) -> Url {
        let mut url = self.base_url.clone();
        if let Some(api_key) = &self.api_key {
            url.query_pairs_mut().append_pair("api-key", api_key.expose());
        }
        url
    }
}

impl fmt::Debug for RpcEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

impl fmt::Display for RpcEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.base_url)?;
        if self.api_key.is_some() {
            formatter.write_str("?api-key=[REDACTED]")?;
        }
        Ok(())
    }
}

/// An RPC client whose errors and `url()` leave out the API key. `timeout`
/// bounds each request attempt, from connecting to the end of the body.
pub fn rpc_client(
    endpoint: RpcEndpoint,
    commitment: CommitmentConfig,
    timeout: Duration,
) -> RpcClient {
    RpcClient::new_sender(
        SafeHttpSender::new(endpoint, timeout),
        RpcClientConfig::with_commitment(commitment),
    )
}

struct SafeHttpSender {
    client: reqwest::Client,
    endpoint: RpcEndpoint,
    request_id: AtomicU64,
}

impl SafeHttpSender {
    fn new(endpoint: RpcEndpoint, timeout: Duration) -> Self {
        let client = reqwest::Client::builder()
            .default_headers(HttpSender::default_headers())
            .timeout(timeout)
            .pool_idle_timeout(Duration::from_secs(30))
            .build()
            .expect("build RPC client");
        Self { client, endpoint, request_id: AtomicU64::new(0) }
    }
}

#[async_trait]
impl RpcSender for SafeHttpSender {
    async fn send(
        &self,
        request: RpcRequest,
        params: serde_json::Value,
    ) -> ClientResult<serde_json::Value> {
        let request_id = self.request_id.fetch_add(1, Ordering::Relaxed);
        let request_json = request.build_request_json(request_id, params).to_string();
        let mut retries = 5;
        let response = loop {
            let response = self
                .client
                .post(self.endpoint.request_url())
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(request_json.clone())
                .send()
                .await
                .map_err(safe_reqwest_error)?;
            if response.status() != StatusCode::TOO_MANY_REQUESTS || retries == 0 {
                break response;
            }
            retries -= 1;
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        if !response.status().is_success() {
            return Err(RpcError::RpcRequestError(format!(
                "RPC HTTP status {}",
                response.status()
            ))
            .into());
        }

        let mut json = response.json::<serde_json::Value>().await.map_err(safe_reqwest_error)?;
        if !json.is_object() {
            return Err(RpcError::RpcRequestError("RPC response is not an object".into()).into());
        }
        if json["error"].is_object() {
            return Err(RpcError::RpcRequestError("RPC request failed".into()).into());
        }
        Ok(json["result"].take())
    }

    fn get_transport_stats(&self) -> RpcTransportStats {
        RpcTransportStats::default()
    }

    fn url(&self) -> String {
        self.endpoint.to_string()
    }
}

fn safe_reqwest_error(error: reqwest::Error) -> ClientError {
    ErrorKind::Reqwest(error.without_url()).into()
}
