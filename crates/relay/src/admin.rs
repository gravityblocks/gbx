use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use eyre::bail;
use serde::Serialize;
use solana_address::Address;
use tokio::{net::TcpListener, sync::oneshot, time::timeout};
use tracing::info;

const CONTROL_TIMEOUT: Duration = Duration::from_secs(1);

/// Shared by the handlers; the network tile pops the other end.
type ControlTx = Arc<Mutex<rtrb::Producer<ControlMessage>>>;

pub async fn serve(
    address: SocketAddr,
    control_tx: rtrb::Producer<ControlMessage>,
) -> eyre::Result<()> {
    let router = axum::Router::new()
        .route("/admin/connectors/{identity}/delete-failsafe", post(handle_delete_failsafe))
        .route("/admin/connectors/{identity}/kick", post(handle_kick_connector))
        .with_state(Arc::new(Mutex::new(control_tx)));
    let listener = TcpListener::bind(&address).await?;
    info!(%address, "admin server listening");

    axum::serve(listener, router).await?;

    bail!("admin server stopped")
}

async fn handle_delete_failsafe(
    State(control_tx): State<ControlTx>,
    Path(identity): Path<String>,
) -> Result<StatusCode, StatusCode> {
    let identity = identity.parse::<Address>().map_err(|_| StatusCode::BAD_REQUEST)?;
    send(&control_tx, ControlMessage::DeleteFailsafe { identity })?;
    Ok(StatusCode::ACCEPTED)
}

async fn handle_kick_connector(
    State(control_tx): State<ControlTx>,
    Path(identity): Path<String>,
) -> Response {
    let Ok(identity) = identity.parse::<Address>() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let (response_tx, response_rx) = oneshot::channel();
    if let Err(status) = send(&control_tx, ControlMessage::KickConnector { identity, response_tx })
    {
        return status.into_response();
    }
    match timeout(CONTROL_TIMEOUT, response_rx).await {
        Ok(Ok(result)) => result.into_response(),
        Ok(Err(_)) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        Err(_) => StatusCode::GATEWAY_TIMEOUT.into_response(),
    }
}

/// `SERVICE_UNAVAILABLE` if the network tile is gone or not keeping up.
fn send(control_tx: &ControlTx, message: ControlMessage) -> Result<(), StatusCode> {
    let mut control_tx = control_tx.lock().unwrap();
    if control_tx.is_abandoned() {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    control_tx.push(message).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

#[derive(Debug)]
pub enum ControlMessage {
    DeleteFailsafe { identity: Address },
    KickConnector { identity: Address, response_tx: oneshot::Sender<KickConnectorResult> },
}

#[derive(Debug, Serialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum KickConnectorResult {
    Kicked,
    UnknownConnector,
    ConnectorDisconnected,
    Unsafe { current_slot: u64, leader_state: &'static str, leader_slot: Option<u64> },
}

impl IntoResponse for KickConnectorResult {
    fn into_response(self) -> Response {
        let status = match self {
            Self::Kicked => StatusCode::OK,
            Self::UnknownConnector => StatusCode::NOT_FOUND,
            Self::ConnectorDisconnected | Self::Unsafe { .. } => StatusCode::CONFLICT,
        };
        (status, Json(self)).into_response()
    }
}
