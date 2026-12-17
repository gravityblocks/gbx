#![allow(
    clippy::disallowed_types,
    reason = "prometheus macros use std::collections::HashMap internally"
)]

use std::{net::SocketAddr, sync::LazyLock};

use axum::{http::StatusCode, response::Response, routing::get};
use eyre::bail;
use gbx_common::metrics_response;
use prometheus::{HistogramVec, IntGaugeVec, Registry, register_histogram_vec_with_registry};
use tokio::net::TcpListener;
use tracing::info;

pub async fn serve(address: SocketAddr) -> eyre::Result<()> {
    let router = axum::Router::new()
        .route("/metrics", get(handle_metrics))
        .route("/status", get(|| async { StatusCode::OK }));
    let listener = TcpListener::bind(&address).await?;
    info!(%address, "metrics server listening");

    axum::serve(listener, router).await?;

    bail!("metrics server stopped")
}

async fn handle_metrics() -> Response {
    metrics_response(&REGISTRY)
}

pub(crate) static REGISTRY: LazyLock<Registry> =
    LazyLock::new(|| Registry::new_custom(Some("sol_relay".to_string()), None).unwrap());
pub(crate) static CONNECTOR_RTT_US: LazyLock<HistogramVec> = LazyLock::new(|| {
    register_histogram_vec_with_registry!(
        "connector_rtt_us",
        "Connector round-trip time in microseconds",
        &["identity"],
        buckets(),
        REGISTRY
    )
    .unwrap()
});

/// `1` when a connector's TCP login socket is using BBR congestion control, `0`
/// otherwise, by `identity`.
pub(crate) static CONNECTOR_TCP_BBR: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    prometheus::register_int_gauge_vec_with_registry!(
        "connector_tcp_bbr",
        "Whether a connector TCP socket is using BBR congestion control (1 = BBR, 0 = other)",
        &["identity"],
        REGISTRY
    )
    .unwrap()
});

/// The network tile's counters over its last status interval, by `stat`.
pub(crate) static NETWORK_STATUS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    prometheus::register_int_gauge_vec_with_registry!(
        "network_status",
        "network tile counters over the last status interval",
        &["stat"],
        REGISTRY
    )
    .unwrap()
});

/// Rows buffered for `ClickHouse`, including the batch in flight, by `target`
/// and `table`.
pub(crate) static CLICKHOUSE_PENDING_ROWS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    prometheus::register_int_gauge_vec_with_registry!(
        "clickhouse_pending_rows",
        "rows buffered for clickhouse, including the batch in flight",
        &["target", "table"],
        REGISTRY
    )
    .unwrap()
});

/// Microsecond buckets: 10µs steps to 1ms, 50µs to 5ms, 500µs to 10ms, then
/// coarse to 1s.
fn buckets() -> Vec<f64> {
    let mut b = prometheus::linear_buckets(10.0, 10.0, 100).unwrap();
    b.extend(prometheus::linear_buckets(1_050.0, 50.0, 80).unwrap());
    b.extend(prometheus::linear_buckets(5_500.0, 500.0, 10).unwrap());
    b.extend([15e3, 20e3, 30e3, 50e3, 75e3, 100e3, 250e3, 500e3, 1e6]);
    b
}
