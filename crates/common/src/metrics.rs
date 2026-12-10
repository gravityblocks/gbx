use axum::{
    body::Body,
    http::{StatusCode, header::CONTENT_TYPE},
    response::Response,
};
use prometheus::{Encoder as _, Registry, TextEncoder};

/// A `/metrics` response: `registry` in the Prometheus text format.
pub fn metrics_response(registry: &Registry) -> Response {
    let encoder = TextEncoder::new();
    let body = encoder.encode_to_string(&registry.gather()).unwrap_or_default();
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, encoder.format_type())
        .body(Body::from(body))
        .expect("metrics response builds")
}
