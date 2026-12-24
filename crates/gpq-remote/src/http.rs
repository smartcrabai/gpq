//! Assembles the single Axum router that serves every public surface on one
//! port.
//!
//! ADR 0004: Artifact upload/download and health checks are Axum; Native
//! Generation/Catalog/Tenant use Connect, and Worker enrollment/Session/transfer
//! use gRPC — but `connectrpc`'s content-type
//! negotiation lets all of them share this one `axum::serve` listener (ADR
//! 0019: plaintext h2c/HTTP-1.1 behind an ingress that terminates TLS).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{MatchedPath, Request, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::Response;
use axum::routing::get;
use tower_http::classify::ServerErrorsFailureClass;
use tower_http::trace::{DefaultOnFailure, DefaultOnResponse, OnFailure as _, OnResponse as _};
use tracing::Span;

use crate::state::AppState;

/// Builds the fully assembled, state-erased router served by `gpq remote serve`.
#[must_use = "the router does nothing until served with axum::serve"]
pub fn router(state: AppState) -> axum::Router {
    let health = axum::Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .with_state(state.clone());

    let worker_and_native_rpc = connectrpc::Router::new()
        .add_service(Arc::new(crate::native::GenerationApi::new(state.clone())))
        .add_service(Arc::new(crate::native::CatalogApi::new(state.clone())))
        .add_service(Arc::new(crate::native::TenantApi::new(state.clone())))
        .add_service(Arc::new(crate::enrollment::EnrollmentApi::new(
            state.clone(),
        )))
        .add_service(Arc::new(crate::session::SessionApi::new(state.clone())))
        .add_service(Arc::new(crate::transfer::TransferApi::new(state.clone())));
    // RPCs are served by a fallback service, so Axum has no matched route for
    // them. Only a path naming a registered method is ever recorded.
    let rpc_routes: HashSet<String> = worker_and_native_rpc
        .methods()
        .map(|method| format!("/{method}"))
        .collect();
    let rpc_routes = Arc::new(rpc_routes);

    health
        .merge(crate::tenant_console::router())
        .merge(crate::artifacts::router(state))
        .merge(worker_and_native_rpc.into_axum_router())
        .layer(
            tower_http::trace::TraceLayer::new_for_http()
                .make_span_with(move |request: &Request| request_span(request, &rpc_routes))
                .on_response(on_response)
                .on_eos(on_eos)
                .on_failure(on_failure),
        )
}

/// The request span. It carries the route template and the method, never the
/// URI, query, or headers: those can hold presigned URLs and credentials.
fn request_span(request: &Request, rpc_routes: &HashSet<String>) -> Span {
    let method = match *request.method() {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::PATCH => "PATCH",
        Method::DELETE => "DELETE",
        Method::OPTIONS => "OPTIONS",
        _ => "_OTHER",
    };
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str)
        .or_else(|| rpc_routes.get(request.uri().path()).map(String::as_str));
    let span = gpq_telemetry::span!(
        "http.request",
        "otel.kind" = "server",
        "otel.name" = tracing::field::Empty,
        "http.request.method" = method,
        "http.route" = tracing::field::Empty,
        "http.response.status_code" = tracing::field::Empty,
        "rpc.grpc.status_code" = tracing::field::Empty,
    );
    if let Some(route) = route {
        span.record("http.route", route);
        span.record("otel.name", format!("{method} {route}"));
    } else {
        span.record("otel.name", method);
    }
    span
}

/// A gRPC failure answers HTTP 200 and reports its code in a header or
/// trailer. Only the numeric code is recorded, never `grpc-message`.
fn record_grpc_status(headers: &HeaderMap, span: &Span) {
    if let Some(code) = headers
        .get("grpc-status")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u8>().ok())
    {
        span.record("rpc.grpc.status_code", code);
    }
}

fn on_response(response: &Response, latency: Duration, span: &Span) {
    span.record("http.response.status_code", response.status().as_u16());
    record_grpc_status(response.headers(), span);
    DefaultOnResponse::default().on_response(response, latency, span);
}

fn on_eos(trailers: Option<&HeaderMap>, _stream_duration: Duration, span: &Span) {
    if let Some(trailers) = trailers {
        record_grpc_status(trailers, span);
    }
}

fn on_failure(class: ServerErrorsFailureClass, latency: Duration, span: &Span) {
    match &class {
        ServerErrorsFailureClass::StatusCode(status) => {
            gpq_telemetry::record_error(span, status.as_str());
        }
        ServerErrorsFailureClass::Error(_) => gpq_telemetry::record_error(span, "transport_error"),
    }
    DefaultOnFailure::default().on_failure(class, latency, span);
}

/// Liveness: the process is up and serving HTTP. Never depends on
/// `PostgreSQL` or S3 so an orchestrator does not restart a Remote instance
/// that is merely waiting on a slow dependency.
async fn healthz() -> StatusCode {
    StatusCode::OK
}

/// Readiness: `PostgreSQL` is reachable. Deliberately never checks the object
/// store — S3 configuration is optional and never affects readiness
/// (ADR 0008); a Tenant relying on S3-backed features simply gets an
/// explicit admission failure for those specific requests instead.
///
/// Once `AppState::shutdown` is cancelled this reports unready immediately,
/// without touching `PostgreSQL`, so an ingress stops routing new traffic —
/// including new Worker enrollment/`Session` attempts — while the bounded
/// drain in `cli::run_serve` is under way.
async fn readyz(State(state): State<AppState>) -> StatusCode {
    if state.shutdown.is_cancelled() {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    match sqlx::query("SELECT 1").execute(state.db.pool()).await {
        Ok(_) => StatusCode::OK,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}
