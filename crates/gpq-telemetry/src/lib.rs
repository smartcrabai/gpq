//! Logging and OTLP/gRPC span export shared by `gpq remote` and `gpq worker`.
//!
//! What leaves the process is an allow-list: only spans created with [`span!`]
//! are exported, never log events and never spans of dependencies. Their
//! fields must be limited to operation names, route templates, methods,
//! status codes, counts, and error type names. Never record identifiers,
//! user-written content, credentials, URLs, or error messages.

use std::future::Future;
use std::time::Duration;

use anyhow::Context;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::SpanExporter;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::{Instrument, Span};
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

/// The `tracing` target that marks a span for export.
pub const TARGET: &str = "gpq::otel";

/// Upper bound on how long process exit waits for buffered spans.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Creates an exported span. It is `DEBUG` level so that the default log
/// output does not change.
#[macro_export]
macro_rules! span {
    ($name:literal $(, $($fields:tt)*)?) => {
        ::tracing::debug_span!(
            target: $crate::TARGET,
            $name,
            "error.type" = ::tracing::field::Empty,
            "otel.status_code" = ::tracing::field::Empty
            $(, $($fields)*)?
        )
    };
}

/// Marks `span` as failed. `error_type` must be a type or variant name.
pub fn record_error(span: &Span, error_type: &str) {
    span.record("error.type", error_type);
    span.record("otel.status_code", "ERROR");
}

/// Runs `work` inside `span`, marking the span failed if `work` fails.
///
/// # Errors
/// Returns whatever `work` returns, unchanged.
pub async fn in_span<T, E>(
    span: Span,
    work: impl Future<Output = Result<T, E>>,
    error_type: impl FnOnce(&E) -> &'static str,
) -> Result<T, E> {
    let result = work.instrument(span.clone()).await;
    if let Err(error) = &result {
        record_error(&span, error_type(error));
    }
    result
}

/// Flushes buffered spans when dropped, waiting at most a few seconds.
#[must_use = "dropping the guard stops span export"]
pub struct TelemetryGuard {
    provider: Option<SdkTracerProvider>,
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        if let Some(provider) = &self.provider
            && provider.shutdown_with_timeout(FLUSH_TIMEOUT).is_err()
        {
            eprintln!("failed to flush OpenTelemetry spans before exit");
        }
    }
}

/// Installs the global `tracing` subscriber: log lines go to `writer`,
/// filtered by `RUST_LOG` (default `info`), and spans are exported when
/// `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
///
/// Must be called inside a Tokio runtime.
///
/// # Errors
/// Returns an error if a global subscriber is already installed.
pub fn init<W>(default_service: &'static str, writer: W) -> anyhow::Result<TelemetryGuard>
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    let provider = provider(default_service);
    let export = provider.as_ref().map(|provider| {
        tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("gpq"))
            .with_location(false)
            .with_threads(false)
            .with_target(false)
            .with_tracked_inactivity(false)
            .with_filter(filter_fn(|metadata| {
                metadata.is_span() && metadata.target() == TARGET
            }))
    });
    let log_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::registry()
        .with(export)
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(writer)
                .with_filter(log_filter),
        )
        .try_init()
        .context("failed to install the global tracing subscriber")?;

    Ok(TelemetryGuard { provider })
}

/// Whether an OTLP endpoint is configured.
#[must_use]
pub fn export_enabled() -> bool {
    is_set("OTEL_EXPORTER_OTLP_ENDPOINT") || is_set("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
}

fn is_set(name: &str) -> bool {
    std::env::var_os(name).is_some_and(|value| !value.is_empty())
}

/// The SDK itself reads the endpoint, headers, and service name from the
/// environment. A bad configuration disables export instead of stopping the
/// process.
fn provider(default_service: &'static str) -> Option<SdkTracerProvider> {
    if !export_enabled() {
        return None;
    }
    let Ok(exporter) = SpanExporter::builder().with_tonic().build() else {
        // The error may quote the endpoint, which can embed a credential.
        eprintln!("OpenTelemetry export disabled: failed to build the OTLP span exporter");
        return None;
    };

    let mut resource = Resource::builder();
    let named_by_environment = is_set("OTEL_SERVICE_NAME")
        || std::env::var("OTEL_RESOURCE_ATTRIBUTES")
            .is_ok_and(|attributes| attributes.contains("service.name="));
    if !named_by_environment {
        resource = resource.with_service_name(default_service);
    }

    Some(
        SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .with_resource(resource.build())
            .build(),
    )
}
