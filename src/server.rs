/// HTTP server exposing three endpoints:
///
/// - `GET /healthz` – liveness probe (always 200 while the process is alive)
/// - `GET /readyz`  – readiness probe (200 once the pipeline loop is running)
/// - `GET /metrics` – Prometheus/OpenMetrics scrape endpoint
use std::{
    net::SocketAddr,
    sync::{atomic::AtomicBool, Arc},
};

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use prometheus::{Encoder, Registry, TextEncoder};
use tokio::net::TcpListener;
use tracing::info;

#[derive(Clone)]
struct AppState {
    ready: Arc<AtomicBool>,
    registry: Registry,
}

pub async fn serve(
    port: u16,
    ready: Arc<AtomicBool>,
    registry: Registry,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let state = AppState { ready, registry };

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics_handler))
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| anyhow::anyhow!("listen :{port}: {e}"))?;

    info!(addr = %addr, "HTTP server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            loop {
                if shutdown.changed().await.is_err() {
                    break;
                }
                if *shutdown.borrow() {
                    break;
                }
            }
        })
        .await
        .map_err(|e| anyhow::anyhow!("HTTP server error: {e}"))
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    if state.ready.load(std::sync::atomic::Ordering::Relaxed) {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready")
    }
}

async fn metrics_handler(State(state): State<AppState>) -> Response {
    let encoder = TextEncoder::new();
    let mf = state.registry.gather();
    let mut buf = Vec::new();

    if let Err(e) = encoder.encode(&mf, &mut buf) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("metric encoding error: {e}"),
        )
            .into_response();
    }

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, encoder.format_type())],
        buf,
    )
        .into_response()
}
