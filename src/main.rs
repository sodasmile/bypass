mod avro_codec;
mod config;
mod filter;
mod metrics;
mod pipeline;
mod registry;
mod server;

use std::sync::Arc;

use anyhow::Result;
use tracing::{error, info, warn};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = config::load().unwrap_or_else(|e| {
        eprintln!("configuration error: {e}");
        std::process::exit(1);
    });

    // Structured JSON logging, level driven by LOG_LEVEL env var.
    let filter = EnvFilter::try_new(&cfg.log_level)
        .unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(fmt::layer().json())
        .with(filter)
        .init();

    let met = Arc::new(metrics::Metrics::new().unwrap_or_else(|e| {
        eprintln!("metrics init error: {e}");
        std::process::exit(1);
    }));

    let cfg = Arc::new(cfg);

    let pipe = pipeline::Pipeline::new(Arc::clone(&cfg), Arc::clone(&met)).unwrap_or_else(|e| {
        error!(error = %e, "failed to initialise pipeline");
        std::process::exit(1);
    });

    // shutdown_tx broadcasts true → all tasks exit gracefully.
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    // HTTP server task.
    let srv_shutdown = shutdown_rx.clone();
    let srv_registry = met.registry.clone();
    let http_port = cfg.http_port;
    let ready_flag = Arc::clone(&pipe.ready);
    let srv_task = tokio::spawn(async move {
        if let Err(e) = server::serve(http_port, ready_flag, srv_registry, srv_shutdown).await {
            error!(error = %e, "HTTP server terminated");
        }
    });

    // Pipeline task.
    let pipe_shutdown = shutdown_rx.clone();
    let pipe_task = tokio::spawn(async move { pipe.run(pipe_shutdown).await });

    // Wait for SIGTERM (Kubernetes pod eviction) or SIGINT (Ctrl-C).
    tokio::select! {
        _ = signal() => {
            info!("shutdown signal received");
        }
        result = pipe_task => {
            match result {
                Ok(Ok(())) => info!("pipeline exited cleanly"),
                Ok(Err(e)) => error!(error = %e, "pipeline terminated with error"),
                Err(e) => error!(error = %e, "pipeline task panicked"),
            }
        }
    }

    // Broadcast shutdown to all tasks.
    let _ = shutdown_tx.send(true);

    // Give the HTTP server up to 5 s to drain active connections.
    tokio::time::timeout(std::time::Duration::from_secs(5), srv_task)
        .await
        .unwrap_or_else(|_| {
            warn!("HTTP server did not stop within 5 s");
            Ok(())
        })
        .ok();

    info!("shutdown complete");
    Ok(())
}

/// Returns a future that resolves on SIGTERM or SIGINT.
async fn signal() {
    use tokio::signal;

    let ctrl_c = async {
        signal::ctrl_c().await.expect("failed to install Ctrl-C handler");
    };

    #[cfg(unix)]
    {
        let mut sigterm =
            signal::unix::signal(signal::unix::SignalKind::terminate())
                .expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = sigterm.recv() => {}
        }
    }

    #[cfg(not(unix))]
    ctrl_c.await;
}
