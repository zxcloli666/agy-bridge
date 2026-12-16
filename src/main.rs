use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use tokio::net::TcpListener;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use agy_bridge::acp::client::AcpSupervisor;
use agy_bridge::bridge::BridgeEngine;
use agy_bridge::config::Config;
use agy_bridge::mcp::McpRegistry;
use agy_bridge::server::build_router;
use agy_bridge::store::Store;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    Config::load_dotenv();
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,agy_bridge=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .compact()
        .init();

    let config = Arc::new(Config::from_env()?);
    std::fs::create_dir_all(&config.data_dir).with_context(|| {
        format!(
            "Failed to create data directory {}",
            config.data_dir.display()
        )
    })?;
    std::fs::create_dir_all(config.workspace_dir())?;

    let store = Arc::new(Store::open(&config.db_path())?);
    let acp = Arc::new(
        AcpSupervisor::new(
            config.agy_bin.clone(),
            config.agy_app_data_dir.clone(),
            config.agy_extra_args.clone(),
            config.workspace_dir(),
            config.allow_builtin_tools,
        )
        .with_proxy(config.agy_proxy.clone(), config.agy_no_proxy.clone()),
    );
    let mcp = Arc::new(McpRegistry::new(config.tool_timeout));
    let engine = Arc::new(BridgeEngine::new(config.clone(), acp.clone(), mcp, store));

    // Pre-warm agy acp subprocess on boot (non-fatal if offline/not yet logged in; auto-retries on request)
    match acp.ensure_started().await {
        Ok(_) => info!("agy acp subprocess is warm and ready"),
        Err(e) => {
            warn!(error = %e, "Initial agy acp warm-up failed; will retry automatically on first request")
        }
    }

    engine.start_idle_sweeper();

    let addr: SocketAddr = format!("{}:{}", config.host, config.port)
        .parse()
        .with_context(|| format!("Invalid bind address {}:{}", config.host, config.port))?;
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("Failed to bind {addr}"))?;
    let actual_addr = listener.local_addr()?;
    engine.set_internal_port(actual_addr.port()).await;

    let app = build_router(engine.clone());

    let redacted_proxy = config
        .agy_proxy
        .as_deref()
        .map(agy_bridge::config::redact_proxy_url);
    info!(
        version = env!("CARGO_PKG_VERSION"),
        addr = %actual_addr,
        auth_enabled = config.api_key.is_some(),
        allow_builtin_tools = config.allow_builtin_tools,
        default_model = %config.default_model,
        proxy = redacted_proxy.as_deref().unwrap_or("none"),
        "agy-bridge Anthropic Claude API server listening"
    );

    agy_bridge::updater::spawn_update_check(config.check_updates);

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    info!("Shutting down agy acp subprocess...");
    acp.shutdown().await;
    info!("agy-bridge stopped cleanly");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    info!("Shutdown signal received");
}
