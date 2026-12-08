// main.rs — точка входа (аналог proxycache.py + startup)

mod app;
mod cache;
mod config;
mod hashing;
mod llama_client;
mod slot_manager;

use std::sync::Arc;

use config::Config;
use llama_client::LlamaClient;
use slot_manager::SlotManager;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cfg = Config::load();

    let clients: Vec<Arc<LlamaClient>> = cfg
        .backends
        .iter()
        .map(|be| Arc::new(LlamaClient::new(&be.url, cfg.request_timeout)))
        .collect();

    let n_slots: Vec<u32> = cfg.backends.iter().map(|be| be.n_slots).collect();
    let sm = Arc::new(SlotManager::new(&n_slots, clients.clone()));

    let state = Arc::new(app::AppState {
        cfg: cfg.clone(),
        clients,
        sm,
    });

    let router = axum::Router::new()
        .route("/v1/models", axum::routing::get(app::models))
        .route("/v1/chat/completions", axum::routing::post(app::chat))
        .with_state(state);

    let addr = format!("0.0.0.0:{}", cfg.port);
    tracing::info!("app_start n_backends={} port={}", cfg.backends.len(), cfg.port);

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, router).await?;
    Ok(())
}