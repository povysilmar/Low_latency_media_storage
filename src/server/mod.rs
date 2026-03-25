use std::sync::Arc;
use dashmap::DashMap;
use tower_http::cors::{CorsLayer};
use tracing::{error, info};
use crate::storage::ChunkedStorage;
use tokio::net::TcpListener;

mod routes;
mod handlers;
mod runner;

pub async  fn create_app(addr: &str) {
    let storage : ChunkedStorage = Arc::new(DashMap::new());

    start_server(storage, addr).await;
}

async fn start_server(storage: ChunkedStorage, addr: &str) {
    let listener = match TcpListener::bind(addr).await {
        Ok(listener) => listener,
        Err(err) => {
            error!("Failed to bind to {addr}: {err}");
            return;
        },
    };

    let app = routes::configure(storage, CorsLayer::permissive());

    info!("Listening on http://{addr}");

    runner::serve(listener, app).await;
}