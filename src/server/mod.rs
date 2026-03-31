use std::sync::{Arc};
use dashmap::DashMap;
use tower_http::cors::{CorsLayer};
use tracing::{error, info};
use crate::storage::{ChunkedStorage, PathStorage, StoredPaths, AppState};
use tokio::net::TcpListener;
use tokio::sync::RwLock;

mod routes;
mod handlers;
mod runner;

pub async  fn create_app(addr: &str) {
    let storage : ChunkedStorage = Arc::new(DashMap::new());
    let stored_paths = StoredPaths::new(RwLock::new(PathStorage::new("".to_string())));

    let state = AppState::new(storage, stored_paths);
    start_server(state, addr).await;
}

async fn start_server(state : AppState, addr : &str) {
    let listener = match TcpListener::bind(addr).await {
        Ok(listener) => listener,
        Err(err) => {
            error!("Failed to bind to {addr}: {err}");
            return;
        },
    };

    let app = routes::configure(state, CorsLayer::permissive());

    info!("Listening on http://{addr}");

    runner::serve(listener, app).await;
}