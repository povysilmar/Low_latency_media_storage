use std::sync::Arc;
use dashmap::DashMap;
use tower_http::cors::{Any, CorsLayer};
use tracing::info;
use crate::storage::ChunkedStorage;

mod routes;
mod handlers;

pub async  fn create_app(){

    let storage : ChunkedStorage = Arc::new(DashMap::new());
    
    start_server(storage).await;
    
}

async fn start_server(storage: ChunkedStorage) {
    
    info!("Starting server");
    
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await.unwrap();
    
    info!("Listening on http://localhost:8080");

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let app = routes::configure(storage, cors);

    axum::serve(listener, app).await.unwrap();
    
    info!("Server stopped");
}