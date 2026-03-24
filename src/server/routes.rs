use axum::Router;
use axum::routing::any;
use tower_http::cors::CorsLayer;
use crate::storage::ChunkedStorage;
use crate::server::handlers;

pub(crate) fn configure(storage: ChunkedStorage, cors: CorsLayer) -> Router {
    Router::new()
        .route("/{*path}", any(handlers::route_handler))
        .layer(cors)
        .with_state(storage)
}