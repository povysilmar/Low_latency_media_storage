use axum::Router;
use axum::routing::any;
use tower_http::cors::CorsLayer;
use crate::storage::{AppState};
use crate::server::handlers;

pub(crate) fn configure(state : AppState, cors : CorsLayer) -> Router {
    Router::new()
        .route("/", any(handlers::no_route_handler))
        .route("/{*path}", any(handlers::route_handler))
        .layer(cors)
        .with_state(state)
}