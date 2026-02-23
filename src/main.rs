mod test;

use std::process::{Child, Command};
use axum::{
    http::StatusCode,
    Json, Router,
    response::IntoResponse,
    routing::{get, post}
};
use axum::extract::Path;
use axum::http::Method;
use axum::routing::any;
use serde_json::{json};

fn create_app() -> Router {
    Router::new().route("/healthCheck", get(health_check))
        .route("/{*path}", any(route_handler))
}

async fn route_handler(method: Method, Path(path): Path<String>) -> axum::response::Response {
    match method {
        Method::GET => get_handler(Path(path)).await,
        Method::PUT => put_handler(Path(path)).await,
        Method::DELETE => delete_handler(Path(path)).await,
        m if m.as_str() == "LIST" => list_handler(Path(path)).await,
        _ => (StatusCode::METHOD_NOT_ALLOWED).into_response()
    }
}

async fn list_handler(Path(path): Path<String>) -> axum::response::Response{
    (StatusCode::NOT_IMPLEMENTED, path).into_response()
}

async fn delete_handler(Path(path): Path<String>) -> axum::response::Response {
    (StatusCode::NOT_IMPLEMENTED, path).into_response()
}

async fn put_handler(Path(path): Path<String>) -> axum::response::Response {
    (StatusCode::NOT_IMPLEMENTED, path).into_response()
}

async fn get_handler(Path(path): Path<String>) -> axum::response::Response {
    (StatusCode::NOT_IMPLEMENTED, path).into_response()
}

fn start_script(path: String) -> Child {
    println!("Starting streaming script at {}...", path);
    let child = Command::new(&path)
        .spawn()
        .expect("failed to execute process");

    println!("Spawned child with ID: {}", child.id());

    child
}

#[tokio::main]
async fn main() {
    let app = create_app();
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await.unwrap();
    println!("Listening on http://127.0.0.1:8080");

    //let mut _video_process = start_script(String::from("./enc.sh"));

    axum::serve(listener, app).await.unwrap();
}

async fn health_check() -> axum::response::Response {
    let body = Json(json!({
        "clear": "ServerRunning"
    }));

    (StatusCode::OK, body).into_response()

}
