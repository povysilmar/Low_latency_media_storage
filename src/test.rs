use axum::http::StatusCode;
use axum::Json;
use axum::response::IntoResponse;
use serde_json::json;

pub async fn test1() -> axum::response::Response {

    (StatusCode::OK, Json(json!({"count": 1}))).into_response()
}