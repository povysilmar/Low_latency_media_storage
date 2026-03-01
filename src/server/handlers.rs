use std::sync::atomic::Ordering;
use async_stream::stream;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{Method, StatusCode};
use axum::response::IntoResponse;
use futures_util::StreamExt;
use tracing::{error, info, warn};
use crate::storage::{ChunkedStorage, StoredData};


pub(crate) async fn route_handler(State(storage): State<ChunkedStorage>, method: Method, Path(path): Path<String>, body : Body) -> axum::response::Response {
    match method {
        Method::GET => get_handler(Path(path), State(storage)).await,
        Method::PUT => put_handler(Path(path), State(storage), body).await,
        Method::DELETE => delete_handler(Path(path), State(storage)).await,
        m if m.as_str() == "LIST" => list_handler(Path(path), State(storage)).await,
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response()
    }
}

pub(crate) async fn list_handler(Path(path): Path<String>, State(_storage): State<ChunkedStorage>) -> axum::response::Response{
    (StatusCode::NOT_IMPLEMENTED, path).into_response()
}

pub(crate) async fn delete_handler(Path(path): Path<String>, State(_storage): State<ChunkedStorage>) -> axum::response::Response {
    warn!("DELETE not implemented for {path}");
    (StatusCode::NOT_IMPLEMENTED, path).into_response()
}

pub(crate) async fn put_handler(
    Path(path): Path<String>,
    State(storage): State<ChunkedStorage>,
    body : Body
) -> axum::response::Response {

    let mut stream = body.into_data_stream();
    let data = StoredData::new();
    storage.insert(path.clone(), data.clone());
    let mut len : usize = 0;

    info!("Started writing data to {path}, pid: {:?}", std::thread::current().id());

    while let Some(chunk) =  stream.next().await
    {
        match chunk {
            Ok(chunk) => {
                let chunk_len = chunk.len();
                {
                    let mut write_lock = data.chunks.write().await;
                    write_lock.extend_from_slice(&chunk);
                }

                len += chunk_len;
                let _ = data.notifier.send(len);

                if path.ends_with(".mpd") && String::from_utf8_lossy(&chunk).contains("</MPD>") {
                    break;
                }

                if path.ends_with("init-stream0.m4s") {
                    break;
                }

            }
            Err(e) => {
                error!("Error reading chunk: {}", e);
                break;
            }
        };
    }

    info!("Finished writing data to {path}");

    data.is_finished.store(true, Ordering::Release);
    let _ = data.notifier.send(len);

    StatusCode::CREATED.into_response()
}

pub(crate) async fn get_handler(Path(path): Path<String>, State(storage): State<ChunkedStorage>) -> axum::response::Response {

    info!("Started reading data from {path}");

    let content_type = if path.ends_with(".mpd") {
        "application/dash+xml"
    } else {
        "video/mp4"
    };

    let Some(data_temp) = storage.get(&path) else
    {
        warn!("Data not found for {path}");
        return StatusCode::NOT_FOUND.into_response();
    };
    let data = data_temp.clone();
    let mut rx = data.notifier.subscribe();
    let mut cursor = 0;

    let str = stream! {
        loop{
            let (buffer, finished) = {
                let curr = data.chunks.read().await;
                let is_done = data.is_finished.load(Ordering::Acquire);

                if cursor < curr.len() {
                    let part = bytes::Bytes::copy_from_slice(&curr[cursor..]);
                    (Some(part), is_done)
                }
                else{
                    (None, is_done)
                }
            };

            if let Some(b) = buffer {
                cursor+= b.len();
                yield Ok::<_, std::io::Error>(b);
            }

            if finished {
                info!("Finished reading data from {path}");
                break;
            }

            match rx.recv().await {
                Ok(_) => {},
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    warn!("Broadcast channel closed for {path}");
                    break;
                },
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    warn!("Broadcast channel lagged for {path}");
                }
            }
        }
    };

    axum::response::Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, content_type)
        .body(Body::from_stream(str))
        .unwrap()
}
