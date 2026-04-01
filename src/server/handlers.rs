use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use async_stream::stream;
use axum::body::{Body, BodyDataStream};
use axum::extract::{Path, State};
use axum::http::{Method, StatusCode};
use axum::response::IntoResponse;
use futures_util::StreamExt;
use tracing::{error, info, warn};
use crate::storage::{ChunkedStorage, AppState, StoredData, add_file, get_subtree, remove_file, PathStorage};


pub(crate) async fn route_handler(State(state): State<AppState>,
                                  method: Method,
                                  Path(path): Path<String>,
                                  body : Body) -> axum::response::Response {
    match method {
        Method::GET => get_handler(Path(path), State(state.storage)).await,
        Method::PUT => put_handler(Path(path), State(state), body).await,
        Method::DELETE => delete_handler(Path(path), State(state)).await,
        m if m.as_str() == "LIST" => list_handler(Path(path), State(state.stored_paths)).await,
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response()
    }
}

pub(crate) async fn no_route_handler(State(state): State<AppState>,
                                     method: Method) -> axum::response::Response {
    match method {
        m if m.as_str() == "LIST" => list_handler(Path("/".to_string()), State(state.stored_paths)).await,
        _ => ( StatusCode::METHOD_NOT_ALLOWED, format!("Cannot call {method} on root path")).into_response()
    }
}

pub(crate) async fn list_handler(Path(path): Path<String>,
                                 State(stored_paths): State<PathStorage>) -> axum::response::Response {

    let is_prefix = path.ends_with('*');

    let (dir, last) = if is_prefix {
        match path.rsplit_once('/') {
        Some((dir, last)) => (dir.trim_end_matches('/').to_string(), last.trim_end_matches('*').to_string()),
        None => ("".to_string(), path.trim_end_matches('*').to_string()),
        }
    } else {
        (path.trim_end_matches('/').to_string(), String::new())
    };

    let subtree = get_subtree(stored_paths, &dir).await;

    let str = stream! {
        if let Some(subtree) = subtree {
            if !is_prefix {
                let files : Vec<String> = subtree.content.read().await.iter().cloned().collect();
                for file in files {
                    let item = format!("{}/{}\n", subtree.path, file);
                    yield Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(item));
                }
            } else {
                let files : Vec<String> = subtree.content.read().await
                    .range(last.clone()..)
                    .take_while(|f| f.starts_with(&last))
                    .cloned()
                    .collect();

                for file in files {
                        let item = format!("{}/{}\n", subtree.path, file);
                        yield Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(item));
                }

                let mut queue = VecDeque::new();
                let children : Vec<PathStorage> = subtree.next.read().await
                    .range(last.clone()..)
                    .take_while(|(dir, _)| dir.starts_with(&last))
                    .map(|(_, child)| child.clone())
                    .collect();
                for child in children{
                    queue.push_back(child.clone());
                }

                while let Some(child) = queue.pop_front() {
                    let files : Vec<String> = child.content.read().await.iter().cloned().collect();
                    for file in files {
                        let item = format!("{}/{}\n", child.path, file);
                        yield Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(item));
                    }
                    let next_children: Vec<PathStorage> = child.next.read().await.values().cloned().collect();
                    for next in next_children {
                        queue.push_back(next.clone());
                    }
                }
            }
        }
    };
    match axum::response::Response::builder()
    .status(StatusCode::OK)
    .body(Body::from_stream(str))
    {
    Ok(response) => response,
    Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

pub(crate) async fn delete_handler(Path(path): Path<String>,
                                   State(state): State<AppState>) -> axum::response::Response {
    info!("Deleting data at {path}");

    let storage = state.storage;
    let stored_paths = state.stored_paths;

    storage.remove(&path);
    remove_file(stored_paths, &path).await;

    info!("Data deleted at {path}");
    StatusCode::NO_CONTENT.into_response()
}

pub(crate) async fn put_handler(
    Path(path): Path<String>,
    State(state): State<AppState>,
    body : Body
) -> axum::response::Response {

    let storage = state.storage;
    let stored_paths = state.stored_paths;
    let mut stream : BodyDataStream = body.into_data_stream();

    let data = StoredData::new();
    storage.insert(path.clone(), data.clone());
    add_file(stored_paths.clone(), &path).await;

    info!("Started writing data to {path}");

    while let Some(chunk) =  stream.next().await
    {
        match chunk {
            Ok(chunk) => {

                let chunks_len =
                {
                    let mut write_lock = data.chunks.write().await;
                    write_lock.push(chunk);
                    write_lock.len()
                };

                let _ = data.notifier.send(chunks_len);

            }
            Err(e) => {
                error!("Error reading chunk: {}", e);
                storage.remove(&path);
                remove_file(stored_paths, &path).await;
                return StatusCode::BAD_REQUEST.into_response();
            }
        };
    }
    info!("Finished writing data to {path}");

    data.is_finished.store(true, Ordering::Release);
    let _ = data.notifier.send(0);

    StatusCode::CREATED.into_response()
}

pub(crate) async fn get_handler(Path(path): Path<String>, State(storage): State<ChunkedStorage>) -> axum::response::Response {

    info!("Started reading data from {path}");

    let Some(data_temp) = storage.get(&path) else
    {
        warn!("Data not found for {path}");
        return StatusCode::NOT_FOUND.into_response();
    };
    let data = data_temp.clone();
    let mut rx = data.notifier.subscribe();
    let mut chunk_index = 0;

    let str = stream! {
        loop{
            let (buffer, finished) = {
                let curr = data.chunks.read().await;
                let is_done = data.is_finished.load(Ordering::Acquire);

                if chunk_index < curr.len() {
                    let part = curr[chunk_index].clone();
                    (Some(part), is_done)
                }
                else{
                    (None, is_done)
                }
            };

            if let Some(b) = buffer {
                chunk_index+=1;
                yield Ok::<_, std::io::Error>(b);
                continue;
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

    match axum::response::Response::builder()
        .status(StatusCode::OK)
        .body(Body::from_stream(str))
    {
        Ok(response) => response,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
