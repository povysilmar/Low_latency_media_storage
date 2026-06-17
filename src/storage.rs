use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use dashmap::DashMap;
use tokio::sync::{broadcast, RwLock};
use tracing::warn;

#[derive(Clone)]
pub struct StoredData{
    //přidat TTL pro async workera který bude mazat staré záznamy, kterých se dlouho nikdo nedotkl?
    pub chunks : Arc<RwLock<Vec<bytes::Bytes>>>,
    pub notifier : broadcast::Sender<usize>,
    pub is_finished : Arc<AtomicBool>,
    //pub ttl : u8
}

impl StoredData{
    pub fn new() -> Self{
        let (tx, _) = broadcast::channel(16);
        Self{
            chunks: Arc::new(RwLock::new(Vec::new())),
            notifier : tx,
            is_finished : Arc::new(AtomicBool::new(false))
        }
    }
}

#[derive(Clone)]
pub struct PathStorage{
    pub path : String,
    pub content : Arc<RwLock<BTreeSet<String>>>,
    pub next : Arc<RwLock<BTreeMap<String, PathStorage>>>,
}

impl PathStorage{
    pub fn new(path : String) -> Self{
        Self {
            path,
            content: Arc::new(RwLock::new(BTreeSet::new())),
            next: Arc::new(RwLock::new(BTreeMap::new()))
        }
    }

}

pub async fn add_file(stored_paths: PathStorage, path: &str) {
    let parts = path_parser(path);
    let without_last = &parts[..parts.len().saturating_sub(1)];
    let file = match parts.last() {
        Some(f) => f,
        None => return,
    };

    let mut current = stored_paths;
    let mut current_path = String::new();

    for p in without_last {
        if !current_path.is_empty() {
            current_path.push('/');
        }
        current_path.push_str(p);

        current = {
            let mut write_lock = current.next.write().await;
            write_lock
                .entry(p.to_string())
                .or_insert_with(|| PathStorage::new(current_path.clone()))
                .clone()

        }
    }
    current.content.write().await.insert(file.to_string());
}

pub async fn remove_file(stored_paths: PathStorage, path: &str) {
    let parts = path_parser(path);
    let without_last = &parts[..parts.len().saturating_sub(1)];
    let file = match parts.last() {
        Some(f) => f,
        None => return,
    };
    let mut current = stored_paths;
    for p in without_last {
        let next_node = {
            let read_lock = current.next.read().await;
            match read_lock.get(p) {
                Some(next) => next.clone(),
                None => {
                    warn!("Path {path} not found");
                    return;
                }
            }
        };
        current = next_node;
    }
    current.content.write().await.remove(file);
}

fn path_parser(path: & str) -> Vec<String>{
    path.split('/').map(|s| s.to_string()).collect()
}

pub async fn get_subtree(stored_paths: PathStorage, path: &str, ) -> Option<PathStorage> {
    if path.is_empty() {
        return Some(stored_paths);
    }

    let parts = path_parser(path);
    let mut current = stored_paths;

    for p in parts {
        let next_node = {
            let read_lock = current.next.read().await;
            read_lock.get(&p).cloned()
        };
        match next_node {
            Some(next) => current = next,
            None => return None
        }
    }

    Some(current)
}

pub type ChunkedStorage = Arc<DashMap<String, StoredData>>;

#[derive(Clone)]
pub struct AppState{
    pub storage : ChunkedStorage,
    pub stored_paths : PathStorage
}

impl AppState{
    pub fn new(storage : ChunkedStorage, stored_paths : PathStorage) -> Self{
        Self{
            storage,
            stored_paths
        }
    }
}