use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use dashmap::DashMap;
use tokio::sync::{broadcast, RwLock};

#[derive(Clone)]
pub struct StoredData{
    pub chunks : Arc<RwLock<Vec<bytes::Bytes>>>,
    pub notifier : broadcast::Sender<usize>,
    pub is_finished : Arc<AtomicBool>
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
    pub content : BTreeSet<String>,
    pub next : BTreeMap<String, PathStorage>
}

impl PathStorage{
    pub fn new(path : String) -> Self{
        Self {
            path,
            content: BTreeSet::new(),
            next: BTreeMap::new()
        }
    }

}

pub async fn add_file(stored_paths: StoredPaths, path: &str) {
    let parts = path_parser(path);
    let without_last = &parts[..parts.len().saturating_sub(1)];
    let file = match parts.last() {
        Some(f) => f,
        None => return,
    };
    let mut root = stored_paths.write().await;
    let mut current = &mut *root;
    let mut current_path = String::new();

    for p in without_last {
        if !current_path.is_empty() {
            current_path.push('/');
        }
        current_path.push_str(p);

        current = current
            .next
            .entry(p.to_string())
            .or_insert_with(|| PathStorage::new(current_path.clone()));
    }
    current.content.insert(file.to_string());
}

fn path_parser(path: & str) -> Vec<String>{
    path.split('/').map(|s| s.to_string()).collect()
}

pub async fn get_subtree(stored_paths: StoredPaths, path: &str, ) -> Option<PathStorage> {
    if path.is_empty() {
        return Some(stored_paths.read().await.clone())
    }

    let parts = path_parser(path);

    let root = stored_paths.read().await;
    let mut current: &PathStorage = &root;

    for p in parts {
        match current.next.get(&p) {
            Some(next) => current = next,
            None => return None
        }
    }

    Some(current.clone())
}

pub type ChunkedStorage = Arc<DashMap<String, StoredData>>;
pub type StoredPaths = Arc<RwLock<PathStorage>>;

#[derive(Clone)]
pub struct AppState{
    pub storage : ChunkedStorage,
    pub stored_paths : StoredPaths
}

impl AppState{
    pub fn new(storage : ChunkedStorage, stored_paths : StoredPaths) -> Self{
        Self{
            storage,
            stored_paths
        }
    }
}