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

pub type ChunkedStorage = Arc<DashMap<String, StoredData>>;

