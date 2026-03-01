mod storage;
mod server;
use crate::server::create_app;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .init();

    create_app().await;
}
