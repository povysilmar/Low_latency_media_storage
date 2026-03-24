mod storage;
mod server;
use crate::server::create_app;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .init();

    let addr = "0.0.0.0:8080";
    create_app(addr).await;
}
