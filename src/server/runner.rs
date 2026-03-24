use axum::extract::Request;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tower::Service;
use tracing::warn;

pub(crate) async fn serve(listener: TcpListener, app: axum::Router) {
    loop {

        let (stream, _) = match listener.accept().await {
            Ok(s) => s,
            Err(e) => {
                warn!("Failed to accept connection: {}", e);
                continue;
            }
        };

        let io = TokioIo::new(stream);
        let app_clone = app.clone();

        tokio::spawn(async move {
            let service = service_fn(move |req: Request<Incoming>| {
                let mut app_clone = app_clone.clone();
                async move {
                    app_clone.call(req.map(axum::body::Body::new)).await
                }
            });

            let result = http1::Builder::new()
                .half_close(true)
                .serve_connection(io, service)
                .await;

            if let Err(err) = result {
                warn!("Connection closed with error: {:?}", err);
            }
        });
    }
}