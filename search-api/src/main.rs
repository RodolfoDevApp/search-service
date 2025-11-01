// search-api/src/main.rs
use axum::{routing::get, Router};
use std::net::SocketAddr;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Lee el puerto de env (HTTP__PORT) o usa 8090 por defecto
    let port: u16 = std::env::var("HTTP__PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8090);

    // Rutas basicas
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/ping", get(|| async { "pong" }));

    // Escucha en 0.0.0.0 para aceptar conexiones locales o desde Docker
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = TcpListener::bind(addr).await?;
    println!("listening on http://{addr}");

    // Sirve y BLOQUEA hasta que el proceso termine
    axum::serve(listener, app).await?;
    Ok(())
}
