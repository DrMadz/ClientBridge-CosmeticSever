//! Loads player data and starts the HTTP and WebSocket server.

mod network;
mod player_data;

use std::{env, net::SocketAddr, path::Path, sync::Arc};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Use loopback unless COSMETICS_BIND overrides it.
    let address: SocketAddr = env::var("COSMETICS_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()?;
    // Validate player data before opening the listening socket.
    let data = player_data::PlayerData::load(Path::new("Users"))?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    println!(
        "Cosmetics server listening on http://{}",
        listener.local_addr()?
    );
    // Serve HTTP and WebSocket traffic from the same listener.
    axum::serve(listener, network::router(Arc::new(data))).await?;
    Ok(())
}
