//! Loads player data and starts the HTTP and WebSocket server.

mod config;
mod network;
mod player_data;

use std::{env, net::SocketAddr, path::Path, sync::Arc};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Load server settings, with the environment override for existing deployments.
    let config = config::Config::load(Path::new("server.toml"))?;
    let address = match env::var("COSMETICS_BIND") {
        Ok(bind) => bind.parse::<SocketAddr>()?,
        Err(env::VarError::NotPresent) => {
            SocketAddr::new(config.server.bind_address, config.server.port)
        }
        Err(err) => return Err(err.into()),
    };
    // Validate player data before opening the listening socket.
    let data = player_data::PlayerData::load(Path::new("Users"))?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    println!(
        "Cosmetics server listening on http://{}",
        listener.local_addr()?
    );
    // Serve HTTP and WebSocket traffic from the same listener.
    axum::serve(listener, network::router(Arc::new(data), config)).await?;
    Ok(())
}
