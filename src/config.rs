//! Loads and validates the server settings before startup.

use serde::Deserialize;
use std::{fs, io, net::IpAddr, path::Path};
use tokio::sync::Semaphore;

const MAX_QUERY_PLAYERS: usize = 128;

// Missing keys use the same settings as a fresh server.toml.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub server: ServerConfig,
    pub websocket: WebSocketConfig,
    pub assets: AssetConfig,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    pub bind_address: IpAddr,
    pub port: u16,
    pub max_connections: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_address: [127, 0, 0, 1].into(),
            port: 8080,
            max_connections: 6_000,
        }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebSocketConfig {
    pub hello_timeout_seconds: u32,
    pub idle_timeout_seconds: u32,
    pub query_interval_ms: u32,
    pub max_players_per_query: usize,
}

impl Default for WebSocketConfig {
    fn default() -> Self {
        Self {
            hello_timeout_seconds: 10,
            idle_timeout_seconds: 90,
            query_interval_ms: 500,
            max_players_per_query: MAX_QUERY_PLAYERS,
        }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AssetConfig {
    pub cache_seconds: u32,
}

impl Default for AssetConfig {
    fn default() -> Self {
        Self {
            cache_seconds: 3600,
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> io::Result<Self> {
        let contents = match fs::read_to_string(path) {
            Ok(contents) => contents,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(err) => {
                return Err(io::Error::new(
                    err.kind(),
                    format!("{}: {err}", path.display()),
                ))
            }
        };
        let invalid = |message: &str| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{}: {message}", path.display()),
            )
        };

        // Accept the UTF-8 BOM that some Windows editors add.
        let config: Self = toml::from_str(contents.trim_start_matches('\u{feff}'))
            .map_err(|err| invalid(&err.to_string()))?;

        // Validate settings that could break session setup or exceed packet limits.
        if !(1..=Semaphore::MAX_PERMITS).contains(&config.server.max_connections) {
            return Err(invalid(
                "server.max_connections is outside the supported range",
            ));
        }
        if !(1..=MAX_QUERY_PLAYERS).contains(&config.websocket.max_players_per_query) {
            return Err(invalid(
                "websocket.max_players_per_query must be between 1 and 128",
            ));
        }
        for (key, value) in [
            (
                "hello_timeout_seconds",
                config.websocket.hello_timeout_seconds,
            ),
            (
                "idle_timeout_seconds",
                config.websocket.idle_timeout_seconds,
            ),
            ("query_interval_ms", config.websocket.query_interval_ms),
        ] {
            if value == 0 {
                return Err(invalid(&format!(
                    "websocket.{key} must be greater than zero"
                )));
            }
        }
        Ok(config)
    }
}
