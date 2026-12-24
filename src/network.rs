//! Serves textures over HTTP and player appearances over WebSockets.

use crate::{
    config::{Config, WebSocketConfig},
    player_data::{Appearance, PlayerData},
};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{header, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use dashmap::{mapref::entry::Entry, DashMap};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::Semaphore,
    time::{timeout, Instant},
};
use tower_http::services::ServeDir;
use uuid::Uuid;

// Fixed transport limits keep requests and socket writes bounded.
const MAX_PACKET_BYTES: usize = 8 * 1024;
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

// Shared appearance data, presence counts, and connection slots.
struct Server {
    data: Arc<PlayerData>,
    online: DashMap<Uuid, usize>,
    connections: Arc<Semaphore>,
    websocket: WebSocketConfig,
}

// JSON messages accepted from clients.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Hello { uuid: Uuid },
    QueryPlayers { uuids: Vec<Uuid> },
}

// JSON messages sent back to clients.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Reply<'a> {
    Ready,
    PlayerList { players: Vec<Player<'a>> },
    Error { code: &'static str },
}

// Borrow the saved appearance when building a reply.
#[derive(Serialize)]
struct Player<'a> {
    uuid: Uuid,
    #[serde(flatten)]
    appearance: &'a Appearance,
}

// Keep a player online while at least one of their sockets is active.
struct Presence<'a> {
    online: &'a DashMap<Uuid, usize>,
    uuid: Uuid,
}

impl<'a> Presence<'a> {
    fn register(online: &'a DashMap<Uuid, usize>, uuid: Uuid) -> Self {
        *online.entry(uuid).or_insert(0) += 1;
        Self { online, uuid }
    }
}

// Release this socket's presence when its handler exits.
impl Drop for Presence<'_> {
    fn drop(&mut self) {
        if let Entry::Occupied(mut entry) = self.online.entry(self.uuid) {
            if *entry.get() == 1 {
                entry.remove();
            } else {
                *entry.get_mut() -= 1;
            }
        }
    }
}

pub fn router(data: Arc<PlayerData>, config: Config) -> Router {
    let cache_control = if config.assets.cache_seconds == 0 {
        HeaderValue::from_static("no-cache")
    } else {
        HeaderValue::from_str(&format!("public, max-age={}", config.assets.cache_seconds))
            .expect("numeric cache duration produces a valid header")
    };
    // Serve the badge URL from the existing Bages directory.
    let assets = Router::new()
        .nest_service(
            "/badges",
            ServeDir::new("assets/Bages").append_index_html_on_directories(false),
        )
        .fallback_service(ServeDir::new("assets").append_index_html_on_directories(false))
        .layer(middleware::from_fn_with_state(cache_control, cache_asset));
    // Share one server state across all connections.
    let server = Arc::new(Server {
        data,
        online: DashMap::new(),
        connections: Arc::new(Semaphore::new(config.server.max_connections)),
        websocket: config.websocket,
    });
    Router::new()
        .route("/ws", get(upgrade))
        .nest("/assets", assets)
        .with_state(server)
}

// Apply the configured cache policy to successful texture responses.
async fn cache_asset(
    State(cache_control): State<HeaderValue>,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    let mut response = next.run(request).await;
    if matches!(
        response.status(),
        StatusCode::OK | StatusCode::PARTIAL_CONTENT | StatusCode::NOT_MODIFIED
    ) {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, cache_control);
    }
    response
}

async fn upgrade(ws: WebSocketUpgrade, State(server): State<Arc<Server>>) -> Response {
    // Reserve a connection slot for the lifetime of this socket.
    let Ok(permit) = server.connections.clone().try_acquire_owned() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    ws.max_message_size(MAX_PACKET_BYTES)
        .max_frame_size(MAX_PACKET_BYTES)
        .write_buffer_size(0)
        .max_write_buffer_size(256 * 1024)
        .on_upgrade(move |socket| async move {
            let _permit = permit;
            handle_socket(socket, &server).await;
        })
}

async fn handle_socket(mut socket: WebSocket, server: &Server) {
    let settings = &server.websocket;
    let hello_timeout = Duration::from_secs(settings.hello_timeout_seconds.into());
    let idle_timeout = Duration::from_secs(settings.idle_timeout_seconds.into());
    let query_interval = Duration::from_millis(settings.query_interval_ms.into());

    // Require a hello with a self-reported UUID before marking presence.
    let Ok(Some(Request::Hello { uuid })) =
        timeout(hello_timeout, receive_hello(&mut socket)).await
    else {
        return;
    };
    // Save a first-time profile before announcing that the player is online.
    if !server.data.register(uuid).await {
        send(
            &mut socket,
            Reply::Error {
                code: "profile_save_failed",
            },
        )
        .await;
        return;
    }
    let _presence = Presence::register(&server.online, uuid);
    if !send(&mut socket, Reply::Ready).await {
        return;
    }

    let mut next_query = Instant::now();
    loop {
        // Close idle sockets and accept ping or pong as activity.
        let Ok(Some(Ok(message))) = timeout(idle_timeout, socket.recv()).await else {
            break;
        };
        let text = match message {
            Message::Text(text) => text,
            Message::Ping(_) | Message::Pong(_) => continue,
            _ => break,
        };

        // Disconnect clients that send text requests too quickly.
        let now = Instant::now();
        if now < next_query {
            send(
                &mut socket,
                Reply::Error {
                    code: "rate_limited",
                },
            )
            .await;
            break;
        }
        next_query = now + query_interval;
        // Return appearances for requested UUIDs with active sessions.
        let reply = match serde_json::from_str::<Request>(&text) {
            Ok(Request::QueryPlayers { uuids })
                if uuids.len() <= settings.max_players_per_query =>
            {
                let players = uuids
                    .into_iter()
                    .filter(|uuid| server.online.contains_key(uuid))
                    .map(|uuid| Player {
                        uuid,
                        appearance: server.data.appearance(&uuid),
                    })
                    .collect();
                Reply::PlayerList { players }
            }
            Ok(Request::QueryPlayers { .. }) => Reply::Error {
                code: "too_many_players",
            },
            _ => Reply::Error {
                code: "invalid_request",
            },
        };
        if !send(&mut socket, reply).await {
            break;
        }
    }
}

// Read the first text packet while allowing ping and pong frames.
async fn receive_hello(socket: &mut WebSocket) -> Option<Request> {
    while let Some(Ok(message)) = socket.recv().await {
        match message {
            Message::Text(text) => return serde_json::from_str(&text).ok(),
            Message::Ping(_) | Message::Pong(_) => {}
            _ => return None,
        }
    }
    None
}

// Serialize the reply and time out if the socket stalls.
async fn send(socket: &mut WebSocket, reply: Reply<'_>) -> bool {
    let Ok(json) = serde_json::to_string(&reply) else {
        return false;
    };
    matches!(
        timeout(WRITE_TIMEOUT, socket.send(Message::Text(json))).await,
        Ok(Ok(()))
    )
}
