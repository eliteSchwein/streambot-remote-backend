use std::{collections::HashMap, sync::Arc};

use axum::extract::ws::Message;
use sqlx::PgPool;
use tokio::sync::{RwLock, mpsc};
use uuid::Uuid;

use crate::{config::Config, twitch::TwitchClient};

/// Open panel sockets, keyed by Twitch user ID.
pub type UserConnections = HashMap<String, Vec<mpsc::Sender<String>>>;

#[derive(Clone)]
pub struct AppState {
    pub config: Config,
    pub db: PgPool,
    pub valkey: redis::Client,
    pub twitch: TwitchClient,
    /// Shared HTTP client for internal service calls (MediaMTX control API).
    pub http: reqwest::Client,
    pub streambot_connections: Arc<RwLock<HashMap<Uuid, mpsc::Sender<Message>>>>,
    pub user_connections: Arc<RwLock<UserConnections>>,
    pub instance_connections: Arc<RwLock<HashMap<Uuid, UserConnections>>>,
}
