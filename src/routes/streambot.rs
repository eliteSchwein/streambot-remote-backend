use axum::{
    Json,
    extract::{
        Path as AxumPath, Query, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::HeaderMap,
    response::IntoResponse,
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use data_encoding::HEXLOWER;
use futures_util::{SinkExt, StreamExt};
use rand::RngExt;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    sync::mpsc,
    time::{Duration, Instant, MissedTickBehavior},
};
use uuid::Uuid;

use crate::{
    error::AppError,
    routes::{
        api::{
            websocket_create_instance, websocket_delete_instance, websocket_me,
            websocket_streamers, websocket_update_user_settings, websocket_user_settings,
        },
        bot2bot,
        kofi::{
            websocket_delete_kofi_settings, websocket_kofi_settings, websocket_save_kofi_settings,
        },
        mod_panel::{
            require_access, valid_dashboard_section, websocket_dashboard,
            websocket_dashboard_action, websocket_instances,
        },
        webcam::{
            remove_webcam_camera, start_webcam_stream, stop_all_webcam_streams, stop_webcam_stream,
            webcam_state_message,
        },
    },
    session::{Session, get_session, random_token},
    state::AppState,
};

pub(super) const STARTUP_METHOD: &str = "notify_startup_update";

const REGISTRATION_TTL_SECONDS: u64 = 30;
const MAX_PIN_ATTEMPTS: i64 = 5;

/// Browsers answer pings on their own, so a silent panel (sleeping laptop, lost network) is gone.
const PANEL_PING_INTERVAL: Duration = Duration::from_secs(20);
const PANEL_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Serialize, Deserialize)]
pub struct RegistrationRequest {
    pub name: String,
    pub twitch_login: String,
    pub twitch_user_id: String,
    pub streamer_id: Uuid,
    pub pin: String,
    pub pin_hash: String,
}

#[derive(Deserialize)]
pub struct StartRegistrationRequest {
    pub name: String,
    pub twitch_login: String,
}

#[derive(Serialize)]
pub struct StartRegistrationResponse {
    pub pairing_id: Uuid,
    pub twitch_login: String,
    pub expires_in: u64,
}

pub async fn registration_start(
    State(state): State<AppState>,
    Json(body): Json<StartRegistrationRequest>,
) -> Result<Json<StartRegistrationResponse>, AppError> {
    let name = body.name.trim();
    if name.is_empty() {
        return Err(AppError::BadRequest("name cannot be empty".into()));
    }
    let twitch_login = body
        .twitch_login
        .trim()
        .trim_start_matches('@')
        .to_lowercase();
    if twitch_login.is_empty()
        || !twitch_login
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(AppError::BadRequest("twitch_login is invalid".into()));
    }

    let owner: Option<(Uuid, String, String)> = sqlx::query_as(
        "SELECT id, twitch_user_id, login FROM streamers WHERE LOWER(login)=LOWER($1)",
    )
    .bind(&twitch_login)
    .fetch_optional(&state.db)
    .await?;
    let (streamer_id, twitch_user_id, canonical_login) = owner.ok_or_else(|| {
        AppError::BadRequest("this Twitch user has not logged into the cloud yet".into())
    })?;

    let pairing_id = Uuid::new_v4();
    let pin = format!("{:06}", rand::rng().random_range(0..1_000_000u32));
    let request = RegistrationRequest {
        name: name.to_owned(),
        twitch_login: canonical_login.clone(),
        twitch_user_id: twitch_user_id.clone(),
        streamer_id,
        pin_hash: sha256(&pin),
        pin: pin.clone(),
    };

    let mut conn = state.valkey.get_multiplexed_async_connection().await?;
    let key = format!("streambot_registration:{pairing_id}");
    let _: () = conn
        .set_ex(
            &key,
            serde_json::to_string(&request).map_err(|e| AppError::Internal(e.into()))?,
            REGISTRATION_TTL_SECONDS,
        )
        .await?;
    let user_key = format!("streambot_registration_user:{twitch_user_id}");
    let _: usize = conn.sadd(&user_key, pairing_id.to_string()).await?;
    let _: bool = conn
        .expire(&user_key, (REGISTRATION_TTL_SECONDS + 5) as i64)
        .await?;

    notify_user(
        &state,
        &twitch_user_id,
        json!({
            "type": "notify_streambot_registration",
            "status": "pending",
            "pairing_id": pairing_id,
            "name": name,
            "twitch_login": canonical_login,
            "pin": pin,
            "expires_in": REGISTRATION_TTL_SECONDS,
            "remaining_seconds": REGISTRATION_TTL_SECONDS,
            "progress": 100,
        }),
    )
    .await;

    spawn_registration_countdown(
        state.clone(),
        twitch_user_id.clone(),
        pairing_id,
        name.to_owned(),
        canonical_login.clone(),
        pin.clone(),
    );

    tracing::info!(%pairing_id, name=%name, twitch_login=%twitch_login, "created PIN Streambot registration");
    Ok(Json(StartRegistrationResponse {
        pairing_id,
        twitch_login,
        expires_in: REGISTRATION_TTL_SECONDS,
    }))
}

#[derive(Deserialize)]
pub struct VerifyRegistrationRequest {
    pub pairing_id: Uuid,
    pub pin: String,
}

#[derive(Serialize)]
pub struct VerifyRegistrationResponse {
    pub streamer_id: Uuid,
    pub instance_id: Uuid,
    pub name: String,
    pub token: String,
}

pub async fn registration_verify(
    State(state): State<AppState>,
    Json(body): Json<VerifyRegistrationRequest>,
) -> Result<Json<VerifyRegistrationResponse>, AppError> {
    let mut conn = state.valkey.get_multiplexed_async_connection().await?;
    let key = format!("streambot_registration:{}", body.pairing_id);
    let raw: Option<String> = conn.get(&key).await?;
    let request: RegistrationRequest =
        serde_json::from_str(&raw.ok_or_else(|| {
            AppError::BadRequest("registration expired or does not exist".into())
        })?)
        .map_err(|e| AppError::Internal(e.into()))?;

    let attempts_key = format!("streambot_registration_attempts:{}", body.pairing_id);
    let attempts: i64 = conn.incr(&attempts_key, 1).await?;
    if attempts == 1 {
        let _: bool = conn
            .expire(&attempts_key, REGISTRATION_TTL_SECONDS as i64)
            .await?;
    }
    if attempts > MAX_PIN_ATTEMPTS {
        let _: () = conn.del(&key).await?;
        return Err(AppError::BadRequest(
            "too many invalid PIN attempts; start registration again".into(),
        ));
    }
    if sha256(body.pin.trim()) != request.pin_hash {
        tracing::warn!(pairing_id=%body.pairing_id, attempts, "Streambot registration PIN rejected");
        return Err(AppError::Unauthorized);
    }

    let token = random_token(32);
    let token_hash = sha256(&token);
    let instance_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO streambot_instances (id, streamer_id, name, token_hash) VALUES ($1,$2,$3,$4)",
    )
    .bind(instance_id)
    .bind(request.streamer_id)
    .bind(&request.name)
    .bind(token_hash)
    .execute(&state.db)
    .await?;

    let _: () = conn.del(&key).await?;
    let _: () = conn.del(&attempts_key).await?;
    let user_key = format!("streambot_registration_user:{}", request.twitch_user_id);
    let _: usize = conn.srem(&user_key, body.pairing_id.to_string()).await?;

    notify_user(
        &state,
        &request.twitch_user_id,
        json!({
            "type": "notify_streambot_registration",
            "status": "completed",
            "pairing_id": body.pairing_id,
            "instance_id": instance_id,
            "streamer_id": request.streamer_id,
            "name": request.name,
        }),
    )
    .await;
    notify_user(
        &state,
        &request.twitch_user_id,
        json!({
            "type":"notify_instance_created",
            "instance": {
                "id":instance_id,
                "streamer_id":request.streamer_id,
                "name":request.name,
                "online":false
            }
        }),
    )
    .await;

    bot2bot::publish_peers(&state, request.streamer_id).await;
    tracing::info!(pairing_id=%body.pairing_id, %instance_id, streamer_id=%request.streamer_id, "Streambot registration completed by PIN");
    Ok(Json(VerifyRegistrationResponse {
        streamer_id: request.streamer_id,
        instance_id,
        name: request.name,
        token,
    }))
}

#[derive(Deserialize)]
pub struct RegistrationStatusQuery {
    pub pairing_id: Uuid,
}
#[derive(Serialize)]
pub struct RegistrationStatusResponse {
    pub pairing_id: Uuid,
    pub status: String,
}

pub async fn registration_status(
    State(state): State<AppState>,
    Query(query): Query<RegistrationStatusQuery>,
) -> Result<Json<RegistrationStatusResponse>, AppError> {
    let mut conn = state.valkey.get_multiplexed_async_connection().await?;
    let exists: bool = conn
        .exists(format!("streambot_registration:{}", query.pairing_id))
        .await?;
    Ok(Json(RegistrationStatusResponse {
        pairing_id: query.pairing_id,
        status: if exists {
            "pending"
        } else {
            "expired_or_completed"
        }
        .into(),
    }))
}

pub async fn ws_user(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, AppError> {
    let session = get_session(&state, &headers).await?;
    Ok(ws.on_upgrade(move |socket| handle_user_socket(state, socket, session)))
}

async fn handle_user_socket(state: AppState, socket: WebSocket, session: Session) {
    let twitch_user_id = session.twitch_user_id.clone();
    let (mut sender, mut receiver) = socket.split();
    let (tx, mut rx) = mpsc::channel::<String>(32);
    state
        .user_connections
        .write()
        .await
        .entry(twitch_user_id.clone())
        .or_default()
        .push(tx);

    let _ = sender
        .send(Message::Text(
            json!({"type":"connected","scope":"user"})
                .to_string()
                .into(),
        ))
        .await;
    if let Ok(user) = websocket_me(&state, &session).await {
        let _ = sender
            .send(Message::Text(
                json!({"type":"notify_user_update","user":user})
                    .to_string()
                    .into(),
            ))
            .await;
    }
    if let Ok(settings) = websocket_user_settings(&state, &session).await {
        let _ = sender
            .send(Message::Text(
                json!({"type":"notify_user_settings_update","settings":settings})
                    .to_string()
                    .into(),
            ))
            .await;
    }
    if let Ok(streamers) = websocket_streamers(&state, &session).await {
        let _ = sender
            .send(Message::Text(
                json!({"type":"notify_streamers_update","streamers":streamers})
                    .to_string()
                    .into(),
            ))
            .await;
    }
    if let Ok(instances) = websocket_instances(&state, &session).await {
        let _ = sender
            .send(Message::Text(
                json!({"type":"notify_instances_update","instances":instances})
                    .to_string()
                    .into(),
            ))
            .await;
    }
    if let Ok(activity) = bot2bot::activity(&state, &session).await {
        let _ = sender
            .send(Message::Text(activity.to_string().into()))
            .await;
    }
    if let Ok(integrations) = websocket_kofi_settings(&state, &session).await {
        let data = integrations
            .as_array()
            .and_then(|items| items.first())
            .cloned()
            .unwrap_or(Value::Null);
        let _ = sender
            .send(Message::Text(
                json!({
                    "type":"notify_kofi_settings_update",
                    "data":data,
                    "integrations":integrations
                })
                .to_string()
                .into(),
            ))
            .await;
    }
    if let Ok(mut conn) = state.valkey.get_multiplexed_async_connection().await {
        let ids: Vec<String> = conn
            .smembers(format!("streambot_registration_user:{twitch_user_id}"))
            .await
            .unwrap_or_default();
        for id in ids {
            if let Ok(Some(raw)) = conn
                .get::<_, Option<String>>(format!("streambot_registration:{id}"))
                .await
                && let Ok(req) = serde_json::from_str::<RegistrationRequest>(&raw)
            {
                let remaining_seconds: u64 = conn
                    .ttl(format!("streambot_registration:{id}"))
                    .await
                    .ok()
                    .and_then(|ttl: i64| (ttl > 0).then_some(ttl as u64))
                    .unwrap_or(0);
                let progress = registration_progress_percent(remaining_seconds);
                let msg = json!({
                    "type":"notify_streambot_registration",
                    "status":"pending",
                    "pairing_id":id,
                    "name":req.name,
                    "twitch_login":req.twitch_login,
                    "pin":req.pin,
                    "expires_in":remaining_seconds,
                    "remaining_seconds":remaining_seconds,
                    "progress":progress
                })
                .to_string();
                let _ = sender.send(Message::Text(msg.into())).await;
            }
        }
    }

    let send_task = tokio::spawn(async move {
        while let Some(text) = rx.recv().await {
            if sender.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
    });
    while let Some(message) = receiver.next().await {
        match message {
            Ok(Message::Text(text)) => {
                match handle_user_message(&state, &session, text.as_str()).await {
                    Ok(Some(reply)) => {
                        notify_user(&state, &twitch_user_id, reply).await;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        let reply =
                            json!({"type":"notify_error","error":error.to_string()}).to_string();
                        if let Some(list) = state.user_connections.read().await.get(&twitch_user_id)
                            && let Some(tx) = list.last()
                        {
                            let _ = tx.try_send(reply);
                        }
                    }
                }
            }
            Ok(Message::Close(_)) | Err(_) => break,
            Ok(Message::Binary(_)) | Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
        }
    }
    send_task.abort();
    let mut connections = state.user_connections.write().await;
    let remove_user = if let Some(list) = connections.get_mut(&twitch_user_id) {
        list.retain(|s| !s.is_closed());
        list.is_empty()
    } else {
        false
    };
    if remove_user {
        connections.remove(&twitch_user_id);
    }
}

pub async fn ws_instance(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(instance_id): AxumPath<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    let session = get_session(&state, &headers).await?;

    require_access(&state, &session, instance_id).await?;
    Ok(ws.on_upgrade(move |socket| handle_instance_socket(state, socket, session, instance_id)))
}

async fn handle_instance_socket(
    state: AppState,
    socket: WebSocket,
    session: Session,
    instance_id: Uuid,
) {
    let twitch_user_id = session.twitch_user_id.clone();
    let (mut sender, mut receiver) = socket.split();
    let (tx, mut rx) = mpsc::channel::<String>(16);

    state
        .instance_connections
        .write()
        .await
        .entry(instance_id)
        .or_default()
        .entry(twitch_user_id.clone())
        .or_default()
        .push(tx);
    publish_connected_moderators(&state, instance_id).await;

    tracing::info!(%instance_id, twitch_user_id=%twitch_user_id, "instance panel websocket connected");

    if sender
        .send(Message::Text(
            json!({
                "type":"connected",
                "scope":"instance",
                "instance_id":instance_id
            })
            .to_string()
            .into(),
        ))
        .await
        .is_err()
    {
        drop(rx);
        remove_instance_connection(&state, instance_id, &twitch_user_id).await;
        return;
    }

    // Register the listener before reading the baseline so an update during upgrade is queued.
    let initial_dashboard = match websocket_dashboard(&state, &session, instance_id).await {
        Ok(dashboard) => dashboard,
        Err(error) => {
            let _ = sender
                .send(Message::Text(
                    json!({
                        "type":"notify_error",
                        "instance_id":instance_id,
                        "error":error.to_string()
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            drop(rx);
            remove_instance_connection(&state, instance_id, &twitch_user_id).await;
            return;
        }
    };
    let _ = sender
        .send(Message::Text(
            json!({
                "type":"snapshot",
                "data":initial_dashboard
            })
            .to_string()
            .into(),
        ))
        .await;

    if let Ok(mut conn) = state.valkey.get_multiplexed_async_connection().await {
        let bytes: Option<Vec<u8>> = conn
            .get(format!("streambot:{instance_id}:yolobox_preview:data"))
            .await
            .unwrap_or(None);
        if let Some(bytes) = bytes {
            let mime: Option<String> = conn
                .get(format!("streambot:{instance_id}:yolobox_preview:mime"))
                .await
                .unwrap_or(None);
            let _ = sender
                .send(Message::Text(
                    json!({
                        "type":"notify_yolobox_preview",
                        "instance_id":instance_id,
                        "mime":mime.unwrap_or_else(|| "image/jpeg".into()),
                        "data":BASE64_STANDARD.encode(bytes),
                    })
                    .to_string()
                    .into(),
                ))
                .await;
        }
    }

    let webcam_state = webcam_state_message(&state, instance_id).await;
    let _ = sender
        .send(Message::Text(webcam_state.to_string().into()))
        .await;

    // Every instance websocket owns its own Tokio send task/queue. A slow or noisy
    // instance therefore cannot block another instance's frontend updates.
    let send_task = tokio::spawn(async move {
        let mut ping = tokio::time::interval(PANEL_PING_INTERVAL);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let message = tokio::select! {
                text = rx.recv() => match text { Some(text) => Message::Text(text.into()), None => break },
                _ = ping.tick() => Message::Ping(Vec::new().into()),
            };
            if sender.send(message).await.is_err() {
                break;
            }
        }
    });

    while let Ok(Some(message)) = tokio::time::timeout(PANEL_TIMEOUT, receiver.next()).await {
        match message {
            Ok(Message::Text(text)) => {
                match handle_instance_message(&state, &session, instance_id, text.as_str()).await {
                    Ok(Some(reply)) => {
                        notify_instance_user(&state, instance_id, &twitch_user_id, reply).await;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        notify_instance_user(
                            &state,
                            instance_id,
                            &twitch_user_id,
                            json!({
                                "type":"notify_error",
                                "instance_id":instance_id,
                                "error":error.to_string()
                            }),
                        )
                        .await;
                    }
                }
            }
            Ok(Message::Close(_)) | Err(_) => break,
            Ok(Message::Binary(_)) | Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
        }
    }

    // Wait for the task: only then its queue is closed and the connection can be removed.
    send_task.abort();
    let _ = send_task.await;
    remove_instance_connection(&state, instance_id, &twitch_user_id).await;
    tracing::info!(%instance_id, twitch_user_id=%twitch_user_id, "instance panel websocket disconnected");
}

async fn handle_instance_message(
    state: &AppState,
    session: &Session,
    instance_id: Uuid,
    text: &str,
) -> Result<Option<Value>, AppError> {
    let value: Value = serde_json::from_str(text)
        .map_err(|_| AppError::BadRequest("websocket message must be valid JSON".into()))?;
    let kind = value.get("type").and_then(Value::as_str).unwrap_or("");

    match kind {
        "twitch_action" | "action" => {
            let method = value
                .get("method")
                .and_then(Value::as_str)
                .ok_or_else(|| AppError::BadRequest("method is required".into()))?;
            if !matches!(
                method,
                "twitch_timeout"
                    | "twitch_ban"
                    | "twitch_unban"
                    | "twitch_warn"
                    | "twitch_clear_chat"
                    | "twitch_delete_message"
                    | "twitch_unmoderator"
                    | "twitch_unvip"
                    | "twitch_shield_mode"
                    | "twitch_slow_chat"
                    | "twitch_emote_only"
                    | "twitch_followers_only"
                    | "twitch_subscribers_only"
                    | "twitch_unique_chat"
            ) {
                return Err(AppError::BadRequest(
                    "unsupported Twitch cloud action".into(),
                ));
            }
            let params = value.get("params").cloned().unwrap_or(Value::Null);
            let request_id = value
                .get("request_id")
                .and_then(Value::as_str)
                .and_then(|v| Uuid::parse_str(v).ok())
                .unwrap_or_else(Uuid::new_v4);

            websocket_dashboard_action(
                state,
                session,
                instance_id,
                "twitch",
                method,
                params,
                request_id,
            )
            .await?;
            Ok(Some(json!({
                "type":"notify_dashboard_action_accepted",
                "instance_id":instance_id,
                "section":"twitch",
                "action":method,
                "request_id":request_id
            })))
        }
        "dashboard_action" => {
            let section = value
                .get("section")
                .and_then(Value::as_str)
                .ok_or_else(|| AppError::BadRequest("section is required".into()))?;
            let action = value
                .get("action")
                .and_then(Value::as_str)
                .ok_or_else(|| AppError::BadRequest("action is required".into()))?;
            let payload = value.get("payload").cloned().unwrap_or(Value::Null);
            let request_id = value
                .get("request_id")
                .and_then(Value::as_str)
                .and_then(|v| Uuid::parse_str(v).ok())
                .unwrap_or_else(Uuid::new_v4);

            // Re-check access for every mutation so a socket that lost moderator
            // access cannot keep controlling the instance until it reconnects.
            websocket_dashboard_action(
                state,
                session,
                instance_id,
                section,
                action,
                payload,
                request_id,
            )
            .await?;
            Ok(Some(json!({
                "type":"notify_dashboard_action_accepted",
                "instance_id":instance_id,
                "section":section,
                "action":action,
                "request_id":request_id
            })))
        }
        "resync" => {
            let dashboard = websocket_dashboard(state, session, instance_id).await?;
            Ok(Some(
                json!({"type":"notify_dashboard_snapshot","data":dashboard,"source":"resync"}),
            ))
        }
        _ => Err(AppError::BadRequest(
            "unknown instance websocket message type".into(),
        )),
    }
}

async fn handle_user_message(
    state: &AppState,
    session: &Session,
    text: &str,
) -> Result<Option<Value>, AppError> {
    let value: Value = serde_json::from_str(text)
        .map_err(|_| AppError::BadRequest("websocket message must be valid JSON".into()))?;
    let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
    match kind {
        "update_user_settings" => {
            let language = value.get("language").and_then(Value::as_str);
            let dashboard_layouts = value.get("dashboard_layouts");
            let settings =
                websocket_update_user_settings(state, session, language, dashboard_layouts).await?;
            Ok(Some(
                json!({"type":"notify_user_settings_update","settings":settings,"source":"mutation"}),
            ))
        }
        "save_kofi_settings" => {
            let streamer_id = parse_uuid_field(&value, "streamer_id")?;
            let verification_token = value.get("verification_token").and_then(Value::as_str);
            let relay_urls = value.get("relay_urls");
            let integration = websocket_save_kofi_settings(
                state,
                session,
                streamer_id,
                verification_token,
                relay_urls,
            )
            .await?;
            let integrations = websocket_kofi_settings(state, session).await?;
            Ok(Some(json!({
                "type":"notify_kofi_settings_update",
                "data":integration,
                "integrations":integrations,
                "event":"saved"
            })))
        }
        "delete_kofi_settings" => {
            let streamer_id = parse_uuid_field(&value, "streamer_id")?;
            websocket_delete_kofi_settings(state, session, streamer_id).await?;
            let integrations = websocket_kofi_settings(state, session).await?;
            let data = integrations
                .as_array()
                .and_then(|items| items.first())
                .cloned()
                .unwrap_or(Value::Null);
            Ok(Some(json!({
                "type":"notify_kofi_settings_update",
                "data":data,
                "integrations":integrations,
                "deleted_streamer_id":streamer_id,
                "event":"deleted"
            })))
        }
        "create_instance" => {
            let streamer_id = parse_uuid_field(&value, "streamer_id")?;
            let name = value
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| AppError::BadRequest("name is required".into()))?;

            let instance = websocket_create_instance(state, session, streamer_id, name).await?;
            bot2bot::publish_peers(state, streamer_id).await;

            // Creation is intentionally emitted as two ordered notifications:
            // 1. immediate creation event (also carries the one-time token)
            // 2. freshly rebuilt canonical list that the frontend treats as authoritative
            notify_user(
                state,
                &session.twitch_user_id,
                json!({
                    "type": "notify_instance_created",
                    "instance": instance
                }),
            )
            .await;

            let instances = websocket_instances(state, session).await?;
            notify_user(
                state,
                &session.twitch_user_id,
                json!({
                    "type": "notify_instances_update",
                    "instances": instances
                }),
            )
            .await;

            Ok(None)
        }
        "delete_instance" => {
            let instance_id = parse_uuid_field(&value, "instance_id")?;

            // Capture moderators before deleting cache/state so their open panels can
            // immediately remove the instance too. websocket_delete_instance resolves
            // the owning streamer internally and enforces owner-only access.
            let moderators = load_moderator_map(state, instance_id)
                .await
                .unwrap_or_else(|_| json!([]));
            let mut affected_users = moderator_ids(&moderators);
            affected_users.push(session.twitch_user_id.clone());
            affected_users.sort();
            affected_users.dedup();

            let streamer_id = websocket_delete_instance(state, session, instance_id).await?;

            let deleted = json!({
                "type":"notify_instance_deleted",
                "instance_id":instance_id,
                "streamer_id":streamer_id
            });
            notify_instance(state, instance_id, deleted.clone()).await;
            notify_users(state, affected_users, deleted).await;

            // Drop the local Streambot command channel and all per-instance viewer
            // channels. Dropping the senders causes their websocket tasks to finish.
            state
                .streambot_connections
                .write()
                .await
                .remove(&instance_id);
            state
                .instance_connections
                .write()
                .await
                .remove(&instance_id);
            purge_instance_cache(state, instance_id).await;
            bot2bot::publish_peers(state, streamer_id).await;

            let instances = websocket_instances(state, session).await?;
            Ok(Some(json!({
                "type":"notify_instances_update",
                "instances":instances,
                "deleted_instance_id":instance_id,
                "event":"deleted"
            })))
        }
        // Recovery only. Normal panel operation must never poll or expose reload buttons.
        // A reconnect automatically performs the same full bootstrap, so this is mainly
        // useful for debugging clients that cannot reconnect their websocket cleanly.
        "resync" => {
            let user = websocket_me(state, session).await?;
            let settings = websocket_user_settings(state, session).await?;
            let streamers = websocket_streamers(state, session).await?;
            let instances = websocket_instances(state, session).await?;
            let kofi_integrations = websocket_kofi_settings(state, session).await?;
            Ok(Some(json!({
                "type":"notify_resync",
                "user":user,
                "settings":settings,
                "streamers":streamers,
                "instances":instances,
                "kofi_integrations":kofi_integrations
            })))
        }
        _ => Err(AppError::BadRequest(
            "unknown user websocket message type".into(),
        )),
    }
}

async fn purge_instance_cache(state: &AppState, instance_id: Uuid) {
    // The instance row (and its webcam_streams rows) is already gone; active
    // sessions are resolved through `streambot:{id}:webcams` in Valkey. This
    // also kicks any MediaMTX publisher/readers of the deleted instance.
    if let Err(err) = stop_all_webcam_streams(state, instance_id).await {
        tracing::warn!(%instance_id, error=?err, "failed to clean up webcam stream of deleted instance");
    }

    let mut conn = match state.valkey.get_multiplexed_async_connection().await {
        Ok(conn) => conn,
        Err(err) => {
            tracing::warn!(%instance_id, error=?err, "failed to open Valkey connection while deleting instance");
            return;
        }
    };

    let mut keys = vec![
        format!("streambot:{instance_id}:online"),
        format!("streambot:{instance_id}:last_message"),
        format!("streambot:{instance_id}:moderators"),
        format!("streambot:{instance_id}:panel_state"),
        format!("streambot:{instance_id}:dashboard:updated_at"),
        format!("streambot:{instance_id}:dashboard:version"),
        format!("streambot:{instance_id}:dashboard:connections"),
        format!("streambot:{instance_id}:yolobox_preview:data"),
        format!("streambot:{instance_id}:yolobox_preview:mime"),
    ];
    for section in crate::routes::mod_panel::DASHBOARD_SECTIONS {
        keys.push(format!("streambot:{instance_id}:dashboard:{section}"));
    }

    if let Err(err) = redis::cmd("DEL")
        .arg(keys)
        .query_async::<()>(&mut conn)
        .await
    {
        tracing::warn!(%instance_id, error=?err, "failed to purge deleted instance cache");
    }
}

fn parse_uuid_field(value: &Value, field: &str) -> Result<Uuid, AppError> {
    let raw = value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::BadRequest(format!("{field} is required")))?;
    Uuid::parse_str(raw).map_err(|_| AppError::BadRequest(format!("{field} is invalid")))
}

fn registration_progress_percent(remaining_seconds: u64) -> u64 {
    if REGISTRATION_TTL_SECONDS == 0 {
        return 0;
    }
    ((remaining_seconds.min(REGISTRATION_TTL_SECONDS) * 100) / REGISTRATION_TTL_SECONDS).min(100)
}

fn spawn_registration_countdown(
    state: AppState,
    twitch_user_id: String,
    pairing_id: Uuid,
    name: String,
    twitch_login: String,
    pin: String,
) {
    tokio::spawn(async move {
        let registration_key = format!("streambot_registration:{pairing_id}");
        let user_key = format!("streambot_registration_user:{twitch_user_id}");
        let pairing_id_string = pairing_id.to_string();

        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        interval.tick().await;

        loop {
            interval.tick().await;

            let mut conn = match state.valkey.get_multiplexed_async_connection().await {
                Ok(conn) => conn,
                Err(error) => {
                    tracing::warn!(%pairing_id, error=?error, "failed to update registration countdown");
                    continue;
                }
            };

            let ttl: i64 = match conn.ttl(&registration_key).await {
                Ok(ttl) => ttl,
                Err(error) => {
                    tracing::warn!(%pairing_id, error=?error, "failed to read registration countdown TTL");
                    continue;
                }
            };

            if ttl > 0 {
                let remaining_seconds = ttl as u64;
                notify_user(
                    &state,
                    &twitch_user_id,
                    json!({
                        "type": "notify_streambot_registration",
                        "status": "pending",
                        "pairing_id": pairing_id,
                        "name": name,
                        "twitch_login": twitch_login,
                        "pin": pin,
                        "expires_in": remaining_seconds,
                        "remaining_seconds": remaining_seconds,
                        "progress": registration_progress_percent(remaining_seconds),
                    }),
                )
                .await;
                continue;
            }

            // Verification removes the pairing id from the user set before this
            // task sees the registration key disappear. Natural expiry leaves it
            // in the slightly longer-lived set, which lets us avoid sending an
            // incorrect `expired` update after a successful verification.
            let still_pending: bool = conn
                .sismember(&user_key, &pairing_id_string)
                .await
                .unwrap_or(false);
            if still_pending {
                let _: Result<usize, _> = conn.srem(&user_key, &pairing_id_string).await;
                notify_user(
                    &state,
                    &twitch_user_id,
                    json!({
                        "type": "notify_streambot_registration",
                        "status": "expired",
                        "pairing_id": pairing_id,
                        "name": name,
                        "twitch_login": twitch_login,
                        "expires_in": 0,
                        "remaining_seconds": 0,
                        "progress": 0,
                    }),
                )
                .await;
            }
            break;
        }
    });
}

pub(crate) async fn notify_user(state: &AppState, twitch_user_id: &str, value: Value) {
    let text = value.to_string();
    let mut connections = state.user_connections.write().await;
    if let Some(list) = connections.get_mut(twitch_user_id) {
        list.retain(|sender| !sender.is_closed());
        for sender in list.iter() {
            let _ = sender.try_send(text.clone());
        }
    }
}

async fn notify_users(state: &AppState, mut user_ids: Vec<String>, value: Value) {
    user_ids.sort();
    user_ids.dedup();
    for user_id in user_ids {
        notify_user(state, &user_id, value.clone()).await;
    }
}

pub(crate) async fn notify_instance(state: &AppState, instance_id: Uuid, value: Value) {
    let text = value.to_string();
    let senders: Vec<mpsc::Sender<String>> = {
        let connections = state.instance_connections.read().await;
        connections
            .get(&instance_id)
            .map(|users| {
                users
                    .values()
                    .flat_map(|list| list.iter().cloned())
                    .collect()
            })
            .unwrap_or_default()
    };
    for sender in senders {
        let _ = sender.try_send(text.clone());
    }
    cleanup_instance_connections(state, instance_id).await;
}

async fn notify_instance_user(
    state: &AppState,
    instance_id: Uuid,
    twitch_user_id: &str,
    value: Value,
) {
    let text = value.to_string();
    let senders: Vec<mpsc::Sender<String>> = {
        let connections = state.instance_connections.read().await;
        connections
            .get(&instance_id)
            .and_then(|users| users.get(twitch_user_id))
            .map(|list| list.to_vec())
            .unwrap_or_default()
    };
    for sender in senders {
        let _ = sender.try_send(text.clone());
    }
    cleanup_instance_connections(state, instance_id).await;
}

async fn cleanup_instance_connections(state: &AppState, instance_id: Uuid) {
    let mut connections = state.instance_connections.write().await;
    let Some(users) = connections.get_mut(&instance_id) else {
        return;
    };
    let before = users.len();
    users.retain(|_, list| {
        list.retain(|sender| !sender.is_closed());
        !list.is_empty()
    });
    let user_left = users.len() != before;
    if users.is_empty() {
        connections.remove(&instance_id);
    }
    drop(connections);
    if user_left {
        publish_connected_moderators(state, instance_id).await;
    }
}

/// Tells the Streambot which moderators have its panel open. Older Streambots ignore the message.
async fn publish_connected_moderators(state: &AppState, instance_id: Uuid) {
    let Some(streambot) = state
        .streambot_connections
        .read()
        .await
        .get(&instance_id)
        .cloned()
    else {
        return;
    };
    let moderators = match load_moderator_map(state, instance_id).await {
        Ok(moderators) => moderators,
        Err(error) => {
            tracing::warn!(%instance_id, error = ?error, "failed to load moderators for the panel presence");
            return;
        }
    };
    // Queue while holding the lock, so a later join or leave cannot be overtaken by this list.
    let connections = state.instance_connections.read().await;
    let connected = connections
        .get(&instance_id)
        .map(|users| users.keys().map(String::as_str).collect::<Vec<_>>())
        .unwrap_or_default();
    let message = json!({
        "type":"notify_cloud_moderators",
        "moderators":connected_moderators(&moderators, &connected)
    });
    if streambot
        .try_send(Message::Text(message.to_string().into()))
        .is_err()
    {
        tracing::warn!(%instance_id, "failed to queue the panel presence for the Streambot");
    }
}

/// The moderators among the connected users, sorted by name. The owner is not in the map.
fn connected_moderators(moderators: &Value, connected: &[&str]) -> Vec<Value> {
    let text = |item: &Value, keys: &[&str]| {
        keys.iter()
            .find_map(|key| item.get(*key).and_then(Value::as_str))
            .unwrap_or_default()
            .to_owned()
    };
    let entries: Vec<(String, &Value)> = match moderators {
        Value::Array(items) => items.iter().map(|item| (String::new(), item)).collect(),
        Value::Object(map) => map.iter().map(|(key, item)| (key.clone(), item)).collect(),
        _ => Vec::new(),
    };
    let mut result: Vec<(String, Value)> = entries
        .into_iter()
        .filter_map(|(key, item)| {
            let id = Some(text(item, &["twitch_user_id", "user_id", "id"]))
                .filter(|id| !id.is_empty())
                .unwrap_or(key);
            if !connected.contains(&id.as_str()) {
                return None;
            }
            let login = text(item, &["login", "name"]);
            let name = [
                text(item, &["display_name", "displayName"]),
                login.clone(),
                id.clone(),
            ]
            .into_iter()
            .find(|name| !name.is_empty())?;
            Some((
                name.to_lowercase(),
                json!({"twitch_user_id":id,"login":login,"display_name":name}),
            ))
        })
        .collect();
    result.sort_by(|a, b| a.0.cmp(&b.0));
    result.into_iter().map(|(_, moderator)| moderator).collect()
}

async fn remove_instance_connection(state: &AppState, instance_id: Uuid, twitch_user_id: &str) {
    let mut connections = state.instance_connections.write().await;
    let remove_instance = if let Some(users) = connections.get_mut(&instance_id) {
        if let Some(list) = users.get_mut(twitch_user_id) {
            list.retain(|sender| !sender.is_closed());
            if list.is_empty() {
                users.remove(twitch_user_id);
            }
        }
        users.is_empty()
    } else {
        false
    };
    if remove_instance {
        connections.remove(&instance_id);
    }
    drop(connections);
    publish_connected_moderators(state, instance_id).await;
}

async fn revoke_instance_user(state: &AppState, instance_id: Uuid, twitch_user_id: &str) {
    notify_instance_user(
        state,
        instance_id,
        twitch_user_id,
        json!({
            "type":"notify_instance_access_revoked",
            "instance_id":instance_id
        }),
    )
    .await;
    let mut connections = state.instance_connections.write().await;
    let remove_instance = if let Some(users) = connections.get_mut(&instance_id) {
        users.remove(twitch_user_id);
        users.is_empty()
    } else {
        false
    };
    if remove_instance {
        connections.remove(&instance_id);
    }
    drop(connections);
    publish_connected_moderators(state, instance_id).await;
}

fn moderator_ids(value: &Value) -> Vec<String> {
    let mut out = Vec::new();
    match value {
        Value::Array(items) => {
            for item in items {
                if let Some(id) = item
                    .get("twitch_user_id")
                    .or_else(|| item.get("user_id"))
                    .or_else(|| item.get("id"))
                    .and_then(Value::as_str)
                {
                    out.push(id.to_owned());
                }
            }
        }
        Value::Object(map) => {
            for (key, item) in map {
                if let Some(id) = item
                    .get("twitch_user_id")
                    .or_else(|| item.get("user_id"))
                    .or_else(|| item.get("id"))
                    .and_then(Value::as_str)
                {
                    out.push(id.to_owned());
                } else if !key.is_empty() {
                    out.push(key.clone());
                }
            }
        }
        _ => {}
    }
    out.sort();
    out.dedup();
    out
}

#[derive(Deserialize)]
pub struct WsQuery {
    token: Option<String>,
}

pub async fn ws_streambot(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<WsQuery>,
) -> Result<impl IntoResponse, AppError> {
    let token = query
        .token
        .or_else(|| bearer_token(&headers))
        .ok_or(AppError::Unauthorized)?;

    let hash = sha256(&token);
    let row: Option<(Uuid, Uuid, String)> = sqlx::query_as(
        "UPDATE streambot_instances SET last_seen_at=NOW() WHERE token_hash=$1 RETURNING streamer_id, id, name"
    )
    .bind(hash)
    .fetch_optional(&state.db)
    .await?;
    let (streamer_id, instance_id, name) = row.ok_or(AppError::Unauthorized)?;

    Ok(ws.on_upgrade(move |socket| handle_socket(state, socket, streamer_id, instance_id, name)))
}

async fn handle_socket(
    state: AppState,
    socket: WebSocket,
    streamer_id: Uuid,
    instance_id: Uuid,
    name: String,
) {
    tracing::info!(%streamer_id, %instance_id, %name, "Streambot websocket connected");
    const HEARTBEAT_INTERVAL_SECONDS: u64 = 10;
    const HEARTBEAT_TIMEOUT_SECONDS: u64 = 25;

    let (mut sender, mut receiver) = socket.split();
    let (tx, mut rx) = mpsc::channel::<Message>(64);
    state
        .streambot_connections
        .write()
        .await
        .insert(instance_id, tx.clone());
    if let Err(error) = mark_instance_alive(&state, instance_id).await {
        tracing::debug!(%instance_id, error = ?error, "failed to mark Streambot instance alive");
    }
    notify_instance_presence(&state, streamer_id, instance_id, true).await;

    let connected = json!({
        "type": "connected",
        "streamer_id": streamer_id,
        "instance_id": instance_id,
        "name": name,
    })
    .to_string();
    if sender.send(Message::Text(connected.into())).await.is_err() {
        state
            .streambot_connections
            .write()
            .await
            .remove(&instance_id);
        bot2bot::publish_peers(&state, streamer_id).await;
        return;
    }

    let send_task = tokio::spawn(async move {
        while let Some(message) = rx.recv().await {
            if sender.send(message).await.is_err() {
                break;
            }
        }
    });

    publish_connected_moderators(&state, instance_id).await;
    bot2bot::publish_peers(&state, streamer_id).await;

    let mut heartbeat = tokio::time::interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECONDS));
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_seen = Instant::now();

    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                if last_seen.elapsed() >= Duration::from_secs(HEARTBEAT_TIMEOUT_SECONDS) {
                    tracing::warn!(%instance_id, timeout_seconds = HEARTBEAT_TIMEOUT_SECONDS, "Streambot websocket heartbeat timed out");
                    break;
                }
                if tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                    break;
                }
            }
            message = receiver.next() => {
                let Some(message) = message else { break; };
                match message {
                    Ok(Message::Text(text)) => {
                        last_seen = Instant::now();
                        if let Err(error) = mark_instance_alive(&state, instance_id).await {
                            tracing::debug!(%instance_id, error = ?error, "failed to refresh Streambot liveness");
                        }
                        if let Err(error) = handle_streambot_message(&state, streamer_id, instance_id, text.as_str()).await {
                            tracing::warn!(%instance_id, error = ?error, "invalid Streambot websocket message");
                        }
                    }
                    Ok(Message::Binary(_)) | Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {
                        last_seen = Instant::now();
                        if let Err(error) = mark_instance_alive(&state, instance_id).await {
                            tracing::debug!(%instance_id, error = ?error, "failed to refresh Streambot liveness");
                        }
                    }
                    Ok(Message::Close(_)) | Err(_) => break,
                }
            }
        }
    }

    send_task.abort();
    // Only tear down per-connection state when this socket is still the
    // registered one. A fast reconnect may already have replaced it, and the
    // new connection may have started a fresh webcam session.
    let superseded = {
        let mut connections = state.streambot_connections.write().await;
        let superseded = connections
            .get(&instance_id)
            .is_some_and(|current| !current.same_channel(&tx));
        if !superseded {
            connections.remove(&instance_id);
        }
        superseded
    };
    if superseded {
        tracing::info!(%instance_id, "superseded Streambot websocket disconnected");
        return;
    }
    if let Err(error) = stop_all_webcam_streams(&state, instance_id).await {
        tracing::warn!(%instance_id, error = ?error, "failed to clean up webcam streams on disconnect");
    }
    if let Ok(mut conn) = state.valkey.get_multiplexed_async_connection().await {
        let _: redis::RedisResult<usize> =
            conn.del(format!("streambot:{instance_id}:online")).await;
    }
    notify_instance_presence(&state, streamer_id, instance_id, false).await;
    bot2bot::publish_peers(&state, streamer_id).await;
    tracing::info!(%instance_id, "Streambot websocket disconnected");
}

async fn mark_instance_alive(state: &AppState, instance_id: Uuid) -> Result<(), AppError> {
    let mut conn = state.valkey.get_multiplexed_async_connection().await?;
    let _: () = conn
        .set_ex(format!("streambot:{instance_id}:online"), "1", 30)
        .await?;
    Ok(())
}

async fn handle_streambot_message(
    state: &AppState,
    streamer_id: Uuid,
    instance_id: Uuid,
    text: &str,
) -> Result<(), AppError> {
    let value: Value = serde_json::from_str(text)
        .map_err(|_| AppError::BadRequest("websocket message must be valid JSON".into()))?;
    let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
    let mut conn = state.valkey.get_multiplexed_async_connection().await?;

    match kind {
        "moderators" => {
            let moderators = value
                .get("moderators")
                .cloned()
                .unwrap_or_else(|| json!([]));
            let old_raw: Option<String> = conn
                .get(format!("streambot:{instance_id}:moderators"))
                .await?;
            let old_value = old_raw
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .unwrap_or_else(|| json!([]));
            if old_value != moderators {
                let old_ids = moderator_ids(&old_value);
                let new_ids = moderator_ids(&moderators);
                let _: () = conn
                    .set(
                        format!("streambot:{instance_id}:moderators"),
                        serde_json::to_string(&moderators)
                            .map_err(|e| AppError::Internal(e.into()))?,
                    )
                    .await?;

                let owner: Option<String> =
                    sqlx::query_scalar("SELECT twitch_user_id FROM streamers WHERE id=$1")
                        .bind(streamer_id)
                        .fetch_optional(&state.db)
                        .await?;
                let mut recipients = old_ids.clone();
                recipients.extend(new_ids.clone());
                if let Some(owner) = owner.clone() {
                    recipients.push(owner);
                }
                notify_users(
                    state,
                    recipients,
                    json!({
                        "type":"notify_moderators_update",
                        "instance_id":instance_id,
                        "moderators":moderators
                    }),
                )
                .await;
                notify_instance(
                    state,
                    instance_id,
                    json!({
                        "type":"notify_moderators_update",
                        "instance_id":instance_id,
                        "moderators":moderators
                    }),
                )
                .await;

                for id in new_ids.iter().filter(|id| !old_ids.contains(id)) {
                    notify_user(state, id, json!({"type":"notify_instance_access_granted","instance_id":instance_id,"streamer_id":streamer_id,"role":"mod"})).await;
                }
                for id in old_ids.iter().filter(|id| !new_ids.contains(id)) {
                    notify_user(state, id, json!({"type":"notify_instance_access_revoked","instance_id":instance_id,"streamer_id":streamer_id})).await;
                    revoke_instance_user(state, instance_id, id).await;
                }
                tracing::debug!(%instance_id, "updated Valkey moderator map");
            }
        }
        "snapshot" | "state" | "dashboard_snapshot" => {
            let data = value.get("data").cloned().unwrap_or(Value::Null);
            let panel_state_key = format!("streambot:{instance_id}:panel_state");
            let panel_serialized =
                serde_json::to_string(&data).map_err(|e| AppError::Internal(e.into()))?;
            let old_panel: Option<String> = conn.get(&panel_state_key).await?;
            if old_panel.as_deref() != Some(panel_serialized.as_str()) {
                let _: () = conn.set(&panel_state_key, &panel_serialized).await?;
            }

            // New Streambot cloud protocol: one full snapshot first, then generic
            // {type:"update",method:"notify_*",data:...} deltas. Legacy dashboard
            // snapshots remain supported during rollout.
            let dashboard = data.get("dashboard").unwrap_or(&data);
            let mut changed_sections: Vec<(String, Value)> = Vec::new();
            let mut meta_delta = serde_json::Map::new();

            if let Value::Object(map) = dashboard {
                // Backend 3.0 exposes audio state and output devices through two
                // independent notify methods. Keep both in one canonical cached
                // audio section so one payload can never replace the other.
                let mut audio_full = serde_json::Map::new();
                if let Some(audio) = map.get("audio") {
                    if let Some(obj) = audio.as_object() {
                        if obj.contains_key("data") || obj.contains_key("outputs") {
                            audio_full.extend(obj.clone());
                        } else {
                            audio_full.insert("data".into(), audio.clone());
                        }
                    } else {
                        audio_full.insert("data".into(), audio.clone());
                    }
                }
                if let Some(audio) = map.get("notify_audio_update") {
                    audio_full.insert("data".into(), audio.clone());
                }
                if let Some(outputs) = map.get("notify_audio_outputs_update") {
                    audio_full.insert("outputs".into(), outputs.clone());
                }
                if !audio_full.is_empty()
                    && let Some(delta) = cache_dashboard_full_with_delta(
                        &mut conn,
                        instance_id,
                        "audio",
                        &Value::Object(audio_full),
                    )
                    .await?
                {
                    changed_sections.push(("audio".to_owned(), delta));
                }

                // Macro updates in Backend 3.0 use notify_macro_update and may
                // wrap the actual map in {macros:{...}}. Normalize that shape
                // before caching. The sanitizer keeps description and removes
                // hide_from_cloud entries defensively.
                let macro_source = map
                    .get("macros")
                    .or_else(|| map.get("notify_macro_update"))
                    .or_else(|| map.get("notify_macros_update"));
                if let Some(macros) = macro_source {
                    let normalized = normalize_macro_payload(macros);
                    if let Some(delta) = cache_dashboard_full_with_delta(
                        &mut conn,
                        instance_id,
                        "macros",
                        &normalized,
                    )
                    .await?
                    {
                        changed_sections.push(("macros".to_owned(), delta));
                    }
                }

                for (key, section_data) in map {
                    if matches!(
                        key.as_str(),
                        "audio"
                            | "notify_audio_update"
                            | "notify_audio_outputs_update"
                            | "macros"
                            | "notify_macro_update"
                            | "notify_macros_update"
                    ) {
                        continue;
                    }
                    let section = if valid_dashboard_section(key) {
                        Some(key.as_str())
                    } else {
                        cloud_notify_method_section(key)
                    };
                    let Some(section) = section else {
                        continue;
                    };
                    if let Some(delta) = cache_dashboard_full_with_delta(
                        &mut conn,
                        instance_id,
                        section,
                        section_data,
                    )
                    .await?
                    {
                        changed_sections.push((section.to_owned(), delta));
                    }
                }

                if let Some(version) = map.get("version") {
                    let key = format!("streambot:{instance_id}:dashboard:version");
                    if let Some(delta) = cache_json_full_with_delta(&mut conn, key, version).await?
                    {
                        meta_delta.insert("version".into(), delta);
                    }
                }
                if let Some(connections) = map.get("connections") {
                    let key = format!("streambot:{instance_id}:dashboard:connections");
                    if let Some(delta) =
                        cache_json_full_with_delta(&mut conn, key, connections).await?
                    {
                        meta_delta.insert("connections".into(), delta);
                    }
                }

                // Song-request state may also be present as top-level macro
                // variables in Backend 3.0 snapshots. Merge only that subtree into
                // music.songrequest; do not cache the complete variables object.
                let snapshot_songrequest = map
                    .get("notify_song_request_update")
                    .or_else(|| map.get("song_requests"))
                    .or_else(|| map.get("songrequest"))
                    .or_else(|| map.get("variables").and_then(|v| v.get("songrequest")))
                    .or_else(|| {
                        map.get("notify_variables_update").and_then(|v| {
                            v.get("songrequest").or_else(|| {
                                v.get("variables").and_then(|vars| vars.get("songrequest"))
                            })
                        })
                    })
                    .and_then(normalize_song_request_payload);
                if let Some(songrequest) = snapshot_songrequest {
                    let nested = json!({"songrequest": songrequest});
                    if let Some(delta) =
                        cache_dashboard_delta(&mut conn, instance_id, "music", &nested).await?
                    {
                        changed_sections.push(("music".to_owned(), delta));
                    }
                }

                // Backend 3.0 can include cached notify state in its initial cloud
                // snapshot. Persist it independently so a newly opened cloud panel
                // receives the complete current Twitch user list immediately.
                if let Some(user_list) = map
                    .get("notify_twitch_user_list")
                    .or_else(|| map.get("twitch_user_list"))
                {
                    let key = format!("streambot:{instance_id}:notify:notify_twitch_user_list");
                    if let Some(delta) =
                        cache_json_full_with_delta(&mut conn, key, user_list).await?
                    {
                        notify_instance(
                            state,
                            instance_id,
                            json!({
                                "type":"update",
                                "method":"notify_twitch_user_list",
                                "instance_id":instance_id,
                                "data":delta,
                                "updated_at":chrono::Utc::now().to_rfc3339()
                            }),
                        )
                        .await;
                    }
                }

                // Boot progress of the local backend. The snapshot carries the
                // full state; later changes arrive as notify_bootup_stage deltas.
                if let Some(bootup) = map.get("notify_bootup_stage") {
                    let key = format!("streambot:{instance_id}:notify:notify_bootup_stage");
                    if let Some(delta) = cache_json_full_with_delta(&mut conn, key, bootup).await? {
                        notify_instance(
                            state,
                            instance_id,
                            json!({
                                "type":"update",
                                "method":"notify_bootup_stage",
                                "instance_id":instance_id,
                                "data":delta,
                                "updated_at":chrono::Utc::now().to_rfc3339()
                            }),
                        )
                        .await;
                        notify_instance_bootup(state, streamer_id, instance_id).await;
                    }
                }
            }

            if !changed_sections.is_empty() || !meta_delta.is_empty() {
                let updated_at = chrono::Utc::now().to_rfc3339();
                let _: () = conn
                    .set(
                        format!("streambot:{instance_id}:dashboard:updated_at"),
                        &updated_at,
                    )
                    .await?;
                for (section, delta) in changed_sections {
                    // The cached audio section combines two notifications
                    // (data + outputs). Panels apply notify_audio_update to
                    // audio.data and notify_audio_outputs_update to
                    // audio.outputs, so split the section delta accordingly
                    // instead of sending the whole section as audio data.
                    if section == "audio" {
                        if let Some(data) = delta.get("data") {
                            notify_cloud_delta_viewers(
                                state,
                                instance_id,
                                "notify_audio_update",
                                "audio",
                                data.clone(),
                                &updated_at,
                            )
                            .await;
                        }
                        if let Some(outputs) = delta.get("outputs") {
                            notify_cloud_delta_viewers(
                                state,
                                instance_id,
                                "notify_audio_outputs_update",
                                "audio",
                                outputs.clone(),
                                &updated_at,
                            )
                            .await;
                        }
                        continue;
                    }

                    notify_cloud_delta_viewers(
                        state,
                        instance_id,
                        section_notify_method(&section),
                        &section,
                        delta,
                        &updated_at,
                    )
                    .await;
                }
                if !meta_delta.is_empty() {
                    notify_dashboard_meta_delta(
                        state,
                        instance_id,
                        Value::Object(meta_delta),
                        &updated_at,
                    )
                    .await;
                }
            }
            if let Some(startup) = dashboard.get(STARTUP_METHOD) {
                publish_startup(state, &mut conn, streamer_id, instance_id, startup).await?;
            }
        }
        "dashboard_update" => {
            let section = value.get("section").and_then(Value::as_str).unwrap_or("");
            if !valid_dashboard_section(section) {
                return Err(AppError::BadRequest("unknown dashboard section".into()));
            }
            let data = value.get("data").cloned().unwrap_or(Value::Null);
            if let Some(delta) =
                cache_dashboard_full_with_delta(&mut conn, instance_id, section, &data).await?
            {
                let updated_at = chrono::Utc::now().to_rfc3339();
                let _: () = conn
                    .set(
                        format!("streambot:{instance_id}:dashboard:updated_at"),
                        &updated_at,
                    )
                    .await?;
                notify_cloud_delta_viewers(
                    state,
                    instance_id,
                    section_notify_method(section),
                    section,
                    delta,
                    &updated_at,
                )
                .await;
            }
        }
        "update" => {
            let method = value.get("method").and_then(Value::as_str).unwrap_or("");
            if method == "notify_music_cava" {
                // CAVA is intentionally never mirrored through the cloud websocket.
            } else if method == STARTUP_METHOD {
                if let Some(startup) = value.get("data") {
                    publish_startup(state, &mut conn, streamer_id, instance_id, startup).await?;
                }
            } else if method == "notify_audio_update" || method == "notify_audio_outputs_update" {
                let incoming = value.get("data").cloned().unwrap_or(Value::Null);
                let field = if method == "notify_audio_outputs_update" {
                    "outputs"
                } else {
                    "data"
                };
                let mut nested_map = serde_json::Map::new();
                nested_map.insert(field.to_owned(), incoming);
                let nested = Value::Object(nested_map);
                if let Some(delta) =
                    cache_dashboard_delta(&mut conn, instance_id, "audio", &nested).await?
                {
                    let updated_at = chrono::Utc::now().to_rfc3339();
                    let _: () = conn
                        .set(
                            format!("streambot:{instance_id}:dashboard:updated_at"),
                            &updated_at,
                        )
                        .await?;
                    let outbound = delta.get(field).cloned().unwrap_or(Value::Null);
                    notify_cloud_delta_viewers(
                        state,
                        instance_id,
                        method,
                        "audio",
                        outbound,
                        &updated_at,
                    )
                    .await;
                }
            } else if method == "notify_song_request_update" {
                // Backend 3.0 exposes the complete song-request queue through a
                // dedicated cloud notification. Keep music.songrequest canonical in
                // Valkey, while forwarding the dedicated method to connected panels.
                let incoming = value.get("data").cloned().unwrap_or(Value::Null);
                if let Some(songrequest) = normalize_song_request_payload(&incoming) {
                    let nested = json!({"songrequest": songrequest});
                    if let Some(delta) =
                        cache_dashboard_delta(&mut conn, instance_id, "music", &nested).await?
                    {
                        let updated_at = chrono::Utc::now().to_rfc3339();
                        let _: () = conn
                            .set(
                                format!("streambot:{instance_id}:dashboard:updated_at"),
                                &updated_at,
                            )
                            .await?;
                        let outbound = delta.get("songrequest").cloned().unwrap_or(Value::Null);
                        notify_cloud_delta_viewers(
                            state,
                            instance_id,
                            "notify_song_request_update",
                            "music",
                            outbound,
                            &updated_at,
                        )
                        .await;
                    }
                }
            } else if method == "notify_variables_update" {
                // Backend 3.0 refreshes variables.songrequest immediately after
                // song-request add/toggle attempts. Mirror only that narrow state
                // into the canonical music cache so the cloud panel sees the new
                // enabled/query_blocked/query_already_present values immediately
                // without exposing the complete macro-variable tree.
                let incoming = value.get("data").cloned().unwrap_or(Value::Null);
                let songrequest = incoming.get("songrequest").cloned().or_else(|| {
                    incoming
                        .get("variables")
                        .and_then(|v| v.get("songrequest"))
                        .cloned()
                });

                if let Some(songrequest) = songrequest
                    .as_ref()
                    .and_then(normalize_song_request_payload)
                {
                    let nested = json!({"songrequest": songrequest});
                    if let Some(delta) =
                        cache_dashboard_delta(&mut conn, instance_id, "music", &nested).await?
                    {
                        let updated_at = chrono::Utc::now().to_rfc3339();
                        let _: () = conn
                            .set(
                                format!("streambot:{instance_id}:dashboard:updated_at"),
                                &updated_at,
                            )
                            .await?;
                        notify_cloud_delta_viewers(
                            state,
                            instance_id,
                            "notify_music_update",
                            "music",
                            delta,
                            &updated_at,
                        )
                        .await;
                    }
                }
            } else if method == "notify_macro_update" || method == "notify_macros_update" {
                let incoming = value.get("data").cloned().unwrap_or(Value::Null);
                let normalized = normalize_macro_payload(&incoming);
                if let Some(delta) =
                    cache_dashboard_delta(&mut conn, instance_id, "macros", &normalized).await?
                {
                    let updated_at = chrono::Utc::now().to_rfc3339();
                    let _: () = conn
                        .set(
                            format!("streambot:{instance_id}:dashboard:updated_at"),
                            &updated_at,
                        )
                        .await?;
                    notify_cloud_delta_viewers(
                        state,
                        instance_id,
                        method,
                        "macros",
                        delta,
                        &updated_at,
                    )
                    .await;
                }
            } else if let Some(section) = cloud_notify_method_section(method) {
                let incoming_delta = value.get("data").cloned().unwrap_or(Value::Null);

                if let Some(delta) =
                    cache_dashboard_delta(&mut conn, instance_id, section, &incoming_delta).await?
                {
                    let updated_at = chrono::Utc::now().to_rfc3339();
                    let _: () = conn
                        .set(
                            format!("streambot:{instance_id}:dashboard:updated_at"),
                            &updated_at,
                        )
                        .await?;

                    notify_cloud_delta_viewers(
                        state,
                        instance_id,
                        method,
                        section,
                        delta,
                        &updated_at,
                    )
                    .await;
                }
            } else if method == "notify_connections_update" {
                let incoming_delta = value.get("data").cloned().unwrap_or(Value::Null);
                let key = format!("streambot:{instance_id}:dashboard:connections");
                if let Some(delta) = cache_json_delta(&mut conn, key, &incoming_delta).await? {
                    let updated_at = chrono::Utc::now().to_rfc3339();
                    let _: () = conn
                        .set(
                            format!("streambot:{instance_id}:dashboard:updated_at"),
                            &updated_at,
                        )
                        .await?;
                    notify_instance(
                        state,
                        instance_id,
                        json!({
                            "type":"update",
                            "method":"notify_connections_update",
                            "instance_id":instance_id,
                            "data":delta,
                            "updated_at":updated_at
                        }),
                    )
                    .await;
                }
            } else if method == "notify_twitch_user_list" || method == "notify_bootup_stage" {
                let incoming_delta = value.get("data").cloned().unwrap_or(Value::Null);
                let key = format!("streambot:{instance_id}:notify:{method}");
                if let Some(delta) = cache_json_delta(&mut conn, key, &incoming_delta).await? {
                    let updated_at = chrono::Utc::now().to_rfc3339();
                    notify_instance(
                        state,
                        instance_id,
                        json!({
                            "type":"update",
                            "method":method,
                            "instance_id":instance_id,
                            "data":delta,
                            "updated_at":updated_at
                        }),
                    )
                    .await;
                    if method == "notify_bootup_stage" {
                        notify_instance_bootup(state, streamer_id, instance_id).await;
                    }
                }
            } else {
                tracing::trace!(%instance_id, %method, "ignoring unregistered cloud update method");
            }
        }
        "yolobox_preview" => {
            let mime = value
                .get("mime")
                .and_then(Value::as_str)
                .unwrap_or("image/jpeg");
            if mime != "image/jpeg" && mime != "image/webp" && mime != "image/png" {
                return Err(AppError::BadRequest(
                    "unsupported Yolobox preview mime type".into(),
                ));
            }
            let encoded = value
                .get("data")
                .and_then(Value::as_str)
                .ok_or_else(|| AppError::BadRequest("yolobox_preview.data is required".into()))?;
            let bytes = BASE64_STANDARD
                .decode(encoded)
                .map_err(|_| AppError::BadRequest("invalid base64 Yolobox preview".into()))?;
            if bytes.len() > 2_000_000 {
                return Err(AppError::BadRequest("Yolobox preview exceeds 2 MB".into()));
            }

            // Avoid re-forwarding identical preview frames. The frontend queue uses
            // try_send as well, so slow clients drop transient frames instead of
            // building unbounded backpressure.
            let hash = sha256(encoded);
            let hash_key = format!("streambot:{instance_id}:yolobox_preview:hash");
            let old_hash: Option<String> = conn.get(&hash_key).await?;
            if old_hash.as_deref() != Some(hash.as_str()) {
                let preview_b64 = encoded.to_owned();
                let _: () = conn
                    .set_ex(
                        format!("streambot:{instance_id}:yolobox_preview:data"),
                        bytes,
                        30,
                    )
                    .await?;
                let _: () = conn
                    .set_ex(
                        format!("streambot:{instance_id}:yolobox_preview:mime"),
                        mime,
                        30,
                    )
                    .await?;
                let _: () = conn.set_ex(hash_key, hash, 30).await?;
                notify_yolobox_preview_viewers(state, streamer_id, instance_id, mime, &preview_b64)
                    .await;
            }
        }
        "dashboard_action_result" | "action_result" => {
            let request_id = value.get("request_id").cloned().unwrap_or(Value::Null);
            let mut section = value.get("section").cloned().unwrap_or(Value::Null);
            let mut action = value.get("action").cloned().unwrap_or(Value::Null);

            // Backend 3.0 intentionally keeps action_result small and only sends
            // request_id/success/data. Recover the originating action metadata from
            // Valkey so the remote panel can identify results such as twitch_user_info.
            if (section.is_null() || action.is_null())
                && !request_id.is_null()
                && let Some(request_id_str) = request_id.as_str()
            {
                let key = format!("streambot:{instance_id}:action_request:{request_id_str}");
                let raw: Option<String> = conn.get(&key).await?;
                let _: () = conn.del(&key).await?;
                if let Some(meta) = raw.and_then(|raw| serde_json::from_str::<Value>(&raw).ok()) {
                    if section.is_null() {
                        section = meta.get("section").cloned().unwrap_or(Value::Null);
                    }
                    if action.is_null() {
                        action = meta.get("action").cloned().unwrap_or(Value::Null);
                    }
                }
            }

            let success = value
                .get("success")
                .and_then(Value::as_bool)
                .unwrap_or_else(|| value.get("error").is_none());
            let data = value.get("data").cloned().unwrap_or(Value::Null);
            let error = value.get("error").cloned().unwrap_or(Value::Null);

            notify_instance(
                state,
                instance_id,
                json!({
                    "type":"notify_dashboard_action_result",
                    "instance_id":instance_id,
                    "request_id":request_id,
                    "section":section,
                    "action":action,
                    "success":success,
                    "data":data,
                    "error":error
                }),
            )
            .await;

            // Song-request list actions can return the canonical queue directly.
            // Merge it into music.songrequest and publish the dedicated update so
            // panels do not need to wait for a later music refresh.
            if success
                && matches!(
                    action.as_str(),
                    Some("music.song_requests.list") | Some("music_song_requests")
                )
                && let Some(songrequest) = normalize_song_request_payload(&data)
            {
                let nested = json!({"songrequest": songrequest});
                if let Some(delta) =
                    cache_dashboard_delta(&mut conn, instance_id, "music", &nested).await?
                {
                    let updated_at = chrono::Utc::now().to_rfc3339();
                    let _: () = conn
                        .set(
                            format!("streambot:{instance_id}:dashboard:updated_at"),
                            &updated_at,
                        )
                        .await?;
                    let outbound = delta.get("songrequest").cloned().unwrap_or(Value::Null);
                    notify_cloud_delta_viewers(
                        state,
                        instance_id,
                        "notify_song_request_update",
                        "music",
                        outbound,
                        &updated_at,
                    )
                    .await;
                }
            }

            // Also expose user lookup results through the normal notify/update shape.
            // This makes the result usable by the Twitch user card without coupling
            // it to the generic action-result handler.
            if success && action.as_str() == Some("twitch_user_info") {
                notify_instance(
                    state,
                    instance_id,
                    json!({
                        "type":"update",
                        "method":"notify_twitch_user_info",
                        "instance_id":instance_id,
                        "data":data
                    }),
                )
                .await;
            }
        }
        "cava" | "music_cava" | "notify_music_cava" => {
            // High-frequency CAVA has its own local /cava/<target> websocket and
            // must never consume cloud bandwidth or Valkey writes.
        }
        "webcam_stream_start" => start_webcam_stream(state, instance_id, &value).await?,
        "webcam_stream_stop" => stop_webcam_stream(state, instance_id, &value).await?,
        "webcam_camera_removed" => remove_webcam_camera(state, instance_id, &value).await?,
        "bot2bot_send" => {
            bot2bot::relay(state, &mut conn, streamer_id, instance_id, &value).await?;
        }
        "hello" | "heartbeat" => {}
        _ => {
            let _: () = conn
                .set(format!("streambot:{instance_id}:last_message"), text)
                .await?;
        }
    }

    let _: () = conn
        .set_ex(format!("streambot:{instance_id}:online"), "1", 30)
        .await?;
    sqlx::query("UPDATE streambot_instances SET last_seen_at=NOW() WHERE id=$1 AND streamer_id=$2")
        .bind(instance_id)
        .bind(streamer_id)
        .execute(&state.db)
        .await?;
    Ok(())
}

fn normalize_song_request_payload(value: &Value) -> Option<Value> {
    let source = value
        .get("songrequest")
        .or_else(|| value.get("song_requests"))
        .unwrap_or(value);
    let source_map = source.as_object()?;
    let mut out = source_map.clone();

    // Current Backend 3.0 shape uses items/total/current_index. Keep support for
    // the older queue-based snapshot so cached instances upgrade seamlessly.
    if !out.contains_key("items")
        && let Some(queue) = source_map.get("queue").and_then(Value::as_array)
    {
        let title_map = source_map.get("title_map").and_then(Value::as_object);
        let current_url = source_map.get("current_url").and_then(Value::as_str);
        let current_index = source_map
            .get("queue_position")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize;

        let items = queue
            .iter()
            .enumerate()
            .map(|(index, item)| {
                if let Some(item_map) = item.as_object() {
                    let mut normalized = item_map.clone();
                    normalized.entry("index").or_insert_with(|| json!(index));
                    let item_url = normalized
                        .get("url")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    if !normalized.contains_key("id")
                        && let Some(url) = item_url.as_deref()
                    {
                        normalized.insert("id".into(), json!(url));
                    }
                    if !normalized.contains_key("title")
                        && let Some(url) = item_url.as_deref()
                        && let Some(title) = title_map.and_then(|map| map.get(url))
                    {
                        normalized.insert("title".into(), title.clone());
                    }
                    if !normalized.contains_key("current") {
                        let current = item_url.as_deref() == current_url || index == current_index;
                        normalized.insert("current".into(), json!(current));
                    }
                    Value::Object(normalized)
                } else {
                    let url = item.as_str().unwrap_or_default();
                    let title = title_map
                        .and_then(|map| map.get(url))
                        .cloned()
                        .unwrap_or(Value::Null);
                    json!({
                        "id": url,
                        "index": index,
                        "url": url,
                        "title": title,
                        "current": current_url == Some(url) || index == current_index
                    })
                }
            })
            .collect::<Vec<_>>();
        out.insert("items".into(), Value::Array(items));
    }

    if !out.contains_key("total") {
        let total = source_map.get("queue_length").cloned().or_else(|| {
            out.get("items")
                .and_then(Value::as_array)
                .map(|items| json!(items.len()))
        });
        if let Some(total) = total {
            out.insert("total".into(), total);
        }
    }
    if !out.contains_key("current_index")
        && let Some(index) = source_map.get("queue_position")
    {
        out.insert("current_index".into(), index.clone());
    }

    Some(Value::Object(out))
}

fn cloud_notify_method_section(method: &str) -> Option<&'static str> {
    match method {
        "notify_music_update" | "notify_song_request_update" | "music" => Some("music"),
        "notify_giveaway_update" | "giveaway" => Some("giveaway"),
        "notify_interactions_update" | "interactions" => Some("interactions"),
        "notify_auto_macros_update" | "auto_macros" => Some("auto_macros"),
        "notify_macro_update" | "notify_macros_update" | "macros" => Some("macros"),
        "notify_channel_point_update" | "notify_channel_points_update" | "channel_points" => {
            Some("channel_points")
        }
        "notify_rotating_scene_update" | "rotating_scene" => Some("rotating_scene"),
        "notify_audio_update" | "notify_audio_outputs_update" | "audio" => Some("audio"),
        "notify_microphones_update" | "microphones" => Some("microphones"),
        "notify_obs_update" | "obs" => Some("obs"),
        "notify_yolobox_update" | "yolobox" => Some("yolobox"),
        _ => None,
    }
}

fn section_notify_method(section: &str) -> &'static str {
    match section {
        "music" => "notify_music_update",
        "giveaway" => "notify_giveaway_update",
        "interactions" => "notify_interactions_update",
        "auto_macros" => "notify_auto_macros_update",
        "macros" => "notify_macro_update",
        "channel_points" => "notify_channel_point_update",
        "rotating_scene" => "notify_rotating_scene_update",
        "audio" => "notify_audio_update",
        "microphones" => "notify_microphones_update",
        "obs" => "notify_obs_update",
        "yolobox" => "notify_yolobox_update",
        _ => "notify_dashboard_update",
    }
}

async fn cache_json_full_with_delta(
    conn: &mut redis::aio::MultiplexedConnection,
    key: String,
    full_value: &Value,
) -> Result<Option<Value>, AppError> {
    let old_raw: Option<String> = conn.get(&key).await?;
    let old_value = old_raw
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or(Value::Null);

    let delta = changed_key_delta_full(&old_value, full_value);
    let serialized = serde_json::to_string(full_value).map_err(|e| AppError::Internal(e.into()))?;
    let _: () = conn.set(key, serialized).await?;
    Ok(delta)
}

async fn cache_dashboard_full_with_delta(
    conn: &mut redis::aio::MultiplexedConnection,
    instance_id: Uuid,
    section: &str,
    full_value: &Value,
) -> Result<Option<Value>, AppError> {
    let key = format!("streambot:{instance_id}:dashboard:{section}");
    let old_raw: Option<String> = conn.get(&key).await?;
    let old_value = old_raw
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or(Value::Null);

    let sanitized = sanitize_dashboard_section(section, full_value);
    let delta = changed_key_delta_full(&old_value, &sanitized);

    let serialized = serde_json::to_string(&sanitized).map_err(|e| AppError::Internal(e.into()))?;
    let _: () = conn.set(key, serialized).await?;
    Ok(delta)
}

async fn cache_dashboard_delta(
    conn: &mut redis::aio::MultiplexedConnection,
    instance_id: Uuid,
    section: &str,
    incoming_delta: &Value,
) -> Result<Option<Value>, AppError> {
    let key = format!("streambot:{instance_id}:dashboard:{section}");
    let old_raw: Option<String> = conn.get(&key).await?;
    let old_value = old_raw
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or(Value::Null);

    let sanitized_delta = sanitize_dashboard_section(section, incoming_delta);
    let Some(actual_delta) = changed_key_delta(&old_value, &sanitized_delta) else {
        return Ok(None);
    };

    let mut merged = old_value;
    apply_changed_key_delta(&mut merged, &actual_delta);

    let serialized = serde_json::to_string(&merged).map_err(|e| AppError::Internal(e.into()))?;
    let _: () = conn.set(key, serialized).await?;
    Ok(Some(actual_delta))
}

async fn cache_json_delta(
    conn: &mut redis::aio::MultiplexedConnection,
    key: String,
    incoming_delta: &Value,
) -> Result<Option<Value>, AppError> {
    let old_raw: Option<String> = conn.get(&key).await?;
    let old_value = old_raw
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or(Value::Null);

    let Some(actual_delta) = changed_key_delta(&old_value, incoming_delta) else {
        return Ok(None);
    };

    let mut merged = old_value;
    apply_changed_key_delta(&mut merged, &actual_delta);

    let serialized = serde_json::to_string(&merged).map_err(|e| AppError::Internal(e.into()))?;
    let _: () = conn.set(key, serialized).await?;
    Ok(Some(actual_delta))
}

fn changed_key_delta(current: &Value, incoming: &Value) -> Option<Value> {
    match incoming {
        Value::Object(incoming_map) => {
            let current_map = current.as_object();
            let mut out = serde_json::Map::new();

            for (key, incoming_value) in incoming_map {
                let current_value = current_map
                    .and_then(|map| map.get(key))
                    .unwrap_or(&Value::Null);

                if let Some(delta) = changed_key_delta(current_value, incoming_value) {
                    out.insert(key.clone(), delta);
                }
            }

            if out.is_empty() {
                None
            } else {
                Some(Value::Object(out))
            }
        }
        _ if current == incoming => None,
        _ => Some(incoming.clone()),
    }
}

fn changed_key_delta_full(current: &Value, next: &Value) -> Option<Value> {
    match (current, next) {
        (Value::Object(current_map), Value::Object(next_map)) => {
            let mut out = serde_json::Map::new();

            for (key, next_value) in next_map {
                let current_value = current_map.get(key).unwrap_or(&Value::Null);
                if let Some(delta) = changed_key_delta_full(current_value, next_value) {
                    out.insert(key.clone(), delta);
                }
            }

            for key in current_map.keys() {
                if !next_map.contains_key(key) {
                    out.insert(key.clone(), Value::Null);
                }
            }

            if out.is_empty() {
                None
            } else {
                Some(Value::Object(out))
            }
        }
        _ if current == next => None,
        _ => Some(next.clone()),
    }
}

fn apply_changed_key_delta(target: &mut Value, delta: &Value) {
    match delta {
        Value::Object(delta_map) => {
            if !target.is_object() {
                *target = Value::Object(serde_json::Map::new());
            }

            let target_map = target.as_object_mut().expect("target converted to object");
            for (key, delta_value) in delta_map {
                if delta_value.is_null() {
                    target_map.remove(key);
                    continue;
                }

                match delta_value {
                    Value::Object(_) => {
                        let target_value = target_map
                            .entry(key.clone())
                            .or_insert_with(|| Value::Object(serde_json::Map::new()));
                        apply_changed_key_delta(target_value, delta_value);
                    }
                    _ => {
                        target_map.insert(key.clone(), delta_value.clone());
                    }
                }
            }
        }
        _ => *target = delta.clone(),
    }
}

pub fn moderator_map_contains(value: &Value, twitch_user_id: &str) -> bool {
    match value {
        Value::Array(items) => items.iter().any(|item| {
            item.get("twitch_user_id")
                .or_else(|| item.get("user_id"))
                .or_else(|| item.get("id"))
                .and_then(Value::as_str)
                == Some(twitch_user_id)
        }),
        Value::Object(map) => {
            if map.contains_key(twitch_user_id) {
                return true;
            }
            map.values().any(|item| {
                item.get("twitch_user_id")
                    .or_else(|| item.get("user_id"))
                    .or_else(|| item.get("id"))
                    .and_then(Value::as_str)
                    == Some(twitch_user_id)
            })
        }
        _ => false,
    }
}

pub async fn load_moderator_map(state: &AppState, instance_id: Uuid) -> Result<Value, AppError> {
    let mut conn = state.valkey.get_multiplexed_async_connection().await?;
    let raw: Option<String> = conn
        .get(format!("streambot:{instance_id}:moderators"))
        .await?;
    match raw {
        Some(raw) => serde_json::from_str(&raw).map_err(|e| AppError::Internal(e.into())),
        None => Ok(json!([])),
    }
}

fn normalize_macro_payload(value: &Value) -> Value {
    value
        .get("macros")
        .filter(|macros| macros.is_object())
        .cloned()
        .unwrap_or_else(|| value.clone())
}

fn sanitize_dashboard_section(section: &str, value: &Value) -> Value {
    match section {
        "macros" => {
            let Some(macros) = value.as_object() else {
                return json!({});
            };
            let mut out = serde_json::Map::new();
            for (key, macro_value) in macros {
                if macro_value.is_null() {
                    out.insert(key.clone(), Value::Null);
                    continue;
                }
                if macro_value
                    .get("hide_from_cloud")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    // A hidden macro must never be persisted or exposed by cloud.
                    // A null tombstone also removes an older cached copy.
                    out.insert(key.clone(), Value::Null);
                    continue;
                }
                let name = macro_value
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or(key);
                let description = macro_value
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                out.insert(
                    key.clone(),
                    json!({
                        "name": name,
                        "description": description
                    }),
                );
            }
            Value::Object(out)
        }
        "music" => {
            let Some(obj) = value.as_object() else {
                return value.clone();
            };
            let mut out = obj.clone();
            out.remove("path");
            if let Some(Value::Object(thumbnail)) = out.get_mut("thumbnail") {
                thumbnail.remove("path");
            }
            Value::Object(out)
        }
        "auto_macros" => {
            let Some(items) = value.as_array() else {
                return value.clone();
            };
            Value::Array(
                items
                    .iter()
                    .map(|item| {
                        let Some(obj) = item.as_object() else {
                            return item.clone();
                        };
                        let mut out = obj.clone();
                        out.remove("file");
                        Value::Object(out)
                    })
                    .collect(),
            )
        }
        "channel_points" => strip_keys_recursive(value, &["file"]),
        _ => value.clone(),
    }
}

fn strip_keys_recursive(value: &Value, keys: &[&str]) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (key, child) in map {
                if keys.iter().any(|blocked| key == blocked) {
                    continue;
                }
                out.insert(key.clone(), strip_keys_recursive(child, keys));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| strip_keys_recursive(item, keys))
                .collect(),
        ),
        _ => value.clone(),
    }
}

/// Users that see an instance in their instance list (owner + moderators).
async fn instance_audience(state: &AppState, streamer_id: Uuid, instance_id: Uuid) -> Vec<String> {
    let owner: Option<String> =
        sqlx::query_scalar("SELECT twitch_user_id FROM streamers WHERE id=$1")
            .bind(streamer_id)
            .fetch_optional(&state.db)
            .await
            .ok()
            .flatten();
    let mut recipients = Vec::new();
    if let Some(owner) = owner {
        recipients.push(owner);
    }
    if let Ok(Value::Array(items)) = load_moderator_map(state, instance_id).await {
        for item in items {
            if let Some(id) = item
                .get("twitch_user_id")
                .or_else(|| item.get("user_id"))
                .or_else(|| item.get("id"))
                .and_then(Value::as_str)
            {
                recipients.push(id.to_owned());
            }
        }
    }
    recipients.sort();
    recipients.dedup();
    recipients
}

async fn notify_instance_presence(
    state: &AppState,
    streamer_id: Uuid,
    instance_id: Uuid,
    online: bool,
) {
    let message =
        json!({"type":"notify_instance_presence","instance_id":instance_id,"online":online});
    for user_id in instance_audience(state, streamer_id, instance_id).await {
        notify_user(state, &user_id, message.clone()).await;
    }
    notify_instance(state, instance_id, message).await;
}

/// Keep startup snapshots independent of card data so both sockets can recover after reconnecting.
async fn publish_startup(
    state: &AppState,
    conn: &mut redis::aio::MultiplexedConnection,
    streamer_id: Uuid,
    instance_id: Uuid,
    startup: &Value,
) -> Result<(), AppError> {
    let key = format!("streambot:{instance_id}:notify:{STARTUP_METHOD}");
    if cache_json_full_with_delta(conn, key, startup)
        .await?
        .is_none()
    {
        return Ok(());
    }

    notify_instance(
        state,
        instance_id,
        json!({
            "type": "update",
            "method": STARTUP_METHOD,
            "instance_id": instance_id,
            "data": startup,
        }),
    )
    .await;
    notify_users(
        state,
        instance_audience(state, streamer_id, instance_id).await,
        json!({
            "type": "notify_instance_startup",
            "instance_id": instance_id,
            "startup": startup,
        }),
    )
    .await;
    Ok(())
}

/// Sends the full cached boot progress of an instance to everyone who sees it
/// in their instance list (dashboard), not only to open instance pages.
async fn notify_instance_bootup(state: &AppState, streamer_id: Uuid, instance_id: Uuid) {
    let Ok(mut conn) = state.valkey.get_multiplexed_async_connection().await else {
        return;
    };
    let raw: Option<String> = conn
        .get(format!(
            "streambot:{instance_id}:notify:notify_bootup_stage"
        ))
        .await
        .ok()
        .flatten();
    let Some(bootup) = raw.and_then(|v| serde_json::from_str::<Value>(&v).ok()) else {
        return;
    };
    let message =
        json!({"type":"notify_instance_bootup","instance_id":instance_id,"bootup":bootup});
    for user_id in instance_audience(state, streamer_id, instance_id).await {
        notify_user(state, &user_id, message.clone()).await;
    }
}

async fn notify_cloud_delta_viewers(
    state: &AppState,
    instance_id: Uuid,
    method: &str,
    section: &str,
    data: Value,
    updated_at: &str,
) {
    notify_instance(
        state,
        instance_id,
        json!({
            "type":"update",
            "method":method,
            "instance_id":instance_id,
            "section":section,
            "data":data,
            "updated_at":updated_at
        }),
    )
    .await;
}

async fn notify_dashboard_meta_delta(
    state: &AppState,
    instance_id: Uuid,
    data: Value,
    updated_at: &str,
) {
    notify_instance(
        state,
        instance_id,
        json!({
            "type":"update",
            "method":"notify_dashboard_meta_update",
            "instance_id":instance_id,
            "data":data,
            "updated_at":updated_at
        }),
    )
    .await;
}

async fn notify_yolobox_preview_viewers(
    state: &AppState,
    _streamer_id: Uuid,
    instance_id: Uuid,
    mime: &str,
    data: &str,
) {
    notify_instance(
        state,
        instance_id,
        json!({
            "type":"notify_yolobox_preview",
            "instance_id":instance_id,
            "mime":mime,
            "data":data
        }),
    )
    .await;
}

pub fn sha256(value: &str) -> String {
    HEXLOWER.encode(&Sha256::digest(value.as_bytes()))
}

fn bearer_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Hashes are persisted, so the encoding must stay lowercase hex.
    #[test]
    fn sha256_is_lowercase_hex() {
        assert_eq!(
            sha256("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn only_connected_moderators_are_listed() {
        let list = json!([
            {"twitch_user_id":"1","login":"zoe","display_name":"Zoe"},
            {"twitch_user_id":"2","login":"adam","display_name":"adam"},
            {"twitch_user_id":"3","login":"away","display_name":"Away"}
        ]);
        // 99 is the owner: connected, but not a moderator.
        assert_eq!(
            connected_moderators(&list, &["99", "1", "2"]),
            [
                json!({"twitch_user_id":"2","login":"adam","display_name":"adam"}),
                json!({"twitch_user_id":"1","login":"zoe","display_name":"Zoe"}),
            ]
        );
        assert!(connected_moderators(&list, &[]).is_empty());
        assert!(connected_moderators(&Value::Null, &["1"]).is_empty());
    }

    #[test]
    fn moderators_keyed_by_id_and_missing_names_work() {
        let map = json!({"5":{"login":"kim"},"6":{}});
        assert_eq!(
            connected_moderators(&map, &["5", "6"]),
            [
                json!({"twitch_user_id":"6","login":"","display_name":"6"}),
                json!({"twitch_user_id":"5","login":"kim","display_name":"kim"}),
            ]
        );
    }
}
