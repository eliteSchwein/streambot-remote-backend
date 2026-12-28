//! Bot2Bot: relays messages between the Streambots of one streamer.
//!
//! The cloud decides who sends and who may receive: the sender comes from the authenticated
//! socket and the receivers are always instances of the same streamer. What a message may do is
//! decided by the receiving Streambot.
use std::collections::HashSet;

use axum::extract::ws::Message;
use redis::AsyncCommands;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::{error::AppError, session::Session, state::AppState};

use super::streambot::notify_user;

const KINDS: [&str; 3] = ["alert", "macro", "event"];
const MAX_PAYLOAD_BYTES: usize = 32 * 1024;
const MAX_ID_CHARS: usize = 64;
const MAX_NAME_CHARS: usize = 128;
/// A macro on one bot can trigger a macro on another one, which can answer: ends such loops.
const MAX_HOPS: u64 = 3;
const RATE_WINDOW_SECONDS: i64 = 10;
const RATE_LIMIT: u64 = 60;
const ACTIVITY_LENGTH: isize = 50;
const ACTIVITY_TTL_SECONDS: i64 = 7 * 24 * 60 * 60;

/// A checked `bot2bot_send` message.
#[derive(Debug, PartialEq)]
struct Outgoing {
    id: String,
    /// `None` addresses every other bot of the streamer.
    to: Option<HashSet<Uuid>>,
    kind: &'static str,
    /// Macro, event or asset; only shown in the activity list.
    name: String,
    hops: u64,
    payload: Map<String, Value>,
}

fn message_id(value: &Value) -> String {
    value["id"]
        .as_str()
        .unwrap_or_default()
        .chars()
        .take(MAX_ID_CHARS)
        .collect()
}

fn parse(value: &Value) -> Result<Outgoing, &'static str> {
    let id = message_id(value);
    if id.is_empty() {
        return Err("id is required");
    }
    let kind = KINDS
        .into_iter()
        .find(|kind| value["kind"] == *kind)
        .ok_or("unknown kind")?;
    let to = match &value["to"] {
        Value::Null => None,
        Value::Array(list) => Some(
            list.iter()
                .map(|id| id.as_str().and_then(|id| Uuid::parse_str(id).ok()))
                .collect::<Option<HashSet<_>>>()
                .ok_or("to must list instance ids")?,
        ),
        _ => return Err("to must list instance ids"),
    };
    let hops = match &value["hops"] {
        Value::Null => 0,
        hops => hops.as_u64().ok_or("hops must be a number")?,
    };
    if hops >= MAX_HOPS {
        return Err("message was passed on too often");
    }
    let payload = value["payload"]
        .as_object()
        .cloned()
        .ok_or("payload must be an object")?;
    if value["payload"].to_string().len() > MAX_PAYLOAD_BYTES {
        return Err("payload is too large");
    }
    let name = value["name"].as_str().unwrap_or_default();
    Ok(Outgoing {
        id,
        to,
        kind,
        name: name.chars().take(MAX_NAME_CHARS).collect(),
        hops,
        payload,
    })
}

/// The receivers among the bots of the streamer. The sender never gets its own message.
fn receivers(bots: &[(Uuid, String)], sender: Uuid, to: Option<&HashSet<Uuid>>) -> Vec<Uuid> {
    bots.iter()
        .map(|(id, _)| *id)
        .filter(|id| *id != sender && to.is_none_or(|to| to.contains(id)))
        .collect()
}

async fn bots_of(state: &AppState, streamer_id: Uuid) -> Result<Vec<(Uuid, String)>, AppError> {
    Ok(sqlx::query_as(
        "SELECT id, name FROM streambot_instances WHERE streamer_id=$1 ORDER BY name",
    )
    .bind(streamer_id)
    .fetch_all(&state.db)
    .await?)
}

/// Never waits: a bot that reads slowly must not hold up the socket of the sender.
async fn deliver(state: &AppState, instance_id: Uuid, value: &Value) -> bool {
    state
        .streambot_connections
        .read()
        .await
        .get(&instance_id)
        .is_some_and(|sender| {
            sender
                .try_send(Message::Text(value.to_string().into()))
                .is_ok()
        })
}

async fn within_rate_limit(
    conn: &mut redis::aio::MultiplexedConnection,
    instance_id: Uuid,
) -> Result<bool, AppError> {
    let window = chrono::Utc::now().timestamp() / RATE_WINDOW_SECONDS;
    let key = format!("bot2bot:{instance_id}:rate:{window}");
    let (count,): (u64,) = redis::pipe()
        .atomic()
        .incr(&key, 1)
        .expire(&key, RATE_WINDOW_SECONDS * 2)
        .ignore()
        .query_async(conn)
        .await?;
    Ok(count <= RATE_LIMIT)
}

/// Handles `bot2bot_send`. The sender always gets a `bot2bot_result`, also when the relay fails.
pub async fn relay(
    state: &AppState,
    conn: &mut redis::aio::MultiplexedConnection,
    streamer_id: Uuid,
    instance_id: Uuid,
    value: &Value,
) -> Result<(), AppError> {
    let mut answered = false;
    let result = relay_checked(state, conn, streamer_id, instance_id, value, &mut answered).await;
    if result.is_err() && !answered {
        refuse(state, instance_id, value, "the cloud could not relay it").await;
    }
    result
}

async fn refuse(state: &AppState, instance_id: Uuid, value: &Value, error: &str) {
    let result =
        json!({"type":"bot2bot_result","id":message_id(value),"error":error,"receivers":[]});
    deliver(state, instance_id, &result).await;
}

async fn relay_checked(
    state: &AppState,
    conn: &mut redis::aio::MultiplexedConnection,
    streamer_id: Uuid,
    instance_id: Uuid,
    value: &Value,
    answered: &mut bool,
) -> Result<(), AppError> {
    let checked = if within_rate_limit(conn, instance_id).await? {
        parse(value)
    } else {
        Err("too many messages")
    };
    let bots = bots_of(state, streamer_id).await?;
    // The socket of a deleted bot can outlive its registration.
    let checked = if bots.iter().any(|(id, _)| *id == instance_id) {
        checked
    } else {
        Err("this bot is not registered anymore")
    };
    let outgoing = match checked {
        Ok(outgoing) => outgoing,
        Err(error) => {
            tracing::debug!(%instance_id, error, "refused Bot2Bot message");
            refuse(state, instance_id, value, error).await;
            return Ok(());
        }
    };

    let name_of = |id: Uuid| {
        bots.iter()
            .find(|(bot, _)| *bot == id)
            .map_or("", |(_, name)| name.as_str())
    };
    let from = json!({"instance_id":instance_id,"name":name_of(instance_id)});
    let message = json!({
        "type":"bot2bot_message",
        "id":outgoing.id,
        "from":from,
        "kind":outgoing.kind,
        "hops":outgoing.hops,
        "payload":outgoing.payload,
    });
    let mut reached = Vec::new();
    for id in receivers(&bots, instance_id, outgoing.to.as_ref()) {
        let delivered = deliver(state, id, &message).await;
        reached.push(json!({"instance_id":id,"name":name_of(id),"delivered":delivered}));
    }
    let result =
        json!({"type":"bot2bot_result","id":outgoing.id,"error":null,"receivers":reached.clone()});
    deliver(state, instance_id, &result).await;
    *answered = true;

    // Only who sent what kind of message: the payload can hold chat text and names of viewers.
    let entry = json!({
        "id":outgoing.id,
        "streamer_id":streamer_id,
        "at":chrono::Utc::now().to_rfc3339(),
        "kind":outgoing.kind,
        "name":outgoing.name,
        "from":from,
        "receivers":reached,
    });
    let key = activity_key(streamer_id);
    let _: () = redis::pipe()
        .atomic()
        .lpush(&key, entry.to_string())
        .ignore()
        .ltrim(&key, 0, ACTIVITY_LENGTH - 1)
        .ignore()
        .expire(&key, ACTIVITY_TTL_SECONDS)
        .ignore()
        .query_async(conn)
        .await?;
    let owner: Option<String> =
        sqlx::query_scalar("SELECT twitch_user_id FROM streamers WHERE id=$1")
            .bind(streamer_id)
            .fetch_optional(&state.db)
            .await?;
    if let Some(owner) = owner {
        notify_user(
            state,
            &owner,
            json!({"type":"notify_bot2bot_activity","entry":entry}),
        )
        .await;
    }
    Ok(())
}

fn activity_key(streamer_id: Uuid) -> String {
    format!("bot2bot:{streamer_id}:activity")
}

/// The latest messages between the bots the user owns, newest first.
pub async fn activity(state: &AppState, session: &Session) -> Result<Value, AppError> {
    let mut conn = state.valkey.get_multiplexed_async_connection().await?;
    let mut entries: Vec<Value> = Vec::new();
    for streamer_id in &session.owner_streamer_ids {
        let raw: Vec<String> = conn.lrange(activity_key(*streamer_id), 0, -1).await?;
        entries.extend(raw.iter().filter_map(|raw| serde_json::from_str(raw).ok()));
    }
    // All timestamps are written by this server in the same format and time zone.
    entries.sort_by(|a, b| b["at"].as_str().cmp(&a["at"].as_str()));
    Ok(json!({"type":"notify_bot2bot_activity","entries":entries}))
}

/// Tells every connected bot of the streamer which other bots exist and which are online.
pub async fn publish_peers(state: &AppState, streamer_id: Uuid) {
    /// One at a time, so an older list never arrives after a newer one.
    static PUBLISHING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _publishing = PUBLISHING.lock().await;
    let bots = match bots_of(state, streamer_id).await {
        Ok(bots) => bots,
        Err(error) => {
            tracing::warn!(%streamer_id, error = ?error, "failed to load the bots of a streamer");
            return;
        }
    };
    let online: HashSet<Uuid> = {
        let connections = state.streambot_connections.read().await;
        bots.iter()
            .map(|(id, _)| *id)
            .filter(|id| connections.contains_key(id))
            .collect()
    };
    for id in &online {
        if !deliver(state, *id, &peers_message(&bots, &online, *id)).await {
            tracing::warn!(instance_id = %id, "could not send the list of bots");
        }
    }
}

fn peers_message(bots: &[(Uuid, String)], online: &HashSet<Uuid>, receiver: Uuid) -> Value {
    let peers: Vec<Value> = bots
        .iter()
        .filter(|(id, _)| *id != receiver)
        .map(|(id, name)| json!({"instance_id":id,"name":name,"online":online.contains(id)}))
        .collect();
    json!({"type":"bot2bot_peers","peers":peers})
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> Value {
        json!({"type":"bot2bot_send","id":"1","kind":"macro","name":"wave","payload":{"macro":"wave"}})
    }

    fn with(key: &str, value: Value) -> Value {
        let mut message = valid();
        message[key] = value;
        message
    }

    #[test]
    fn valid_messages_are_accepted() {
        let outgoing = parse(&valid()).unwrap();
        assert_eq!(
            (outgoing.kind, outgoing.hops, outgoing.to),
            ("macro", 0, None)
        );
        let id = Uuid::new_v4();
        assert_eq!(
            parse(&with("to", json!([id]))).unwrap().to,
            Some(HashSet::from([id]))
        );
        assert_eq!(
            parse(&with("name", json!("x".repeat(500))))
                .unwrap()
                .name
                .len(),
            MAX_NAME_CHARS
        );
    }

    #[test]
    fn broken_messages_are_refused() {
        for (key, value) in [
            ("id", json!("")),
            ("kind", json!("shell")),
            ("kind", Value::Null),
            ("to", json!("all")),
            ("to", json!(["not-a-uuid"])),
            ("hops", json!(-1)),
            ("hops", json!(MAX_HOPS)),
            ("payload", json!([])),
            ("payload", json!({"message":"x".repeat(MAX_PAYLOAD_BYTES)})),
        ] {
            assert!(parse(&with(key, value.clone())).is_err(), "{key}: {value}");
        }
    }

    #[test]
    fn only_other_bots_of_the_streamer_receive() {
        let (sender, other, third, foreign) = (
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4(),
        );
        let bots = [
            (sender, "a".to_owned()),
            (other, "b".to_owned()),
            (third, "c".to_owned()),
        ];
        assert_eq!(receivers(&bots, sender, None), [other, third]);
        let to = HashSet::from([sender, other, foreign]);
        assert_eq!(receivers(&bots, sender, Some(&to)), [other]);
        assert!(receivers(&bots, sender, Some(&HashSet::new())).is_empty());
    }

    #[test]
    fn a_bot_is_not_its_own_peer() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let bots = [(a, "a".to_owned()), (b, "b".to_owned())];
        assert_eq!(
            peers_message(&bots, &HashSet::from([a]), a)["peers"],
            json!([{"instance_id":b,"name":"b","online":false}])
        );
    }
}
