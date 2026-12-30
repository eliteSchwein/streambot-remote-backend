//! What the remote panel may ask a Streambot to do. Streambot checks the same list again; refusing
//! here keeps older Streambot versions safe too.
use serde_json::{Map, Value};

use crate::error::AppError;

/// Exactly the names the panel sends. Other spellings that Streambot understands (such as
/// `twitch.ban`) are refused, because the moderator protection goes by these names.
const ACTIONS: &[&str] = &[
    "music.play",
    "music.pause",
    "music.next",
    "music.prev",
    "music.shuffle",
    "music.loop",
    "music.volume",
    "music_song_request_remove",
    "interaction.remove",
    "auto_macro.toggle",
    "macro.run",
    "channel_point.toggle",
    "rotating_scene.start",
    "rotating_scene.stop",
    "set_volume",
    "set_link_volume",
    "set_per_link_control",
    "set_audio_output_volume",
    "set_audio_output_mute",
    "obs.command",
    "yolobox.execute",
    "twitch_user_info",
    "twitch_timeout",
    "twitch_ban",
    "twitch_unban",
    "twitch_warn",
    "twitch_unmoderator",
    "twitch_unvip",
    "twitch_clear_chat",
    "twitch_delete_message",
    "twitch_shield_mode",
    "twitch_slow_chat",
    "twitch_emote_only",
    "twitch_followers_only",
    "twitch_subscribers_only",
    "twitch_unique_chat",
];

const OBS_REQUESTS: &[&str] = &[
    "SetCurrentProgramScene",
    "SetSceneItemEnabled",
    "SetInputMute",
    "SetInputVolume",
    "SetInputAudioBalance",
];

/// Not `order_live_status`: it starts and stops the stream.
const YOLOBOX_ORDERS: &[&str] = &[
    "order_director_change",
    "order_material_change",
    "order_mixer_change",
    "order_tab_change",
];

/// What a moderator may change of a microphone the streamer has released on the Streambot.
const MICROPHONE_FIELDS: &[&str] = &[
    "volume",
    "muted",
    "noise_reduction",
    "noise_strength",
    "low_cut",
    "gate",
    "compressor",
    "bass",
    "treble",
];

/// Every field that names a user, for the panel or for Streambot.
const TARGET_FIELDS: &[&str] = &[
    "user",
    "id",
    "user_id",
    "username",
    "login",
    "user_login",
    "target",
    "target_user",
    "target_user_id",
];

pub(crate) fn is_allowed(section: &str, action: &str, payload: &Value) -> bool {
    let one_of = |key: &str, list: &[&str]| {
        payload
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|value| list.contains(&value))
    };
    match action {
        "obs.command" => one_of("method", OBS_REQUESTS),
        "yolobox.execute" => one_of("orderID", YOLOBOX_ORDERS),
        "microphone_remote_update" => payload.as_object().is_some_and(|fields| {
            fields.get("id").is_some_and(Value::is_string)
                && fields
                    .keys()
                    .all(|key| key == "id" || MICROPHONE_FIELDS.contains(&key.as_str()))
        }),
        // `play` of the section `music` is short for `music.play`.
        _ if !action.contains(['.', '_']) => {
            section == "music" && ACTIONS.contains(&format!("music.{action}").as_str())
        }
        _ => ACTIONS.contains(&action),
    }
}

pub(crate) fn targets_a_user(action: &str) -> bool {
    matches!(
        action,
        "twitch_timeout"
            | "twitch_ban"
            | "twitch_unban"
            | "twitch_warn"
            | "twitch_unmoderator"
            | "twitch_unvip"
    )
}

/// Leaves one field for the user, `user`, and answers it: the user that is checked has to be the
/// one Streambot acts on.
pub(crate) fn take_target(payload: &mut Value) -> Result<String, AppError> {
    let invalid = || AppError::BadRequest("exactly one valid Twitch user is required".into());
    let fields: &mut Map<String, Value> = payload.as_object_mut().ok_or_else(invalid)?;
    let mut target: Option<String> = None;
    for value in TARGET_FIELDS.iter().filter_map(|key| fields.remove(*key)) {
        let name = value
            .as_str()
            .map(|text| text.trim().trim_start_matches('@').to_lowercase())
            .filter(|name| {
                !name.is_empty()
                    && name
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            })
            .ok_or_else(invalid)?;
        if target.as_ref().is_some_and(|other| *other != name) {
            return Err(invalid());
        }
        target = Some(name);
    }
    let target = target.ok_or_else(invalid)?;
    fields.insert("user".into(), Value::String(target.clone()));
    Ok(target)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_actions_of_the_panel_are_allowed() {
        for action in ACTIONS
            .iter()
            .filter(|action| !["obs.command", "yolobox.execute"].contains(action))
        {
            assert!(is_allowed("any", action, &Value::Null), "{action}");
        }
        assert!(is_allowed("music", "play", &Value::Null));
        for action in [
            "settings_get",
            "macro_delete",
            "twitch.ban",
            "ban",
            "Twitch_Ban",
            " twitch_ban",
            "twitch_moderator",
            "twitch.vip",
            "interaction.trigger",
            "dashboard_card_run",
            "",
        ] {
            assert!(!is_allowed("twitch", action, &Value::Null), "{action}");
        }
    }

    #[test]
    fn obs_and_yolobox_only_run_listed_commands() {
        let obs = |method: Value| is_allowed("obs", "obs.command", &json!({"method": method}));
        assert!(OBS_REQUESTS.iter().all(|request| obs(json!(request))));
        for request in [
            json!("StopStream"),
            json!("SetStreamServiceSettings"),
            json!(["SetInputMute"]),
            Value::Null,
        ] {
            assert!(!obs(request.clone()), "{request}");
        }
        let yolobox =
            |order: &str| is_allowed("yolobox", "yolobox.execute", &json!({"orderID": order}));
        assert!(YOLOBOX_ORDERS.iter().all(|order| yolobox(order)));
        assert!(!yolobox("order_live_status"));
    }

    #[test]
    fn microphones_only_get_sound_settings() {
        let update =
            |payload: Value| is_allowed("microphones", "microphone_remote_update", &payload);
        assert!(update(
            json!({"id": "a", "muted": true, "volume": 80, "gate": -40})
        ));
        for payload in [
            json!({"id": "a", "source": "other"}),
            json!({"id": "a", "cloud_control": true}),
            json!({"id": "a", "delay": 5}),
            json!({"volume": 80}),
            Value::Null,
        ] {
            assert!(!update(payload.clone()), "{payload}");
        }
        assert!(!is_allowed(
            "microphones",
            "webcam_microphone_update",
            &json!({"id": "a"})
        ));
    }

    #[test]
    fn the_checked_user_is_the_one_that_is_sent() {
        let mut payload = json!({"user": " @Bob ", "login": "bob", "duration": 60});
        assert_eq!(take_target(&mut payload).unwrap(), "bob");
        assert_eq!(payload, json!({"user": "bob", "duration": 60}));
        for mut payload in [
            json!({"user_id": "1", "user": "owner"}),
            json!({"user_id": "1", "id": "2"}),
            json!({"user": 5}),
            json!({"user": "@ owner"}),
            json!({"user": ""}),
            json!({}),
            Value::Null,
        ] {
            assert!(take_target(&mut payload).is_err(), "{payload}");
        }
    }
}
