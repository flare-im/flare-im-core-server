use std::{collections::HashMap, time::Duration};

use flare_im_server_runtime::error::{ErrorCode, FlareError, Result};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, timeout_at};

use crate::{
    application::handlers::command::{OnlinePresenceWatcherHandler, OnlineUserHandler},
    domain::{
        aggregate::UserPresence, ports::presence::PresenceWatcher,
        write_repo::ConversationRepository,
    },
};

pub struct PresenceWatchQuery {
    pub user_ids: Vec<String>,
    pub cursor: Option<String>,
}

pub struct PresenceWatchSnapshot {
    pub cursor: String,
    pub presences: HashMap<String, UserPresence>,
}

pub async fn watch_presence<R: ConversationRepository, W: PresenceWatcher>(
    watcher: &OnlinePresenceWatcherHandler<W>,
    users: &OnlineUserHandler<R>,
    app_id: &str,
    mut query: PresenceWatchQuery,
) -> Result<Option<PresenceWatchSnapshot>> {
    if !(1..=100).contains(&query.user_ids.len())
        || query
            .user_ids
            .iter()
            .any(|id| id.trim().is_empty() || id.len() > 128)
        || query.cursor.as_ref().is_some_and(|cursor| {
            cursor.len() != 64 || !cursor.bytes().all(|byte| byte.is_ascii_hexdigit())
        })
    {
        return Err(FlareError::localized(
            ErrorCode::InvalidParameter,
            "invalid presence watch",
        ));
    }
    for id in &mut query.user_ids {
        *id = id.trim().to_owned();
    }
    query.user_ids.sort_unstable();
    query.user_ids.dedup();
    let deadline = Instant::now() + Duration::from_secs(12);
    let mut events = watcher.watch_presence(app_id, &query.user_ids).await?;
    loop {
        let presences = users
            .batch_get_user_presence(app_id, &query.user_ids)
            .await?;
        let cursor = presence_cursor(&query.user_ids, &presences);
        if query.cursor.as_deref() != Some(cursor.as_str()) {
            return Ok(Some(PresenceWatchSnapshot { cursor, presences }));
        }
        match timeout_at(deadline, events.recv()).await {
            Ok(Some(event)) => {
                event?;
            }
            Ok(None) => {
                return Err(FlareError::localized(
                    ErrorCode::ServiceUnavailable,
                    "presence watch ended",
                ));
            }
            Err(_) => return Ok(None),
        }
    }
}

fn presence_cursor(users: &[String], snapshot: &HashMap<String, UserPresence>) -> String {
    fn add_text(digest: &mut Sha256, value: &str) {
        digest.update((value.len() as u64).to_le_bytes());
        digest.update(value.as_bytes());
    }
    let mut digest = Sha256::new();
    for user in users {
        add_text(&mut digest, user);
        let Some(entry) = snapshot.get(user) else {
            digest.update([0]);
            continue;
        };
        digest.update([1, u8::from(entry.is_online)]);
        if !entry.is_online {
            digest.update(entry.last_seen.timestamp().to_le_bytes());
        }
        let mut devices: Vec<_> = entry
            .devices
            .iter()
            .map(|device| (device.device_id().as_str(), device.id().as_str()))
            .collect();
        devices.sort_unstable();
        digest.update((devices.len() as u64).to_le_bytes());
        for (device, session) in devices {
            add_text(&mut digest, device);
            add_text(&mut digest, session);
        }
    }
    format!("{:x}", digest.finalize())
}
