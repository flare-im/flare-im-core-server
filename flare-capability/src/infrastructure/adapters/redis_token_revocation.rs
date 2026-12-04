use std::time::Duration;

use flare_im_server_runtime::{
    auth::KickSignal,
    error::{FlareError, Result},
};
use redis::AsyncCommands;

use crate::domain::ports::application_tokens::ApplicationTokenRevocationNotice;

pub struct RedisTokenRevocation {
    client: redis::Client,
    channel: String,
}

impl RedisTokenRevocation {
    pub fn new(url: &str, namespace: &str) -> Result<Self> {
        let client = redis::Client::open(url)
            .map_err(|_| FlareError::system("invalid application token notice Redis URL"))?;
        Ok(Self {
            client,
            channel: format!("{namespace}:kick"),
        })
    }
}

#[async_trait::async_trait]
impl ApplicationTokenRevocationNotice for RedisTokenRevocation {
    async fn notify(&self, app_id: &str, user_id: &str) -> Result<()> {
        let unavailable = || FlareError::system("application token notice failed");
        let payload = serde_json::to_string(&KickSignal {
            app_id: app_id.into(),
            user_id: user_id.into(),
            device_id: None,
            connection_id: None,
            reason: Some("TOKEN_REVOKED".into()),
        })
        .map_err(|_| unavailable())?;
        tokio::time::timeout(Duration::from_secs(1), async {
            let mut connection = self.client.get_multiplexed_async_connection().await?;
            connection.publish::<_, _, ()>(&self.channel, payload).await
        })
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())
    }
}
