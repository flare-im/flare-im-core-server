use flare_im_core_contracts::message::retention_key;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use redis::aio::ConnectionManager;

use crate::domain::ports::RetentionWriteRepository;

pub struct RedisRetentionWriteRepository(pub ConnectionManager);

// A hash contains one body and exactly one field per remaining recipient. On the last
// claim the only copy is removed before any bytes are returned. Revocation uses the same
// transition without returning the body.
const CLAIM: &str = r#"
local key = KEYS[1]
if ARGV[1] == '' then redis.call('DEL', key); return false end
if redis.call('HDEL', key, ARGV[1]) == 0 then return false end
local body = false
if ARGV[2] == 'open' then body = redis.call('HGET', key, 'body') end
if redis.call('HLEN', key) <= 1 then redis.call('DEL', key) end
return body
"#;

impl RedisRetentionWriteRepository {
    async fn claim(
        &self,
        key: String,
        reader: Option<&str>,
        open: bool,
    ) -> Result<Option<Vec<u8>>> {
        redis::Script::new(CLAIM)
            .key(key)
            .arg(reader.map(|id| format!("u:{id}")).unwrap_or_default())
            .arg(if open { "open" } else { "revoke" })
            .invoke_async(&mut self.0.clone())
            .await
            .map_err(|_| {
                ErrorBuilder::new(
                    ErrorCode::ServiceUnavailable,
                    "message retention unavailable",
                )
                .build_error()
            })
    }
}

#[async_trait::async_trait]
impl RetentionWriteRepository for RedisRetentionWriteRepository {
    async fn consume(
        &self,
        app: &str,
        conversation: &str,
        message: &str,
        reader: &str,
    ) -> Result<Option<Vec<u8>>> {
        self.claim(
            retention_key(app, conversation, message),
            Some(reader),
            true,
        )
        .await
    }

    async fn revoke(
        &self,
        app: &str,
        conversation: &str,
        message: &str,
        reader: Option<&str>,
    ) -> Result<()> {
        self.claim(retention_key(app, conversation, message), reader, false)
            .await?;
        Ok(())
    }
}
