use flare_im_server_runtime::error::Result;
use redis::AsyncCommands;

/// 最小状态：仅任务粗粒度状态（供 QueryPushStatus）。
pub struct RedisStateStore {
    client: redis::Client,
    key_prefix: String,
}

impl RedisStateStore {
    pub fn new(redis_url: &str, key_prefix: String) -> Result<Self> {
        let client = redis::Client::open(redis_url)?;
        Ok(Self { client, key_prefix })
    }

    fn key_task_status(&self, app_id: &str, task_id: &str) -> String {
        task_status_key(&self.key_prefix, app_id, task_id)
    }

    async fn conn(&self) -> Result<redis::aio::MultiplexedConnection> {
        Ok(self.client.get_multiplexed_tokio_connection().await?)
    }

    pub async fn save_task_status(&self, app_id: &str, task_id: &str, status: &str) -> Result<()> {
        let mut conn = self.conn().await?;
        let key = self.key_task_status(app_id, task_id);
        let _: () = conn.set(key, status).await?;
        Ok(())
    }

    pub async fn get_task_status(&self, app_id: &str, task_id: &str) -> Result<Option<String>> {
        let mut conn = self.conn().await?;
        let key = self.key_task_status(app_id, task_id);
        let status: Option<String> = conn.get(key).await?;
        Ok(status)
    }
}

fn task_status_key(prefix: &str, app_id: &str, task_id: &str) -> String {
    format!("{prefix}:task:v2:{app_id}:{task_id}")
}

#[async_trait::async_trait]
impl crate::domain::ports::PushTaskStatusRecorder for RedisStateStore {
    async fn save_task_status(&self, app_id: &str, task_id: &str, status: &str) -> Result<()> {
        RedisStateStore::save_task_status(self, app_id, task_id, status).await
    }
}

#[async_trait::async_trait]
impl crate::domain::ports::PushTaskStatusPort for RedisStateStore {
    async fn get_task_status(&self, app_id: &str, task_id: &str) -> Result<Option<String>> {
        RedisStateStore::get_task_status(self, app_id, task_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identical_task_ids_in_two_apps_have_distinct_status_keys() {
        assert_ne!(
            task_status_key("push", "t1", "same-task"),
            task_status_key("push", "t2", "same-task")
        );
        assert_eq!(
            task_status_key("push", "t1", "same-task"),
            "push:task:v2:t1:same-task"
        );
    }
}
