//! 在线状态监听端口编排（应用层），委托领域端口 `PresenceWatcher`。
//!
//! 接口层仅依赖本模块，不直接调用基础设施适配器。

use std::sync::Arc;

use tokio::sync::mpsc;

use crate::domain::ports::presence::{PresenceChangeEvent, PresenceWatcher};
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};

#[derive(Clone)]
pub struct OnlinePresenceWatcherHandler<PW: PresenceWatcher + Send + Sync> {
    inner: Arc<PW>,
}

impl<PW: PresenceWatcher + Send + Sync> OnlinePresenceWatcherHandler<PW> {
    pub fn new(inner: Arc<PW>) -> Self {
        Self { inner }
    }

    pub async fn watch_presence(
        &self,
        tenant_id: &str,
        user_ids: &[String],
    ) -> Result<mpsc::Receiver<flare_im_server_runtime::error::Result<PresenceChangeEvent>>> {
        self.inner
            .watch_presence(tenant_id, user_ids)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::InternalError, "Failed to watch presence"))
    }

    /// 监听在线状态并在后台任务中逐条转成调用方的输出：`on_event` 映射事件，监听出错时把
    /// `on_error`（入参为错误文本）的结果作为最后一条送出；接收方关闭或监听结束即停止。
    pub async fn watch_presence_mapped<O, E, F>(
        &self,
        tenant_id: &str,
        user_ids: &[String],
        capacity: usize,
        on_event: E,
        on_error: F,
    ) -> Result<mpsc::Receiver<O>>
    where
        O: Send + 'static,
        E: Fn(PresenceChangeEvent) -> O + Send + 'static,
        F: FnOnce(String) -> O + Send + 'static,
    {
        let mut receiver = self.watch_presence(tenant_id, user_ids).await?;
        let (stream_tx, stream_rx) = mpsc::channel(capacity);
        tokio::spawn(async move {
            loop {
                let event = tokio::select! {
                    biased;
                    _ = stream_tx.closed() => break,
                    event = receiver.recv() => event,
                };
                match event {
                    Some(Ok(event)) => {
                        if stream_tx.send(on_event(event)).await.is_err() {
                            break;
                        }
                    }
                    Some(Err(err)) => {
                        let _ = stream_tx.send(on_error(err.to_string())).await;
                        break;
                    }
                    None => break,
                }
            }
        });
        Ok(stream_rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct IdleWatcher(tokio::sync::Mutex<Option<mpsc::Receiver<Result<PresenceChangeEvent>>>>);

    impl PresenceWatcher for IdleWatcher {
        async fn watch_presence(
            &self,
            _: &str,
            _: &[String],
        ) -> Result<mpsc::Receiver<Result<PresenceChangeEvent>>> {
            Ok(self.0.lock().await.take().unwrap())
        }
    }

    #[tokio::test]
    async fn closing_the_output_releases_an_idle_source() {
        let (source, receiver) = mpsc::channel(1);
        let handler = OnlinePresenceWatcherHandler::new(Arc::new(IdleWatcher(
            tokio::sync::Mutex::new(Some(receiver)),
        )));
        let output = handler
            .watch_presence_mapped("app", &["peer".into()], 1, |_| (), |_| ())
            .await
            .unwrap();
        assert!(!source.is_closed());
        drop(output);
        tokio::time::timeout(std::time::Duration::from_secs(1), source.closed())
            .await
            .unwrap();
    }
}
