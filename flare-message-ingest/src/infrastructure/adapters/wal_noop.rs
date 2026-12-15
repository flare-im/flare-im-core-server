//! 无持久 WAL 时的占位：普通消息直接放行，机器消息（带写入证明）拒绝。

use crate::domain::aggregate::MessageSubmission;
use crate::domain::write_repo::{WalPendingMessage, WalRepository};
use flare_im_server_runtime::error::Result;
use std::future::Future;
use std::pin::Pin;

/// 无 WAL 时的占位实现。
#[derive(Debug, Default)]
pub struct NoopWalRepository;

impl WalRepository for NoopWalRepository {
    fn append<'a>(
        &'a self,
        _submission: &'a MessageSubmission,
        _app_id: &'a str,
        _write_proof: Option<&'a str>,
        retained: Option<&'a crate::domain::aggregate::RetainedPayload>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            if _write_proof.is_some() || retained.is_some() {
                return Err(flare_im_server_runtime::error::FlareError::system(
                    "this message requires a durable WAL",
                ));
            }
            Ok(())
        })
    }

    fn find_by_message_id<'a>(
        &'a self,
        _message_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Option<flare_im_core_protocol::common::Message>>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { Ok(None) })
    }

    fn list_pending<'a>(
        &'a self,
        _limit: usize,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<WalPendingMessage>>> + Send + 'a>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn remove<'a>(
        &'a self,
        _message_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
}
