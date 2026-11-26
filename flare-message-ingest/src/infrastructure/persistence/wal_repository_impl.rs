use crate::domain::model::MessageSubmission;
use crate::domain::repository::{WalPendingMessage, WalRepository};
use flare_server_core::error::Result;
use std::future::Future;
use std::pin::Pin;

/// 无 WAL 时的占位实现。
#[derive(Debug, Default)]
pub struct NoopWalRepository;

impl WalRepository for NoopWalRepository {
    fn append<'a>(
        &'a self,
        _submission: &'a MessageSubmission,
        _tenant_id: &'a str,
        _write_proof: Option<&'a str>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            if _write_proof.is_some() {
                return Err(flare_server_core::error::FlareError::system(
                    "machine messages require a durable WAL",
                ));
            }
            Ok(())
        })
    }

    fn find_by_message_id<'a>(
        &'a self,
        _message_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<flare_proto::common::Message>>> + Send + 'a>>
    {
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
