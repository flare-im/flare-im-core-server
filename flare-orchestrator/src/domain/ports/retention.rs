use flare_im_server_runtime::error::Result;

/// A grant is never replayed, even after a lost reply. All devices share one recipient.
#[async_trait::async_trait]
pub trait RetentionWriteRepository: Send + Sync {
    async fn consume(
        &self,
        app: &str,
        conversation: &str,
        message: &str,
        reader: &str,
    ) -> Result<Option<Vec<u8>>>;

    async fn revoke(
        &self,
        app: &str,
        conversation: &str,
        message: &str,
        reader: Option<&str>,
    ) -> Result<()>;
}
