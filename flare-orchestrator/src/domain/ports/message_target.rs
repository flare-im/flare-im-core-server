//! The stored message an operation names (recall, edit, delete, reaction, pin, mark), read before
//! the operation event is sequenced so it can be authorized against the message itself.
use std::collections::HashMap;

use flare_im_core_contracts::Ctx;
use flare_im_core_protocol::common::Message;
use flare_im_server_runtime::error::Result;

#[async_trait::async_trait]
pub trait MessageTargetRepository: Send + Sync {
    /// The message whose server id is `server_msg_id` in `app_id`, as stored; `None` when there
    /// is none (yet: the writer stores a message shortly after it is delivered). An error is an
    /// outage and is answered retryable. A viewer additionally requires an exact visible
    /// history row, including the current per-user deletion and history cutoffs.
    async fn message(
        &self,
        ctx: &Ctx,
        app_id: &str,
        server_msg_id: &str,
        viewer: Option<&str>,
    ) -> Result<Option<Message>>;

    /// Where each stored message among `server_msg_ids` is (server id to conversation id), in one
    /// read for the whole batch; ids not stored (yet) are absent. For checks that only need to know
    /// a message's conversation, such as every message a read receipt names. An error is an outage
    /// and is answered retryable.
    async fn conversations_of(
        &self,
        ctx: &Ctx,
        app_id: &str,
        server_msg_ids: &[String],
    ) -> Result<HashMap<String, String>>;
}
