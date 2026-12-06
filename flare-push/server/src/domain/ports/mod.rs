//! 推送路由调外部的端口：在线状态、会话在线索引、任务发布、网关请求编解码；实现见
//! `infrastructure::adapters`。

use flare_im_core_contracts::domain::push_task::{PushTask, PushTaskPayloadKind};
use std::collections::HashMap;

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;

use crate::domain::aggregate::{
    EventPushRequest, MessagePushRequest, OfflineLane, UserReachability,
};

#[async_trait]
pub trait ConversationOnlineIndexReader: Send + Sync {
    async fn online_user_ids(&self, ctx: &Ctx, conversation_id: &str) -> Result<Vec<String>>;
}

#[async_trait]
pub trait OnlineStatusReader: Send + Sync {
    /// 这批用户各自的设备可达视图。没有任何会话的用户可以不出现在结果里。
    async fn device_reachability(
        &self,
        ctx: &Ctx,
        user_ids: &[String],
    ) -> Result<HashMap<String, UserReachability>>;
    /// Retained for existing adapters; never used as a routing app fallback.
    fn default_app_id(&self) -> &str;
}

#[async_trait]
pub trait PushTaskPublisher: Send + Sync {
    async fn publish_online_task(&self, ctx: &Ctx, key: Option<&str>, task: PushTask)
    -> Result<()>;

    /// 离线任务发到它那条优先级通道的主题上。
    async fn publish_offline_task(
        &self,
        ctx: &Ctx,
        lane: OfflineLane,
        key: Option<&str>,
        task: PushTask,
    ) -> Result<()>;
}

/// 死信端口：处理不了的原始记录按分区键写进推送 DLQ。
#[async_trait]
pub trait PushDeadLetterPort: Send + Sync {
    async fn publish_dlq(&self, ctx: &Ctx, key: Option<&str>, payload: Vec<u8>) -> Result<()>;
}

/// 推送任务里的网关请求载荷：路由按领域类型读写，按字节交给任务。
pub trait PushPayloadCodec: Send + Sync {
    fn encode_message(&self, request: &MessagePushRequest) -> Vec<u8>;
    fn decode_message(&self, payload: &[u8]) -> Result<MessagePushRequest>;
    fn encode_event(&self, request: &EventPushRequest) -> Vec<u8>;
    fn decode_event(&self, payload: &[u8]) -> Result<EventPushRequest>;
    /// 把一份按 `kind` 解读的载荷的收件人换成 `user_ids`，其余内容不变。
    fn with_recipients(
        &self,
        kind: PushTaskPayloadKind,
        payload: &[u8],
        user_ids: &[String],
    ) -> Result<Vec<u8>>;
}

mod device_binding;
mod handoff_source;
mod notify_gate;
mod notify_policy;
mod notify_wave;

pub use device_binding::{BoundDevices, DeviceBindingRepository};
pub use handoff_source::{
    MessageLookupRepository, RecentConversation, RecentConversationRepository,
};
pub use notify_gate::{
    BadgeWrite, CommitOutcome, DeviceSignalRepository, DueChange, GateCommit, NotifyGateStore,
    UserNotifySettingsRepository, VersionedWrite,
};
pub use notify_policy::{NotifyPolicyRepository, NotifyPreference, ParticipantPage};
pub use notify_wave::{WaveCommit, WaveMessageWrite, WaveSnapshot, WaveStore};
