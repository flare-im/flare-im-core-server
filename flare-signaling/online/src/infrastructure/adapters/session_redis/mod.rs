pub mod gateway_sweep;

/// 会话仓储需要的 Redis 设置，由 bootstrap 从服务配置取出后传入。
#[derive(Clone, Debug)]
pub struct RedisSessionSettings {
    /// 会话与订阅键的过期秒数。
    pub ttl_seconds: u64,
    pub redis_url: String,
    /// 撤销即断的 kick 频道所在 Redis（与网关订阅的 token_store profile 同一实例）。
    pub kick_redis_url: String,
    /// kick 频道名：`{token_store namespace}:kick`，与 signaling-gateway `revoke_subscriber` 一致。
    pub kick_channel: String,
}
pub mod presence_watcher;
pub mod repository;
pub mod signal_publisher;
pub mod subscription;

pub use gateway_sweep::RedisGatewaySweepRepository;
pub use presence_watcher::RedisPresenceWatcher;
pub use repository::RedisConversationRepository;
pub use repository::RedisPresencePublisher;
pub use signal_publisher::RedisSignalPublisher;
pub use subscription::RedisSubscriptionRepository;
