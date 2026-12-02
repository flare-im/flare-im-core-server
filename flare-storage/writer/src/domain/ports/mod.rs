//! 调外部的端口：
//! - [HotCacheRepository]：热数据缓存（落库后写缓存）
//! - [WalCleanupRepository]：WAL 清理（持久化后移除 WAL 条目）
//! - [AckPublisher]：回执发布（ack 下发）

mod ack_publisher;
mod hot_cache;
mod wal_cleanup;

pub use ack_publisher::AckPublisher;
pub use hot_cache::HotCacheRepository;
pub use wal_cleanup::WalCleanupRepository;
