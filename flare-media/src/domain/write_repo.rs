//! 媒资元数据与引用的写仓储（含写后回读）。

use std::sync::Arc;

use chrono::{DateTime, Utc};
use flare_im_server_runtime::{context::Context, error::Result};

use crate::domain::{MediaAssetStatus, MediaFileMetadata, MediaReference, StaffMediaCommand};

/// 媒体元数据存储仓储接口
///
/// 使用 `#[async_trait::async_trait]` 宏以支持 trait 对象（详见 `MediaObjectRepository` 说明）
#[async_trait::async_trait]
pub trait MediaMetadataStore: Send + Sync {
    /// Complete replacement of explicit read-only User grants; owner/public policy is unchanged.
    async fn replace_read_grants(
        &self,
        _ctx: &Context,
        _file_id: &str,
        _users: &[String],
    ) -> Result<()> {
        Err(flare_im_server_runtime::flare_err!(
            flare_im_server_runtime::error::ErrorCode::OperationNotSupported,
            "media read grants unavailable"
        ))
    }
    async fn has_read_grant(&self, _ctx: &Context, _file_id: &str, _user: &str) -> Result<bool> {
        Ok(false)
    }
    async fn replace_staff_read_grants(
        &self,
        _ctx: &Context,
        _file_id: &str,
        _users: &[String],
        _command: &StaffMediaCommand,
    ) -> Result<()> {
        Err(staff_store_unavailable())
    }

    /// Commits a stable work plan before starting a command with external effects.
    async fn staff_command_plan(
        &self,
        _command: &StaffMediaCommand,
        _plan: Vec<u8>,
    ) -> Result<Vec<u8>> {
        Err(staff_store_unavailable())
    }

    async fn staff_command_receipt(&self, _command: &StaffMediaCommand) -> Result<Option<Vec<u8>>> {
        Err(staff_store_unavailable())
    }

    async fn save_staff_upload(
        &self,
        _ctx: &Context,
        _metadata: &MediaFileMetadata,
        _command: &StaffMediaCommand,
    ) -> Result<()> {
        Err(staff_store_unavailable())
    }

    async fn claim_staff_orphan(
        &self,
        _ctx: &Context,
        _file_id: &str,
        _before: DateTime<Utc>,
        _job: &str,
    ) -> Result<Option<Box<dyn OrphanAssetClaim>>> {
        Err(staff_store_unavailable())
    }

    async fn staff_cleanup_completed(&self, _app: &str, _job: &str, _file: &str) -> Result<bool> {
        Err(staff_store_unavailable())
    }

    /// Registered asset index only, file_id keyset order. Fetch limit+1 for continuation.
    async fn list_registered(
        &self,
        _ctx: &Context,
        _prefix: &str,
        _after: &str,
        _limit: u32,
    ) -> Result<Vec<MediaFileMetadata>> {
        Err(flare_im_server_runtime::flare_err!(
            flare_im_server_runtime::error::ErrorCode::OperationNotSupported,
            "media index unavailable"
        ))
    }
    async fn save_metadata(&self, ctx: &Context, metadata: &MediaFileMetadata) -> Result<()>;
    async fn load_metadata(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<Option<MediaFileMetadata>>;
    async fn load_by_hash(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        sha256: &str,
    ) -> Result<Option<MediaFileMetadata>>;
    async fn delete_metadata(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<()>;
    async fn list_orphaned_assets(
        &self,
        ctx: &Context,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<MediaFileMetadata>>;
    /// 原子认领一个到期孤儿。`list_orphaned_assets` 只是快照；认领时锁住资产行并在锁内
    /// 重新确认“无引用计数、待归档、宽限期已过、且没有任何引用记录”，然后删除元数据但
    /// 暂不提交。调用方删完对象后 `commit`；丢弃认领即回滚，元数据保持原样可重试。
    /// 与引用创建互斥：先提交的引用会让认领放弃；认领持锁期间的新引用会等待，
    /// 认领提交后因资产不存在而失败。
    async fn claim_orphaned_asset(
        &self,
        ctx: &Context,
        file_id: &str,
        before: DateTime<Utc>,
    ) -> Result<Option<Box<dyn OrphanAssetClaim>>>;
    async fn update_status(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
        status: MediaAssetStatus,
        grace_expires_at: Option<DateTime<Utc>>,
    ) -> Result<()>;
}

fn staff_store_unavailable() -> flare_im_server_runtime::error::FlareError {
    flare_im_server_runtime::flare_err!(
        flare_im_server_runtime::error::ErrorCode::ServiceUnavailable,
        "media command store unavailable"
    )
}

/// 一次尚未提交的孤儿认领；持有期间资产行对引用创建保持锁定。
#[async_trait::async_trait]
pub trait OrphanAssetClaim: Send {
    fn asset(&self) -> &MediaFileMetadata;
    /// 提交元数据删除。未调用即丢弃时回滚认领。
    async fn commit(self: Box<Self>) -> Result<()>;
}

/// 媒体引用存储仓储接口
///
/// 使用 `#[async_trait::async_trait]` 宏以支持 trait 对象（详见 `MediaObjectRepository` 说明）
#[async_trait::async_trait]
pub trait MediaReferenceStore: Send + Sync {
    async fn create_reference(&self, reference: &MediaReference) -> Result<bool>;
    async fn delete_reference(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        reference_id: &str,
    ) -> Result<bool>;
    async fn delete_any_reference(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<Option<String>>;
    async fn delete_all_references(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<u64>;
    async fn list_references(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<Vec<MediaReference>>;
    async fn count_references(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<u64>;
    async fn reference_exists(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
        namespace: &str,
        owner_id: &str,
        business_tag: Option<&str>,
    ) -> Result<bool>;
}

pub type MetadataStoreRef = Arc<dyn MediaMetadataStore>;
pub type ReferenceStoreRef = Arc<dyn MediaReferenceStore>;
