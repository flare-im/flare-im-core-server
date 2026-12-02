//! [`ConnectionQuery`] 实现（与 `domain/ports/connection_query.rs` 对应）
//!
//! 基于 [`ConnectionRegistryPort`] 的本地连接读模型（CQRS 查询侧）。

use std::sync::Arc;

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_transport::server::DeviceOwner;
use flare_im_transport::server::connection::ConnectionRegistryPort;

use super::connection_port::core_info_to_domain;
use crate::domain::aggregate::ConnectionInfo as DomainConnectionInfo;
use crate::domain::ports::ConnectionQuery;

/// 从连接管理器查询用户连接列表
pub struct ManagerConnectionQuery {
    manager: Arc<dyn ConnectionRegistryPort>,
    default_app_id: String,
}

impl ManagerConnectionQuery {
    pub fn new(manager: Arc<dyn ConnectionRegistryPort>, default_app_id: String) -> Self {
        Self {
            manager,
            default_app_id,
        }
    }
}

#[async_trait]
impl ConnectionQuery for ManagerConnectionQuery {
    async fn query_user_connections(
        &self,
        tx: &Ctx,
        user_id: &str,
    ) -> Result<Vec<DomainConnectionInfo>> {
        let app_id = required_app(tx)?;
        let connection_ids = self
            .manager
            .get_user_connections(&DeviceOwner::new(Some(app_id), user_id))
            .await;
        let mut list = Vec::with_capacity(connection_ids.len());
        for connection_id in connection_ids {
            if let Some((_, core_info)) = self.manager.get_connection(&connection_id).await {
                if !matches_app_connection(&core_info, app_id, user_id) {
                    continue;
                }
                list.push(core_info_to_domain(
                    connection_id,
                    &core_info,
                    &self.default_app_id,
                ));
            }
        }
        Ok(list)
    }

    async fn list_user_connections(
        &self,
        tx: &Ctx,
        user_id: &str,
    ) -> Result<Vec<DomainConnectionInfo>> {
        self.query_user_connections(tx, user_id).await
    }

    /// 直接读连接表，跳过读模型组装。
    ///
    /// `get_user_connections` 是分片 HashMap 的同步读，代价极低；
    /// 而默认路径会为每个连接再做一次 `get_connection().await` 去拼
    /// 设备/平台字段——订阅路径拿到后直接丢掉。
    async fn list_user_connection_ids(&self, tx: &Ctx, user_id: &str) -> Result<Vec<String>> {
        let app_id = required_app(tx)?;
        let mut scoped = Vec::new();
        for connection_id in self
            .manager
            .get_user_connections(&DeviceOwner::new(Some(app_id), user_id))
            .await
        {
            if let Some((_, info)) = self.manager.get_connection(&connection_id).await
                && matches_app_connection(&info, app_id, user_id)
            {
                scoped.push(connection_id);
            }
        }
        Ok(scoped)
    }

    /// 分片 HashMap 的点查，代价与 `get_user_connections` 同量级。
    async fn connection_exists(&self, connection_id: &str) -> bool {
        self.manager.get_connection(connection_id).await.is_some()
    }
}

fn required_app(tx: &Ctx) -> Result<&str> {
    let app_id = tx.app_id().ok_or_else(|| {
        ErrorBuilder::new(
            ErrorCode::PermissionDenied,
            "app required for connection query",
        )
        .build_error()
    })?;
    if !flare_im_core_contracts::domain::app::is_valid_app_id(app_id) {
        return Err(ErrorBuilder::new(
            ErrorCode::PermissionDenied,
            "invalid connection query app",
        )
        .build_error());
    }
    Ok(app_id)
}

fn matches_app_connection(
    info: &flare_im_transport::server::connection::ConnectionEntry,
    app_id: &str,
    user_id: &str,
) -> bool {
    info.authenticated
        && info.user_id.as_deref() == Some(user_id)
        && info.metadata.get("app_id").map(String::as_str) == Some(app_id)
}
