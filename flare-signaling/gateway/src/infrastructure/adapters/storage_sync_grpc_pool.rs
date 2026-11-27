//! Storage + Sync gRPC 客户端池

use flare_grpc_proto::storage::storage_reader_service_client::StorageReaderServiceClient;
use flare_grpc_proto::sync::sync_service_client::SyncServiceClient;
use flare_im_core_contracts::service_names::{STORAGE_READER, SYNC_ORCHESTRATOR, get_service_name};
use std::sync::Arc;

use flare_im_core_service_kit::discovery::{GrpcChannelResolver, connect_static_channel};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use tokio::sync::Mutex;
use tonic::transport::Channel;

const DEFAULT_STORAGE_READER_URI: &str = "http://127.0.0.1:60083";
const DEFAULT_SYNC_ORCHESTRATOR_URI: &str = "http://127.0.0.1:60084";

pub struct StorageSyncGrpcPool {
    storage_service_name: String,
    sync_service_name: String,
    storage_reader_grpc: Mutex<Option<StorageReaderServiceClient<Channel>>>,
    sync_grpc: Mutex<Option<SyncServiceClient<Channel>>>,
    static_storage_endpoint: Option<String>,
    static_sync_endpoint: Option<String>,
    /// 进程级 gRPC 通道解析器（经注册中心发现，失败回退静态地址）。
    channels: Arc<GrpcChannelResolver>,
}

impl StorageSyncGrpcPool {
    pub fn new(channels: Arc<GrpcChannelResolver>) -> Self {
        Self::new_with_service_names(
            get_service_name(STORAGE_READER),
            get_service_name(SYNC_ORCHESTRATOR),
            channels,
        )
    }

    pub(super) fn new_with_service_names(
        storage_service_name: String,
        sync_service_name: String,
        channels: Arc<GrpcChannelResolver>,
    ) -> Self {
        Self {
            storage_service_name,
            sync_service_name,
            storage_reader_grpc: Mutex::new(None),
            sync_grpc: Mutex::new(None),
            static_storage_endpoint: None,
            static_sync_endpoint: None,
            channels,
        }
    }

    pub(crate) fn with_static_endpoints(
        mut self,
        storage_reader: Option<String>,
        sync: Option<String>,
    ) -> Self {
        self.static_storage_endpoint = storage_reader;
        self.static_sync_endpoint = sync;
        self
    }

    pub async fn ensure_storage_reader_client(
        &self,
    ) -> Result<StorageReaderServiceClient<Channel>> {
        let mut guard = self.storage_reader_grpc.lock().await;
        if let Some(c) = guard.as_ref() {
            return Ok(c.clone());
        }

        let channel = match self.static_storage_endpoint.as_deref() {
            Some(endpoint) => connect_static_channel(endpoint).await,
            None => {
                self.channels
                    .connect_with_fallback(&self.storage_service_name, DEFAULT_STORAGE_READER_URI)
                    .await
            }
        }
        .map_err(|e| {
            ErrorBuilder::new(ErrorCode::ServiceUnavailable, "storage reader unavailable")
                .details(e)
                .build_error()
        })?;

        let client = StorageReaderServiceClient::new(channel);
        *guard = Some(client.clone());
        Ok(client)
    }

    pub async fn ensure_sync_client(&self) -> Result<SyncServiceClient<Channel>> {
        let mut guard = self.sync_grpc.lock().await;
        if let Some(c) = guard.as_ref() {
            return Ok(c.clone());
        }

        let channel = match self.static_sync_endpoint.as_deref() {
            Some(endpoint) => connect_static_channel(endpoint).await,
            None => {
                self.channels
                    .connect_with_fallback(&self.sync_service_name, DEFAULT_SYNC_ORCHESTRATOR_URI)
                    .await
            }
        }
        .map_err(|e| {
            ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "sync orchestrator unavailable",
            )
            .details(e)
            .build_error()
        })?;

        let client = SyncServiceClient::new(channel);
        *guard = Some(client.clone());
        Ok(client)
    }
}
