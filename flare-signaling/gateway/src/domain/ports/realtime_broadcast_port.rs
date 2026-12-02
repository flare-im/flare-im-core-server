//! 跨网关节点广播 RealtimeControl 帧的端口，以及对等直转令牌绑定的请求摘要。

use flare_im_core_contracts::Ctx;
use sha2::{Digest, Sha256};

use crate::domain::aggregate::RealtimeFrame;

/// Bind the short-lived peer relay token to the exact target and encoded frame.
/// A captured token cannot be reused to deliver a different conversation or
/// packet during its validity window. The source still must authenticate the
/// physical connection before signing; this digest is not an identity source.
pub(crate) fn relay_body_request_id(conversation_id: &str, packet: &[u8]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"flare-realtime-relay-v1\0");
    digest.update((conversation_id.len() as u64).to_be_bytes());
    digest.update(conversation_id.as_bytes());
    digest.update((packet.len() as u64).to_be_bytes());
    digest.update(packet);
    format!("relay:{:x}", digest.finalize())
}

/// 把一条已编码的 RealtimeControl 帧广播给**其余**网关节点。
///
/// 发起节点自己的连接已经由本地直转覆盖，所以实现要跳过自己；单实例部署没有对等节点，是空操作。
/// 网关生成的帧（typing 聚合、设置变更信号）也由它编码：本地直转与广播发的是同一份字节。
#[async_trait::async_trait]
pub trait IRealtimeBroadcastPort: Send + Sync {
    /// 把网关生成的帧编码成下行 DATA 载荷。
    fn encode_frame(&self, frame: &RealtimeFrame) -> Vec<u8>;

    async fn broadcast(&self, tx: &Ctx, conversation_id: &str, packet: Vec<u8>);
}
