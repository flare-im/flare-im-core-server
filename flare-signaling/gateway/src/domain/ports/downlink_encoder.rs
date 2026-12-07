//! 下行载荷编码端口：领域决定发什么，编成客户端协议的字节由适配器做。

use flare_im_core_protocol_grpc_types::common::Message;

use crate::domain::aggregate::EventBatch;

pub trait IDownlinkEncoder: Send + Sync {
    /// 一批业务消息（`PayloadCommand.type = MESSAGE` 的载荷）。
    fn encode_messages(&self, messages: Vec<Message>) -> Vec<u8>;

    /// 一个会话的事件批（`PayloadCommand.type = MESSAGE` 的载荷）。
    fn encode_event_batch(&self, batch: EventBatch) -> Vec<u8>;
}
