//! 主消息流上的一条记录：持久消息或持久事件，连同摄入方算好的扇出名单。

use flare_im_core_protocol_grpc_types::common::{Event, Message};

#[derive(Debug, Clone)]
pub enum MainStreamEntry {
    Message {
        message: Message,
        recipient_user_ids: Vec<String>,
        large_conversation: bool,
        /// 服务端写入的摄入时刻（毫秒），与扇出侧的 now 同源。
        ingestion_ts_ms: i64,
    },
    Event {
        event: Event,
        recipient_user_ids: Vec<String>,
    },
}
