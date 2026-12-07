use flare_im_core_protocol_grpc_types::Message;
use flare_im_core_protocol_grpc_types::common::Event;
use std::collections::HashMap;

use crate::domain::aggregate::{ClientAck, ClientPacket};

// 上行命令

/// 发消息命令（PayloadCommand.type = MESSAGE）
#[derive(Debug, Clone)]
pub struct SendMessageCommand {
    pub connection_id: String,
    pub seq: u64,
    pub msg: Message,
    pub metadata: HashMap<String, Vec<u8>>,
}

impl SendMessageCommand {
    pub fn new(connection_id: String, msg: Message, seq: u64) -> Self {
        Self {
            connection_id,
            msg,
            seq,
            metadata: HashMap::new(),
        }
    }
}

/// 发事件命令（PayloadCommand.type = EVENT）
#[derive(Debug, Clone)]
pub struct SendEventCommand {
    pub connection_id: String,
    pub seq: u64,
    pub event: Event,
    pub metadata: HashMap<String, Vec<u8>>,
}

impl crate::application::SendEventCommand {
    pub fn new(connection_id: String, event: Event, seq: u64) -> Self {
        Self {
            connection_id,
            event,
            seq,
            metadata: HashMap::new(),
        }
    }
}

/// 发数据命令（PayloadCommand.type = DATA，入口层已把 `DataPacket` 转成 [`ClientPacket`]）
#[derive(Debug, Clone)]
pub struct SendDataCommand {
    pub connection_id: String,
    pub seq: u64,
    pub packet: ClientPacket,
    pub metadata: HashMap<String, Vec<u8>>,
}

impl SendDataCommand {
    pub fn new(connection_id: String, packet: ClientPacket, seq: u64) -> Self {
        Self {
            connection_id,
            packet,
            seq,
            metadata: HashMap::new(),
        }
    }
}

/// 上行 ACK（PayloadCommand.type = ACK）：入口层已把 `Ack` 拆成送达确认与要上报路由的部分
#[derive(Debug, Clone)]
pub struct SendAckCommand {
    pub connection_id: String,
    pub ack_id: Option<String>,
    pub ack: ClientAck,
    pub metadata: HashMap<String, Vec<u8>>,
}

impl SendAckCommand {
    pub fn new(connection_id: String, ack: ClientAck, ack_id: Option<String>) -> Self {
        Self {
            connection_id,
            ack,
            ack_id,
            metadata: HashMap::new(),
        }
    }
}
