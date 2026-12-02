//! 发送链路的领域模型：消息画像与提交、发送耐久、幂等回查策略，以及仓储与端口 trait。

pub mod aggregate;
pub mod ports;
pub mod read_repo;
pub mod write_repo;
