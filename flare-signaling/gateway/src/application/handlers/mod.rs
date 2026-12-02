//! # Gateway 处理器模块（CQRS 编排）
//!
//! - `command`：连接生命周期、认证、上行四条线（MESSAGE / EVENT / ACK / DATA）、下行推送
//! - `query`：连接查询、同步拉取

pub mod command;
pub mod query;

pub use command::*;
pub use query::*;
