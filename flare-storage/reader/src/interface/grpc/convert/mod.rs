//! wire ↔ 命令 / 查询 / 读模型（coding §1.1 M1、M3）：入站 `TryFrom`（失败为 `invalid_argument`
//! 并点名字段），出站 `From`。

pub(crate) mod admin_messages;
pub(crate) mod export;
pub(crate) mod ledger;
pub(crate) mod message_body;
pub(crate) mod records;
mod search;
