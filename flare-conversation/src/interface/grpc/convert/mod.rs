//! 入站 wire → 命令 / 查询（`From` / `TryFrom`），出站领域值与读模型 → wire（`From`），按聚合分文件。

mod conversation;
mod notification_settings;
mod participant;
mod read_receipt;
mod read_state;

pub(super) use conversation::search_pagination;
pub(super) use participant::{PARTICIPANT_MEMBERS_SCOPE_EXT_KEY, ParticipantRead};
