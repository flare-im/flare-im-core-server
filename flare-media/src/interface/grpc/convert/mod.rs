//! 媒体 gRPC 消息与应用命令、查询、领域结果互转（M1、M3）。

mod file_info;
mod media;

pub(super) use file_info::{to_proto_file_info, to_proto_reference, to_proto_timestamp};
pub(super) use media::{acl_read_users, stored_file_url, uploaded_parts};
