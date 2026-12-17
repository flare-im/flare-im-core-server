//! 成员的 wire 转换：成员实体两向、成员管理命令、成员名单读的请求解析。

use flare_im_core_protocol::common::ConversationParticipant as ProtoConversationParticipant;
use flare_im_core_protocol_grpc::conversation::{
    ListConversationParticipantsRequest, ManageParticipantsRequest,
};

use super::conversation::non_empty;
use crate::application::commands::ManageParticipantsCommand;
use crate::application::queries::{
    FindConversationMembersQuery, ListConversationParticipantsQuery,
};
use crate::domain::{ConversationParticipant, ParticipantScope};

/// `ListConversationParticipantsRequest.ext` 的按 id 查成员键：逗号分隔的 user id（至多 500 个）。
/// 带上它时这次读只返回其中的成员——有参与者行且未退出，隐藏了会话（从本人列表删除）的也算。
/// 一次主键查找，与群规模无关；游标、`limit`、`include_removed` 不参与，`has_more` 恒为 false，
/// `member_count`/`participant_version` 为 0。Orchestrator 核对上行事件的操作者、插件资源桥的
/// 成员核对、离线推送按人读偏好都走这个键。不带成员口径键时是投递读取：内部服务读到每个人的
/// 个人设置（离线推送按它判定）；插件资源桥带上成员口径键，读不到别人的。
pub const PARTICIPANT_MEMBERSHIP_EXT_KEY: &str = "member_ids";

/// `ListConversationParticipantsRequest.ext` 的分页口径键：值为 `"1"` 或 `"true"` 时按**成员**
/// 口径分页（未退出即成员，隐藏了会话的也返回），用户态调用者自己也按这个口径核对；不带时按
/// 在席口径（未隐藏、未退出），扇出、订阅引导、离线推送这些投递读取用它。成员名单（SDK 成员
/// 同步、HTTP 成员接口、开放平台、插件资源桥）带上这个键。
pub const PARTICIPANT_MEMBERS_SCOPE_EXT_KEY: &str = "members";

/// 扇出等内部调用可经 `ext["skip_meta"]="1"` 免去首页 total/version 聚合。
const SKIP_METADATA_EXT_KEY: &str = "skip_meta";

fn ext_flag(value: Option<&String>) -> bool {
    value.is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

impl From<ProtoConversationParticipant> for ConversationParticipant {
    fn from(p: ProtoConversationParticipant) -> Self {
        Self {
            user_id: p.user_id,
            roles: p.roles,
            muted: p.muted,
            pinned: p.pinned,
            attributes: p.attributes,
            visible_from_seq: p.visible_from_seq,
            mention_only: p.mention_only,
            archived: p.archived,
        }
    }
}

impl From<ConversationParticipant> for ProtoConversationParticipant {
    fn from(p: ConversationParticipant) -> Self {
        Self {
            user_id: p.user_id,
            roles: p.roles,
            muted: p.muted,
            pinned: p.pinned,
            attributes: p.attributes,
            joined_at: 0,
            visible_from_seq: p.visible_from_seq,
            mention_only: p.mention_only,
            archived: p.archived,
        }
    }
}

impl From<ManageParticipantsRequest> for ManageParticipantsCommand {
    fn from(req: ManageParticipantsRequest) -> Self {
        Self {
            conversation_id: req.conversation_id,
            to_add: req.to_add.into_iter().map(Into::into).collect(),
            to_remove: req.to_remove,
            role_updates: req
                .role_updates
                .into_iter()
                .map(|u| (u.user_id, u.roles))
                .collect(),
        }
    }
}

/// 一次成员名单读：按 id 判成员，或分页名单。
pub(in crate::interface::grpc) enum ParticipantRead {
    Members(FindConversationMembersQuery),
    Page(ListConversationParticipantsQuery),
}

impl From<ListConversationParticipantsRequest> for ParticipantRead {
    fn from(req: ListConversationParticipantsRequest) -> Self {
        if let Some(ids) = req.ext.get(PARTICIPANT_MEMBERSHIP_EXT_KEY) {
            return Self::Members(FindConversationMembersQuery {
                delivery: !ext_flag(req.ext.get(PARTICIPANT_MEMBERS_SCOPE_EXT_KEY)),
                conversation_id: req.conversation_id,
                user_ids: ids.split(',').map(|id| id.trim().to_string()).collect(),
            });
        }
        Self::Page(ListConversationParticipantsQuery {
            skip_metadata: ext_flag(req.ext.get(SKIP_METADATA_EXT_KEY)),
            scope: if ext_flag(req.ext.get(PARTICIPANT_MEMBERS_SCOPE_EXT_KEY)) {
                ParticipantScope::Members
            } else {
                ParticipantScope::InSeat
            },
            conversation_id: req.conversation_id,
            cursor: non_empty(req.cursor),
            limit: req.limit,
            include_removed: req.include_removed,
        })
    }
}
