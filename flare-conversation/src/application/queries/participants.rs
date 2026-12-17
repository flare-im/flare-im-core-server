//! 成员查询：成员名单分页、按 id 判成员。

#[derive(Debug, Clone)]
pub struct ListConversationParticipantsQuery {
    pub conversation_id: String,
    pub cursor: Option<String>,
    /// 0 或负数取默认 200。
    pub limit: i32,
    pub include_removed: bool,
    /// 跳过首页 total/version 元数据计算(COUNT(*) + MAX(updated_at) 各聚合整张成员表)。
    /// 群消息扇出只取 user_id、不看 total/version,置真可省去十万群每条消息两次 O(成员) 聚合。
    pub skip_metadata: bool,
    /// 在席（投递）还是成员（名单）口径，见 [`crate::domain::ParticipantScope`]。
    pub scope: crate::domain::ParticipantScope,
}

/// 一次查出会话里哪些 id 是成员（未退出；隐藏了会话的也算；不分页）：上行事件的操作者核对、
/// 插件资源桥的成员核对等按 id 判成员的读。
#[derive(Debug, Clone)]
pub struct FindConversationMembersQuery {
    pub conversation_id: String,
    /// `1..=MAX_PARTICIPANT_LOOKUP_IDS` 个互不相同的 user id。
    pub user_ids: Vec<String>,
    /// 投递读取（没带成员口径键）：内部服务按每个人的偏好判定离线推送，读到每个人的个人设置，
    /// 与在席分页相同。成员核对（带成员口径键）与用户调用只留查看者本人的。
    pub delivery: bool,
}

/// [`FindConversationMembersQuery::user_ids`] 的上限。
pub const MAX_PARTICIPANT_LOOKUP_IDS: usize = 500;
