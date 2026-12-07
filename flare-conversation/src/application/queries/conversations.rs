//! 会话列表与详情查询：列表、搜索、引导、详情、最近未读。

use std::collections::HashMap;

use crate::domain::{ConversationFilter, ConversationSort};

/// 列出会话查询
#[derive(Debug, Clone)]
pub struct ListConversationsQuery {
    pub cursor: Option<String>,
    /// 0 或负数取默认 20。
    pub limit: i32,
}

/// 搜索会话查询
#[derive(Debug, Clone)]
pub struct SearchConversationsQuery {
    pub filters: Vec<ConversationFilter>,
    pub sort: Vec<ConversationSort>,
    pub limit: usize,
    pub offset: usize,
}

impl SearchConversationsQuery {
    /// 按请求的分页归一：没有分页时取 20 条、从头开始；有分页时页大小至少 1，游标是十进制偏移，
    /// 解析不了从头开始。
    pub fn page(limit: Option<i32>, cursor: Option<&str>) -> Self {
        Self {
            filters: vec![],
            sort: vec![],
            limit: limit.map_or(20, |limit| usize::try_from(limit.max(1)).unwrap_or(1)),
            offset: cursor.and_then(|c| c.parse::<usize>().ok()).unwrap_or(0),
        }
    }
}

/// 会话引导查询
#[derive(Debug, Clone)]
pub struct ConversationBootstrapQuery {
    pub client_cursor: HashMap<String, i64>,
    pub include_recent: bool,
    pub recent_limit: Option<i32>,
    /// 增量过滤边界（毫秒）：只返回 effective_updated_at 晚于该时刻的会话；0=全量。
    pub updated_after_ms: i64,
    /// 返回会话数上限：0=服务默认；>0 受硬上限钳制（编排层快照分页用高值覆盖大账号）。
    pub max_conversations: i32,
}

/// 单会话详情（读模型）
#[derive(Debug, Clone)]
pub struct GetConversationDetailQuery {
    pub conversation_id: String,
}

/// 某用户在 `since` 之后有新未读消息的会话（服务身份按用户读，见
/// [`crate::domain::RecentUnreadConversation`]）。
#[derive(Debug, Clone)]
pub struct ListRecentUnreadConversationsQuery {
    /// 读谁的会话。
    pub user_id: String,
    /// 只要最后一条消息晚于该时刻的会话，Unix epoch 毫秒。
    pub since_ms: i64,
    /// 0 取上限；上限 `MAX_RECENT_UNREAD_CONVERSATIONS`。
    pub limit: i32,
}

/// [`ListRecentUnreadConversationsQuery::limit`] 的上限。这个读是给「设备刚转入推送通道」补
/// 提示用的，一次补几个会话就到头了；上限同时封住单次查询要算未读的会话数。
pub const MAX_RECENT_UNREAD_CONVERSATIONS: usize = 20;

/// 会话引导的结果：摘要、按需的最近消息、游标、本人在线设备与会话策略。
pub struct ConversationBootstrapOutput {
    pub summaries: Vec<crate::domain::ConversationSummary>,
    pub recent_messages: Vec<flare_im_core_protocol_grpc_types::common::Message>,
    pub cursor_map: std::collections::HashMap<String, i64>,
    pub devices: Vec<crate::domain::DevicePresence>,
    pub policy: crate::domain::ConversationPolicy,
}
