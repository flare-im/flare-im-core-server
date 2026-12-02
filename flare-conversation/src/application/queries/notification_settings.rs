//! 通知设置查询：批量用户级设置、全部消息通知订阅者。

/// 一批用户的用户级通知设置（服务身份按用户读）。用户数上限是
/// [`MAX_NOTIFICATION_SETTINGS_BATCH`](crate::domain::aggregate::notification_settings::MAX_NOTIFICATION_SETTINGS_BATCH)。
#[derive(Debug, Clone)]
pub struct BatchGetUserNotificationSettingsQuery {
    pub user_ids: Vec<String>,
}

/// 会话里开启了「全部消息通知」的成员（服务身份读），按 user_id 升序分页。
#[derive(Debug, Clone)]
pub struct ListNotificationSubscribersQuery {
    pub conversation_id: String,
    /// 空为第一页；否则是上一页回的令牌。
    pub page_token: String,
    /// 0 或超过上限时取上限。
    pub page_size: i32,
}
