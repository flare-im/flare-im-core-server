/// 会话生成模式：同步 gRPC 创建 vs 事件异步创建
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SessionCreationMode {
    /// 同步调用 Conversation 服务 ensure_conversation（默认，强一致）
    #[default]
    Sync,
    /// 发布 conversation.ensure 事件，由 Conversation 服务消费并幂等创建（低延迟，最终一致）
    Async,
}

impl SessionCreationMode {
    pub fn from_config_value(s: &str) -> Self {
        if s.eq_ignore_ascii_case("async") {
            Self::Async
        } else {
            Self::Sync
        }
    }
}
