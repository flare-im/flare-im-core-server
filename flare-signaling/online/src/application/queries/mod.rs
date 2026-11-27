//! 查询结构体定义（Query DTO）

/// 查询在线状态查询
#[derive(Debug, Clone)]
pub struct GetOnlineStatusQuery {
    pub user_ids: Vec<String>,
}
