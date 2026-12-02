//! 已认证连接的来源（值对象）：连接管理器确认令牌认证完成后才写进连接上下文，从不由客户端元数据解出。

/// Provenance recorded only after the connection manager reports a completed
/// token-authenticated connection. It is never decoded from client metadata.
pub(crate) struct AuthenticatedConnectionOrigin {
    connection_id: String,
    user_id: String,
    tenant_id: String,
    identity_session_id: Option<String>,
}

impl AuthenticatedConnectionOrigin {
    pub(crate) fn new(connection_id: String, user_id: String, tenant_id: String) -> Self {
        Self {
            connection_id,
            user_id,
            tenant_id,
            identity_session_id: None,
        }
    }

    pub(crate) fn with_identity_session_id(mut self, sid: Option<String>) -> Self {
        self.identity_session_id = sid;
        self
    }
    pub(crate) fn identity_session_id(&self) -> Option<&str> {
        self.identity_session_id.as_deref()
    }

    pub(crate) fn connection_id(&self) -> &str {
        &self.connection_id
    }

    pub(crate) fn user_id(&self) -> &str {
        &self.user_id
    }

    pub(crate) fn tenant_id(&self) -> &str {
        &self.tenant_id
    }
}
