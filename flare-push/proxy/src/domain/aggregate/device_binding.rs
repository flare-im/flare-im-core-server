//! 设备推送绑定：一次登记的规范化与登记库的结果。

use flare_im_core_contracts::DevicePushToken;

/// 登记库拒绝或失败的原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindingError {
    Conflict,
    Revoked,
    Invalid,
    Limit,
    Unavailable,
}

impl std::fmt::Display for BindingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Conflict => "binding version conflict",
            Self::Revoked => "binding revoked",
            Self::Invalid => "binding command expired or invalid",
            Self::Limit => "device registration limit",
            Self::Unavailable => "device registry unavailable",
        })
    }
}

impl std::error::Error for BindingError {}

/// 一个设备槽位当前的绑定。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindingView {
    pub version: String,
    pub current_binding_id: String,
    pub state: String,
}

/// 校验过的绑定属性（入口已规范化）。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BindingAttributes {
    pub app_bundle: String,
    pub environment: String,
    pub locale: String,
    pub time_zone: String,
    pub app_version: String,
    /// 已排序：同一组能力换个顺序还是同一次登记，重放摘要不能因此变化。
    pub capabilities: Vec<String>,
}

/// 一台设备的一次登记。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DeviceRegistration {
    pub user_id: String,
    pub device_id: String,
    pub platform: String,
    pub provider: String,
    pub token: String,
    pub binding_id: String,
    pub attributes: BindingAttributes,
    /// 已验证用户上下文里的身份会话 ID；空表示登记时没有身份会话。
    pub identity_session_id: String,
}

/// 服务端吊销的范围。用户与设备已去掉首尾空白，与登记时的写法一致。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevocationScope {
    /// 一个用户的一台设备。
    Device { user_id: String, device_id: String },
    /// 一个用户的全部设备。
    User { user_id: String },
    /// 本应用的全部绑定。
    App,
    /// 一个用户在这些身份会话下登记的绑定；没有身份会话 ID 的按登记时间算。
    IdentitySessions {
        user_id: String,
        session_ids: Vec<String>,
    },
}

impl DeviceRegistration {
    /// 写进登记库的记录。归属校验按去掉首尾空白后的用户比较，登记也必须存同一个值：
    /// 带空白存进去的绑定，路由、投递和吊销按规范化的用户都查不到。
    pub fn into_push_token(self, app_id: String) -> DevicePushToken {
        let attributes = self.attributes;
        DevicePushToken {
            app_id,
            user_id: self.user_id.trim().to_string(),
            device_id: self.device_id.trim().to_string(),
            platform: self.platform.trim().to_string(),
            provider: self.provider,
            token: self.token.trim().to_string(),
            registration_id: self.binding_id,
            registered_at_ms: 0, // Redis records its own time; replay digest remains immutable.
            app_bundle: attributes.app_bundle,
            environment: attributes.environment,
            locale: attributes.locale,
            time_zone: attributes.time_zone,
            app_version: attributes.app_version,
            capabilities: attributes.capabilities,
            // 活跃时间由 Redis 在核对时写；登记请求里固定为 0，重放摘要才不变。
            last_seen_ms: 0,
            identity_session_id: self.identity_session_id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_registration_is_stored_with_trimmed_identity() {
        let token = DeviceRegistration {
            user_id: " alice ".into(),
            device_id: " d-1 ".into(),
            platform: " ios ".into(),
            provider: "apns".into(),
            token: " abcd ".into(),
            binding_id: "b".into(),
            attributes: BindingAttributes::default(),
            identity_session_id: "sid-1".into(),
        }
        .into_push_token("app-1".into());
        assert_eq!(
            (
                token.user_id.as_str(),
                token.device_id.as_str(),
                token.platform.as_str(),
                token.token.as_str()
            ),
            ("alice", "d-1", "ios", "abcd")
        );
        assert_eq!(token.app_id, "app-1");
        assert_eq!((token.registered_at_ms, token.last_seen_ms), (0, 0));
        assert_eq!(token.identity_session_id, "sid-1");
    }
}
