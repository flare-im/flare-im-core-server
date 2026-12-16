//! 设备推送绑定：登记、查看、吊销请求的校验与规范化，登记库结果映射回 Status。

use flare_im_core_contracts::domain::push_binding::{
    APNS_ENVIRONMENT_PRODUCTION, APNS_ENVIRONMENT_SANDBOX, PUSH_BINDING_CAPABILITIES,
};
use flare_im_core_protocol_grpc::push::revoke_device_bindings_request::Scope;
use flare_im_core_protocol_grpc::push::{
    DevicePushProvider, InspectDevicePushBindingRequest, RegisterDevicePushTokenRequest,
    RevokeDeviceBindingsRequest,
};
use tonic::Status;

use super::require_non_empty;
use crate::application::commands::{
    InspectDeviceBinding, RegisterDeviceBinding, RevokeDeviceBindings,
};
use crate::domain::aggregate::device_binding::{
    BindingAttributes, BindingError, DeviceRegistration, RevocationScope,
};

/// 登记命令。调用方已校验请求里的用户就是已验证的用户；`app_id` 与身份会话 ID 取自已验证上下文。
pub(in crate::interface::grpc) fn register_command(
    app_id: String,
    identity_session_id: String,
    req: RegisterDevicePushTokenRequest,
) -> Result<RegisterDeviceBinding, Status> {
    let provider = provider_string(req.provider)?;
    require_non_empty(&req.device_id, "device_id")?;
    require_non_empty(&req.platform, "platform")?;
    require_non_empty(&req.token, "token")?;
    validate_device_registration(&provider, &req.device_id, &req.platform, &req.token)?;
    let attributes = binding_attributes(&provider, &req)?;
    Ok(RegisterDeviceBinding {
        app_id,
        registration: DeviceRegistration {
            user_id: req.user_id,
            device_id: req.device_id,
            platform: req.platform,
            provider,
            token: req.token,
            binding_id: req.binding_id,
            attributes,
            identity_session_id,
        },
        expected_version: req.expected_version,
        expires_at_ms: req.expires_at_ms,
    })
}

pub(in crate::interface::grpc) fn inspect_command(
    app_id: String,
    req: InspectDevicePushBindingRequest,
) -> Result<InspectDeviceBinding, Status> {
    let provider = provider_string(req.provider)?;
    require_non_empty(&req.device_id, "device_id")?;
    Ok(InspectDeviceBinding {
        app_id,
        user_id: req.user_id,
        provider,
        device_id: req.device_id.trim().to_string(),
        binding_id: req.binding_id,
    })
}

/// 吊销命令。`signed_app` 是调用方已验证上下文里的应用。
pub(in crate::interface::grpc) fn revoke_bindings_command(
    req: RevokeDeviceBindingsRequest,
    signed_app: &str,
) -> Result<RevokeDeviceBindings, Status> {
    validate_binding_revocation(&req, signed_app)?;
    // 登记时用户与设备 ID 去掉了首尾空白，这里用同样的写法去比。
    let user = |user_id: &str| user_id.trim().to_string();
    let scope = match req.scope {
        Some(Scope::Device(device)) => RevocationScope::Device {
            user_id: user(&device.user_id),
            device_id: device.device_id.trim().to_string(),
        },
        Some(Scope::User(target)) => RevocationScope::User {
            user_id: user(&target.user_id),
        },
        Some(Scope::App(_)) => RevocationScope::App,
        // 校验已确认都是 UUID；换成登记时记下的规范写法再比。
        Some(Scope::IdentitySessions(target)) => RevocationScope::IdentitySessions {
            user_id: user(&target.user_id),
            session_ids: target
                .session_ids
                .iter()
                .filter_map(|sid| uuid::Uuid::parse_str(sid).ok())
                .map(|sid| sid.to_string())
                .collect(),
        },
        None => return Err(Status::invalid_argument("revocation scope is required")),
    };
    Ok(RevokeDeviceBindings {
        app_id: req.app_id,
        scope,
        registered_before: req.registered_before,
        reason: req.reason,
    })
}

pub(in crate::interface::grpc) fn binding_status(error: BindingError) -> Status {
    match error {
        BindingError::Conflict | BindingError::Revoked => {
            Status::failed_precondition("push binding version conflict or revoked")
        }
        BindingError::Invalid => Status::invalid_argument("push binding command rejected"),
        BindingError::Limit => Status::resource_exhausted("device registration limit"),
        BindingError::Unavailable => Status::unavailable("device registry unavailable"),
    }
}

/// 服务端吊销绑定的原因，只用于诊断。四种情形各一个：被踢下线、身份会话被吊销、
/// 被应用踢出、被另一台设备顶替。
pub(in crate::interface::grpc) const BINDING_REVOCATION_REASONS: [&str; 4] = [
    "kicked",
    "identity_revoked",
    "app_kicked",
    "device_replaced",
];

/// 一次身份会话吊销最多点名的会话数，与身份吊销请求一致。
const MAX_REVOKED_IDENTITY_SESSIONS: usize = 100;

/// 吊销请求体校验。`signed_app` 是调用方已验证上下文里的应用：请求必须属于它，
/// 一个应用的工作负载身份不能吊销另一个应用的绑定。
pub(in crate::interface::grpc) fn validate_binding_revocation(
    req: &RevokeDeviceBindingsRequest,
    signed_app: &str,
) -> Result<(), Status> {
    if req.app_id != signed_app {
        return Err(Status::permission_denied("binding revocation app mismatch"));
    }
    match &req.scope {
        Some(Scope::Device(device)) => {
            require_non_empty(&device.user_id, "user_id")?;
            require_non_empty(&device.device_id, "device_id")?;
        }
        Some(Scope::User(user)) => require_non_empty(&user.user_id, "user_id")?,
        Some(Scope::App(_)) => {}
        Some(Scope::IdentitySessions(sessions)) => {
            require_non_empty(&sessions.user_id, "user_id")?;
            // 与身份吊销请求同一个上限；空表会退化成「按登记时间吊销全部」，那是 user 范围的事。
            if sessions.session_ids.is_empty()
                || sessions.session_ids.len() > MAX_REVOKED_IDENTITY_SESSIONS
                || sessions
                    .session_ids
                    .iter()
                    .any(|sid| uuid::Uuid::parse_str(sid).is_err())
            {
                return Err(Status::invalid_argument(
                    "session_ids must be 1 to 100 identity session UUIDs",
                ));
            }
        }
        None => return Err(Status::invalid_argument("revocation scope is required")),
    }
    // 没有时间上界的吊销会把设备重新登录后登记的新绑定一起清掉。
    if req.registered_before <= 0 {
        return Err(Status::invalid_argument("registered_before is required"));
    }
    if !BINDING_REVOCATION_REASONS.contains(&req.reason.as_str()) {
        return Err(Status::invalid_argument(
            "unknown binding revocation reason",
        ));
    }
    Ok(())
}

pub(in crate::interface::grpc) fn validate_device_registration(
    provider: &str,
    device: &str,
    platform: &str,
    token: &str,
) -> Result<(), Status> {
    if device.len() > 128
        || platform.len() > 32
        || token.len() > 4096
        || [device, platform, token].iter().any(|s| {
            s.trim().is_empty()
                || s.bytes()
                    .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        })
        || (provider == "apns"
            && (token.len() > 512 || !token.bytes().all(|b| b.is_ascii_hexdigit())))
    {
        return Err(Status::invalid_argument("device push registration invalid"));
    }
    Ok(())
}

/// 应用标识的上限：iOS bundle id 与 Android applicationId 都远短于它。
const MAX_APP_BUNDLE_LEN: usize = 255;
/// BCP 47 标签实际用到的长度（语言-文字-地区）远小于它。
const MAX_LOCALE_LEN: usize = 35;
/// IANA 时区名最长的也不到 40 字节。
const MAX_TIME_ZONE_LEN: usize = 64;
const MAX_APP_VERSION_LEN: usize = 64;

/// 绑定属性的校验。三个通道都离不开应用标识：APNs 拿它当 topic，FCM 拿它区分同一项目下的
/// 多个应用，个推的厂商通知点开时要打开这个包里的页面。缺了它就投不出去，所以登记时就拒收。
/// 环境由直连 APNs 与经 JPush 转发 APNs 的 Apple 设备登记。
pub(in crate::interface::grpc) fn binding_attributes(
    provider: &str,
    req: &RegisterDevicePushTokenRequest,
) -> Result<BindingAttributes, Status> {
    let app_bundle = req.app_bundle.trim();
    if app_bundle.is_empty() {
        return Err(Status::invalid_argument("app_bundle is required"));
    }
    if app_bundle.len() > MAX_APP_BUNDLE_LEN
        || !app_bundle
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        return Err(Status::invalid_argument("app_bundle invalid"));
    }
    let environment = req.environment.trim();
    match (provider, environment) {
        (_, "") | ("apns", APNS_ENVIRONMENT_SANDBOX | APNS_ENVIRONMENT_PRODUCTION) => {}
        ("jpush", APNS_ENVIRONMENT_SANDBOX | APNS_ENVIRONMENT_PRODUCTION)
            if flare_im_core_protocol::client_platform::normalize_device_platform(
                &req.platform,
            ) == Some("ios") => {}
        _ => {
            return Err(Status::invalid_argument(
                "environment must be sandbox or production on an APNs delivery path",
            ));
        }
    }
    let text = |value: &str, max_len: usize, name: &str| {
        let value = value.trim();
        if value.len() <= max_len && value.bytes().all(|b| b.is_ascii_graphic()) {
            Ok(value.to_string())
        } else {
            Err(Status::invalid_argument(format!("{name} invalid")))
        }
    };
    let locale = text(&req.locale, MAX_LOCALE_LEN, "locale")?;
    let time_zone = text(&req.time_zone, MAX_TIME_ZONE_LEN, "time_zone")?;
    let app_version = text(&req.app_version, MAX_APP_VERSION_LEN, "app_version")?;
    let mut capabilities = Vec::with_capacity(req.capabilities.len());
    for capability in &req.capabilities {
        let capability = capability.trim();
        if !PUSH_BINDING_CAPABILITIES.contains(&capability)
            || capabilities
                .iter()
                .any(|known: &String| known == capability)
        {
            return Err(Status::invalid_argument(
                "capabilities must be unique dataMessages or serviceExtension",
            ));
        }
        capabilities.push(capability.to_string());
    }
    capabilities.sort();
    Ok(BindingAttributes {
        app_bundle: app_bundle.to_string(),
        environment: environment.to_string(),
        locale,
        time_zone,
        app_version,
        capabilities,
    })
}

pub(in crate::interface::grpc) fn provider_string(provider: i32) -> Result<String, Status> {
    match DevicePushProvider::try_from(provider) {
        Ok(DevicePushProvider::Getui) => Ok("getui".to_string()),
        Ok(DevicePushProvider::Jpush) => Ok("jpush".to_string()),
        Ok(DevicePushProvider::Fcm) => Ok("fcm".to_string()),
        Ok(DevicePushProvider::Apns) => Ok("apns".to_string()),
        Ok(DevicePushProvider::Unspecified) | Err(_) => Err(Status::invalid_argument(
            "valid device push provider is required",
        )),
    }
}

#[cfg(test)]
mod tests;
