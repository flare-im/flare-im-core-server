//! 请求给出的投递目标怎样变成要存的 [`HookTransportConfig`]：新建时不能把读回掩码当取值；更新时
//! 只写不读的取值（Webhook 自定义头、gRPC metadata、签名密钥）为空或为掩码即沿用已存的值，但只在
//! 投递目标不变时。

use std::collections::HashMap;
use std::str::FromStr;

use crate::domain::aggregate::{HookTransportConfig, LoadBalanceStrategy};

/// Webhook 的 `update` 请求里 `transport.metadata` 的这个键为 `"true"` 时清除已存的签名密钥、
/// 回到不签名（`transport.secret` 须为空）。读回从不带这个键，照读回的配置写回不会清掉密钥。
pub const WEBHOOK_CLEAR_SECRET_KEY: &str = "clear_signing_secret";

/// 读回中 Webhook 自定义头与 gRPC metadata 的取值一律是这个固定掩码（只给键名，与
/// `HookTransportConfig` 的 `Debug` 脱敏口径一致）。`update` 时值为空或等于它表示沿用已存的值。
pub const READ_BACK_VALUE_MASK: &str = "<redacted>";

/// update 时投递目标变了而请求没有重新给出只写不读的取值：错误以此开头（`INVALID_ARGUMENT`）。
pub const TARGET_CHANGED: &str = "delivery target changed";

const CLEAR_WITH_NEW_SECRET: &str = "transport.secret must be empty when metadata clear_signing_secret is \"true\": send a new secret to rotate it, or clear it, not both";

/// 调用方给出的投递目标，空串即未设。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HookTransportRequest {
    pub kind: String,
    pub service_name: String,
    pub endpoint: String,
    pub registry_type: String,
    pub namespace: String,
    pub load_balance: String,
    pub secret: String,
    pub headers: HashMap<String, String>,
    pub timeout_ms: i32,
    pub metadata: HashMap<String, String>,
}

fn set(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_string())
}

impl HookTransportRequest {
    /// Webhook 请求要不要清除签名密钥：`metadata["clear_signing_secret"]` 为 `"true"` 才清，缺省或
    /// `"false"` 不清，其他取值报错（错误里只有键名）。
    pub(super) fn clear_signing_secret_requested(&self) -> Result<bool, String> {
        match self
            .metadata
            .get(WEBHOOK_CLEAR_SECRET_KEY)
            .map(String::as_str)
        {
            None | Some("false") => Ok(false),
            Some("true") => Ok(true),
            Some(_) => Err(format!(
                "metadata {WEBHOOK_CLEAR_SECRET_KEY} must be \"true\" or \"false\""
            )),
        }
    }

    /// gRPC 目标（不带 metadata）：`service_name` 优先于直接地址。
    fn grpc(&self) -> HookTransportConfig {
        HookTransportConfig::Grpc {
            endpoint: self.service_name.is_empty().then(|| self.endpoint.clone()),
            service_name: set(&self.service_name),
            registry_type: set(&self.registry_type),
            namespace: set(&self.namespace),
            load_balance: if self.load_balance.is_empty() {
                None
            } else {
                LoadBalanceStrategy::from_str(&self.load_balance).ok()
            },
            metadata: HashMap::new(),
        }
    }
}

impl HookTransportConfig {
    /// 新建：没有已存的值可沿用，读回掩码不算取值。
    pub fn from_request(request: &HookTransportRequest) -> Result<Self, String> {
        match request.kind.as_str() {
            "grpc" => {
                let mut transport = request.grpc();
                if let Self::Grpc { metadata, .. } = &mut transport {
                    *metadata = reject_read_back_mask("metadata", &request.metadata)?;
                }
                Ok(transport)
            }
            "webhook" => {
                if request.clear_signing_secret_requested()? && !request.secret.is_empty() {
                    return Err(CLEAR_WITH_NEW_SECRET.to_string());
                }
                Ok(Self::Webhook {
                    endpoint: request.endpoint.clone(),
                    secret: set(&request.secret),
                    headers: reject_read_back_mask("header", &request.headers)?,
                })
            }
            other => Err(format!("Unsupported transport type: {other}")),
        }
    }

    /// `update` 要写入的传输配置：由请求与已存的配置（`self`）得出。
    ///
    /// 只写不读的取值在请求里为空或为掩码时，投递目标不变才沿用库里的值；目标变了（含换传输
    /// 类型）就必须重新给出，签名密钥也可以显式 `clear_signing_secret`，否则报错（以
    /// [`TARGET_CHANGED`] 开头，只带键名）。
    pub fn apply_patch(&self, request: &HookTransportRequest) -> Result<Self, String> {
        let mut updated = match request.kind.as_str() {
            "grpc" => request.grpc(),
            "webhook" => Self::Webhook {
                endpoint: request.endpoint.clone(),
                secret: None,
                headers: HashMap::new(),
            },
            other => return Err(format!("Unsupported transport type: {other}")),
        };
        let same_target = updated.delivery_target() == self.delivery_target();

        match &mut updated {
            Self::Grpc { metadata, .. } => {
                // 读回只给键名与掩码：值为空或等于掩码的键沿用已存的值（目标不变时）。
                *metadata = keep_stored_values(
                    "metadata",
                    &request.metadata,
                    if same_target {
                        Keep::Stored(self.grpc_metadata())
                    } else {
                        Keep::Nothing
                    },
                )?;
            }
            Self::Webhook {
                secret, headers, ..
            } => {
                *headers = keep_stored_values(
                    "header",
                    &request.headers,
                    if same_target {
                        Keep::Stored(self.webhook_headers())
                    } else {
                        Keep::Nothing
                    },
                )?;
                // 签名密钥只写不读（读回为空），空串表示沿用已存的密钥：照读回的配置原样写回不会
                // 把签名关掉。换密钥就传新的非空值；回到不签名要显式
                // `metadata["clear_signing_secret"] = "true"`（读回从不带这个键）。端点变了时空串
                // 不沿用：重新给出密钥或显式清除。
                *secret = match (
                    request.secret.is_empty(),
                    request.clear_signing_secret_requested()?,
                ) {
                    (false, false) => Some(request.secret.clone()),
                    (true, true) => None,
                    (true, false) => match self.webhook_secret() {
                        Some(_) if !same_target => {
                            return Err(format!(
                                "{TARGET_CHANGED}: send the signing secret again, or set metadata {WEBHOOK_CLEAR_SECRET_KEY}=\"true\" to deliver unsigned (an empty secret keeps the stored one only while the endpoint stays the same)"
                            ));
                        }
                        kept => kept,
                    },
                    (false, true) => return Err(CLEAR_WITH_NEW_SECRET.to_string()),
                };
            }
        }
        Ok(updated)
    }

    /// Webhook 的签名密钥是否已设置（读回只说明这一点）。
    pub fn secret_configured(&self) -> bool {
        self.webhook_secret().is_some()
    }

    /// 已存配置是 Webhook 时它的签名密钥（更新时请求留空即沿用）。
    pub(super) fn webhook_secret(&self) -> Option<String> {
        match self {
            Self::Webhook { secret, .. } => secret.clone().filter(|secret| !secret.is_empty()),
            Self::Grpc { .. } => None,
        }
    }

    fn webhook_headers(&self) -> Option<&HashMap<String, String>> {
        match self {
            Self::Webhook { headers, .. } => Some(headers),
            Self::Grpc { .. } => None,
        }
    }

    fn grpc_metadata(&self) -> Option<&HashMap<String, String>> {
        match self {
            Self::Grpc { metadata, .. } => Some(metadata),
            Self::Webhook { .. } => None,
        }
    }

    /// 一条 Hook 的投递目标：Webhook 的 URL，gRPC 的地址、服务名、注册中心与命名空间。
    /// 负载均衡、超时等不改变发往哪里，不算在内；空串与未设视为相同。
    fn delivery_target(&self) -> DeliveryTarget<'_> {
        fn set(value: &Option<String>) -> Option<&str> {
            value.as_deref().filter(|value| !value.is_empty())
        }
        match self {
            Self::Grpc {
                endpoint,
                service_name,
                registry_type,
                namespace,
                ..
            } => DeliveryTarget::Grpc {
                endpoint: set(endpoint),
                service_name: set(service_name),
                registry_type: set(registry_type),
                namespace: set(namespace),
            },
            Self::Webhook { endpoint, .. } => DeliveryTarget::Webhook(endpoint),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum DeliveryTarget<'a> {
    Grpc {
        endpoint: Option<&'a str>,
        service_name: Option<&'a str>,
        registry_type: Option<&'a str>,
        namespace: Option<&'a str>,
    },
    Webhook(&'a str),
}

/// 请求里为空或等于掩码的取值能沿用什么。
#[derive(Clone, Copy)]
pub(super) enum Keep<'a> {
    /// 投递目标没变：沿用库里同名键的值（没有就报错）。
    Stored(Option<&'a HashMap<String, String>>),
    /// 投递目标变了：什么都不沿用，空值或掩码报错。否则有更新权限的人只要把端点改成自己的，
    /// 库里隐藏的 `Authorization`、`x-api-key` 或签名密钥就会随下一次投递发过去。
    Nothing,
}

/// `stored` 里与 `key` 同名的值；HTTP 头与 gRPC metadata 的键不区分大小写，先找完全相同的。
fn stored_value<'a>(stored: Option<&'a HashMap<String, String>>, key: &str) -> Option<&'a String> {
    let stored = stored?;
    stored.get(key).or_else(|| {
        stored
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(key))
            .map(|(_, value)| value)
    })
}

/// `update`：请求里的头或 metadata 整组替换已存的，但值为空或等于读回掩码的键沿用已存的值
/// （照读回的配置写回不改任何取值）；这样的键没有已存的值、或投递目标变了（[`Keep::Nothing`]）
/// 时报错。请求里没有的键被删除。错误只带键名，不带任何取值。
pub(super) fn keep_stored_values(
    what: &str,
    requested: &HashMap<String, String>,
    keep: Keep<'_>,
) -> Result<HashMap<String, String>, String> {
    requested
        .iter()
        .map(|(key, value)| {
            if !value.is_empty() && value != READ_BACK_VALUE_MASK {
                return Ok((key.clone(), value.clone()));
            }
            let stored = match keep {
                Keep::Stored(stored) => stored,
                Keep::Nothing => {
                    return Err(format!(
                        "{TARGET_CHANGED}: {what} '{key}' must be sent with its value (an empty value or {READ_BACK_VALUE_MASK} keeps the stored one only while the delivery target stays the same)"
                    ));
                }
            };
            stored_value(stored, key)
                .map(|kept| (key.clone(), kept.clone()))
                .ok_or_else(|| {
                    format!(
                        "{what} '{key}' has no stored value to keep: send its value (an empty value or {READ_BACK_VALUE_MASK} keeps the stored one)"
                    )
                })
        })
        .collect()
}

/// `create`：没有已存的值可沿用，值为读回掩码的头或 metadata（多半是照读回的配置新建）报错，
/// 不把掩码当成取值存下。
fn reject_read_back_mask(
    what: &str,
    requested: &HashMap<String, String>,
) -> Result<HashMap<String, String>, String> {
    if let Some(key) = requested
        .iter()
        .find_map(|(key, value)| (value == READ_BACK_VALUE_MASK).then_some(key))
    {
        return Err(format!(
            "{what} '{key}' carries the read-back mask {READ_BACK_VALUE_MASK}: send its value"
        ));
    }
    Ok(requested.clone())
}
