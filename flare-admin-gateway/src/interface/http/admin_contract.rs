use axum::http::HeaderMap;
use flare_im_server_runtime::auth::stated_reason;

pub const AUDIT_REASON_HEADER: &str = "x-audit-reason";
pub const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";
/// `x-audit-reason` 的长度上限（字节，按解码后的 UTF-8 计）。
pub const MAX_AUDIT_REASON_BYTES: usize = stated_reason::MAX_STATED_REASON_BYTES;
/// `x-audit-reason` 原始头值的长度上限（字节）：百分号编码后一个字节至多占三个字符。
pub const MAX_AUDIT_REASON_HEADER_BYTES: usize = 3 * MAX_AUDIT_REASON_BYTES;
/// `x-request-id` 与 `idempotency-key` 的长度上限（字节，按原始头值计）。
pub const MAX_CORRELATION_ID_BYTES: usize = 128;

/// `x-audit-reason` 不合规的两种情形，各对应一个 400 原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditReasonError {
    /// 重复的头、非可见 ASCII 的原始值、坏的百分号编码（`%` 后不是两位十六进制）、解码后
    /// 不是 UTF-8，或去掉首尾空白后含控制字符、格式字符（bidi 嵌入/覆盖/隔离符、零宽字符等）
    /// 或行/段分隔符：`ADMIN_AUDIT_REASON_INVALID`。
    Invalid,
    /// 原始值超过 [`MAX_AUDIT_REASON_HEADER_BYTES`]，或解码后超过 [`MAX_AUDIT_REASON_BYTES`]：
    /// `ADMIN_AUDIT_HEADER_TOO_LONG`。
    TooLong,
}

/// 操作员的审计原因。线上格式是百分号编码的 UTF-8（控制台用 `encodeURIComponent` 编码，
/// 头值因此是可见 ASCII，中文等非 ASCII 原因也能经浏览器与业务网关原样到达）；不含 `%`
/// 的纯 ASCII 原因解码后不变。规则与业务网关 admin 分区一致：恰好一个头，原始值至多
/// [`MAX_AUDIT_REASON_HEADER_BYTES`] 字节，解码后是合法 UTF-8 且至多 [`MAX_AUDIT_REASON_BYTES`]
/// 字节，并按 `flare_im_server_runtime::auth::stated_reason` 校验：去掉首尾空白后含控制、格式或分隔
/// 字符即拒（不替换）；没有可见字符与没带一样，返回 `None`；否则返回去掉首尾空白的解码值，
/// 审计日志与下游（Online 的踢线原因）用的都是它。
pub fn audit_reason(headers: &HeaderMap) -> Result<Option<String>, AuditReasonError> {
    let mut values = headers.get_all(AUDIT_REASON_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(AuditReasonError::Invalid);
    }
    if value.len() > MAX_AUDIT_REASON_HEADER_BYTES {
        return Err(AuditReasonError::TooLong);
    }
    let raw = value.to_str().map_err(|_| AuditReasonError::Invalid)?;
    let decoded = percent_decode(raw).ok_or(AuditReasonError::Invalid)?;
    let decoded = String::from_utf8(decoded).map_err(|_| AuditReasonError::Invalid)?;
    if decoded.len() > MAX_AUDIT_REASON_BYTES {
        return Err(AuditReasonError::TooLong);
    }
    match stated_reason::stated_reason(&decoded) {
        Ok(reason) => Ok(Some(reason.to_owned())),
        Err(stated_reason::StatedReasonError::Missing) => Ok(None),
        Err(stated_reason::StatedReasonError::Invalid) => Err(AuditReasonError::Invalid),
    }
}

/// 百分号解码：`%XX`（十六进制，大小写均可）还原为一个字节，其余字符原样保留（`+` 不是
/// 空格，与 `encodeURIComponent` 对应）；`%` 后不足两位十六进制时为 `None`。
fn percent_decode(raw: &str) -> Option<Vec<u8>> {
    let bytes = raw.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = bytes.get(index + 1..index + 3)?;
            let hex = std::str::from_utf8(hex).ok()?;
            if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            decoded.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    Some(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn reason_of(values: &[&[u8]]) -> Result<Option<String>, AuditReasonError> {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(AUDIT_REASON_HEADER, HeaderValue::from_bytes(value).unwrap());
        }
        audit_reason(&headers)
    }

    #[test]
    fn the_audit_reason_is_percent_encoded_utf8() {
        assert_eq!(reason_of(&[]), Ok(None));
        // encodeURIComponent("清理违规 spam") and plain ASCII, which passes unchanged.
        assert_eq!(
            reason_of(&[b"%E6%B8%85%E7%90%86%E8%BF%9D%E8%A7%84%20spam"]),
            Ok(Some("清理违规 spam".to_owned()))
        );
        assert_eq!(
            reason_of(&[b"incident-42 containment"]),
            Ok(Some("incident-42 containment".to_owned()))
        );
        // Lower-case hex, `+` kept as `+`, surrounding blanks trimmed.
        assert_eq!(
            reason_of(&[b"%20caf%c3%a9+1%20"]),
            Ok(Some("café+1".to_owned()))
        );
        // Blank once decoded is the same as no reason.
        assert_eq!(reason_of(&[b"%20%09%20"]), Ok(None));
    }

    #[test]
    fn malformed_repeated_and_over_long_reasons_are_refused() {
        for malformed in [
            &b"%ZZ"[..],
            b"50%",
            b"%4",
            b"%E6%B8",
            b"%FF%FE",
            b"caf\xc3\xa9",
        ] {
            assert_eq!(
                reason_of(&[malformed]),
                Err(AuditReasonError::Invalid),
                "{malformed:?}"
            );
        }
        assert_eq!(
            reason_of(&[b"first", b"second"]),
            Err(AuditReasonError::Invalid)
        );

        // 512 decoded bytes pass, 513 do not, both within the 1536-byte raw bound.
        let at_limit = "%E4%B8%AD".repeat(170) + "ab";
        assert!(at_limit.len() <= MAX_AUDIT_REASON_HEADER_BYTES);
        assert_eq!(
            reason_of(&[at_limit.as_bytes()]).unwrap().unwrap().len(),
            512
        );
        let over = "%E4%B8%AD".repeat(170) + "abc";
        assert!(over.len() <= MAX_AUDIT_REASON_HEADER_BYTES);
        assert_eq!(
            reason_of(&[over.as_bytes()]),
            Err(AuditReasonError::TooLong)
        );
        // A raw value over 1536 bytes is refused before it is decoded.
        let raw_over = "%41".repeat(MAX_AUDIT_REASON_HEADER_BYTES / 3) + "A";
        assert_eq!(
            reason_of(&[raw_over.as_bytes()]),
            Err(AuditReasonError::TooLong)
        );
    }

    /// 控制、格式（bidi 覆盖/隔离符、零宽字符）与分隔字符一律拒绝，不替换；只有不可见字符的
    /// 原因与没带一样。
    #[test]
    fn hidden_characters_refuse_the_reason_and_an_invisible_one_is_none() {
        for hidden in [
            &b"kick%0Auser"[..],
            b"refund%20%E2%80%AE001",
            b"a%E2%80%8Bb",
            b"a%E2%81%A6b",
            b"a%E2%80%A8b",
            b"%E2%80%8B",
        ] {
            assert_eq!(
                reason_of(&[hidden]),
                Err(AuditReasonError::Invalid),
                "{hidden:?}"
            );
        }
        for invisible in [&b"%E3%85%A4"[..], b"%CC%81", b"%EF%B8%8F%20"] {
            assert_eq!(reason_of(&[invisible]), Ok(None), "{invisible:?}");
        }
    }
}
