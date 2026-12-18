//! 媒资的无 IO 规则：应用与属主身份判定。

pub mod image_variant;

use chrono::{DateTime, Duration, Utc};
use flare_im_server_runtime::context::{ActorType, Context};
use flare_im_server_runtime::error::{ErrorCode, Result};

/// Longest stretch over which signing one object again yields the same download URL.
const SIGNING_BUCKET_SECS: i64 = 30 * 60;

/// When a download URL valid `ttl_secs` is signed: `now` floored to a bucket of at most
/// [`SIGNING_BUCKET_SECS`] and half the validity. Within a bucket one object signs to one URL, so
/// URL-keyed caches (browsers, image loaders) hit; at least half the validity remains, and the URL
/// never outlives `now + ttl_secs`.
pub(crate) fn signing_start(now: DateTime<Utc>, ttl_secs: i64) -> DateTime<Utc> {
    let bucket = (ttl_secs / 2).clamp(1, SIGNING_BUCKET_SECS);
    let secs = now.timestamp();
    DateTime::from_timestamp(secs - secs.rem_euclid(bucket), 0).unwrap_or(now)
}

/// When a download URL signed for `ttl_secs` stops working. From a `now` read before signing it
/// never overstates: signing later can only land in a later bucket.
pub(crate) fn signed_url_expiry(now: DateTime<Utc>, ttl_secs: i64) -> DateTime<Utc> {
    signing_start(now, ttl_secs) + Duration::seconds(ttl_secs)
}

pub(crate) fn staff_actor(ctx: &Context, permission: &str) -> Result<String> {
    flare_im_server_runtime::require_staff_permission(ctx, permission).map_err(|_| {
        flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "media Staff permission required"
        )
    })?;
    let actor = ctx
        .actor()
        .filter(|actor| actor.actor_type == ActorType::Staff)
        .ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "authenticated Staff required"
            )
        })?;
    Ok(actor.actor_id.to_string())
}

pub(crate) fn require_app(ctx: &Context) -> Result<&str> {
    let app = ctx.app_id().ok_or_else(|| {
        flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "media app context is required"
        )
    })?;
    validate_app(app)
}

pub(crate) fn validate_app(app: &str) -> Result<&str> {
    if app.is_empty() || app.trim() != app || app == "*" {
        return Err(flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "a concrete media app is required"
        ));
    }
    Ok(app)
}

/// 可以当作媒资属主的身份：签名上下文里 `actor_type=User` 的 IM 用户，且 `user_id` 就是签名的
/// `actor_id`。签名层也给 AppAdmin 填 `user_id`（员工 id），员工、服务与系统主体的数字 id
/// 和 IM 用户号段可能重叠，所以只看 `user_id` 会让员工凭同号冒充用户属主。
pub(crate) fn authenticated_user(ctx: &Context) -> Option<&str> {
    let actor = ctx
        .actor()
        .filter(|actor| actor.actor_type == ActorType::User)?;
    ctx.user_id()
        .filter(|user| !user.is_empty() && *user == &*actor.actor_id)
}

pub(crate) fn require_owner(ctx: &Context) -> Result<&str> {
    authenticated_user(ctx).ok_or_else(|| {
        flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "authenticated media owner is required"
        )
    })
}

#[cfg(test)]
mod signing_tests {
    use super::*;

    #[test]
    fn one_bucket_signs_one_url_that_keeps_at_least_half_its_validity() {
        let at = |secs| DateTime::from_timestamp(secs, 0).unwrap();
        let bucket_start = 1_800 * 1_000_000;
        // An hour's URL: everything within one 30-minute bucket signs at its start.
        for offset in [0, 1, 1_799] {
            assert_eq!(
                signing_start(at(bucket_start + offset), 3_600),
                at(bucket_start)
            );
        }
        assert_eq!(
            signing_start(at(bucket_start + 1_800), 3_600),
            at(bucket_start + 1_800)
        );
        let late = at(bucket_start + 1_799);
        assert!(signed_url_expiry(late, 3_600) - late >= Duration::seconds(1_800));
        assert!(signed_url_expiry(late, 3_600) <= late + Duration::seconds(3_600));
        // A short URL buckets by half its validity, so it is never handed out already lapsed.
        assert_eq!(
            signing_start(at(bucket_start + 59), 60),
            at(bucket_start + 30)
        );
        assert_eq!(signing_start(at(bucket_start + 7), 1), at(bucket_start + 7));
    }
}
