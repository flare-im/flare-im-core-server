//! 调度来源：可信入口验签后的应用、调用主体与请求标识。

use super::error::{CapabilityError, Result};

/// Why a dispatch whose body does not match its verified origin is refused.
pub const DISPATCH_IDENTITY_MISMATCH: &str = "dispatch identity does not match signed context";

/// A dispatch identity verified at the trusted entry (the interface's signed-context check is
/// its only constructor); a request body or unsigned Context metadata cannot create one.
#[derive(Debug, Clone)]
pub struct VerifiedDispatchOrigin {
    user_actor: bool,
    tenant_id: String,
    actor_id: String,
    request_id: String,
    roles: Vec<String>,
}

impl VerifiedDispatchOrigin {
    /// `user_actor` is whether the verified actor is an end user; any other actor can never be
    /// bound to a user dispatch.
    pub(crate) fn new(
        user_actor: bool,
        tenant_id: String,
        actor_id: String,
        request_id: String,
        roles: Vec<String>,
    ) -> Self {
        Self {
            user_actor,
            tenant_id,
            actor_id,
            request_id,
            roles,
        }
    }

    /// The dispatch must name exactly the verified user, application and request.
    pub fn require_user_binding(
        &self,
        tenant_id: &str,
        user_id: &str,
        request_id: &str,
    ) -> Result<()> {
        if !self.user_actor
            || tenant_id != self.tenant_id
            || user_id != self.actor_id
            || request_id != self.request_id
        {
            return Err(CapabilityError::PolicyDenied(
                DISPATCH_IDENTITY_MISMATCH.into(),
            ));
        }
        Ok(())
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    pub fn actor_id(&self) -> &str {
        &self.actor_id
    }

    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    pub fn roles(&self) -> &[String] {
        &self.roles
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origin(user_actor: bool) -> VerifiedDispatchOrigin {
        VerifiedDispatchOrigin::new(user_actor, "app-a".into(), "u1".into(), "r1".into(), vec![])
    }

    #[test]
    fn only_the_exact_verified_user_tenant_and_request_bind() {
        assert!(
            origin(true)
                .require_user_binding("app-a", "u1", "r1")
                .is_ok()
        );
        for (tenant, user, request) in [
            ("other", "u1", "r1"),
            ("app-a", "other", "r1"),
            ("app-a", "u1", "other"),
        ] {
            let error = origin(true)
                .require_user_binding(tenant, user, request)
                .unwrap_err();
            assert!(
                matches!(&error, CapabilityError::PolicyDenied(m) if m == DISPATCH_IDENTITY_MISMATCH)
            );
        }
        assert!(
            origin(false)
                .require_user_binding("app-a", "u1", "r1")
                .is_err()
        );
    }
}
