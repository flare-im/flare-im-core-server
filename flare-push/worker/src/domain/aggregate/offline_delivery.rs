//! Offline delivery task rules.

use flare_im_core_contracts::domain::push_task::{PushDisposition, PushTask};
use flare_im_server_runtime::{ErrorCode, FlareError};

/// The disposition the router decided for this task. An unset value is not an executable task;
/// a value this build does not know never decodes into a task.
pub fn task_disposition(envelope: &PushTask) -> Option<PushDisposition> {
    Some(envelope.disposition).filter(|disposition| *disposition != PushDisposition::Unspecified)
}

/// A task whose positive `expire_at` (ms) has passed at `now_ms`; such a task is terminal.
pub fn is_expired(envelope: &PushTask, now_ms: i64) -> bool {
    envelope
        .expire_at
        .is_some_and(|expire_at| expire_at > 0 && now_ms >= expire_at)
}

/// An offline task targets exactly one device and says what the notification must do there.
/// A task missing either is rejected with a terminal error: falling back to "every device of
/// the user, ringing" is precisely the behaviour per-device planning exists to remove.
pub fn validate_offline_task(envelope: &PushTask) -> Result<(), FlareError> {
    if envelope.device_id.trim().is_empty() {
        return Err(FlareError::localized(
            ErrorCode::InvalidParameter,
            "offline push task has no target device",
        ));
    }
    if task_disposition(envelope).is_none() {
        return Err(FlareError::localized(
            ErrorCode::InvalidParameter,
            "offline push task has no disposition",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(device_id: &str, disposition: PushDisposition) -> PushTask {
        PushTask {
            app_id: "t1".into(),
            user_id: "u1".into(),
            device_id: device_id.into(),
            disposition,
            ..Default::default()
        }
    }

    #[test]
    fn a_task_needs_a_target_device_and_a_known_disposition() {
        for disposition in [
            PushDisposition::Loud,
            PushDisposition::Quiet,
            PushDisposition::Clear,
            PushDisposition::BadgeOnly,
            PushDisposition::RecallReplace,
            PushDisposition::Digest,
        ] {
            let envelope = task("device-a", disposition);
            assert!(validate_offline_task(&envelope).is_ok());
            assert_eq!(task_disposition(&envelope), Some(disposition));
        }
        for (device_id, disposition) in [
            ("", PushDisposition::Loud),
            ("   ", PushDisposition::Loud),
            ("device-a", PushDisposition::Unspecified),
        ] {
            let error = validate_offline_task(&task(device_id, disposition)).unwrap_err();
            // Only a terminal error reaches the DLQ; a retryable one would be redelivered up
            // to the cap for a task no retry can repair.
            assert!(!error.is_retryable());
        }
    }
}
