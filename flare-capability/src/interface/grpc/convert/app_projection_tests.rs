use super::*;
use flare_im_core_protocol_grpc::control::{AppQuota as ProtoQuota, CoreQuota};

fn upsert() -> AppProjectionUpsert {
    AppProjectionUpsert {
        tenant_id: Default::default(),
        app_id: "acme".to_string(),
        name: " Acme ".to_string(),
        status: i32::from(ProtoStatus::Active),
        quota: Some(ProtoQuota {
            max_users: 100,
            max_groups: 0,
            max_group_members: 500,
            core: Some(CoreQuota {
                send_qps: 50,
                sync_pull_qps: 20,
                max_online_devices_per_user: 3,
            }),
        }),
        settings_json: br#"{"locale":"zh-CN"}"#.to_vec(),
        version: 7,
    }
}

#[test]
fn converts_and_normalizes() {
    let record = AppProjectionRecord::try_from(&upsert()).unwrap();
    assert_eq!(record.app_id, "acme");
    assert_eq!(record.name, "Acme");
    assert_eq!(record.status, AppStatus::Active);
    assert_eq!(record.quota.core.send_qps, 50);
    assert_eq!(record.quota.max_group_members, 500);
    assert_eq!(record.version, 7);
    assert_eq!(record.settings_json, r#"{"locale":"zh-CN"}"#);
    let quota: serde_json::Value = serde_json::from_str(&record.quota_json()).unwrap();
    assert_eq!(quota["core"]["sync_pull_qps"], 20);
}

#[test]
fn default_app_aliases_normalize_to_zero() {
    let mut u = upsert();
    u.app_id = "default".to_string();
    assert_eq!(AppProjectionRecord::try_from(&u).unwrap().app_id, "0");
    u.app_id = String::new();
    assert_eq!(AppProjectionRecord::try_from(&u).unwrap().app_id, "0");
}

#[test]
fn rejects_bad_input() {
    let mut u = upsert();
    u.app_id = "*".to_string();
    assert!(matches!(
        AppProjectionRecord::try_from(&u),
        Err(AppProjectionValidationError::InvalidAppId(_))
    ));

    let mut u = upsert();
    u.status = 0;
    assert!(matches!(
        AppProjectionRecord::try_from(&u),
        Err(AppProjectionValidationError::InvalidStatus(0))
    ));

    let mut u = upsert();
    u.version = 0;
    assert_eq!(
        AppProjectionRecord::try_from(&u),
        Err(AppProjectionValidationError::ZeroVersion)
    );

    let mut u = upsert();
    u.settings_json = b"[1,2]".to_vec();
    assert!(matches!(
        AppProjectionRecord::try_from(&u),
        Err(AppProjectionValidationError::InvalidSettings(_))
    ));

    let mut u = upsert();
    u.settings_json = Vec::new();
    u.quota = None;
    let record = AppProjectionRecord::try_from(&u).unwrap();
    assert_eq!(record.settings_json, "{}");
    assert_eq!(record.quota, AppQuota::default());
}
