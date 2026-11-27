use super::*;
use flare_grpc_proto::control::{CoreQuota, TenantQuota as ProtoQuota};

fn upsert() -> TenantProjectionUpsert {
    TenantProjectionUpsert {
        organization_id: Default::default(),
        im_tenant_id: "acme".to_string(),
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
    let record = TenantProjectionRecord::try_from(&upsert()).unwrap();
    assert_eq!(record.tenant_id, "acme");
    assert_eq!(record.name, "Acme");
    assert_eq!(record.status, TenantStatus::Active);
    assert_eq!(record.quota.core.send_qps, 50);
    assert_eq!(record.quota.max_group_members, 500);
    assert_eq!(record.version, 7);
    assert_eq!(record.settings_json, r#"{"locale":"zh-CN"}"#);
    let quota: serde_json::Value = serde_json::from_str(&record.quota_json()).unwrap();
    assert_eq!(quota["core"]["sync_pull_qps"], 20);
}

#[test]
fn default_tenant_aliases_normalize_to_zero() {
    let mut u = upsert();
    u.im_tenant_id = "default".to_string();
    assert_eq!(TenantProjectionRecord::try_from(&u).unwrap().tenant_id, "0");
    u.im_tenant_id = String::new();
    assert_eq!(TenantProjectionRecord::try_from(&u).unwrap().tenant_id, "0");
}

#[test]
fn rejects_bad_input() {
    let mut u = upsert();
    u.im_tenant_id = "*".to_string();
    assert!(matches!(
        TenantProjectionRecord::try_from(&u),
        Err(TenantProjectionValidationError::InvalidTenantId(_))
    ));

    let mut u = upsert();
    u.status = 0;
    assert!(matches!(
        TenantProjectionRecord::try_from(&u),
        Err(TenantProjectionValidationError::InvalidStatus(0))
    ));

    let mut u = upsert();
    u.version = 0;
    assert_eq!(
        TenantProjectionRecord::try_from(&u),
        Err(TenantProjectionValidationError::ZeroVersion)
    );

    let mut u = upsert();
    u.settings_json = b"[1,2]".to_vec();
    assert!(matches!(
        TenantProjectionRecord::try_from(&u),
        Err(TenantProjectionValidationError::InvalidSettings(_))
    ));

    let mut u = upsert();
    u.settings_json = Vec::new();
    u.quota = None;
    let record = TenantProjectionRecord::try_from(&u).unwrap();
    assert_eq!(record.settings_json, "{}");
    assert_eq!(record.quota, TenantQuota::default());
}
