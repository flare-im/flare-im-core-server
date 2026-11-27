use super::*;
#[test]
fn all_vendor_registrations_are_typed_and_bounded() {
    for (provider, name) in [
        (DevicePushProvider::Getui, "getui"),
        (DevicePushProvider::Jpush, "jpush"),
        (DevicePushProvider::Fcm, "fcm"),
        (DevicePushProvider::Apns, "apns"),
    ] {
        assert_eq!(provider_string(provider as i32).unwrap(), name);
    }
    assert!(provider_string(0).is_err());
    assert!(provider_string(99).is_err());
    assert!(validate_device_registration("apns", "ios", "ios", "a1b2").is_ok());
    assert!(validate_device_registration("apns", "ios", "ios", "a1/path").is_err());
    assert!(validate_device_registration("fcm", "android", "android", &"a".repeat(4097)).is_err());
    assert!(validate_device_registration("fcm", "android", "android", "a\nb").is_err());
}

/// 只带必填的应用标识。
fn registration() -> RegisterDevicePushTokenRequest {
    RegisterDevicePushTokenRequest {
        app_bundle: "com.example.app".into(),
        ..Default::default()
    }
}

#[test]
fn binding_attributes_are_normalized() {
    let request = RegisterDevicePushTokenRequest {
        app_bundle: " com.example.app ".into(),
        environment: "sandbox".into(),
        locale: " zh-CN ".into(),
        time_zone: "Asia/Shanghai".into(),
        app_version: "3.2.1+45".into(),
        capabilities: vec!["serviceExtension".into(), " dataMessages ".into()],
        ..Default::default()
    };
    assert_eq!(
        binding_attributes("apns", &request).unwrap(),
        BindingAttributes {
            app_bundle: "com.example.app".into(),
            environment: "sandbox".into(),
            locale: "zh-CN".into(),
            time_zone: "Asia/Shanghai".into(),
            app_version: "3.2.1+45".into(),
            // 顺序无关：同一组能力只有一种写法。
            capabilities: vec!["dataMessages".into(), "serviceExtension".into()],
        }
    );
    // 应用标识之外的属性三个通道都可以不带。
    for provider in ["apns", "fcm", "getui", "jpush"] {
        assert!(binding_attributes(provider, &registration()).is_ok());
    }
    let production = RegisterDevicePushTokenRequest {
        environment: "production".into(),
        ..registration()
    };
    assert!(binding_attributes("apns", &production).is_ok());
}

#[test]
fn binding_attributes_reject_missing_bundles_misplaced_environments_and_unknown_capabilities() {
    let invalid = [
        // 三个通道都要应用标识：个推的厂商通知点开时打开的是这个包里的页面。
        ("apns", RegisterDevicePushTokenRequest::default()),
        ("fcm", RegisterDevicePushTokenRequest::default()),
        ("getui", RegisterDevicePushTokenRequest::default()),
        (
            "getui",
            RegisterDevicePushTokenRequest {
                app_bundle: "   ".into(),
                ..Default::default()
            },
        ),
        (
            "apns",
            RegisterDevicePushTokenRequest {
                app_bundle: "com.example/app".into(),
                ..Default::default()
            },
        ),
        (
            "apns",
            RegisterDevicePushTokenRequest {
                app_bundle: "a".repeat(MAX_APP_BUNDLE_LEN + 1),
                ..Default::default()
            },
        ),
        (
            "apns",
            RegisterDevicePushTokenRequest {
                environment: "development".into(),
                ..registration()
            },
        ),
        (
            "apns",
            RegisterDevicePushTokenRequest {
                environment: "Sandbox".into(),
                ..registration()
            },
        ),
        (
            "fcm",
            RegisterDevicePushTokenRequest {
                environment: "sandbox".into(),
                ..registration()
            },
        ),
        (
            "getui",
            RegisterDevicePushTokenRequest {
                environment: "production".into(),
                ..registration()
            },
        ),
        (
            "fcm",
            RegisterDevicePushTokenRequest {
                locale: "zh CN".into(),
                ..registration()
            },
        ),
        (
            "fcm",
            RegisterDevicePushTokenRequest {
                locale: "a".repeat(MAX_LOCALE_LEN + 1),
                ..registration()
            },
        ),
        (
            "fcm",
            RegisterDevicePushTokenRequest {
                time_zone: "a".repeat(MAX_TIME_ZONE_LEN + 1),
                ..registration()
            },
        ),
        (
            "fcm",
            RegisterDevicePushTokenRequest {
                app_version: "1.0\n".repeat(20),
                ..registration()
            },
        ),
        (
            "fcm",
            RegisterDevicePushTokenRequest {
                capabilities: vec!["voip".into()],
                ..registration()
            },
        ),
        (
            "fcm",
            RegisterDevicePushTokenRequest {
                capabilities: vec!["dataMessages".into(), "dataMessages".into()],
                ..registration()
            },
        ),
    ];
    for (provider, request) in invalid {
        assert_eq!(
            binding_attributes(provider, &request).unwrap_err().code(),
            tonic::Code::InvalidArgument,
            "{provider} {request:?}"
        );
    }
}
