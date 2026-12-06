use super::*;
use flare_im_core_contracts::push_trace::trace_key;

fn receipt() -> PushReceipt {
    PushReceipt {
        conversation_id: "c-1".into(),
        message_id: "m-9".into(),
        seq: 123,
        collapse_id: "c:0123456789abcdef0123456789abcdef".into(),
        disposition: "loud".into(),
        provider: "apns".into(),
        path: "extension".into(),
        received_at_ms: 1_731_400_000_000,
    }
}

#[test]
fn a_well_formed_receipt_is_accepted_as_is() {
    let raw = receipt();
    let valid = ValidReceipt::of(&raw).expect("valid");
    assert_eq!(valid.provider, "apns");
    assert_eq!(valid.path, "extension");
    assert_eq!(valid.disposition, "loud");
    assert_eq!(valid.message_id, "m-9");
    assert_eq!(
        trace_key(valid.message_id, valid.conversation_id, valid.seq),
        "m-9"
    );
    let without_message = PushReceipt {
        message_id: String::new(),
        ..receipt()
    };
    let valid = ValidReceipt::of(&without_message).expect("conversation and seq suffice");
    assert_eq!(
        trace_key(valid.message_id, valid.conversation_id, valid.seq),
        "c-1#123"
    );
}

#[test]
fn unknown_providers_paths_and_ids_are_skipped() {
    for bad in [
        PushReceipt {
            provider: "huawei".into(),
            ..receipt()
        },
        PushReceipt {
            provider: "APNS".into(),
            ..receipt()
        },
        PushReceipt {
            path: "widget".into(),
            ..receipt()
        },
        PushReceipt {
            message_id: "m\n9".into(),
            ..receipt()
        },
        PushReceipt {
            conversation_id: "c".repeat(MAX_RECEIPT_ID_LEN + 1),
            ..receipt()
        },
        PushReceipt {
            conversation_id: String::new(),
            message_id: "  ".into(),
            ..receipt()
        },
    ] {
        assert!(ValidReceipt::of(&bad).is_none(), "{bad:?}");
    }
    let odd_disposition = PushReceipt {
        disposition: "shout".into(),
        ..receipt()
    };
    assert_eq!(
        ValidReceipt::of(&odd_disposition).unwrap().disposition,
        "other"
    );
}

#[test]
fn app_versions_outside_the_label_alphabet_are_other() {
    assert_eq!(receipt_app_version(" 1.4.0 "), "1.4.0");
    assert_eq!(
        receipt_app_version("2.0.0-rc.1+build_7"),
        "2.0.0-rc.1+build_7"
    );
    let too_long = "9".repeat(33);
    for bad in ["", "1.4 beta", "版本", too_long.as_str(), "1.4/0"] {
        assert_eq!(receipt_app_version(bad), "other", "{bad}");
    }
}

#[test]
fn the_receipt_device_must_be_named() {
    assert_eq!(receipt_device_id(" d-1 ").unwrap(), "d-1");
    for bad in ["", "  ", "d\u{7}1"] {
        assert!(receipt_device_id(bad).is_err(), "{bad:?}");
    }
    assert!(receipt_device_id(&"d".repeat(129)).is_err());
}
