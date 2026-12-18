use super::*;
use flare_im_core_protocol::common::{
    ImageContent, ImageGroupContent, MessageContent, MessageRetentionPolicy, MessageRetentionState,
    QuoteContent,
};

fn body(value: Content) -> MessageContent {
    MessageContent {
        content: Some(value),
    }
}

#[test]
fn original_slot_and_live_sender_are_required() {
    let r = Reference {
        file_id: "photo".into(),
        conversation_id: "chat".into(),
        seq: 1,
    };
    let mut file = MediaFileMetadata {
        file_id: r.file_id.clone(),
        status: MediaAssetStatus::Active,
        owner_id: Some("sender".into()),
        ..Default::default()
    };
    let image = ImageInfo {
        image_id: "photo".into(),
        ..Default::default()
    };
    let mut message = Message {
        sender_id: "sender".into(),
        conversation_id: "chat".into(),
        conversation_seq: 1,
        status: MessageStatus::Sent as i32,
        message_type: MessageType::ImageGroup as i32,
        content: Some(body(Content::ImageGroup(ImageGroupContent {
            images: vec![image.clone()],
            ..Default::default()
        }))),
        ..Default::default()
    };
    assert!(r.allows(&file, &message));
    for status in [MessageStatus::Recalled, MessageStatus::Deleted] {
        assert!(!r.allows(
            &file,
            &Message {
                status: status as i32,
                ..message.clone()
            }
        ));
    }
    for mode in [
        RetentionMode::AfterRead,
        RetentionMode::TimeToLive,
        RetentionMode::OnDemand,
    ] {
        assert!(!r.allows(
            &file,
            &Message {
                retention_policy: Some(MessageRetentionPolicy {
                    mode: mode as i32,
                    ..Default::default()
                }),
                ..message.clone()
            }
        ));
    }
    assert!(!r.allows(
        &file,
        &Message {
            retention_state: Some(MessageRetentionState {
                expired_at: Some(1),
                ..Default::default()
            }),
            ..message.clone()
        }
    ));
    message.message_type = MessageType::Image as i32;
    for source in [
        None,
        Some(ImageInfo {
            uuid: "other".into(),
            ..image.clone()
        }),
    ] {
        message.content = Some(body(Content::Image(ImageContent {
            source,
            thumbnail: Some(image.clone()),
            ..Default::default()
        })));
        assert!(!r.allows(&file, &message));
    }
    message.message_type = MessageType::Quote as i32;
    let picture = Box::new(body(Content::Image(ImageContent {
        source: Some(image),
        ..Default::default()
    })));
    message.content = Some(body(Content::Quote(Box::new(QuoteContent {
        quoted_content: Some(picture.clone()),
        ..Default::default()
    }))));
    assert!(!r.allows(&file, &message));
    message.content = Some(body(Content::Quote(Box::new(QuoteContent {
        current_content: Some(picture),
        ..Default::default()
    }))));
    assert!(r.allows(&file, &message));
    file.owner_id = Some("other".into());
    assert!(!r.allows(&file, &message));
}

#[test]
fn resource_boundaries_are_inclusive_only_at_the_upper_limit() {
    assert!(check_dimensions(8000, 5000).is_err());
    assert!(check_dimensions(8001, 5000).is_ok());
    assert!(check_dimensions(8000, 8000).is_ok());
    assert!(check_dimensions(8001, 8000).is_err());
    assert!(check_dimensions(16385, 3000).is_err());
    assert!(check_dimensions(u32::MAX, u32::MAX).is_err());
    let details = Details {
        source_width: 8000,
        source_height: 8000,
        width: 2560,
        height: 2560,
        size: OUTPUT_LIMIT,
    };
    assert!(details.validate().is_ok());
    assert!(
        Details {
            size: OUTPUT_LIMIT + 1,
            ..details
        }
        .validate()
        .is_err()
    );
}
