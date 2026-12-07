use super::*;

#[test]
fn historical_group_notice_never_exposes_another_recipient() {
    use flare_im_core_protocol_grpc_types::common::{
        ConversationType, MessageContent, SystemContent, message_content::Content,
    };
    let message = flare_im_core_protocol_grpc_types::Message {
        sender_id: "member-b".into(),
        server_id: "m42".into(),
        conversation_type: ConversationType::Group as i32,
        content: Some(MessageContent {
            content: Some(Content::System(SystemContent {
                event_kind: "group.member_joined".into(),
                body: "member-b joined".into(),
                attributes: [
                    ("group_id".into(), "g1".into()),
                    ("user_id".into(), "member-b".into()),
                    (
                        GROUP_NOTICE_AUDIENCE.into(),
                        r#"["member-a","member-b"]"#.into(),
                    ),
                ]
                .into(),
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    assert_eq!(group_notice_channel(&message), Some("g1"));
    let mut restricted = message.clone();
    protect_group_notice(&mut restricted, Some("member-a"), false);
    assert_eq!(restricted.server_id, "m42");
    assert_eq!(restricted.sender_id, "system");
    let Some(Content::System(notice)) = restricted.content.unwrap().content else {
        panic!("system content")
    };
    assert!(notice.attributes.is_empty());
    assert!(notice.body.is_empty());

    let mut full = message;
    protect_group_notice(&mut full, Some("member-a"), true);
    let Some(Content::System(notice)) = full.content.unwrap().content else {
        panic!("system content")
    };
    assert_eq!(notice.attributes[GROUP_NOTICE_AUDIENCE], r#"["member-a"]"#);
    assert_eq!(notice.attributes["user_id"], "member-b");
}

/// A notification is a group notice by its audience, whatever its business type.
#[test]
fn a_notification_with_an_audience_in_a_group_is_a_group_notice() {
    use flare_im_core_protocol_grpc_types::common::{
        ConversationType, MessageContent, NotificationContent, message_content::Content,
    };
    let notification = |conversation_type: ConversationType, attributes: &[(&str, &str)]| {
        flare_im_core_protocol_grpc_types::Message {
            conversation_type: conversation_type as i32,
            channel_id: "c1".into(),
            content: Some(MessageContent {
                content: Some(Content::Notification(NotificationContent {
                    notification_type: "any.business.event".into(),
                    attributes: attributes
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect(),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        }
    };
    let audience = (GROUP_NOTICE_AUDIENCE, r#"["member-a"]"#);
    assert_eq!(
        group_notice_channel(&notification(ConversationType::Group, &[audience])),
        Some("c1")
    );
    assert_eq!(
        group_notice_channel(&notification(
            ConversationType::Single,
            &[audience, ("group_id", "g1")]
        )),
        Some("g1")
    );
    assert_eq!(
        group_notice_channel(&notification(ConversationType::Single, &[audience])),
        None
    );
    assert_eq!(
        group_notice_channel(&notification(
            ConversationType::Group,
            &[("group_id", "g1")]
        )),
        None
    );
}
