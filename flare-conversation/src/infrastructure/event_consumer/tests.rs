use std::collections::HashMap;

use flare_proto::common::{
    CustomEvent, Event, EventType, Message, MqEnvelope, MqPayloadKind, ReadReceiptEvent, event,
    mq_envelope,
};
use prost::Message as _;

use flare_im_server_runtime::error::ErrorCode;

use super::{
    CONVERSATION_ENSURE_EVENT_NAME, CONVERSATION_ENSURE_EVENT_VERSION,
    CONVERSATION_ENSURE_NAMESPACE, ConversationEnsurePayload, decode_conversation_ensure,
    decode_message_event, message_event_tenant, read_seq_for_conversation_cursor,
    resolve_event_tenant,
};

#[test]
fn zero_read_seq_does_not_advance_conversation_cursor() {
    assert_eq!(read_seq_for_conversation_cursor(0), None);
}

#[test]
fn positive_read_seq_advances_conversation_cursor() {
    assert_eq!(read_seq_for_conversation_cursor(42), Some(42));
}

/// 消息本体在 TOPIC_MESSAGE_CREATED 上是**直接装 Message 的信封**，不套 Event。
/// 解码器一度只认 Event 信封，于是 conversations.last_message_seq 永远为 NULL：
/// 客户端会话列表的预览永远慢一拍，而链路上没有任何报错（跳过分支是 debug! 级）。
#[test]
fn decode_message_event_accepts_bare_message_envelope() {
    let message = Message {
        conversation_id: "conv-1".to_string(),
        conversation_seq: 42,
        sender_id: "u-1".to_string(),
        ..Default::default()
    };
    let mq = MqEnvelope {
        payload_kind: MqPayloadKind::Message as i32,
        payload: Some(mq_envelope::Payload::Message(message)),
        ..Default::default()
    };

    let event = decode_message_event(&mq.encode_to_vec())
        .expect("decode")
        .expect("消息信封必须能解出事件，否则会话摘要永远不更新")
        .event;

    assert_eq!(event.conversation_id, "conv-1");
    assert_eq!(event.conversation_seq, 42);
    let Some(event::Payload::Message(m)) = event.payload else {
        panic!("payload 必须是 Message");
    };
    assert_eq!(m.conversation_seq, 42);
    assert_eq!(m.sender_id, "u-1");
}

/// A recall and a delete for everyone reach the unread recompute; a delete for one user's own
/// view and an edit do not.
#[test]
fn recalls_and_deletes_for_everyone_are_decoded_as_retractions() {
    use flare_proto::common::{
        DeleteScope, DeleteType, MessageDeleteEvent, MessageEditEvent, MessageRecallEvent,
    };
    let retraction = |payload: event::Payload, event_type: EventType| {
        let decoded = decode_message_event(&encode_event_envelope(Event {
            conversation_id: "conv-1".into(),
            r#type: event_type as i32,
            event_id: "e-1".into(),
            payload: Some(payload),
            ..Default::default()
        }))
        .expect("decode");
        decoded.and_then(|d| super::retracted_message(&d.event).map(str::to_owned))
    };
    let delete = |delete_type: DeleteType, scope: Option<DeleteScope>| {
        event::Payload::Delete(MessageDeleteEvent {
            server_msg_id: "m-1".into(),
            delete_type: Some(delete_type as i32),
            scope: scope.map(|scope| scope as i32),
            ..Default::default()
        })
    };
    assert_eq!(
        retraction(
            event::Payload::Recall(MessageRecallEvent {
                server_msg_id: "m-1".into(),
                ..Default::default()
            }),
            EventType::EventMessageRecall
        )
        .as_deref(),
        Some("m-1")
    );
    for global in [
        delete(DeleteType::Soft, Some(DeleteScope::ConversationGlobal)),
        delete(DeleteType::Hard, None),
    ] {
        assert_eq!(
            retraction(global, EventType::EventMessageDelete).as_deref(),
            Some("m-1")
        );
    }
    for kept in [
        (
            delete(DeleteType::Soft, Some(DeleteScope::UserPrivate)),
            EventType::EventMessageDelete,
        ),
        (
            event::Payload::Edit(MessageEditEvent {
                server_msg_id: "m-1".into(),
                ..Default::default()
            }),
            EventType::EventMessageEdit,
        ),
    ] {
        assert_eq!(retraction(kept.0, kept.1), None);
    }
}

#[test]
fn decode_message_event_accepts_mq_envelope_event() {
    let raw = encode_event_envelope(read_receipt_event());

    let decoded = decode_message_event(&raw)
        .expect("decode")
        .expect("supported event");

    assert_eq!(decoded.event.conversation_id, "conv-1");
    assert_eq!(decoded.event.r#type, EventType::EventReadReceipt as i32);
}

/// 信封头随事件一起交出：它是租户声明之一（W9-S3 F1）。
#[test]
fn decode_message_event_keeps_envelope_headers() {
    let message = Message {
        conversation_id: "conv-1".to_string(),
        conversation_seq: 7,
        sender_id: "u-1".to_string(),
        ..Default::default()
    };
    let mq = MqEnvelope {
        payload_kind: MqPayloadKind::Message as i32,
        headers: HashMap::from([("x-tenant-id".to_string(), "tenant-a".to_string())]),
        payload: Some(mq_envelope::Payload::Message(message)),
        ..Default::default()
    };

    let decoded = decode_message_event(&mq.encode_to_vec())
        .expect("decode")
        .expect("message event");

    assert_eq!(
        message_event_tenant(&decoded.envelope_headers, None).expect("tenant"),
        "tenant-a"
    );
}

#[test]
fn decode_message_event_does_not_accept_direct_event_payload() {
    let raw = read_receipt_event().encode_to_vec();

    let accepted = decode_message_event(&raw).ok().flatten();

    assert!(accepted.is_none());
}

#[test]
fn decode_conversation_ensure_accepts_custom_event_envelope() {
    let payload = ConversationEnsurePayload {
        tenant_id: "tenant-a".to_string(),
        conversation_type: 2,
        business_type: "team".to_string(),
        participants: vec!["u1".to_string(), "u2".to_string()],
        channel_id: "channel-1".to_string(),
    };
    let payload_bytes = serde_json::to_vec(&payload).expect("payload");
    let event = Event {
        conversation_id: "conv-ensure".to_string(),
        conversation_seq: 0,
        r#type: EventType::EventCustom as i32,
        created_at: 100,
        event_id: "event-1".to_string(),
        request_id: Some("request-1".to_string()),
        payload: Some(event::Payload::Custom(CustomEvent {
            namespace: CONVERSATION_ENSURE_NAMESPACE.to_string(),
            name: CONVERSATION_ENSURE_EVENT_NAME.to_string(),
            version: CONVERSATION_ENSURE_EVENT_VERSION.to_string(),
            payload: payload_bytes,
            attributes: HashMap::new(),
        })),
    };
    let raw = encode_event_envelope(event);

    let ensure = decode_conversation_ensure(&raw)
        .expect("decode")
        .expect("ensure event");
    let decoded = &ensure.payload;

    assert_eq!(ensure.conversation_id, "conv-ensure");
    assert_eq!(decoded.tenant_id, "tenant-a");
    assert_eq!(decoded.conversation_type, 2);
    assert_eq!(decoded.business_type, "team");
    assert_eq!(decoded.participants, vec!["u1", "u2"]);
    assert_eq!(decoded.channel_id, "channel-1");
}

/// 事件属于哪个租户只看事件自己的声明：取得到的几处必须一致，一处都没有就拒绝，绝不落到
/// 默认租户 `"0"`（W9-S3 F1：以前两条路径都写死 `"0"`）。
#[test]
fn event_tenant_comes_from_the_event_and_is_never_defaulted() {
    let headers = |tenant: &str| HashMap::from([("x-tenant-id".to_string(), tenant.to_string())]);

    // 信封头与传输层消息头一致；只有一处时取那一处。
    assert_eq!(
        message_event_tenant(&headers("tenant-a"), Some("tenant-a")).unwrap(),
        "tenant-a"
    );
    assert_eq!(
        message_event_tenant(&headers("tenant-a"), None).unwrap(),
        "tenant-a"
    );
    assert_eq!(
        message_event_tenant(&HashMap::new(), Some("tenant-b")).unwrap(),
        "tenant-b"
    );
    // 租户 0 是正常租户：显式声明时照常处理；`default` 按全仓口径归一为 0。
    assert_eq!(message_event_tenant(&headers("0"), Some("0")).unwrap(), "0");
    assert_eq!(
        message_event_tenant(&headers("default"), Some("0")).unwrap(),
        "0"
    );

    // 一处都没有（空白也算没有）：拒绝。
    for transport in [None, Some(""), Some("  ")] {
        let error = message_event_tenant(&HashMap::new(), transport).unwrap_err();
        assert_eq!(error.code(), Some(ErrorCode::MessageFormatError));
    }
    // 彼此不一致：拒绝，不挑其中一个。
    let error = message_event_tenant(&headers("tenant-a"), Some("0")).unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::MessageFormatError));
    assert!(!error.to_string().contains("tenant-a"), "{error}");

    // 会话确保：载荷字段与信封头不一致也拒绝。
    let error = resolve_event_tenant(&[
        ("payload tenant_id", Some("tenant-a")),
        ("envelope tenant_id", Some("tenant-b")),
    ])
    .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::MessageFormatError));
    assert_eq!(
        resolve_event_tenant(&[("payload tenant_id", Some(" tenant-a "))]).unwrap(),
        "tenant-a"
    );
}

fn read_receipt_event() -> Event {
    Event {
        conversation_id: "conv-1".to_string(),
        conversation_seq: 42,
        r#type: EventType::EventReadReceipt as i32,
        created_at: 100,
        event_id: "event-read-1".to_string(),
        request_id: None,
        payload: Some(event::Payload::Read(ReadReceiptEvent {
            conversation_id: "conv-1".to_string(),
            read_seq: 42,
            user_id: "u1".to_string(),
            message_ids: Vec::new(),
            read_at: None,
        })),
    }
}

fn encode_event_envelope(event: Event) -> Vec<u8> {
    let conversation_id = event.conversation_id.clone();
    let seq = event.conversation_seq;
    MqEnvelope {
        envelope_id: "envelope-1".to_string(),
        recipient_user_ids: Vec::new(),
        conversation_id,
        seq,
        produced_at: 100,
        payload_kind: MqPayloadKind::Event as i32,
        headers: HashMap::new(),
        push_only: false,
        persistence_only: false,
        large_conversation: false,
        payload: Some(mq_envelope::Payload::Event(event)),
    }
    .encode_to_vec()
}
