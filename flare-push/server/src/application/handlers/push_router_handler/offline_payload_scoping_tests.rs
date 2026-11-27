use super::*;
use flare_im_core_contracts::domain::push_task::PushTaskPayloadKind;

fn payload_with_recipients(n: usize) -> Vec<u8> {
    GatewayPushPayloadCodec.encode_message(&MessagePushRequest {
        user_ids: (0..n).map(|i| format!("user{i:08}")).collect(),
        ..Default::default()
    })
}

/// 离线任务是每人一条，载荷必须只含本人。
///
/// 原实现直接复制 template.push_payload，而它带着全量收件人名单：
/// 10 万人的群 = 10 万份、每份各含 10 万个 ID 的副本。线上实测
/// flare:im:push:offline:outbox 里 12,902 条占 1.18GB（约 91KB/条），
/// 把 Redis 顶满后写入全被拒（OOM command not allowed），整个 IM 瘫痪。
#[test]
fn offline_payload_keeps_only_the_target_user() {
    let bulk = payload_with_recipients(100_000);
    let scoped = GatewayPushPayloadCodec
        .with_recipients(
            PushTaskPayloadKind::Message,
            &bulk,
            std::slice::from_ref(&"user00000042".to_string()),
        )
        .expect("重写应成功");

    let decoded = GatewayPushPayloadCodec
        .decode_message(scoped.as_slice())
        .expect("可解码");
    assert_eq!(
        decoded.user_ids,
        vec!["user00000042".to_string()],
        "离线载荷只应留下收件人本人"
    );
    assert!(
        scoped.len() * 100 < bulk.len(),
        "收敛后应小两个数量级：原 {} 字节，现 {} 字节",
        bulk.len(),
        scoped.len()
    );
}

/// 单条大小必须与群规模脱钩——这是整条修复的目的。
#[test]
fn offline_payload_size_is_independent_of_group_size() {
    let target = "user00000001".to_string();
    let small = GatewayPushPayloadCodec
        .with_recipients(
            PushTaskPayloadKind::Message,
            &payload_with_recipients(10),
            std::slice::from_ref(&target),
        )
        .expect("重写应成功");
    let huge = GatewayPushPayloadCodec
        .with_recipients(
            PushTaskPayloadKind::Message,
            &payload_with_recipients(100_000),
            std::slice::from_ref(&target),
        )
        .expect("重写应成功");

    assert_eq!(
        small.len(),
        huge.len(),
        "10 人群与 10 万人群产出的离线载荷必须一样大"
    );
}
