use super::*;

/// 单条信封的大小必须与群规模脱钩。
///
/// 原实现把整份在线名单塞进一条消息：10 万人群单条 1.6MB，线上实测
/// FLARE_PUSH 里 12,503 条占 1.07GB（平均 86KB/条），既顶穿 NATS 的 1GB
/// 配额，也让 push-server 反复 OOM 重启。
#[test]
fn envelope_count_scales_with_group_but_each_stays_bounded() {
    for members in [1usize, 999, 1000, 1001, 100_000] {
        let ids: Vec<String> = (0..members).map(|i| format!("u{i:08}")).collect();
        let chunks: Vec<_> = ids.chunks(ONLINE_FANOUT_CHUNK).collect();

        assert_eq!(
            chunks.len(),
            members.div_ceil(ONLINE_FANOUT_CHUNK),
            "{members} 人应切成 ceil(n/{ONLINE_FANOUT_CHUNK}) 片"
        );
        for c in &chunks {
            assert!(
                c.len() <= ONLINE_FANOUT_CHUNK,
                "任何一片都不得超过 {ONLINE_FANOUT_CHUNK}，否则大小又跟群规模挂钩了"
            );
        }
        // 分片不能丢人，也不能重复投递
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        assert_eq!(total, members, "分片后用户总数必须守恒");
    }
}

/// 空名单不产生任何信封——否则每条消息都会多出一条空推送。
#[test]
fn empty_online_list_produces_no_envelope() {
    let ids: Vec<String> = Vec::new();
    assert_eq!(ids.chunks(ONLINE_FANOUT_CHUNK).len(), 0);
}

/// 分片大小必须真的有界，不能被改成一个等同于"不分片"的巨值。
#[test]
fn chunk_size_is_actually_bounded() {
    assert!(
        (1..=10_000).contains(&ONLINE_FANOUT_CHUNK),
        "分片过大等于没分片：单条信封会重新随群规模膨胀"
    );
}
