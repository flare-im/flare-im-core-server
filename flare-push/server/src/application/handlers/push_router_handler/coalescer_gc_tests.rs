use super::*;

fn key(cid: &str) -> ConversationPingCoalesceKey {
    ConversationPingCoalesceKey::new("0", cid)
}

fn ping() -> access_gateway::PushEventRequest {
    access_gateway::PushEventRequest::default()
}

/// 条目表只增不减的话，每个出现过的会话都会永久占一条。
#[tokio::test]
async fn idle_entries_are_swept_instead_of_accumulating_forever() {
    let mut c = ConversationPingCoalescer::new(Duration::from_millis(1));
    c.sweep_interval = Duration::ZERO; // 每次 observe 都清理，免去测试里的等待

    for i in 0..50 {
        c.observe(key(&format!("2A{i:016}")), ping()).await;
    }
    // 让所有条目越过窗口变为空闲
    tokio::time::sleep(Duration::from_millis(5)).await;
    // 再来一次 observe 触发清理
    c.observe(key("2Atrigger"), ping()).await;

    let remaining = c.state.lock().await.entries.len();
    assert!(remaining <= 2, "空闲条目应被清理，实际仍留 {remaining} 条");
}

/// 清理的正当性全靠这条：空闲条目与缺失键的决策必须一致。
/// 若两者不同，清理就是在改变行为，而不只是回收内存。
#[tokio::test]
async fn sweeping_does_not_change_the_decision() {
    let window = Duration::from_millis(1);

    // 不清理：条目留着但已过窗口
    let mut kept = ConversationPingCoalescer::new(window);
    kept.sweep_interval = Duration::from_secs(3600);
    kept.observe(key("2Asame"), ping()).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let with_stale_entry = kept.observe(key("2Asame"), ping()).await;

    // 清理：同样的时序，但条目已被回收
    let mut swept = ConversationPingCoalescer::new(window);
    swept.sweep_interval = Duration::ZERO;
    swept.observe(key("2Asame"), ping()).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let after_sweep = swept.observe(key("2Asame"), ping()).await;

    assert!(matches!(
        with_stale_entry,
        ConversationPingCoalesceDecision::SendNow
    ));
    assert!(matches!(
        after_sweep,
        ConversationPingCoalesceDecision::SendNow
    ));
}

/// 挂起中的 ping 一旦被清理就永远发不出去了。
///
/// 危险窗口很窄但真实存在：pending 只在 elapsed < window 时写入，延时任务
/// 要等窗口走完才来 take_pending。这中间条目已经"过期"却仍挂着 ping——
/// 清理谓词若只看时间不看 pending，就会在这一刻把通知丢掉。
/// 测试必须把条目摆进这个状态，否则只是在验证一个不会发生的场景。
#[tokio::test]
async fn entries_with_a_queued_ping_survive_the_sweep() {
    let window = Duration::from_millis(50);
    let mut c = ConversationPingCoalescer::new(window);
    c.sweep_interval = Duration::ZERO;

    let k = key("2Apending");
    c.observe(k.clone(), ping()).await; // 建条目
    let decision = c.observe(k.clone(), ping()).await; // 窗口内 → 挂起
    assert!(matches!(
        decision,
        ConversationPingCoalesceDecision::ScheduleAfter(_)
    ));

    // 越过窗口：条目此刻既"过期"又挂着 ping，正是延时任务尚未取走的那一瞬
    tokio::time::sleep(window * 2).await;
    assert!(
        c.state.lock().await.entries[&k].pending.is_some(),
        "前置条件不成立：条目没挂住 ping，后面的断言就测不到东西"
    );

    c.observe(key("2Aother"), ping()).await; // 触发清理

    assert!(
        c.take_pending(&k).await.is_some(),
        "挂起的 ping 被清理掉了，这条通知将永久丢失"
    );
}
