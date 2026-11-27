use super::*;

#[test]
fn message_orchestrator_metrics_records_send_result() {
    let metrics = MessageOrchestratorMetrics::new();

    metrics.observe_send_stage("mq_publish", "success", Duration::from_millis(7));
    metrics.record_send_total("broker_accepted", "success");
    metrics.observe_batch_size(3);

    assert_eq!(
        metrics
            .send_total
            .with_label_values(&["broker_accepted", "success"])
            .get(),
        1
    );
}

#[test]
fn push_server_metrics_count_tasks_handoffs_and_registry_failures() {
    let metrics = PushServerMetrics::new();

    metrics.record_offline_task("loud");
    metrics.record_offline_task("loud");
    metrics.record_offline_task("quiet");
    metrics.record_device_handoff("ack_timeout");
    metrics.record_catch_up_alert();
    metrics.record_binding_lookup_failure();

    let tasks = |disposition: &str| {
        metrics
            .offline_tasks_total
            .with_label_values(&[disposition])
            .get()
    };
    assert_eq!(tasks("loud"), 2);
    assert_eq!(tasks("quiet"), 1);
    assert_eq!(
        metrics
            .device_handoffs_total
            .with_label_values(&["ack_timeout"])
            .get(),
        1
    );
    assert_eq!(metrics.catch_up_alerts_total.get(), 1);
    assert_eq!(metrics.binding_lookup_failures_total.get(), 1);
}

#[test]
fn push_server_metrics_count_gate_decisions_and_corrections() {
    let metrics = PushServerMetrics::new();

    metrics.record_notify_decision("delay");
    metrics.record_gate_outcome("count_only");
    metrics.record_gate_outcome("count_only");
    metrics.record_gate_cas_conflict();
    metrics.record_gate_fail_open("conflict");
    metrics.record_gate_fallback();
    metrics.record_due_entry("tail", "emitted");
    metrics.record_correction("clear");

    assert_eq!(
        metrics
            .notify_decisions_total
            .with_label_values(&["delay"])
            .get(),
        1
    );
    assert_eq!(
        metrics
            .notify_gate_outcomes_total
            .with_label_values(&["count_only"])
            .get(),
        2
    );
    assert_eq!(metrics.notify_gate_cas_conflicts_total.get(), 1);
    assert_eq!(
        metrics
            .notify_gate_fail_open_total
            .with_label_values(&["conflict"])
            .get(),
        1
    );
    assert_eq!(metrics.notify_gate_fallbacks_total.get(), 1);
    assert_eq!(
        metrics
            .notify_due_entries_total
            .with_label_values(&["tail", "emitted"])
            .get(),
        1
    );
    assert_eq!(
        metrics
            .notify_corrections_total
            .with_label_values(&["clear"])
            .get(),
        1
    );
}

#[test]
fn push_server_metrics_count_waves_mentions_and_lanes() {
    let metrics = PushServerMetrics::new();

    metrics.record_wave("immediate");
    metrics.record_wave("fired");
    metrics.record_wave_recipients("subscribers", 40);
    metrics.record_wave_recipients("subscribers", 2);
    metrics.record_wave_direct_mentions(3);
    metrics.record_all_mention("throttled");
    metrics.record_offline_lane("bulk");
    metrics.record_offline_lane("bulk");

    assert_eq!(
        metrics
            .notify_waves_total
            .with_label_values(&["fired"])
            .get(),
        1
    );
    assert_eq!(
        metrics
            .wave_recipients_enumerated_total
            .with_label_values(&["subscribers"])
            .get(),
        42
    );
    assert_eq!(metrics.wave_direct_mentions_total.get(), 3);
    assert_eq!(
        metrics
            .all_mentions_total
            .with_label_values(&["throttled"])
            .get(),
        1
    );
    assert_eq!(
        metrics
            .offline_lane_tasks_total
            .with_label_values(&["bulk"])
            .get(),
        2
    );
}

#[test]
fn metrics_endpoint_config_normalizes_path() {
    let config = MetricsEndpointConfig::new("127.0.0.1", 9090).with_path("custom_metrics");

    assert_eq!(config.path, "/custom_metrics");
    assert_eq!(
        config.socket_addr().expect("valid socket address"),
        "127.0.0.1:9090"
            .parse::<SocketAddr>()
            .expect("valid literal")
    );
}

#[test]
fn metrics_section_absent_or_disabled_means_no_endpoint() {
    assert!(
        !MetricsEndpointConfig::from_section("svc", None)
            .unwrap()
            .enabled
    );
    let disabled = ServiceMetricsSection {
        enabled: Some(false),
        port: Some(19190),
        ..ServiceMetricsSection::default()
    };
    assert!(
        !MetricsEndpointConfig::from_section("svc", Some(&disabled))
            .unwrap()
            .enabled
    );
}

#[test]
fn metrics_section_resolves_address_port_and_path() {
    let section = ServiceMetricsSection {
        port: Some(19190),
        path: Some("prom".to_string()),
        ..ServiceMetricsSection::default()
    };
    let config = MetricsEndpointConfig::from_section("conversation", Some(&section)).unwrap();
    assert!(config.enabled);
    assert_eq!(config.address, "0.0.0.0");
    assert_eq!(config.port, 19190);
    assert_eq!(config.path, "/prom");
}

#[test]
fn enabled_metrics_section_without_port_or_with_bad_address_fails() {
    let no_port = ServiceMetricsSection::default();
    let error =
        MetricsEndpointConfig::from_section("media", Some(&no_port)).expect_err("port is required");
    assert!(error.to_string().contains("services.media.metrics"));

    let bad_address = ServiceMetricsSection {
        address: Some("not an ip".to_string()),
        port: Some(19191),
        ..ServiceMetricsSection::default()
    };
    assert!(MetricsEndpointConfig::from_section("media", Some(&bad_address)).is_err());
}

#[test]
fn exported_build_series_drop_builds_that_fall_out_of_the_list() {
    let gauge = IntGaugeVec::new(
        Opts::new("test_connections_by_build", "test"),
        &["tenant_id", "platform", "app_build"],
    )
    .unwrap();
    let mut exported = HashMap::new();
    let mut counts = ConnectionBuildCounts::default();
    for build in 1..=MAX_REPORTED_BUILDS as u64 {
        let snapshot = counts.opened("t1", "android", build);
        export_builds(&gauge, &mut exported, "t1", "android", &snapshot);
    }
    assert_eq!(gauge.with_label_values(&["t1", "android", "1"]).get(), 1);

    // 第 21 个构建上线：最旧的 1 从列表里掉出，计入 other
    let snapshot = counts.opened("t1", "android", 21);
    export_builds(&gauge, &mut exported, "t1", "android", &snapshot);
    assert_eq!(gauge.with_label_values(&["t1", "android", "21"]).get(), 1);
    assert_eq!(
        gauge
            .with_label_values(&["t1", "android", OTHER_BUILDS_LABEL])
            .get(),
        1
    );
    let families = prometheus::core::Collector::collect(&gauge);
    let series = families[0].get_metric();
    assert_eq!(series.len(), MAX_REPORTED_BUILDS + 1);
    assert!(series.iter().all(|metric| {
        metric
            .get_label()
            .iter()
            .all(|label| label.name() != "app_build" || label.value() != "1")
    }));

    // 全部下线：序列全部删除
    for build in 1..=21u64 {
        let snapshot = counts.closed("t1", "android", build);
        export_builds(&gauge, &mut exported, "t1", "android", &snapshot);
    }
    assert!(
        prometheus::core::Collector::collect(&gauge)[0]
            .get_metric()
            .is_empty()
    );
    assert!(exported.is_empty());
}

#[test]
fn connection_builds_are_queryable_by_tenant() {
    let metrics = AccessGatewayMetrics::new();
    metrics.connection_build_opened("tenant-q", "ios", 300);
    metrics.connection_build_opened("tenant-q", "ios", 300);
    metrics.connection_build_opened("tenant-q", "tauri", 12);
    metrics.connection_build_closed("tenant-q", "ios", 300);
    let distribution = metrics.connection_build_distribution("tenant-q");
    assert_eq!(distribution.len(), 2);
    assert_eq!(distribution[0].platform, "ios");
    assert_eq!(distribution[0].distribution.builds, vec![(300, 1)]);
    assert_eq!(distribution[1].platform, "tauri");
    assert!(metrics.connection_build_distribution("other").is_empty());

    metrics.record_handshake_rejected("below_min_build");
    assert_eq!(
        metrics
            .handshake_rejected_total
            .with_label_values(&["below_min_build"])
            .get(),
        1
    );

    metrics.record_connection_evicted("blocked_build");
    metrics.record_connection_evicted("blocked_build");
    assert_eq!(
        metrics
            .connections_evicted_total
            .with_label_values(&["blocked_build"])
            .get(),
        2
    );
    assert_eq!(
        metrics
            .connections_evicted_total
            .with_label_values(&["below_min_build"])
            .get(),
        0
    );
}

#[test]
fn device_handoff_metrics_count_by_cause_and_track_the_immediate_handoff_gauge() {
    let metrics = AccessGatewayMetrics::new();
    metrics.record_device_handoff("ack_timeout");
    metrics.record_device_handoff("ack_timeout");
    metrics.record_device_handoff("parked");
    metrics.record_device_handoff_dropped("queue_full");
    metrics.record_delivery_ack_timeout();
    metrics.record_connection_probe_closed();
    assert_eq!(
        metrics
            .device_handoffs_total
            .with_label_values(&["ack_timeout"])
            .get(),
        2
    );
    assert_eq!(
        metrics
            .device_handoffs_total
            .with_label_values(&["link_lost"])
            .get(),
        0
    );
    assert_eq!(
        metrics
            .device_handoffs_dropped_total
            .with_label_values(&["queue_full"])
            .get(),
        1
    );
    assert_eq!(metrics.delivery_ack_timeouts_total.get(), 1);
    assert_eq!(metrics.connections_probe_closed_total.get(), 1);

    metrics.immediate_handoff_entered();
    metrics.immediate_handoff_entered();
    metrics.immediate_handoff_left();
    assert_eq!(metrics.connections_immediate_handoff.get(), 1);
}

#[test]
fn tenant_label_switch_aggregates_tenants() {
    set_tenant_labels(false);
    assert_eq!(tenant_label("tenant-a"), AGGREGATED_TENANT_LABEL);
    set_tenant_labels(true);
    assert_eq!(tenant_label("tenant-a"), "tenant-a");
}

#[tokio::test]
async fn attached_endpoint_serves_identity_metrics_and_stops_on_shutdown() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind probe");
    let port = listener.local_addr().expect("probe addr").port();
    drop(listener);

    let config = MetricsEndpointConfig::new("127.0.0.1", port);
    record_service_identity("identity-probe");
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let server = tokio::spawn(serve_prometheus_metrics(config, shutdown_rx));

    let mut body = String::new();
    for _ in 0..50 {
        if let Ok(mut stream) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            stream
                .write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                .await
                .expect("write request");
            stream
                .read_to_string(&mut body)
                .await
                .expect("read response");
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        body.starts_with("HTTP/1.1 200"),
        "unexpected response: {body}"
    );
    assert!(body.contains("flare_service_info{service=\"identity-probe\""));
    assert!(body.contains("flare_service_start_time_seconds"));

    shutdown_tx.send(()).expect("server still running");
    server
        .await
        .expect("server task joins")
        .expect("server exits cleanly");
}

#[test]
fn encode_prometheus_text_exports_registered_metrics() {
    let metrics = MessageOrchestratorMetrics::new();
    metrics.observe_send_stage("mq_publish", "success", Duration::from_millis(3));

    let encoded = encode_prometheus_text().expect("metrics encode succeeds");

    assert!(encoded.contains("message_orchestrator_send_stage_duration_seconds"));
    assert!(encoded.contains("stage=\"mq_publish\""));
}

/// server-core 的 MQ ack 指标注册在默认注册表；/metrics 必须把它带出来，
/// 否则发布门禁的 nack/term 与死信告警永远无数。
#[test]
fn encode_prometheus_text_exports_default_registry_metrics() {
    let probe = IntCounter::new(
        "service_kit_default_registry_probe_total",
        "probe registered in the prometheus default registry",
    )
    .expect("probe metric definition is static");
    prometheus::default_registry()
        .register(Box::new(probe.clone()))
        .expect("probe registers once");
    probe.inc();

    let encoded = encode_prometheus_text().expect("metrics encode succeeds");

    assert!(
        encoded.contains("service_kit_default_registry_probe_total 1"),
        "default registry metric missing from /metrics output"
    );
}

/// 两个注册表里同名的指标族只能输出一次：重复的 `# TYPE` 会让整次抓取失败。
#[test]
fn encode_prometheus_text_keeps_one_family_per_name() {
    let name = "service_kit_duplicate_probe_total";
    let own = IntCounter::new(name, "probe in the service kit registry")
        .expect("probe metric definition is static");
    let default = IntCounter::new(name, "probe in the default registry")
        .expect("probe metric definition is static");
    REGISTRY
        .register(Box::new(own.clone()))
        .expect("probe registers once");
    prometheus::default_registry()
        .register(Box::new(default.clone()))
        .expect("probe registers once");
    own.inc_by(2);
    default.inc_by(5);

    let encoded = encode_prometheus_text().expect("metrics encode succeeds");

    assert_eq!(encoded.matches(&format!("# TYPE {name} ")).count(), 1);
    assert!(encoded.contains(&format!("{name} 2")));
}

/// 面板的 CPU/内存/fd 图依赖进程指标；它们只在 Linux 上由默认注册表提供。
#[cfg(target_os = "linux")]
#[test]
fn encode_prometheus_text_exports_process_metrics_on_linux() {
    let encoded = encode_prometheus_text().expect("metrics encode succeeds");
    for name in [
        "process_cpu_seconds_total",
        "process_resident_memory_bytes",
        "process_open_fds",
        "process_max_fds",
        "process_threads",
    ] {
        assert!(
            encoded.contains(&format!("# TYPE {name} ")),
            "{name} missing from /metrics output"
        );
    }
}
