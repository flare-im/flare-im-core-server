-- ============================================================================
-- Single fresh Core communication schema. Not an existing-database migration.
-- ============================================================================
-- 设计依据:
--   - common/message.proto   (Message, MessageStatus, MessageSource, MessageType, MessageTimeline, MessageReadRecord)
--   - common/conversation.proto (ConversationDetail, ConversationParticipant, ConversationLight/Summary, DevicePresence)
--   - common/event.proto     (Event, EventType, *Event payloads)
--   - common/models.proto    (PinnedMessageInfo, MarkedMessageInfo, EditHistory, Reaction, ThreadInfo)
--   - common/enums.proto     (DeleteType, MarkType, ReactionAction)
--   - storage.proto         (StoreMessage, VisibilityStatus)
--   - flare-capability: hook_configs / hook_executions（Hook 控制面，运行时在 Message Ingest）；capability_*（CapabilityService 策略）
-- 数据库: PostgreSQL + TimescaleDB
-- Business directories, subscriptions and product policy do not belong here.
-- 可选标记 FLARE_EXTRACT:* 仅用于在编辑器中定位第 9 节（Hook+Capability）起止；改该节 DDL 时请保持两标记包住完整 DROP/CREATE。
-- ============================================================================

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ============================================================================
-- 1. 应用与支撑层
-- ============================================================================

-- 应用投影（真源在控制面；核经 flare.control.v1.AppProjectionService 接收，只按 version 幂等写入，业务路径只读）
CREATE TABLE apps (
    app_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended', 'deleting')),
    config JSONB DEFAULT '{}'::jsonb,
    quota JSONB DEFAULT '{}'::jsonb,
    version BIGINT NOT NULL DEFAULT 0,
    projected_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON TABLE apps IS '应用投影表（真源在控制面，核只按 version 幂等写入）';
COMMENT ON COLUMN apps.app_id IS '明确应用通信命名空间；仅接受权威投影，无默认活跃命名空间';
COMMENT ON COLUMN apps.name IS '应用名称';
COMMENT ON COLUMN apps.description IS '应用描述';
COMMENT ON COLUMN apps.status IS '状态：active / suspended / deleting（suspended 与 deleting 都拒绝新连接）';
COMMENT ON COLUMN apps.config IS '控制面透传的 settings_json（品牌 / locale 等，核不解释）';
COMMENT ON COLUMN apps.quota IS '上层配额快照；Core仅解释通信预算core命名空间，其余业务字段透传';
COMMENT ON COLUMN apps.version IS '控制面全局单调版本；收到的 version 不大于本值即丢弃';
COMMENT ON COLUMN apps.projected_at IS '最近一次接受投影的时间';
COMMENT ON COLUMN apps.created_at IS '创建时间';
COMMENT ON COLUMN apps.updated_at IS '更新时间';
CREATE INDEX IF NOT EXISTS idx_apps_status ON apps(status);

CREATE TABLE alert_rules (
    rule_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    condition TEXT NOT NULL,
    threshold TEXT NOT NULL,
    duration_seconds INTEGER NOT NULL DEFAULT 300,
    notification_channels TEXT[],
    enabled BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON TABLE alert_rules IS '告警规则表';
COMMENT ON COLUMN alert_rules.rule_id IS '规则 ID（主键）';
COMMENT ON COLUMN alert_rules.name IS '规则名称';
COMMENT ON COLUMN alert_rules.metric_name IS '指标名称';
COMMENT ON COLUMN alert_rules.condition IS '触发条件';
COMMENT ON COLUMN alert_rules.threshold IS '阈值';
COMMENT ON COLUMN alert_rules.duration_seconds IS '持续时长（秒）';
COMMENT ON COLUMN alert_rules.notification_channels IS '通知渠道列表';
COMMENT ON COLUMN alert_rules.enabled IS '是否启用';
COMMENT ON COLUMN alert_rules.created_at IS '创建时间';
COMMENT ON COLUMN alert_rules.updated_at IS '更新时间';
CREATE INDEX IF NOT EXISTS idx_alert_rules_enabled ON alert_rules(enabled);

CREATE TABLE alert_history (
    alert_id TEXT PRIMARY KEY,
    rule_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    current_value DOUBLE PRECISION NOT NULL,
    threshold TEXT NOT NULL,
    severity TEXT NOT NULL,
    triggered_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    resolved_at TIMESTAMPTZ
);
COMMENT ON TABLE alert_history IS '告警历史表';
COMMENT ON COLUMN alert_history.alert_id IS '告警 ID（主键）';
COMMENT ON COLUMN alert_history.rule_id IS '关联规则 ID';
COMMENT ON COLUMN alert_history.metric_name IS '指标名称';
COMMENT ON COLUMN alert_history.current_value IS '当前指标值';
COMMENT ON COLUMN alert_history.threshold IS '阈值';
COMMENT ON COLUMN alert_history.severity IS '严重程度';
COMMENT ON COLUMN alert_history.triggered_at IS '触发时间';
COMMENT ON COLUMN alert_history.resolved_at IS '恢复时间';
CREATE INDEX IF NOT EXISTS idx_alert_history_triggered_at ON alert_history(triggered_at);

-- ============================================================================
-- 2. Message 聚合根（common/message.proto Message）
-- ============================================================================
-- 与 proto 严格对齐：无 receiver_id，单聊时 channel_id=对方 user_id。
-- FSM: MESSAGE_STATUS_CREATED → SENT → DELIVERED → READ | RECALLED | DELETED_SOFT | DELETED_HARD

CREATE TABLE messages (
    app_id TEXT NOT NULL,
    server_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    client_msg_id TEXT,
    sender_id TEXT NOT NULL,
    sender_name TEXT,
    sender_avatar TEXT,
    channel_id TEXT,
    thread_id TEXT,
    source INT NOT NULL DEFAULT 1,  -- MessageSource: USER=1, SYSTEM=2, BOT=3, ADMIN=4
    seq BIGINT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    conversation_type INT NOT NULL DEFAULT 0,  -- ConversationType: SINGLE=1, GROUP=2, AI=3, SYSTEM=4, CUSTOMER=5, TEMP=6
    message_type INT NOT NULL DEFAULT 0,      -- MessageType 枚举值
    content BYTEA,
    status INT NOT NULL DEFAULT 1,  -- MessageStatus: CREATED=1, SENT=2, PERSISTED=3, FAILED=4, RECALLED=5, DELETED=6
    burn_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    burn_after_read_seconds BIGINT,
    burn_status SMALLINT NOT NULL DEFAULT 0, -- BurnStatus: NONE=0 INIT=1 READ=2 BURN_PENDING=3 BURNED=4 HARD_DELETED=5
    first_read_at BIGINT,
    burn_at BIGINT,
    burned_at BIGINT,
    offline_push_info JSONB,
    extra JSONB DEFAULT '{}'::jsonb,
    extensions JSONB DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    persisted_at TIMESTAMPTZ,
    delivered_at TIMESTAMPTZ,
    PRIMARY KEY (created_at, server_id)
);
COMMENT ON TABLE messages IS 'Message 聚合根（common/message.proto）；一会话一流，seq 主序';
COMMENT ON COLUMN messages.app_id IS '应用 ID（多应用隔离，非 proto 字段）';
COMMENT ON COLUMN messages.server_id IS '服务端消息 ID（全局唯一）';
COMMENT ON COLUMN messages.conversation_id IS '会话 ID';
COMMENT ON COLUMN messages.client_msg_id IS '客户端消息 ID（去重/幂等）';
COMMENT ON COLUMN messages.sender_id IS '发送者 ID';
COMMENT ON COLUMN messages.sender_name IS '发送者昵称（展示用，可选）';
COMMENT ON COLUMN messages.sender_avatar IS '发送者头像 URL（展示用，可选）';
COMMENT ON COLUMN messages.thread_id IS '话题/线程根消息 ID；普通消息为空';
COMMENT ON COLUMN messages.channel_id IS '会话频道 ID：单聊=对方 user_id，群聊=群 ID，频道/话题=对应 ID（proto 无 receiver_id）';
COMMENT ON COLUMN messages.source IS '消息来源：1=USER 2=SYSTEM 3=BOT 4=ADMIN';
COMMENT ON COLUMN messages.seq IS '会话内序列号（读扩散主序）';
COMMENT ON COLUMN messages.timestamp IS '消息时间戳';
COMMENT ON COLUMN messages.conversation_type IS '会话类型：0=UNSPECIFIED 1=SINGLE 2=GROUP 3=AI 4=SYSTEM 5=CUSTOMER 6=TEMP（与 CID 前缀一致）';
COMMENT ON COLUMN messages.message_type IS '消息类型（MessageType 枚举值，见 message.proto）';
COMMENT ON COLUMN messages.content IS '消息体 bytes（按 message_type 解析，见 message_content.proto）';
COMMENT ON COLUMN messages.status IS '协议生命周期：1=CREATED 2=SENT 3=PERSISTED 4=FAILED 5=RECALLED 6=DELETED；投递/已读为用户维度事件';
COMMENT ON COLUMN messages.burn_enabled IS '是否启用阅后即焚';
COMMENT ON COLUMN messages.burn_after_read_seconds IS '首次阅读后多少秒焚毁';
COMMENT ON COLUMN messages.burn_status IS '阅后即焚状态：0=NONE 1=INIT 2=READ 3=BURN_PENDING 4=BURNED 5=HARD_DELETED';
COMMENT ON COLUMN messages.first_read_at IS '首次真实阅读时间（Unix 秒，服务端写入）';
COMMENT ON COLUMN messages.burn_at IS 'Active（burn_status=2）记录服务端保留截止时间（Unix 毫秒）。已调度的清理任务使用 Unix 秒。';
COMMENT ON COLUMN messages.burned_at IS '实际焚毁时间（Unix 秒）';
COMMENT ON COLUMN messages.offline_push_info IS '离线推送展示（OfflinePushInfo JSON）';
COMMENT ON COLUMN messages.extra IS '扩展键值（仅用于非稳定扩展语义）';
COMMENT ON COLUMN messages.extensions IS '业务扩展（key 建议命名空间）';
COMMENT ON COLUMN messages.created_at IS '入库时间（Hypertable 分区键）';
COMMENT ON COLUMN messages.persisted_at IS '持久化完成时间（MessageTimeline.persisted_at）';
COMMENT ON COLUMN messages.delivered_at IS '投递时间（MessageTimeline.delivered_at）';
-- TimescaleDB: 唯一索引必须包含分区列 created_at
CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_app_server_id ON messages(app_id, server_id, created_at);
CREATE INDEX IF NOT EXISTS idx_messages_app_conv_seq ON messages(app_id, conversation_id, seq);
CREATE INDEX IF NOT EXISTS idx_messages_conversation_ts ON messages(app_id, conversation_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_messages_sender_client ON messages(app_id, sender_id, client_msg_id) WHERE client_msg_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_burn_due ON messages(app_id, burn_status, burn_at) WHERE burn_status = 3 AND burn_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_app_timestamp ON messages(app_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_messages_app_sender_timestamp ON messages(app_id, sender_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_messages_app_message_type_timestamp ON messages(app_id, message_type, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_messages_app_status_timestamp ON messages(app_id, status, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_messages_app_source_timestamp ON messages(app_id, source, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_messages_app_channel_timestamp ON messages(app_id, channel_id, timestamp DESC) WHERE channel_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_app_thread_seq ON messages(app_id, thread_id, seq) WHERE thread_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_app_persisted_at ON messages(app_id, persisted_at DESC) WHERE persisted_at IS NOT NULL;

SELECT create_hypertable('messages', 'created_at', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);

-- 非 hypertable 的 durable write ledger：Timescale 唯一索引必须包含分区列，
-- 因此消息 ID 的最终幂等屏障放在普通表中。
CREATE TABLE message_write_ledger (
    app_id TEXT NOT NULL,
    server_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    write_state TEXT NOT NULL DEFAULT 'broker_accepted',
    archive_persisted_at TIMESTAMPTZ,
    storage_persisted_at TIMESTAMPTZ,
    wal_cleaned_at TIMESTAMPTZ,
    ack_published_at TIMESTAMPTZ,
    failed_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, server_id)
);
COMMENT ON TABLE message_write_ledger IS '消息写入幂等账本：保障 server_id 级 durable 去重';
COMMENT ON COLUMN message_write_ledger.app_id IS '应用 ID';
COMMENT ON COLUMN message_write_ledger.server_id IS '服务端消息 ID';
COMMENT ON COLUMN message_write_ledger.conversation_id IS '会话 ID';
COMMENT ON COLUMN message_write_ledger.seq IS '会话内序列号';
COMMENT ON COLUMN message_write_ledger.write_state IS '写入状态：broker_accepted/archive_persisted/storage_persisted/wal_cleaned/ack_published/*_failed';
COMMENT ON COLUMN message_write_ledger.last_error IS '最后一次写链路错误，用于恢复和管理端诊断';
CREATE INDEX IF NOT EXISTS idx_message_write_ledger_conversation_seq
    ON message_write_ledger(app_id, conversation_id, seq);
CREATE INDEX IF NOT EXISTS idx_message_write_ledger_app_updated
    ON message_write_ledger(app_id, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_message_write_ledger_app_state_updated
    ON message_write_ledger(app_id, write_state, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_message_write_ledger_failed_updated
    ON message_write_ledger(app_id, updated_at DESC)
    WHERE failed_at IS NOT NULL;

-- ============================================================================
-- 3. 事件流（common/event.proto Event, EventType）
-- ============================================================================

CREATE TABLE events (
    app_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    event_type INT NOT NULL,  -- EventType: EVENT_MESSAGE=1, EVENT_MESSAGE_RECALL=2, ...
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    operator_id TEXT,
    request_id TEXT,
    event_seq BIGINT,
    payload BYTEA,
    PRIMARY KEY (app_id, conversation_id, seq)
);
COMMENT ON TABLE events IS '领域事件流（common/event.proto）；Sync 读本表返回 EventEnvelope';
COMMENT ON COLUMN events.app_id IS '应用 ID';
COMMENT ON COLUMN events.conversation_id IS '会话 ID';
COMMENT ON COLUMN events.seq IS '会话内事件序列号（主序）';
COMMENT ON COLUMN events.event_type IS '事件类型：1=EVENT_MESSAGE 2=RECALL 3=EDIT 4=DELETE 5=READ_RECEIPT … 见 EventType';
COMMENT ON COLUMN events.created_at IS '事件产生时间';
COMMENT ON COLUMN events.operator_id IS '操作者 user_id';
COMMENT ON COLUMN events.request_id IS '上行请求 ID（与 OperationResponse 关联）';
COMMENT ON COLUMN events.event_seq IS '关联消息 seq（如反应/置顶针对的 message）';
COMMENT ON COLUMN events.payload IS 'Event.payload oneof 序列化（按 event_type 解析为 Message/MessageRecallEvent/...）';
-- 这里曾经再建一个 idx_events_stream(app_id, conversation_id, seq)，
-- 与上面的 PRIMARY KEY 定义完全相同：同一份索引被维护两遍，白白翻倍写入成本
-- （events 是本库写入最频繁的表，线上 58 万行里 99.8% 是已读回执）。
-- 主键索引已经覆盖全部按 (应用, 会话, seq) 的查询，实测高水位查询与增量同步
-- 都走 idx_events_stream/主键的 Index Only Scan，删掉冗余的那个不影响任何查询。
CREATE INDEX IF NOT EXISTS idx_events_app_conversation_event_seq_type
    ON events(app_id, conversation_id, event_seq, event_type, seq)
    WHERE event_seq IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_events_created_at ON events(app_id, created_at DESC);

CREATE TABLE message_export_tasks (
    app_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ NOT NULL,
    filters JSONB NOT NULL DEFAULT '[]'::jsonb,
    requested_by TEXT,
    request_id TEXT,
    trace_id TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    object_key TEXT,
    row_count BIGINT,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (app_id, task_id)
);
COMMENT ON TABLE message_export_tasks IS 'Admin 消息导出任务；HTTP/gRPC 只登记任务，后续 worker 生成对象文件';
CREATE INDEX IF NOT EXISTS idx_message_export_tasks_status_created
    ON message_export_tasks(app_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_message_export_tasks_conversation_time
    ON message_export_tasks(app_id, conversation_id, start_time, end_time);

-- ============================================================================
-- 4. Message 旁路表（common/models.proto, MessageReadRecord）
-- ============================================================================

CREATE TABLE message_edit_history (
    id BIGSERIAL PRIMARY KEY,
    app_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    edit_version INT NOT NULL,
    content BYTEA NOT NULL,
    editor_id TEXT NOT NULL,
    edited_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reason TEXT,
    show_edited_mark BOOLEAN DEFAULT TRUE,
    UNIQUE(app_id, message_id, edit_version)
);
COMMENT ON TABLE message_edit_history IS '编辑历史（EditHistory）；QueryMessageEditHistory';
COMMENT ON COLUMN message_edit_history.id IS '自增主键';
COMMENT ON COLUMN message_edit_history.app_id IS '应用 ID';
COMMENT ON COLUMN message_edit_history.message_id IS '消息 server_id';
COMMENT ON COLUMN message_edit_history.edit_version IS '编辑版本号（从 1 递增）';
COMMENT ON COLUMN message_edit_history.content IS '该版本内容（protobuf 编码）';
COMMENT ON COLUMN message_edit_history.editor_id IS '编辑者 user_id';
COMMENT ON COLUMN message_edit_history.edited_at IS '编辑时间';
COMMENT ON COLUMN message_edit_history.reason IS '编辑原因（可选）';
COMMENT ON COLUMN message_edit_history.show_edited_mark IS '是否展示「已编辑」';
CREATE INDEX IF NOT EXISTS idx_message_edit_history_app_message ON message_edit_history(app_id, message_id);

CREATE TABLE message_read_records (
    id BIGSERIAL PRIMARY KEY,
    app_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    read_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    burned_at TIMESTAMPTZ,
    UNIQUE(app_id, message_id, user_id)
);
COMMENT ON TABLE message_read_records IS '已读记录（MessageReadRecord）；QueryMessageReadList';
COMMENT ON COLUMN message_read_records.id IS '自增主键';
COMMENT ON COLUMN message_read_records.app_id IS '应用 ID';
COMMENT ON COLUMN message_read_records.message_id IS '消息 server_id';
COMMENT ON COLUMN message_read_records.user_id IS '已读用户 ID';
COMMENT ON COLUMN message_read_records.read_at IS '已读时间';
COMMENT ON COLUMN message_read_records.burned_at IS '阅后即焚已烧毁时间（可选）';
CREATE INDEX IF NOT EXISTS idx_message_read_records_app_message ON message_read_records(app_id, message_id);

CREATE TABLE message_visibility (
    id BIGSERIAL PRIMARY KEY,
    app_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    user_id TEXT NOT NULL DEFAULT '',
    scope INT NOT NULL DEFAULT 1,           -- DeleteScope: USER_PRIVATE=1, CONVERSATION_GLOBAL=2
    visibility_status INT NOT NULL DEFAULT 0,  -- VisibilityStatus: VISIBLE=0, HIDDEN=1, DELETED=2
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (
        (scope = 1 AND user_id <> '')
        OR (scope = 2 AND user_id = '')
    ),
    UNIQUE(app_id, message_id, user_id, scope)
);
COMMENT ON TABLE message_visibility IS '用户维度消息可见性（storage.proto VisibilityStatus）';
COMMENT ON COLUMN message_visibility.id IS '自增主键';
COMMENT ON COLUMN message_visibility.app_id IS '应用 ID';
COMMENT ON COLUMN message_visibility.message_id IS '消息 server_id';
COMMENT ON COLUMN message_visibility.user_id IS '用户 ID（scope=2 时为空串）';
COMMENT ON COLUMN message_visibility.scope IS '删除作用域：1=仅自己 2=所有人';
COMMENT ON COLUMN message_visibility.visibility_status IS '可见性：0=VISIBLE 1=HIDDEN 2=DELETED';
COMMENT ON COLUMN message_visibility.changed_at IS '状态变更时间';
CREATE INDEX IF NOT EXISTS idx_message_visibility_app_user ON message_visibility(app_id, user_id);
CREATE INDEX IF NOT EXISTS idx_message_visibility_app_message_scope ON message_visibility(app_id, message_id, scope);

CREATE TABLE message_reactions (
    id BIGSERIAL PRIMARY KEY,
    app_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    emoji TEXT NOT NULL,
    user_ids TEXT[] NOT NULL DEFAULT '{}',
    count INT NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(app_id, message_id, emoji)
);
COMMENT ON TABLE message_reactions IS '反应（Reaction）；QueryMessageReactions';
COMMENT ON COLUMN message_reactions.id IS '自增主键';
COMMENT ON COLUMN message_reactions.app_id IS '应用 ID';
COMMENT ON COLUMN message_reactions.message_id IS '消息 server_id';
COMMENT ON COLUMN message_reactions.emoji IS '表情标识（如 👍）';
COMMENT ON COLUMN message_reactions.user_ids IS '点了该表情的用户 ID 列表';
COMMENT ON COLUMN message_reactions.count IS '该表情被点击次数';
COMMENT ON COLUMN message_reactions.last_updated IS '最后更新时间';
COMMENT ON COLUMN message_reactions.created_at IS '首次添加时间';
CREATE INDEX IF NOT EXISTS idx_message_reactions_app_message ON message_reactions(app_id, message_id);

-- 插件实体共享状态：实体绑定与每条插件卡片的最新共享状态。
CREATE TABLE plugin_entity_bindings (
    app_id TEXT NOT NULL,
    plugin_id TEXT NOT NULL,
    entity TEXT NOT NULL,
    server_msg_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    contribution_id TEXT NOT NULL,
    published_version BIGINT NOT NULL DEFAULT 0,
    recalled_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT plugin_entity_bindings_pkey PRIMARY KEY (app_id, plugin_id, entity, server_msg_id),
    CONSTRAINT plugin_entity_bindings_app_check
        CHECK (char_length(app_id) BETWEEN 1 AND 256 AND app_id <> '*'),
    CONSTRAINT plugin_entity_bindings_plugin_check
        CHECK (char_length(plugin_id) BETWEEN 1 AND 128 AND char_length(contribution_id) BETWEEN 1 AND 160),
    CONSTRAINT plugin_entity_bindings_entity_check
        CHECK (entity ~ '^[A-Za-z0-9._:-]{1,128}$'),
    CONSTRAINT plugin_entity_bindings_message_check
        CHECK (char_length(server_msg_id) BETWEEN 1 AND 256 AND char_length(conversation_id) BETWEEN 1 AND 256),
    CONSTRAINT plugin_entity_bindings_version_check
        CHECK (published_version >= 0)
);
CREATE INDEX idx_plugin_entity_bindings_message
    ON plugin_entity_bindings(app_id, server_msg_id);
CREATE TABLE message_plugin_states (
    app_id TEXT NOT NULL,
    server_msg_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    plugin_id TEXT NOT NULL,
    entity TEXT NOT NULL,
    version BIGINT NOT NULL,
    values_json TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT message_plugin_states_pkey PRIMARY KEY (app_id, server_msg_id),
    CONSTRAINT message_plugin_states_version_check CHECK (version > 0),
    CONSTRAINT message_plugin_states_values_check CHECK (octet_length(values_json) <= 8192)
);
COMMENT ON TABLE plugin_entity_bindings IS '插件实体绑定：插件卡片落库时由 Storage Writer 按目录投影的 entityPath 登记；Capability 只给已绑定的实体发布共享状态，published_version 以比较并设置单调抬高';
COMMENT ON TABLE message_plugin_states IS '插件卡片最新共享状态（EVENT_MESSAGE_PLUGIN_STATE）：每条消息一行，按版本单调覆盖；读侧挂到 extra.pluginSharedStateJson / pluginSharedStateVersion';

-- Card recall/post failure recovery is part of the current initial model.
-- Runtime workers must be able to start on a freshly initialized database.
CREATE TABLE plugin_entity_lifecycle_outbox (
    id BIGSERIAL PRIMARY KEY,
    app_id TEXT NOT NULL,
    plugin_id TEXT NOT NULL,
    contribution_id TEXT NOT NULL,
    entity TEXT NOT NULL,
    reason TEXT NOT NULL,
    server_msg_id TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    unconfirmed BOOLEAN NOT NULL DEFAULT FALSE
        CONSTRAINT plugin_entity_lifecycle_outbox_unconfirmed_check
        CHECK (NOT unconfirmed OR reason = 'post_failed'),
    CONSTRAINT plugin_entity_lifecycle_outbox_entity_key UNIQUE (app_id, plugin_id, entity, reason),
    CONSTRAINT plugin_entity_lifecycle_outbox_app_check
        CHECK (char_length(app_id) BETWEEN 1 AND 256 AND app_id <> '*'),
    CONSTRAINT plugin_entity_lifecycle_outbox_plugin_check
        CHECK (char_length(plugin_id) BETWEEN 1 AND 128 AND char_length(contribution_id) BETWEEN 1 AND 160),
    CONSTRAINT plugin_entity_lifecycle_outbox_entity_check
        CHECK (entity ~ '^[A-Za-z0-9._:-]{1,128}$'),
    CONSTRAINT plugin_entity_lifecycle_outbox_reason_check CHECK (reason IN ('recalled', 'post_failed')),
    CONSTRAINT plugin_entity_lifecycle_outbox_message_check
        CHECK (server_msg_id IS NULL OR char_length(server_msg_id) BETWEEN 1 AND 256),
    CONSTRAINT plugin_entity_lifecycle_outbox_status_check
        CHECK (status IN ('pending', 'delivered', 'skipped', 'abandoned')),
    CONSTRAINT plugin_entity_lifecycle_outbox_error_check CHECK (last_error IS NULL OR char_length(last_error) <= 512)
);
CREATE INDEX idx_plugin_entity_lifecycle_outbox_due
    ON plugin_entity_lifecycle_outbox(next_attempt_at) WHERE status = 'pending';

CREATE TABLE pinned_messages (
    id BIGSERIAL PRIMARY KEY,
    app_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    pinned_by TEXT NOT NULL,
    scope INTEGER NOT NULL DEFAULT 0,
    owner_user_id TEXT NOT NULL DEFAULT '',
    pinned_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expire_at TIMESTAMPTZ,
    reason TEXT,
    UNIQUE(app_id, conversation_id, message_id, scope, owner_user_id)
);
COMMENT ON TABLE pinned_messages IS '置顶消息（PinnedMessageInfo）；PinEvent/UnpinEvent';
COMMENT ON COLUMN pinned_messages.id IS '自增主键';
COMMENT ON COLUMN pinned_messages.app_id IS '应用 ID';
COMMENT ON COLUMN pinned_messages.message_id IS '被置顶消息的 server_id';
COMMENT ON COLUMN pinned_messages.conversation_id IS '会话 ID';
COMMENT ON COLUMN pinned_messages.pinned_by IS '置顶操作者 user_id';
COMMENT ON COLUMN pinned_messages.scope IS '置顶作用域：0=会话全员，1=当前用户私有';
COMMENT ON COLUMN pinned_messages.owner_user_id IS '私有置顶归属用户；会话全员置顶为空';
COMMENT ON COLUMN pinned_messages.pinned_at IS '置顶时间';
COMMENT ON COLUMN pinned_messages.expire_at IS '置顶过期时间（空=长期）';
COMMENT ON COLUMN pinned_messages.reason IS '置顶说明';
CREATE INDEX IF NOT EXISTS idx_pinned_messages_app_conversation ON pinned_messages(app_id, conversation_id, scope, owner_user_id);

CREATE TABLE marked_messages (
    id BIGSERIAL PRIMARY KEY,
    app_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    mark_type INT NOT NULL,  -- MarkType: IMPORTANT=1, TODO=2, DONE=3, CUSTOM=4
    color TEXT,
    marked_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(app_id, message_id, user_id, mark_type)
);
COMMENT ON TABLE marked_messages IS '消息标记（MarkedMessageInfo）；MarkEvent/UnmarkEvent';
COMMENT ON COLUMN marked_messages.id IS '自增主键';
COMMENT ON COLUMN marked_messages.app_id IS '应用 ID';
COMMENT ON COLUMN marked_messages.message_id IS '被标记消息的 server_id';
COMMENT ON COLUMN marked_messages.user_id IS '标记归属用户';
COMMENT ON COLUMN marked_messages.conversation_id IS '会话 ID';
COMMENT ON COLUMN marked_messages.mark_type IS '标记类型：1=IMPORTANT 2=TODO 3=DONE 4=CUSTOM';
COMMENT ON COLUMN marked_messages.color IS '自定义颜色（如 #FF0000）';
COMMENT ON COLUMN marked_messages.marked_at IS '标记时间';
CREATE INDEX IF NOT EXISTS idx_marked_messages_app_user ON marked_messages(app_id, user_id);

CREATE TABLE message_operation_history (
    id BIGSERIAL PRIMARY KEY,
    app_id TEXT NOT NULL,
    conversation_id TEXT,
    seq BIGINT,
    message_id TEXT NOT NULL,
    operation_type TEXT NOT NULL,
    operator_id TEXT NOT NULL DEFAULT '',
    target_user_id TEXT DEFAULT '',
    operation_data JSONB DEFAULT '{}'::jsonb,
    timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    metadata JSONB DEFAULT '{}'::jsonb
);
COMMENT ON TABLE message_operation_history IS '操作历史（Event 序列化/索引）；QueryMessageEvents 等';
COMMENT ON COLUMN message_operation_history.id IS '自增主键';
COMMENT ON COLUMN message_operation_history.app_id IS '应用 ID';
COMMENT ON COLUMN message_operation_history.message_id IS '消息 server_id';
COMMENT ON COLUMN message_operation_history.operation_type IS '操作类型（与 EventType 对应）';
COMMENT ON COLUMN message_operation_history.operator_id IS '操作者 user_id';
COMMENT ON COLUMN message_operation_history.target_user_id IS '目标用户 ID（如软删生效用户）';
COMMENT ON COLUMN message_operation_history.operation_data IS '操作数据（如 event_base64 或 JSON）';
COMMENT ON COLUMN message_operation_history.timestamp IS '操作时间';
COMMENT ON COLUMN message_operation_history.metadata IS '扩展元数据';
CREATE INDEX IF NOT EXISTS idx_message_operation_history_app_message ON message_operation_history(app_id, message_id);
CREATE UNIQUE INDEX idx_message_operation_history_event_identity
 ON message_operation_history(app_id,conversation_id,seq,message_id) WHERE seq IS NOT NULL;

-- ============================================================================
-- 5. 话题/子线程（common/models.proto ThreadInfo）
-- ============================================================================

CREATE TABLE threads (
    app_id TEXT NOT NULL,
    id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    root_message_id TEXT NOT NULL,
    title TEXT,
    creator_id TEXT NOT NULL,
    reply_count INT NOT NULL DEFAULT 0,
    last_reply_at TIMESTAMPTZ,
    last_reply_id TEXT,
    last_reply_user_id TEXT,
    participant_count INT NOT NULL DEFAULT 0,
    is_pinned BOOLEAN NOT NULL DEFAULT FALSE,
    is_locked BOOLEAN NOT NULL DEFAULT FALSE,
    is_archived BOOLEAN NOT NULL DEFAULT FALSE,
    extra JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, id)
);
COMMENT ON TABLE threads IS '话题/子线程（ThreadInfo）；与 PostgresThreadRepository 当前查询列对齐';
COMMENT ON COLUMN threads.app_id IS '应用 ID（主键的一部分）';
COMMENT ON COLUMN threads.id IS '话题 ID，通常等于 root_message_id';
COMMENT ON COLUMN threads.conversation_id IS '所属会话 ID';
COMMENT ON COLUMN threads.root_message_id IS '根消息 server_id（话题入口）';
COMMENT ON COLUMN threads.title IS '话题标题';
COMMENT ON COLUMN threads.creator_id IS '创建者 user_id';
COMMENT ON COLUMN threads.reply_count IS '回复数';
COMMENT ON COLUMN threads.last_reply_at IS '最后回复时间';
COMMENT ON COLUMN threads.last_reply_id IS '最后回复消息 ID';
COMMENT ON COLUMN threads.last_reply_user_id IS '最后回复用户 ID';
COMMENT ON COLUMN threads.participant_count IS '参与用户数';
COMMENT ON COLUMN threads.is_pinned IS '是否置顶';
COMMENT ON COLUMN threads.is_locked IS '是否锁定';
COMMENT ON COLUMN threads.is_archived IS '是否归档';
COMMENT ON COLUMN threads.extra IS '扩展属性';
COMMENT ON COLUMN threads.created_at IS '创建时间';
COMMENT ON COLUMN threads.updated_at IS '更新时间';
CREATE INDEX IF NOT EXISTS idx_threads_conversation_id ON threads(app_id, conversation_id);
CREATE INDEX IF NOT EXISTS idx_threads_root_message_id ON threads(root_message_id);
CREATE INDEX IF NOT EXISTS idx_threads_creator_id ON threads(creator_id);
CREATE INDEX IF NOT EXISTS idx_threads_last_reply_at ON threads(last_reply_at DESC);
CREATE INDEX IF NOT EXISTS idx_threads_is_pinned ON threads(is_pinned) WHERE is_pinned = TRUE;
CREATE INDEX IF NOT EXISTS idx_threads_is_archived ON threads(is_archived) WHERE is_archived = FALSE;

CREATE TABLE thread_participants (
    app_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    first_participated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_participated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reply_count INT NOT NULL DEFAULT 0,
    is_muted BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, thread_id, user_id)
);
COMMENT ON TABLE thread_participants IS '话题参与者表；用于话题通知、参与者数与静音状态';
COMMENT ON COLUMN thread_participants.app_id IS '应用 ID（主键的一部分）';
COMMENT ON COLUMN thread_participants.thread_id IS '话题 ID';
COMMENT ON COLUMN thread_participants.user_id IS '用户 ID';
COMMENT ON COLUMN thread_participants.first_participated_at IS '首次参与时间';
COMMENT ON COLUMN thread_participants.last_participated_at IS '最后参与时间';
COMMENT ON COLUMN thread_participants.reply_count IS '该用户在此话题的回复数';
COMMENT ON COLUMN thread_participants.is_muted IS '是否静音';
COMMENT ON COLUMN thread_participants.updated_at IS '更新时间';
CREATE INDEX IF NOT EXISTS idx_thread_participants_user_id ON thread_participants(app_id, user_id);
CREATE INDEX IF NOT EXISTS idx_thread_participants_last_participated_at ON thread_participants(last_participated_at DESC);

-- ============================================================================
-- 6. 会话写模型（common/conversation.proto ConversationDetail, ConversationParticipant）
-- ============================================================================


CREATE TABLE conversations (
    app_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    conversation_type INT NOT NULL DEFAULT 0,  -- ConversationType: SINGLE=1, GROUP=2, AI=3, SYSTEM=4, CUSTOMER=5, TEMP=6（与 CID 前缀一致）
    business_type TEXT NOT NULL DEFAULT '',
    display_name TEXT,
    avatar_url TEXT,
    description TEXT,
    announcement TEXT,
    announcement_updated_at TIMESTAMPTZ,
    announcement_updated_by TEXT,
    visibility INT NOT NULL DEFAULT 0,  -- ConversationVisibility: PRIVATE=1, APP=2, PUBLIC=3
    lifecycle_state TEXT NOT NULL DEFAULT 'active',  -- ConversationLifecycleState
    policy JSONB DEFAULT '{}'::jsonb,  -- ConversationPolicy
    attributes JSONB DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    last_message_seq BIGINT,
    history_cleared_through_seq BIGINT NOT NULL DEFAULT 0,
    member_count INT DEFAULT 0,
    channel_id TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (app_id, conversation_id)
);
COMMENT ON TABLE conversations IS '会话元数据（ConversationDetail）';
COMMENT ON COLUMN conversations.app_id IS '应用 ID';
COMMENT ON COLUMN conversations.conversation_id IS '会话 ID（主键）';
COMMENT ON COLUMN conversations.conversation_type IS '会话类型：0=UNSPECIFIED 1=SINGLE 2=GROUP 3=AI 4=SYSTEM 5=CUSTOMER 6=TEMP（与 CID 前缀一致）';
COMMENT ON COLUMN conversations.business_type IS '业务类型';
COMMENT ON COLUMN conversations.display_name IS '展示名称';
COMMENT ON COLUMN conversations.avatar_url IS '头像 URL';
COMMENT ON COLUMN conversations.description IS '会话描述';
COMMENT ON COLUMN conversations.announcement IS '会话公告';
COMMENT ON COLUMN conversations.announcement_updated_at IS '公告更新时间';
COMMENT ON COLUMN conversations.announcement_updated_by IS '公告更新人 user_id';
COMMENT ON COLUMN conversations.visibility IS '可见性：0=UNSPECIFIED 1=PRIVATE 2=APP 3=PUBLIC';
COMMENT ON COLUMN conversations.lifecycle_state IS '生命周期：active / suspended / archived / deleted';
COMMENT ON COLUMN conversations.policy IS 'ConversationPolicy（conflict_resolution, max_devices, allow_*）';
COMMENT ON COLUMN conversations.attributes IS '会话属性（JSON）';
COMMENT ON COLUMN conversations.created_at IS '创建时间';
COMMENT ON COLUMN conversations.updated_at IS '更新时间';
COMMENT ON COLUMN conversations.last_message_seq IS '最后一条消息的 seq（未读数计算）';
COMMENT ON COLUMN conversations.history_cleared_through_seq IS '全员历史清除的序列截止；只展示高于此值的消息';
COMMENT ON COLUMN conversations.member_count IS '⚠️ 未维护，恒为默认值 0——没有任何写入路径会更新它。服务端所有读路径都实时 COUNT(*) conversation_participants 算成员数，不读这一列。别把它当权威数据。';
COMMENT ON COLUMN conversations.channel_id IS '路由频道：单聊库中为空（读模型组装对端 user_id）；群/频道等为消息 channel_id（如群业务 ID）';
CREATE INDEX IF NOT EXISTS idx_conversations_app_updated ON conversations(app_id, updated_at DESC);

CREATE TABLE conversation_participants (
    app_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    roles TEXT[] DEFAULT '{}',
    muted BOOLEAN DEFAULT FALSE,
    pinned BOOLEAN DEFAULT FALSE,
    attributes JSONB DEFAULT '{}'::jsonb,
    joined_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    nickname TEXT,
    last_read_seq BIGINT DEFAULT 0,
    last_sync_seq BIGINT DEFAULT 0,
    unread_count INT DEFAULT 0,
    is_deleted BOOLEAN DEFAULT FALSE,
    mute_until TIMESTAMPTZ,
    is_archived BOOLEAN NOT NULL DEFAULT FALSE,
    settings_version BIGINT NOT NULL DEFAULT 0,
    draft TEXT,
    quit_at TIMESTAMPTZ,
    visible_from_seq BIGINT NOT NULL DEFAULT 0,
    history_cleared_through_seq BIGINT NOT NULL DEFAULT 0,
    mention_only BOOLEAN NOT NULL DEFAULT FALSE,
    notify_all BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, conversation_id, user_id),
    FOREIGN KEY (app_id, conversation_id) REFERENCES conversations(app_id, conversation_id) ON DELETE CASCADE
);
COMMENT ON TABLE conversation_participants IS '参与者（ConversationParticipant）+ 读模型未读/游标（ConversationLight/Summary）';
COMMENT ON COLUMN conversation_participants.app_id IS '应用 ID';
COMMENT ON COLUMN conversation_participants.conversation_id IS '会话 ID';
COMMENT ON COLUMN conversation_participants.user_id IS '用户 ID';
COMMENT ON COLUMN conversation_participants.roles IS '角色列表（owner, admin, member 等）';
COMMENT ON COLUMN conversation_participants.muted IS '是否静音';
COMMENT ON COLUMN conversation_participants.pinned IS '是否置顶';
COMMENT ON COLUMN conversation_participants.attributes IS '参与者属性（JSON）';
COMMENT ON COLUMN conversation_participants.joined_at IS '加入时间';
COMMENT ON COLUMN conversation_participants.nickname IS '群昵称';
COMMENT ON COLUMN conversation_participants.last_read_seq IS '已读到的 seq（未读数 = max_seq - last_read_seq）';
COMMENT ON COLUMN conversation_participants.last_sync_seq IS 'Sync 游标 last_seq';
COMMENT ON COLUMN conversation_participants.unread_count IS '未读数（冗余）';
COMMENT ON COLUMN conversation_participants.is_deleted IS '用户侧删除会话（软删）';
COMMENT ON COLUMN conversation_participants.mute_until IS '静音截止时间（空=长期免打扰）';
COMMENT ON COLUMN conversation_participants.quit_at IS '退出时间（NULL=仍在会话中）';
COMMENT ON COLUMN conversation_participants.mention_only IS '只接收提到我的消息：其余消息照常投递，但不产生离线推送。与 muted 正交';
COMMENT ON COLUMN conversation_participants.notify_all IS '大群里显式开启「全部消息通知」：进入该会话的通知订阅者，按会话限频的波次推送';
COMMENT ON COLUMN conversation_participants.visible_from_seq IS '该成员可见的历史下限：只能读到 seq > 此值的消息；0=不限。业务层（如群历史可见性策略）决定是否设值';
COMMENT ON COLUMN conversation_participants.history_cleared_through_seq IS '个人历史清除的序列截止；只展示高于此值的消息';
COMMENT ON COLUMN conversation_participants.created_at IS '创建时间';
COMMENT ON COLUMN conversation_participants.updated_at IS '更新时间';
CREATE INDEX IF NOT EXISTS idx_conversation_participants_app_user ON conversation_participants(app_id, user_id, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_conversation_participants_app_conv ON conversation_participants(app_id, conversation_id);
-- 成员预览 LATERAL 与成员分页 keyset 游标都按 (joined_at, user_id) 排序取数；
-- 没有这个索引就会退化成对全会话成员做 top-N heapsort（十万人群实测 106ms/会话）。
CREATE INDEX IF NOT EXISTS idx_conversation_participants_conv_joined ON conversation_participants(app_id, conversation_id, joined_at, user_id);
-- 推送按会话枚举「全部消息通知」的订阅者：部分索引只收 notify_all 为真的行，开启的人很少。
CREATE INDEX IF NOT EXISTS idx_conversation_participants_notify_all ON conversation_participants(app_id, conversation_id, user_id) WHERE notify_all;

CREATE TABLE user_notification_settings (
    app_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    quiet_start_minute SMALLINT,
    quiet_end_minute SMALLINT,
    quiet_weekdays SMALLINT NOT NULL DEFAULT 0,
    quiet_allow_mentions BOOLEAN NOT NULL DEFAULT FALSE,
    preview SMALLINT NOT NULL DEFAULT 0,
    multi_device SMALLINT NOT NULL DEFAULT 0,
    foreground_alerts BOOLEAN NOT NULL DEFAULT TRUE,
    sound BOOLEAN NOT NULL DEFAULT TRUE,
    vibration BOOLEAN NOT NULL DEFAULT TRUE,
    settings_version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, user_id),
    CONSTRAINT user_notification_settings_quiet_pair
        CHECK ((quiet_start_minute IS NULL) = (quiet_end_minute IS NULL)),
    CONSTRAINT user_notification_settings_quiet_range
        CHECK (quiet_start_minute BETWEEN 0 AND 1439 AND quiet_end_minute BETWEEN 0 AND 1439),
    CONSTRAINT user_notification_settings_weekdays
        CHECK (quiet_weekdays BETWEEN 0 AND 127),
    CONSTRAINT user_notification_settings_preview
        CHECK (preview BETWEEN 0 AND 3),
    CONSTRAINT user_notification_settings_multi_device
        CHECK (multi_device BETWEEN 0 AND 3),
    CONSTRAINT user_notification_settings_version
        CHECK (settings_version >= 0)
);
COMMENT ON TABLE user_notification_settings IS '用户级通知设置（UserNotificationSettings）：勿扰时段、通知预览、多端提示策略；没有行即默认值';
COMMENT ON COLUMN user_notification_settings.quiet_start_minute IS '勿扰开始，设备当地时间一天中的分钟 0..1439；与 quiet_end_minute 同为 NULL 表示没有勿扰时段';
COMMENT ON COLUMN user_notification_settings.quiet_end_minute IS '勿扰结束分钟；等于开始表示全天，小于开始表示跨零点';
COMMENT ON COLUMN user_notification_settings.quiet_weekdays IS '勿扰生效的星期，按位 bit0 周一 … bit6 周日；0 表示每天';
COMMENT ON COLUMN user_notification_settings.quiet_allow_mentions IS '勿扰时段内点名到我的消息照常响铃';
COMMENT ON COLUMN user_notification_settings.preview IS 'NotificationPreview 枚举值：0 未指定（按完整）、1 完整、2 只显示发送者、3 隐藏';
COMMENT ON COLUMN user_notification_settings.multi_device IS 'MultiDeviceAlertPolicy 枚举值：0 未指定（按延迟）、1 延迟、2 立即、3 只更新角标';
COMMENT ON COLUMN user_notification_settings.settings_version IS '设置版本，每次写入加一；客户端带 base_settings_version 做乐观并发';

-- ============================================================================
-- 7. Sync 游标（common/sync.proto）
-- ============================================================================

CREATE TABLE user_sync_cursor (
    app_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    last_synced_seq BIGINT NOT NULL DEFAULT 0,
    last_synced_ts BIGINT NOT NULL DEFAULT 0,
    device_id TEXT,
    version INT DEFAULT 1,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, user_id, conversation_id)
);
COMMENT ON TABLE user_sync_cursor IS '按会话 Sync 游标（last_seq）';
COMMENT ON COLUMN user_sync_cursor.app_id IS '应用 ID';
COMMENT ON COLUMN user_sync_cursor.user_id IS '用户 ID';
COMMENT ON COLUMN user_sync_cursor.conversation_id IS '会话 ID';
COMMENT ON COLUMN user_sync_cursor.last_synced_seq IS '最后同步的 seq';
COMMENT ON COLUMN user_sync_cursor.last_synced_ts IS '最后同步时间戳（毫秒）';
COMMENT ON COLUMN user_sync_cursor.device_id IS '设备 ID（可选，设备级游标）';
COMMENT ON COLUMN user_sync_cursor.version IS '版本号（乐观锁）';
COMMENT ON COLUMN user_sync_cursor.created_at IS '创建时间';
COMMENT ON COLUMN user_sync_cursor.updated_at IS '更新时间';
CREATE INDEX IF NOT EXISTS idx_user_sync_cursor_app_user ON user_sync_cursor(app_id, user_id);

-- ============================================================================
-- 8. 媒体资产（common/metadata.proto MediaAttachment 等）
-- ============================================================================


CREATE TABLE media_assets (
    app_id TEXT NOT NULL,
    file_id TEXT NOT NULL,
    owner_id TEXT,
    owner_kind TEXT NOT NULL DEFAULT 'user' CHECK (owner_kind IN ('user', 'application')),
    purpose TEXT NOT NULL DEFAULT 'general' CHECK (purpose IN ('general', 'avatar', 'image')),
    file_name TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    file_size BIGINT NOT NULL,
    url TEXT NOT NULL,
    cdn_url TEXT DEFAULT '',
    md5 TEXT,
    sha256 TEXT,
    metadata JSONB,
    uploaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    reference_count BIGINT DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',
    grace_expires_at TIMESTAMPTZ,
    access_type TEXT NOT NULL DEFAULT 'private',
    PRIMARY KEY (app_id, file_id)
);
ALTER TABLE media_assets ADD CONSTRAINT media_assets_application_owner
    CHECK (owner_kind <> 'application' OR (owner_id IS NOT NULL AND owner_id = app_id));
COMMENT ON COLUMN media_assets.owner_kind IS 'Authenticated User owner or explicitly application-owned managed asset';
COMMENT ON COLUMN media_assets.purpose IS 'Authoritative media purpose, never read from client metadata';
COMMENT ON TABLE media_assets IS '媒体资产元数据';
COMMENT ON COLUMN media_assets.app_id IS '应用 ID';
COMMENT ON COLUMN media_assets.file_id IS '文件唯一标识（应用内唯一）';
COMMENT ON COLUMN media_assets.file_name IS '文件名';
COMMENT ON COLUMN media_assets.mime_type IS 'MIME 类型';
COMMENT ON COLUMN media_assets.file_size IS '文件大小（字节）';
COMMENT ON COLUMN media_assets.url IS '访问 URL';
COMMENT ON COLUMN media_assets.cdn_url IS 'CDN URL';
COMMENT ON COLUMN media_assets.md5 IS 'MD5 校验';
COMMENT ON COLUMN media_assets.sha256 IS 'SHA256 校验';
COMMENT ON COLUMN media_assets.metadata IS '扩展元数据（JSON）';
COMMENT ON COLUMN media_assets.uploaded_at IS '上传时间';
COMMENT ON COLUMN media_assets.reference_count IS '引用计数';
COMMENT ON COLUMN media_assets.status IS '状态（active 等）';
COMMENT ON COLUMN media_assets.grace_expires_at IS '宽限过期时间';
COMMENT ON COLUMN media_assets.access_type IS '访问类型（private/public）';
CREATE INDEX IF NOT EXISTS idx_media_assets_app_uploaded ON media_assets(app_id, uploaded_at DESC);
CREATE INDEX idx_media_assets_app_orphan_due ON media_assets(app_id,grace_expires_at,file_id)
 WHERE reference_count=0 AND status='pending' AND grace_expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_media_assets_sha256_active
    ON media_assets(sha256, uploaded_at DESC)
    WHERE sha256 IS NOT NULL
      AND status <> 'soft_deleted';
CREATE INDEX IF NOT EXISTS idx_media_assets_message_orphan_due
    ON media_assets(grace_expires_at)
    WHERE reference_count = 0
      AND status = 'pending'
      AND grace_expires_at IS NOT NULL
      AND (
            LOWER(COALESCE(metadata->>'media_lifecycle_scope', '')) IN ('message', 'messages', 'im_message', 'im-message')
         OR LOWER(COALESCE(metadata->>'lifecycle_scope', '')) IN ('message', 'messages', 'im_message', 'im-message')
         OR LOWER(COALESCE(metadata->>'media_scope', '')) IN ('message', 'messages', 'im_message', 'im-message')
         OR LOWER(COALESCE(metadata->>'media_usage', '')) IN ('message', 'messages', 'im_message', 'im-message')
         OR LOWER(COALESCE(metadata->>'usage', '')) IN ('message', 'messages', 'im_message', 'im-message')
         OR LOWER(COALESCE(metadata->>'namespace', '')) IN ('message', 'messages', 'im_message', 'im-message')
         OR LOWER(COALESCE(metadata->>'business_tag', '')) IN ('message', 'messages', 'im_message', 'im-message')
      );

CREATE TABLE media_references (
    app_id TEXT NOT NULL,
    reference_id TEXT NOT NULL,
    file_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    business_tag TEXT,
    metadata JSONB,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    expires_at TIMESTAMPTZ,
    PRIMARY KEY (app_id, reference_id),
    FOREIGN KEY (app_id, file_id) REFERENCES media_assets(app_id, file_id) ON DELETE CASCADE
);
COMMENT ON TABLE media_references IS '媒体引用表';
COMMENT ON COLUMN media_references.app_id IS '应用 ID';
COMMENT ON COLUMN media_references.reference_id IS '引用 ID（应用内唯一）';
COMMENT ON COLUMN media_references.file_id IS '关联文件 file_id';
COMMENT ON COLUMN media_references.namespace IS '命名空间';
COMMENT ON COLUMN media_references.owner_id IS '拥有者 ID';
COMMENT ON COLUMN media_references.business_tag IS '业务标签';
COMMENT ON COLUMN media_references.metadata IS '扩展元数据（JSON）';
COMMENT ON COLUMN media_references.created_at IS '创建时间';
COMMENT ON COLUMN media_references.expires_at IS '过期时间';
CREATE INDEX IF NOT EXISTS idx_media_references_app_file ON media_references(app_id, file_id);
CREATE INDEX IF NOT EXISTS idx_media_references_app_scope_lookup
    ON media_references(app_id, file_id, namespace, owner_id, business_tag);

-- ============================================================================
-- 9. ACK 审计归档
-- ============================================================================

CREATE TABLE ack_archive_records (
    app_id TEXT NOT NULL,
    id BIGSERIAL NOT NULL,
    message_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    ack_type TEXT NOT NULL,
    ack_status TEXT NOT NULL,
    timestamp BIGINT NOT NULL,
    importance_level SMALLINT NOT NULL DEFAULT 1 CHECK (importance_level BETWEEN 1 AND 3),
    metadata JSONB,
    archived_at BIGINT NOT NULL DEFAULT (EXTRACT(EPOCH FROM NOW())::BIGINT),
    PRIMARY KEY (app_id, id)
);
COMMENT ON TABLE ack_archive_records IS 'ACK 归档记录表，用于审计和分析 ACK 日志';
COMMENT ON COLUMN ack_archive_records.app_id IS '应用 ID（主键的一部分）';
COMMENT ON COLUMN ack_archive_records.message_id IS '消息 ID';
COMMENT ON COLUMN ack_archive_records.user_id IS '用户 ID';
COMMENT ON COLUMN ack_archive_records.ack_type IS 'ACK 类型';
COMMENT ON COLUMN ack_archive_records.ack_status IS 'ACK 状态';
COMMENT ON COLUMN ack_archive_records.timestamp IS 'ACK 时间戳';
COMMENT ON COLUMN ack_archive_records.importance_level IS '重要性等级：1=低 2=中 3=高';
COMMENT ON COLUMN ack_archive_records.metadata IS '扩展元数据';
COMMENT ON COLUMN ack_archive_records.archived_at IS '归档时间戳';
CREATE INDEX IF NOT EXISTS idx_ack_archive_message_id ON ack_archive_records(app_id, message_id);
CREATE INDEX IF NOT EXISTS idx_ack_archive_user_id ON ack_archive_records(app_id, user_id);
CREATE INDEX IF NOT EXISTS idx_ack_archive_timestamp_desc ON ack_archive_records(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_ack_archive_importance_level ON ack_archive_records(importance_level);
CREATE INDEX IF NOT EXISTS idx_ack_archive_message_user_type ON ack_archive_records(app_id, message_id, user_id, ack_type);

-- ============================================================================
-- 10. Hook 引擎 + Capability 策略（flare-capability）
-- ============================================================================
-- hook_configs 列与 PostgresHookConfigRepository（Rust sqlx::FromRow）和 Message Ingest 的 PostgresHookStore 一致。
-- capability_* 与 PostgresCapabilityPolicy、CapabilityService gRPC 一致。
-- FLARE_EXTRACT:BEGIN_HOOK_CAPABILITY（第 9 节边界标记，勿删改此行）


CREATE TABLE hook_configs (
    id BIGSERIAL PRIMARY KEY,
    hook_id TEXT UNIQUE,
    app_id TEXT,
    hook_type TEXT NOT NULL,
    name TEXT NOT NULL,
    description TEXT,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    hook_order INT NOT NULL DEFAULT 0,
    timeout_ms BIGINT NOT NULL DEFAULT 1000,
    require_success BOOLEAN NOT NULL DEFAULT TRUE,
    selector_config JSONB NOT NULL DEFAULT '{}'::jsonb,
    transport_config JSONB NOT NULL DEFAULT '{}'::jsonb,
    metadata JSONB,
    created_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(app_id, hook_type, name)
);
COMMENT ON TABLE hook_configs IS 'Hook 配置表（Capability 写入，Message Ingest 热加载）';
COMMENT ON COLUMN hook_configs.id IS '自增主键';
COMMENT ON COLUMN hook_configs.hook_id IS '可选外部稳定 ID（UUID 等），与 id 二选一使用';
COMMENT ON COLUMN hook_configs.app_id IS '应用 ID（空=全局）';
COMMENT ON COLUMN hook_configs.hook_type IS 'Hook 类型（pre_send）';
COMMENT ON COLUMN hook_configs.name IS 'Hook 名称';
COMMENT ON COLUMN hook_configs.description IS '描述';
COMMENT ON COLUMN hook_configs.enabled IS '是否启用';
COMMENT ON COLUMN hook_configs.hook_order IS '同一来源内的先后（小的先执行）';
COMMENT ON COLUMN hook_configs.timeout_ms IS '超时（毫秒）';
COMMENT ON COLUMN hook_configs.require_success IS '必需：目标不可用时回可重试的 503；否则跳过';
COMMENT ON COLUMN hook_configs.selector_config IS '选择器配置（JSON）';
COMMENT ON COLUMN hook_configs.transport_config IS '传输配置（JSON）';
COMMENT ON COLUMN hook_configs.metadata IS '元数据（JSON）';
COMMENT ON COLUMN hook_configs.created_by IS '创建者';
COMMENT ON COLUMN hook_configs.created_at IS '创建时间';
COMMENT ON COLUMN hook_configs.updated_at IS '更新时间';
CREATE INDEX IF NOT EXISTS idx_hook_configs_app_type ON hook_configs(app_id, hook_type, enabled);
CREATE UNIQUE INDEX IF NOT EXISTS uq_hook_configs_platform_name ON hook_configs(hook_type, name) WHERE app_id IS NULL;

CREATE TABLE hook_config_versions (
    scope TEXT PRIMARY KEY,
    version BIGINT NOT NULL CHECK (version > 0),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON TABLE hook_config_versions IS 'Hook 配置版本：Capability 写配置时在同一事务里递增，Message Ingest 轮询';
COMMENT ON COLUMN hook_config_versions.scope IS '应用 ID；平台行为空串';
COMMENT ON COLUMN hook_config_versions.version IS '这个范围最后一次变更的版本（全局按提交顺序递增）';
CREATE INDEX IF NOT EXISTS idx_hook_config_versions_version ON hook_config_versions(version);

CREATE TABLE hook_deployment_summary (
    service TEXT PRIMARY KEY,
    source TEXT,
    hooks JSONB NOT NULL DEFAULT '[]'::jsonb,
    instance_id TEXT,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON TABLE hook_deployment_summary IS '部署文件装载的 Hook 摘要：Message Ingest 启动时写，控制面只读展示，不含密钥和头的取值';

CREATE TABLE hook_executions (
    execution_id TEXT PRIMARY KEY,
    hook_id TEXT NOT NULL,
    hook_name TEXT NOT NULL,
    hook_type TEXT NOT NULL,
    app_id TEXT NOT NULL,
    message_id TEXT,
    request_id TEXT,
    trace_id TEXT,
    success BOOLEAN NOT NULL,
    latency_ms INT,
    error_code TEXT,
    error_message TEXT,
    hook_version TEXT,
    sample_weight integer NOT NULL DEFAULT 1 CHECK(sample_weight>=1),
    executed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON TABLE hook_executions IS 'Hook 执行记录表（审计/排障）';
COMMENT ON COLUMN hook_executions.execution_id IS '执行 ID（主键）';
COMMENT ON COLUMN hook_executions.hook_id IS '关联 hook_configs.id 或 hook_id 文本';
COMMENT ON COLUMN hook_executions.hook_name IS 'Hook 名称';
COMMENT ON COLUMN hook_executions.hook_type IS 'Hook 类型';
COMMENT ON COLUMN hook_executions.app_id IS '应用 ID';
COMMENT ON COLUMN hook_executions.message_id IS '关联消息 ID（可选）';
COMMENT ON COLUMN hook_executions.request_id IS '上游请求 ID（可选）';
COMMENT ON COLUMN hook_executions.trace_id IS '追踪 ID（可选）';
COMMENT ON COLUMN hook_executions.success IS '是否成功';
COMMENT ON COLUMN hook_executions.latency_ms IS '耗时（毫秒）';
COMMENT ON COLUMN hook_executions.error_code IS '错误码（失败时）';
COMMENT ON COLUMN hook_executions.error_message IS '错误信息（失败时）';
COMMENT ON COLUMN hook_executions.executed_at IS '执行时间';
CREATE INDEX IF NOT EXISTS idx_hook_executions_app_executed ON hook_executions(app_id, executed_at DESC);
CREATE INDEX idx_hook_executions_app_hook_executed ON hook_executions(app_id,hook_type,hook_name,executed_at DESC);
CREATE INDEX idx_hook_executions_executed_at ON hook_executions(executed_at);

-- 全局总开关（单行）；无行时服务端按「启用」处理
CREATE TABLE capability_service_settings (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    global_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON TABLE capability_service_settings IS '能力服务全局开关（与 InMemoryCapabilityGrants.global_enabled 对应）';


-- 应用维度关闭某能力；无行表示不额外禁用（与内存策略一致）
CREATE TABLE capability_app_switches (
    app_id TEXT NOT NULL,
    capability_id TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, capability_id)
);
COMMENT ON TABLE capability_app_switches IS '应用级能力开关（显式 false 时拒绝 Dispatch）';
CREATE INDEX IF NOT EXISTS idx_capability_app_switches_app ON capability_app_switches(app_id);

-- 策略变更审计（SetAppSwitch；Dispatch 高频路径默认不落库）
CREATE TABLE capability_audit_log (
    id BIGSERIAL PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    action TEXT NOT NULL,
    app_id TEXT NOT NULL,
    actor_id TEXT,
    target_user_id TEXT,
    capability_id TEXT,
    detail JSONB,
    trace_id TEXT
);
COMMENT ON TABLE capability_audit_log IS '能力策略变更审计（合规/排障）；由 flare-capability 写入';
COMMENT ON COLUMN capability_audit_log.action IS 'grant | revoke | app_switch 等';
COMMENT ON COLUMN capability_audit_log.actor_id IS '操作者（metadata x-actor-id / x-user-id）';
COMMENT ON COLUMN capability_audit_log.detail IS '扩展字段 JSON';
CREATE INDEX IF NOT EXISTS idx_capability_audit_app_time ON capability_audit_log(app_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_capability_audit_action_time ON capability_audit_log(action, occurred_at DESC);


-- FLARE_EXTRACT:END_HOOK_CAPABILITY（第 9 节边界标记，勿删改此行）
-- ============================================================================
-- 11. TimescaleDB 策略与触发器
-- ============================================================================

ALTER TABLE messages SET (
    timescaledb.enable_columnstore = true,
    timescaledb.segmentby = 'app_id, conversation_id',
    timescaledb.orderby = 'created_at DESC, server_id'
);

DO $$
BEGIN
    BEGIN
        CALL add_columnstore_policy('messages', after => INTERVAL '2 days');
    EXCEPTION WHEN undefined_function OR syntax_error THEN
        RAISE NOTICE 'add_columnstore_policy not available, skip';
    END;
END $$;

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trigger_conversations_updated_at
    BEFORE UPDATE ON conversations FOR EACH ROW EXECUTE PROCEDURE set_updated_at();

CREATE TRIGGER trigger_conversation_participants_updated_at
    BEFORE UPDATE ON conversation_participants FOR EACH ROW EXECUTE PROCEDURE set_updated_at();

CREATE TRIGGER trigger_user_sync_cursor_updated_at
    BEFORE UPDATE ON user_sync_cursor FOR EACH ROW EXECUTE PROCEDURE set_updated_at();

CREATE TRIGGER trigger_hook_configs_updated_at
    BEFORE UPDATE ON hook_configs FOR EACH ROW EXECUTE PROCEDURE set_updated_at();

CREATE TRIGGER trigger_capability_app_switches_updated_at
    BEFORE UPDATE ON capability_app_switches FOR EACH ROW EXECUTE PROCEDURE set_updated_at();

CREATE TRIGGER trigger_capability_service_settings_updated_at
    BEFORE UPDATE ON capability_service_settings FOR EACH ROW EXECUTE PROCEDURE set_updated_at();

CREATE TRIGGER trigger_threads_updated_at
    BEFORE UPDATE ON threads FOR EACH ROW EXECUTE PROCEDURE set_updated_at();

CREATE TRIGGER trigger_thread_participants_updated_at
    BEFORE UPDATE ON thread_participants FOR EACH ROW EXECUTE PROCEDURE set_updated_at();


-- Current generic communication components (single initial version).
-- Data-plane projection only. Control owns lifecycle; no token/secret/pepper.
-- No app FK: credentials can arrive before an app snapshot. Business APIs
-- must independently require the existing active app gate before execution.
CREATE TABLE IF NOT EXISTS credential_projection_versions (
    app_id VARCHAR(32) PRIMARY KEY CHECK (app_id ~ '^[A-Za-z0-9_-]{1,32}$'),
    version BIGINT NOT NULL CHECK (version > 0),
    projected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS credential_keys (
    key_id VARCHAR(12) PRIMARY KEY CHECK (key_id ~ '^[A-Z2-7]{12}$'),
    app_id VARCHAR(32) NOT NULL REFERENCES credential_projection_versions(app_id),
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) = 'object' AND octet_length(payload::text) <= 16384)
);
CREATE INDEX IF NOT EXISTS credential_keys_app_idx ON credential_keys(app_id);

CREATE TABLE IF NOT EXISTS gateway_credential_version (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    version BIGINT NOT NULL CHECK (version > 0)
);
INSERT INTO gateway_credential_version(singleton, version)
VALUES (true, 1) ON CONFLICT DO NOTHING;

-- Version and rows must become visible together. Updating the singleton also
-- serializes version changes across concurrent projections for different apps.
CREATE OR REPLACE FUNCTION advance_gateway_credential_version() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE gateway_credential_version SET version = version + 1 WHERE singleton;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS gateway_credential_projection_changed ON credential_projection_versions;
CREATE TRIGGER gateway_credential_projection_changed
AFTER INSERT OR UPDATE OR DELETE ON credential_projection_versions FOR EACH ROW
EXECUTE FUNCTION advance_gateway_credential_version();

DROP TRIGGER IF EXISTS gateway_credential_app_changed ON apps;
CREATE TRIGGER gateway_credential_app_changed
AFTER INSERT OR UPDATE OF status OR DELETE ON apps FOR EACH ROW
EXECUTE FUNCTION advance_gateway_credential_version();

CREATE TABLE IF NOT EXISTS application_token_version (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    version BIGINT NOT NULL CHECK (version > 0)
);
INSERT INTO application_token_version(singleton, version)
VALUES (true, 1) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS application_refresh_credentials (
    digest BYTEA PRIMARY KEY CHECK (octet_length(digest) = 32),
    app_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    session_id UUID NOT NULL,
    access_id UUID NOT NULL,
    access_expires_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS application_refresh_user_idx
ON application_refresh_credentials(app_id, user_id);

CREATE TABLE IF NOT EXISTS application_verification_keys (
    app_id TEXT NOT NULL,
    issuer TEXT NOT NULL,
    key_id TEXT NOT NULL,
    audience TEXT NOT NULL,
    token_use TEXT NOT NULL,
    public_key BYTEA NOT NULL,
    retired BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (app_id, issuer, key_id),
    CHECK (retired OR octet_length(public_key) = 32)
);

CREATE TABLE IF NOT EXISTS application_token_revocations (
    app_id TEXT NOT NULL,
    issuer TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('token', 'session', 'user', 'unbound_user')),
    subject TEXT NOT NULL,
    cutoff BIGINT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (app_id, issuer, kind, subject)
);

CREATE OR REPLACE FUNCTION advance_application_token_version() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE application_token_version SET version = version + 1 WHERE singleton;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS application_token_app_changed ON apps;
CREATE TRIGGER application_token_app_changed
AFTER INSERT OR UPDATE OF status OR DELETE ON apps FOR EACH ROW
EXECUTE FUNCTION advance_application_token_version();

DROP TRIGGER IF EXISTS application_token_revocation_changed ON application_token_revocations;
CREATE TRIGGER application_token_revocation_changed
AFTER INSERT OR UPDATE OR DELETE ON application_token_revocations FOR EACH ROW
EXECUTE FUNCTION advance_application_token_version();

DROP TRIGGER IF EXISTS application_verification_key_changed ON application_verification_keys;
CREATE TRIGGER application_verification_key_changed
AFTER INSERT OR UPDATE OR DELETE ON application_verification_keys FOR EACH ROW
EXECUTE FUNCTION advance_application_token_version();

-- Authenticated control-plane plugin snapshots. Empty snapshots retain the
-- monotonic watermark; invocation never queries the Marketplace.
CREATE TABLE IF NOT EXISTS plugin_authorization_snapshots (
 app_id text PRIMARY KEY CHECK(app_id ~ '^[0-9A-Za-z_-]{1,32}$'),
 version bigint NOT NULL CHECK(version>0),
 snapshot jsonb NOT NULL CHECK(jsonb_typeof(snapshot)='object' AND octet_length(snapshot::text)<=4194304),
 valid_until_ms bigint NOT NULL CHECK(valid_until_ms>0),
 CHECK(snapshot->>'appId'=app_id),
 CHECK((snapshot->>'version')::bigint=version),
 CHECK((snapshot->>'validUntilMs')::bigint=valid_until_ms)
);

-- 插件注册表：版本、命名空间、素材、部署，以及每个应用的期望、配置和事实。
-- 换一个没有市场的部署也需要这些，所以归 Core；上架、申请和绑定留在业务层。
CREATE TABLE IF NOT EXISTS plugin_versions (
 plugin_id varchar(128) NOT NULL,
 plugin_version varchar(64) NOT NULL,
 display_name varchar(160) NOT NULL,
 publisher_id varchar(192) NOT NULL,
 -- 发布者签名的原始字节，必须是 text：摘要按字节比较。
 manifest_json text NOT NULL CHECK(octet_length(manifest_json)<=1048576),
 manifest_digest text NOT NULL UNIQUE CHECK(manifest_digest ~ '^sha256:[0-9a-f]{64}$'),
 key_id varchar(128) NOT NULL,
 signature varchar(128) NOT NULL,
 kind text NOT NULL CHECK(kind IN('im','business')),
 readme text,
 changelog text,
 published boolean NOT NULL DEFAULT false,
 revoked boolean NOT NULL DEFAULT false,
 suspended boolean NOT NULL DEFAULT false,
 -- 开发版本未签名，所有正式路径都排除它。
 development boolean NOT NULL DEFAULT false,
 -- 登记时的整包摘要：包留在暂存位置 plugin-packages/<sha256>，运行器凭预签名地址取。开发版本没有包。
 package_sha256 text CHECK(package_sha256 ~ '^[0-9a-f]{64}$'),
 created_at bigint NOT NULL DEFAULT (extract(epoch FROM clock_timestamp())*1000)::bigint,
 updated_at bigint NOT NULL DEFAULT (extract(epoch FROM clock_timestamp())*1000)::bigint,
 PRIMARY KEY(plugin_id,plugin_version),
 UNIQUE(plugin_id,plugin_version,manifest_digest),
 CHECK(NOT (published AND revoked)),
 CONSTRAINT plugin_versions_development_unpublished CHECK(NOT (development AND published))
);
CREATE INDEX IF NOT EXISTS idx_plugin_versions_updated ON plugin_versions(updated_at,plugin_id,plugin_version);
CREATE TABLE command_idempotency (
    app_id text NOT NULL,
    actor_kind text NOT NULL,
    actor_id text NOT NULL,
    operation text NOT NULL,
    request_key text NOT NULL,
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint) = 32),
    outcome bytea,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (app_id, actor_kind, actor_id, operation, request_key)
);
CREATE INDEX command_idempotency_expiry ON command_idempotency (expires_at);

CREATE TABLE IF NOT EXISTS plugin_namespaces (
 namespace varchar(192) PRIMARY KEY,
 plugin_id varchar(128) NOT NULL
);
CREATE TABLE IF NOT EXISTS plugin_version_assets (
 plugin_id varchar(128) NOT NULL,
 plugin_version varchar(64) NOT NULL,
 path varchar(256) NOT NULL,
 digest text NOT NULL CHECK(digest ~ '^sha256:[0-9a-f]{64}$'),
 media_type varchar(64) NOT NULL,
 bytes bytea NOT NULL CHECK(octet_length(bytes)<=33554432),
 PRIMARY KEY(plugin_id,plugin_version,path),
 FOREIGN KEY(plugin_id,plugin_version) REFERENCES plugin_versions(plugin_id,plugin_version)
);
-- 部署：身份列（ID、版本、两个摘要）不可变。正式部署由员工指定运行池 pool，池里的运行器第一次拉取时认领
-- （runner），再回报阶段、地址和运行时公钥；desired 是员工的期望。开发部署没有 pool，地址和公钥由开发者登记。
CREATE TABLE IF NOT EXISTS plugin_deployments (
 deployment_id varchar(128) PRIMARY KEY,
 plugin_id varchar(128) NOT NULL,
 plugin_version varchar(64) NOT NULL,
 manifest_digest text NOT NULL,
 artifact_digest text NOT NULL CHECK(artifact_digest ~ '^sha256:[0-9a-f]{64}$'),
 pool varchar(64) CHECK(pool ~ '^[a-z0-9][a-z0-9-]{0,63}$'),
 runner varchar(160),
 desired text NOT NULL DEFAULT 'running' CHECK(desired IN('running','stopped')),
 phase text NOT NULL DEFAULT 'pending' CHECK(phase IN('pending','fetching','provisioning','migrating','starting','running','draining','stopped','failed')),
 failure text CHECK(octet_length(failure)<=2048),
 grpc_authority text CHECK(octet_length(grpc_authority)<=512),
 -- 运行时 Ed25519 公钥（32 字节的 base64），key_id 就是 deployment_id。
 runtime_public_key text CHECK(octet_length(runtime_public_key)<=64),
 reported_at bigint,
 healthy_until_ms bigint NOT NULL DEFAULT 0,
 last_error text,
 created_at bigint NOT NULL DEFAULT (extract(epoch FROM clock_timestamp())*1000)::bigint,
 FOREIGN KEY(plugin_id,plugin_version,manifest_digest) REFERENCES plugin_versions(plugin_id,plugin_version,manifest_digest),
 CHECK(pool IS NOT NULL OR grpc_authority IS NOT NULL),
 CHECK(runner IS NULL OR pool IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS idx_plugin_deployments_pool ON plugin_deployments(pool,runner,deployment_id) WHERE pool IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_plugin_deployments_release ON plugin_deployments(plugin_id,plugin_version,manifest_digest,created_at);
-- binding_id 是业务层的绑定 ID，也是 grant_id。一个应用的同一插件可以有多行（升级期间两个版本）。
CREATE TABLE IF NOT EXISTS plugin_app_states (
 app_id text NOT NULL CHECK(app_id ~ '^[0-9A-Za-z_-]{1,32}$'),
 binding_id varchar(128) NOT NULL,
 plugin_id varchar(128) NOT NULL,
 plugin_version varchar(64) NOT NULL,
 manifest_digest text NOT NULL,
 revision bigint NOT NULL CHECK(revision>0),
 enabled boolean NOT NULL DEFAULT false,
 configured boolean NOT NULL DEFAULT false,
 configuration jsonb NOT NULL DEFAULT '{}'::jsonb CHECK(jsonb_typeof(configuration)='object' AND octet_length(configuration::text)<=32768),
 deployment_id varchar(128) REFERENCES plugin_deployments(deployment_id),
 runtime_revision bigint NOT NULL DEFAULT 0 CHECK(runtime_revision>=0),
 runtime_configuration_digest text,
 runtime_enabled boolean NOT NULL DEFAULT false,
 runtime_healthy_until_ms bigint NOT NULL DEFAULT 0,
 runtime_error text,
 runtime_error_detail text,
 runtime_configuration jsonb CHECK(runtime_configuration IS NULL OR (jsonb_typeof(runtime_configuration)='object' AND octet_length(runtime_configuration::text)<=32768)),
 runtime_attempts integer NOT NULL DEFAULT 0 CHECK(runtime_attempts>=0),
 runtime_next_attempt_ms bigint NOT NULL DEFAULT 0,
 runtime_enabled_digest text,
 -- 以下来自投影：reconcile 要的期望状态。配置走 plugin_config.put，其余都走投影，所以停用不需要 Core 在线。
 tenant_id varchar(128) NOT NULL DEFAULT '',
 lifecycle text NOT NULL DEFAULT 'pending' CHECK(lifecycle IN ('pending','installed','uninstalled','revoked','failed')),
 suspended boolean NOT NULL DEFAULT false,
 owned boolean NOT NULL DEFAULT false,
 offline_hold boolean NOT NULL DEFAULT false,
 export_until_ms bigint,
 approved jsonb NOT NULL DEFAULT '{}'::jsonb CHECK(jsonb_typeof(approved)='object'),
 features jsonb NOT NULL DEFAULT '{}'::jsonb CHECK(jsonb_typeof(features)='object'),
 projected_revision bigint NOT NULL DEFAULT 0 CHECK(projected_revision>=0),
 updated_at bigint NOT NULL DEFAULT (extract(epoch FROM clock_timestamp())*1000)::bigint,
 PRIMARY KEY(app_id,binding_id),
 FOREIGN KEY(plugin_id,plugin_version,manifest_digest) REFERENCES plugin_versions(plugin_id,plugin_version,manifest_digest)
);
CREATE INDEX IF NOT EXISTS idx_plugin_app_states_deployment ON plugin_app_states(deployment_id);
CREATE INDEX IF NOT EXISTS idx_plugin_app_states_reconcile ON plugin_app_states(updated_at,app_id,binding_id);
-- 运行时收敛的轮次：同一时刻只有一个副本在跑。
CREATE TABLE IF NOT EXISTS plugin_reconcile_lease (
 id integer PRIMARY KEY CHECK(id=1),
 holder text NOT NULL,
 until_ms bigint NOT NULL
);
-- 标记为开发用途的应用：flare-plugin dev 只对这里的应用生效。
CREATE TABLE IF NOT EXISTS plugin_dev_apps (
 app_id text PRIMARY KEY CHECK(app_id ~ '^[0-9A-Za-z_-]{1,32}$'),
 created_at bigint NOT NULL DEFAULT (extract(epoch FROM clock_timestamp())*1000)::bigint
);
-- 插件版本的 Web 包附件：平台审核通过后登记到 Core，撤回后不再下发。
-- 每个应用的镜像地址和批准的桥权限随授权投影下发；这里只记版本级的审核结论。
-- 撤回是终态：同一版本的同一个包不能再登记回来。
CREATE TABLE IF NOT EXISTS plugin_web_bundles (
 plugin_id varchar(128) NOT NULL,
 plugin_version varchar(64) NOT NULL,
 bundle_id varchar(64) NOT NULL CHECK(bundle_id ~ '^[a-z0-9][a-z0-9-]{0,63}$'),
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 size bigint NOT NULL CHECK(size BETWEEN 1 AND 10485760),
 approved_at bigint NOT NULL DEFAULT (extract(epoch FROM clock_timestamp())*1000)::bigint,
 withdrawn_at bigint,
 updated_at bigint NOT NULL DEFAULT (extract(epoch FROM clock_timestamp())*1000)::bigint,
 PRIMARY KEY(plugin_id,plugin_version,bundle_id),
 FOREIGN KEY(plugin_id,plugin_version) REFERENCES plugin_versions(plugin_id,plugin_version),
 CHECK(withdrawn_at IS NULL OR withdrawn_at>=approved_at)
);
-- 注册表变化的水位。scope 空串是全局（版本状态、部署恢复），否则是应用（配置、事实）。
-- 解析缓存按它和投影版本探测，撤权和状态变化下一次读取就生效。
CREATE TABLE IF NOT EXISTS plugin_registry_revisions (
 scope text PRIMARY KEY,
 revision bigint NOT NULL DEFAULT 0 CHECK(revision>=0)
);

-- Shared, leased callback quota; no message, config, credential or payload storage.
CREATE TABLE capability_plugin_resource_calls (
    app_id text NOT NULL CHECK(app_id ~ '^[0-9A-Za-z_-]{1,32}$'),
    plugin_id text NOT NULL CHECK(char_length(plugin_id) BETWEEN 1 AND 128),
    actor_id text NOT NULL CHECK(char_length(actor_id) BETWEEN 1 AND 192),
    request_id text NOT NULL CHECK(char_length(request_id) BETWEEN 1 AND 192),
    calls integer NOT NULL CHECK(calls BETWEEN 1 AND 8),
    expires_at_ms bigint NOT NULL CHECK(expires_at_ms>0),
    PRIMARY KEY(app_id,plugin_id,actor_id,request_id)
);
CREATE INDEX capability_plugin_resource_calls_expiry ON capability_plugin_resource_calls(app_id,expires_at_ms);
CREATE INDEX capability_plugin_resource_calls_global_expiry ON capability_plugin_resource_calls(expires_at_ms);

-- Final-development initialization input; applied with the owning Core business schema.
CREATE TABLE core_audit_outbox (
    event_id UUID PRIMARY KEY,
    app_id TEXT NOT NULL CHECK (app_id <> '' AND app_id <> '*'),
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    delivered_at TIMESTAMPTZ
);
CREATE INDEX core_audit_outbox_pending ON core_audit_outbox(next_at,event_id) WHERE delivered_at IS NULL;
CREATE INDEX core_audit_outbox_delivered ON core_audit_outbox(delivered_at) WHERE delivered_at IS NOT NULL;

-- Final initialization input. Application read grants, never bucket/IAM ACLs.
-- Completion is committed with each orphaned asset's deletion and evidence.
CREATE TABLE media_staff_cleanup_completed (
    app_id text NOT NULL,
    job_id uuid NOT NULL,
    file_id text NOT NULL,
    expires_at timestamptz NOT NULL DEFAULT now() + interval '7 days',
    PRIMARY KEY (app_id, job_id, file_id)
);
CREATE INDEX media_staff_cleanup_expiry ON media_staff_cleanup_completed(expires_at);

CREATE TABLE media_read_grants (
    app_id TEXT NOT NULL,
    file_id TEXT NOT NULL,
    user_id TEXT NOT NULL CHECK (length(user_id) BETWEEN 1 AND 256),
    PRIMARY KEY (app_id,file_id,user_id),
    FOREIGN KEY (app_id,file_id) REFERENCES media_assets(app_id,file_id) ON DELETE CASCADE
);

-- Durable physical-target command journal. Redis session indexes remain projections.
CREATE TABLE online_kick_commands (
 id UUID PRIMARY KEY,
 app_id TEXT NOT NULL,
 request_id TEXT NOT NULL,
 physical_id TEXT NOT NULL,
 target JSONB NOT NULL,
 evidence JSONB NOT NULL,
 next_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 attempts INTEGER NOT NULL DEFAULT 0,
 completed_at TIMESTAMPTZ,
 UNIQUE(app_id,request_id,physical_id)
);
CREATE INDEX online_kick_due ON online_kick_commands(next_at) WHERE completed_at IS NULL;

-- Send idempotency ledger: (app_id, sender_id, conversation_id, client_msg_id) is unique beyond the Redis dedup
-- window. Storage Writer claims it in the message's own transaction; Ingest reads it only for a resend
-- whose client creation time is older than that window. Not a hypertable (its unique constraints must
-- contain the time column); hash partitions on (app_id, sender_id) keep the key globally unique.
-- Kept 7 days, deleted in bounded batches by created_at. Placed before the runtime grants below.
CREATE TABLE message_idempotency_ledger (
 app_id TEXT NOT NULL,
 sender_id TEXT NOT NULL,
 client_msg_id TEXT NOT NULL,
 conversation_id TEXT NOT NULL,
 server_id TEXT NOT NULL,
 conversation_seq BIGINT NOT NULL,
 durability SMALLINT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL,
 PRIMARY KEY (app_id, sender_id, conversation_id, client_msg_id)
) PARTITION BY HASH (app_id, sender_id);
CREATE TABLE message_idempotency_ledger_p00 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 0);
CREATE TABLE message_idempotency_ledger_p01 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 1);
CREATE TABLE message_idempotency_ledger_p02 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 2);
CREATE TABLE message_idempotency_ledger_p03 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 3);
CREATE TABLE message_idempotency_ledger_p04 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 4);
CREATE TABLE message_idempotency_ledger_p05 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 5);
CREATE TABLE message_idempotency_ledger_p06 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 6);
CREATE TABLE message_idempotency_ledger_p07 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 7);
CREATE TABLE message_idempotency_ledger_p08 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 8);
CREATE TABLE message_idempotency_ledger_p09 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 9);
CREATE TABLE message_idempotency_ledger_p10 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 10);
CREATE TABLE message_idempotency_ledger_p11 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 11);
CREATE TABLE message_idempotency_ledger_p12 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 12);
CREATE TABLE message_idempotency_ledger_p13 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 13);
CREATE TABLE message_idempotency_ledger_p14 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 14);
CREATE TABLE message_idempotency_ledger_p15 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 15);
CREATE TABLE message_idempotency_ledger_p16 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 16);
CREATE TABLE message_idempotency_ledger_p17 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 17);
CREATE TABLE message_idempotency_ledger_p18 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 18);
CREATE TABLE message_idempotency_ledger_p19 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 19);
CREATE TABLE message_idempotency_ledger_p20 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 20);
CREATE TABLE message_idempotency_ledger_p21 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 21);
CREATE TABLE message_idempotency_ledger_p22 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 22);
CREATE TABLE message_idempotency_ledger_p23 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 23);
CREATE TABLE message_idempotency_ledger_p24 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 24);
CREATE TABLE message_idempotency_ledger_p25 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 25);
CREATE TABLE message_idempotency_ledger_p26 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 26);
CREATE TABLE message_idempotency_ledger_p27 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 27);
CREATE TABLE message_idempotency_ledger_p28 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 28);
CREATE TABLE message_idempotency_ledger_p29 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 29);
CREATE TABLE message_idempotency_ledger_p30 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 30);
CREATE TABLE message_idempotency_ledger_p31 PARTITION OF message_idempotency_ledger FOR VALUES WITH (MODULUS 32, REMAINDER 31);
CREATE INDEX idx_message_idempotency_ledger_created_at ON message_idempotency_ledger(created_at);

CREATE TABLE app_client_policy (
    app_id TEXT PRIMARY KEY CHECK (app_id ~ '^[0-9A-Za-z_-]{1,32}$'),
    version BIGINT NOT NULL CHECK (version > 0),
    access_serial BIGINT NOT NULL CHECK (access_serial >= 0),
    release_generation BIGINT NOT NULL CHECK (release_generation >= 0),
    build_policies JSONB NOT NULL
        CHECK (jsonb_typeof(build_policies) = 'object' AND octet_length(build_policies::text) <= 262144),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE app_notice_outbox (
    app_id TEXT NOT NULL CHECK (app_id ~ '^[0-9A-Za-z_-]{1,32}$'),
    topic TEXT NOT NULL CHECK (topic IN ('flare.access', 'flare.release')),
    version BIGINT NOT NULL CHECK (version > 0),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_error TEXT CHECK (last_error IS NULL OR char_length(last_error) <= 512),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, topic)
);
CREATE INDEX idx_app_notice_outbox_due ON app_notice_outbox(next_attempt_at);

CREATE TABLE core_initial_schema (
 version smallint PRIMARY KEY CHECK(version=1),
 schema_sha256 text NOT NULL CHECK(schema_sha256 ~ '^[0-9a-f]{64}$'),
 initialized_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE CREATE ON SCHEMA public FROM PUBLIC,core_runtime;
GRANT USAGE ON SCHEMA public TO core_runtime;
GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA public TO core_runtime;
GRANT USAGE,SELECT,UPDATE ON ALL SEQUENCES IN SCHEMA public TO core_runtime;
REVOKE INSERT,UPDATE,DELETE ON core_initial_schema FROM core_runtime;


-- The grant/configuration activation boundary is durable. Lease renewals and runtime health
-- updates must not reinterpret old messages or discard an unchanged subscription's backlog.
ALTER TABLE plugin_app_states ADD COLUMN IF NOT EXISTS event_active_since_ms bigint NOT NULL
    DEFAULT (extract(epoch FROM clock_timestamp())*1000)::bigint;

CREATE OR REPLACE FUNCTION plugin_event_activation_epoch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        NEW.event_active_since_ms := (extract(epoch FROM clock_timestamp())*1000)::bigint;
    ELSIF ROW(OLD.approved,OLD.lifecycle,OLD.enabled,OLD.suspended,OLD.owned,OLD.offline_hold,
              OLD.manifest_digest,OLD.configuration,OLD.features)
       IS DISTINCT FROM
          ROW(NEW.approved,NEW.lifecycle,NEW.enabled,NEW.suspended,NEW.owned,NEW.offline_hold,
              NEW.manifest_digest,NEW.configuration,NEW.features) THEN
        NEW.event_active_since_ms := GREATEST(OLD.event_active_since_ms+1,
            (extract(epoch FROM clock_timestamp())*1000)::bigint);
    ELSE
        NEW.event_active_since_ms := OLD.event_active_since_ms;
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS plugin_event_activation_epoch ON plugin_app_states;
CREATE TRIGGER plugin_event_activation_epoch BEFORE INSERT OR UPDATE ON plugin_app_states
    FOR EACH ROW EXECUTE FUNCTION plugin_event_activation_epoch();
