//! 会话搜索。

use super::*;

pub(super) async fn search_conversations(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    filters: &[ConversationFilter],
    sort: &[ConversationSort],
    limit: usize,
    offset: usize,
) -> Result<(Vec<ConversationSummary>, usize)> {
    let tenant_id = required_tenant(ctx)?;
    let user_id = ctx.user_id();
    let query = build_search_sql(user_id.is_some(), filters, sort);

    // 执行查询（使用query而不是query_as，因为动态SQL构建）
    let mut query_builder = sqlx::query(&query);

    // 首先绑定 tenant_id（必需）
    query_builder = query_builder.bind(tenant_id);

    if let Some(uid) = user_id {
        query_builder = query_builder.bind(tenant_id); // sp.tenant_id
        query_builder = query_builder.bind(uid); // sp.user_id
    }

    // 绑定过滤器参数
    for filter in filters {
        if let Some(ref st) = filter.conversation_type {
            query_builder = query_builder.bind(st.as_int());
        }
        if let Some(ref bt) = filter.business_type {
            query_builder = query_builder.bind(bt);
        }
        if let Some(ref ls) = filter.lifecycle_state {
            query_builder = query_builder.bind(ls.as_str());
        }
        if let Some(ref vis) = filter.visibility {
            query_builder = query_builder.bind(vis.code());
        }
        if let Some(ref pid) = filter.participant_user_id {
            query_builder = query_builder.bind(tenant_id); // sp2.tenant_id
            query_builder = query_builder.bind(pid); // sp2.user_id
        }
    }

    query_builder = query_builder.bind(limit as i64).bind(offset as i64);

    let rows = query_builder.fetch_all(&*repo.pool).await.map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to search conversations",
        )
    })?;

    // 转换为ConversationSummary
    let mut summaries: Vec<ConversationSummary> =
        rows.iter().map(search_summary_from_row).collect();

    if let Some(uid) = user_id {
        PostgresConversationRepository::fill_single_chat_channel_ids(
            &repo.pool,
            tenant_id,
            uid,
            &mut summaries,
        )
        .await?;
    }
    PostgresConversationRepository::fill_member_preview(&repo.pool, tenant_id, &mut summaries)
        .await?;
    let total = count_search_results(repo, &query, tenant_id, user_id, filters).await;

    Ok((summaries, total))
}

/// 按过滤与排序拼出搜索 SQL；占位符顺序与 `search_conversations` 的绑定顺序一致。
fn build_search_sql(
    has_user: bool,
    filters: &[ConversationFilter],
    sort: &[ConversationSort],
) -> String {
    // 构建基础查询
    let mut query = search_select_clause(has_user);

    // 如果指定了user_id，需要JOIN conversation_participants表
    if has_user {
        query.push_str("INNER JOIN conversation_participants sp ON s.tenant_id = sp.tenant_id AND s.conversation_id = sp.conversation_id\n");
    }

    // 构建WHERE子句
    let mut conditions = Vec::new();
    let mut bind_index = 1;

    // 添加 tenant_id 过滤（必需）
    conditions.push(format!("s.tenant_id = ${}", bind_index));
    bind_index += 1;

    if has_user {
        conditions.push(format!("sp.tenant_id = ${}", bind_index));
        bind_index += 1;
        conditions.push(format!("sp.user_id = ${}", bind_index));
        bind_index += 1;
        conditions.push("NOT COALESCE(sp.is_deleted, false)".to_string());
    }

    // 应用过滤器
    for filter in filters {
        if filter.conversation_type.is_some() {
            conditions.push(format!("s.conversation_type = ${}", bind_index));
            bind_index += 1;
        }
        if filter.business_type.is_some() {
            conditions.push(format!("s.business_type = ${}", bind_index));
            bind_index += 1;
        }
        if filter.lifecycle_state.is_some() {
            conditions.push(format!("s.lifecycle_state = ${}", bind_index));
            bind_index += 1;
        }
        if filter.visibility.is_some() {
            conditions.push(format!("s.visibility = ${}", bind_index));
            bind_index += 1;
        }
        if filter.participant_user_id.is_some() {
            if !query.contains("conversation_participants") {
                query.push_str(
                    "INNER JOIN conversation_participants sp2 ON s.tenant_id = sp2.tenant_id AND s.conversation_id = sp2.conversation_id\n",
                );
            }
            conditions.push(format!("sp2.tenant_id = ${}", bind_index));
            bind_index += 1;
            conditions.push(format!("sp2.user_id = ${}", bind_index));
            bind_index += 1;
        }
    }

    // 默认过滤：排除已删除的会话
    conditions.push("s.lifecycle_state != 'deleted'".to_string());

    if !conditions.is_empty() {
        query.push_str("WHERE ");
        query.push_str(&conditions.join(" AND "));
    }

    // 构建ORDER BY子句
    push_search_order_by(&mut query, sort);

    // 添加LIMIT和OFFSET
    query.push_str(&format!(
        " LIMIT ${} OFFSET ${}",
        bind_index,
        bind_index + 1
    ));
    query
}

fn search_select_clause(has_user: bool) -> String {
    if has_user {
        String::from(
            r#"
        SELECT DISTINCT
            s.conversation_id,
            s.conversation_type,
            s.business_type,
            s.display_name,
            s.attributes,
            s.visibility,
            s.lifecycle_state,
            s.updated_at,
            COALESCE(s.channel_id, '') as channel_id,
            COALESCE(s.last_message_seq, 0) as last_message_seq,
            COALESCE(sp.unread_count, 0) as unread_count,
            -- 本人列表的已读位置（见 load_bootstrap）。
            GREATEST(COALESCE(sp.last_read_seq, 0), COALESCE(sp.last_sync_seq, 0)) as last_read_seq
        FROM conversations s
        "#,
        )
    } else {
        String::from(
            r#"
        SELECT DISTINCT
            s.conversation_id,
            s.conversation_type,
            s.business_type,
            s.display_name,
            s.attributes,
            s.visibility,
            s.lifecycle_state,
            s.updated_at,
            COALESCE(s.channel_id, '') as channel_id,
            COALESCE(s.last_message_seq, 0) as last_message_seq,
            0 as unread_count,
            0 as last_read_seq
        FROM conversations s
        "#,
        )
    }
}

fn push_search_order_by(query: &mut String, sort: &[ConversationSort]) {
    if sort.is_empty() {
        query.push_str(" ORDER BY s.updated_at DESC");
    } else {
        let mut order_clauses = Vec::new();
        for s in sort {
            let direction = if s.ascending { "ASC" } else { "DESC" };
            let field = match s.field.as_str() {
                "created_at" => "s.created_at",
                "updated_at" => "s.updated_at",
                "conversation_type" => "s.conversation_type",
                "business_type" => "s.business_type",
                _ => "s.updated_at", // 默认字段
            };
            order_clauses.push(format!("{} {}", field, direction));
        }
        query.push_str(" ORDER BY ");
        query.push_str(&order_clauses.join(", "));
    }
}

fn search_summary_from_row(row: &sqlx::postgres::PgRow) -> ConversationSummary {
    let conversation_id: String = row.get("conversation_id");
    let conversation_type: i32 = row.get("conversation_type");
    let business_type: String = row.get("business_type");
    let display_name: Option<String> = row.get("display_name");
    let attributes: Option<serde_json::Value> = row.get("attributes");
    let updated_at: DateTime<Utc> = row.get("updated_at");
    let channel_id: String = row.get("channel_id");
    let last_message_seq: i64 = row.get("last_message_seq");
    let unread_count: i32 = row.get("unread_count");
    let last_read_seq: i64 = row.get("last_read_seq");

    let attributes: HashMap<String, String> = attributes
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();
    let server_cursor_ts = Some(updated_at.timestamp_millis());

    ConversationSummary {
        conversation_id,
        conversation_type: ConversationType::from_int(conversation_type),
        business_type: Some(business_type),
        last_message_id: None,
        last_message_time: None,
        last_sender_id: None,
        last_message_type: None,
        last_content_type: None,
        last_message_preview: None,
        unread_count,
        last_read_seq: last_read_seq.max(0),
        metadata: attributes,
        server_cursor_ts,
        display_name,
        last_message_seq: Some(last_message_seq.max(0)),
        channel_id,
        participant_version: 0,
        member_preview: Vec::new(),
        is_muted: false,
        is_mention_only: false,
        notify_all: false,
        is_pinned: false,
        is_archived: false,
        settings_version: 0,
        draft: None,
        visible_after_seq: 0,
    }
}

async fn count_search_results(
    repo: &PostgresConversationRepository,
    query: &str,
    tenant_id: &str,
    user_id: Option<&str>,
    filters: &[ConversationFilter],
) -> usize {
    // 查询总数（用于分页）
    // 注意：总数查询可能较慢，生产环境建议：
    // 1. 使用Redis缓存查询结果（TTL 5-10分钟）
    // 2. 使用近似值（如通过采样估算）
    // 3. 对于大用户，考虑使用分页而不显示总数
    let count_query = query.replace(
        "SELECT DISTINCT",
        "SELECT COUNT(DISTINCT s.conversation_id)",
    );
    let count_query = count_query.split("LIMIT").next().unwrap_or(&count_query);
    let mut count_builder = sqlx::query_scalar::<_, i64>(count_query);

    count_builder = count_builder.bind(tenant_id);

    if let Some(uid) = user_id {
        count_builder = count_builder.bind(tenant_id); // sp.tenant_id
        count_builder = count_builder.bind(uid);
    }

    // 绑定过滤器参数（与上面相同）
    for filter in filters {
        if let Some(ref st) = filter.conversation_type {
            count_builder = count_builder.bind(st.as_int());
        }
        if let Some(ref bt) = filter.business_type {
            count_builder = count_builder.bind(bt);
        }
        if let Some(ref ls) = filter.lifecycle_state {
            count_builder = count_builder.bind(ls.as_str());
        }
        if let Some(ref vis) = filter.visibility {
            count_builder = count_builder.bind(vis.code());
        }
        if let Some(ref pid) = filter.participant_user_id {
            count_builder = count_builder.bind(tenant_id); // sp2.tenant_id
            count_builder = count_builder.bind(pid);
        }
    }

    let total = count_builder.fetch_one(&*repo.pool).await.unwrap_or(0) as usize;
    total
}
