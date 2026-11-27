//! 消息改写：内容更新、可见性批量更新、属性。

use super::*;

pub(super) async fn update_message(
    store: &PgMessageStorage,
    ctx: &Ctx,
    message_id: &str,
    updates: MessageUpdate,
) -> Result<()> {
    let tenant_id = tenant_id_from_ctx(ctx)?;
    // 使用 QueryBuilder 构建动态 UPDATE 语句
    let mut query = sqlx::QueryBuilder::new("UPDATE messages SET ");
    let mut has_updates = false;

    // 使用 separated 来添加逗号分隔的 SET 子句
    let mut separated = query.separated(", ");

    if let Some(is_recalled) = updates.is_recalled
        && is_recalled
    {
        separated.push("status = ");
        separated.push_bind(MessageStatus::Recalled as i32);
        has_updates = true;
    }
    if updates.recalled_at.is_some() {
        // init_v2 messages 无 recalled_at 列，忽略
    }
    if let Some(_read_by) = updates.read_by {
        // read_by moved to message_read_records table
        // separated.push("read_by = ");
        // ...
        // has_updates = true;
    }
    if let Some(_operations) = updates.operations {
        // operations moved to message_operation_history table
        // separated.push("operations = ");
        // ...
        // has_updates = true;
    }
    if let Some(_visibility) = updates.visibility {
        // visibility moved to message_visibility table
        // separated.push(r#"visibility = COALESCE(visibility, '{}'::jsonb) || "#);
        // ...
        // has_updates = true;
    }
    if let Some(attributes) = updates.attributes {
        // 更新 extra 中的 attributes（需要合并到 extra JSONB）
        separated.push(r#"extra = COALESCE(extra, '{}'::jsonb) || "#);
        let attrs_json: HashMap<String, Value> = attributes
            .into_iter()
            .map(|(k, v)| (k, Value::String(v)))
            .collect();
        separated.push_bind(serde_json::to_value(&attrs_json)?);
        separated.push("::jsonb");
        has_updates = true;
    }
    if let Some(tags) = updates.tags {
        // 更新 extra 中的 tags
        separated.push(r#"extra = COALESCE(extra, '{}'::jsonb) || jsonb_build_object('tags', "#);
        separated.push_bind(serde_json::to_value(&tags)?);
        separated.push(")");
        has_updates = true;
    }
    if let Some(status) = updates.status {
        separated.push("status = ");
        separated.push_bind(status);
        has_updates = true;
    }
    if updates.reactions.is_some() {
        // init_v2: reactions 在 message_reactions 表，不更新 messages 列
    }

    if !has_updates {
        return Ok(());
    }

    // 添加 WHERE 子句
    query.push(" WHERE tenant_id = ");
    query.push_bind(tenant_id);
    query.push(" AND server_id = ");
    query.push_bind(message_id);

    query
        .build()
        .execute(&store.base.pool)
        .await
        .db_context("Failed to update message")?;

    // 更新后清除缓存
    // 注意：需要 conversation_id 才能清除缓存，但这里只有 message_id
    // 实际生产环境可以维护 message_id -> conversation_id 的映射，或通过查询获取
    // 这里暂时不实现缓存失效，因为需要额外的查询开销
    if store.cache.is_some() {
        tracing::trace!(
            message_id = %message_id,
            "Message updated, cache invalidation skipped (requires conversation_id query)"
        );
    }

    Ok(())
}

pub(super) async fn batch_update_visibility(
    store: &PgMessageStorage,
    ctx: &Ctx,
    message_ids: &[String],
    user_id: &str,
    visibility: VisibilityStatus,
) -> Result<usize> {
    let tenant_id = tenant_id_from_ctx(ctx)?;
    if message_ids.is_empty() {
        return Ok(0);
    }

    let vis_int = visibility as i32;

    let result = sqlx::query(
        r#"
	            INSERT INTO message_visibility (tenant_id, message_id, user_id, scope, visibility_status, changed_at)
	            SELECT m.tenant_id, m.server_id, $1, 1, $2, CURRENT_TIMESTAMP
	            FROM messages m
	            WHERE m.tenant_id = $3 AND m.server_id = ANY($4)
	            ON CONFLICT (tenant_id, message_id, user_id, scope)
	            DO UPDATE SET visibility_status = EXCLUDED.visibility_status, changed_at = CURRENT_TIMESTAMP
	            "#,
    )
    .bind(user_id)
    .bind(vis_int)
    .bind(tenant_id)
    .bind(message_ids)
    .execute(&store.base.pool)
    .await
    .db_context("Failed to batch update visibility")?;

    Ok(result.rows_affected() as usize)
}

pub(super) async fn update_message_attributes(
    store: &PgMessageStorage,
    ctx: &Ctx,
    message_id: &str,
    attributes: HashMap<String, String>,
    tags: Vec<String>,
) -> Result<()> {
    let tenant_id = tenant_id_from_ctx(ctx)?;
    // 更新 extra JSONB 中的 attributes 和 tags
    let mut extra_updates = serde_json::Map::new();

    // 添加 attributes
    for (k, v) in &attributes {
        extra_updates.insert(k.clone(), serde_json::Value::String(v.clone()));
    }

    // 添加 tags
    if !tags.is_empty() {
        extra_updates.insert(
            "tags".to_string(),
            serde_json::Value::Array(
                tags.iter()
                    .map(|t| serde_json::Value::String(t.clone()))
                    .collect(),
            ),
        );
    }

    sqlx::query(
        r#"
	            UPDATE messages SET extra = COALESCE(extra, '{}'::jsonb) || $1::jsonb
	            WHERE tenant_id = $2 AND server_id = $3
	            "#,
    )
    .bind(serde_json::to_value(&extra_updates)?)
    .bind(tenant_id)
    .bind(message_id)
    .execute(&store.base.pool)
    .await
    .db_context("Failed to update message attributes")?;

    Ok(())
}
