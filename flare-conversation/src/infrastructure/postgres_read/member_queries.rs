//! 私有辅助查询：调用者成员资格核对与成员聚合。
//!
//! 这些是固有 impl 的私有方法，提升 pub(super) 供读仓储的 trait impl 调用。

use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error, require_user_id};

use crate::domain::ConversationParticipant;

use super::{PARTICIPANT_COLUMNS, PostgresConversationRepository, participant_from_row};

impl PostgresConversationRepository {
    /// 用户态成员读的前置条件：调用者自己是该会话的成员（未退出；隐藏了会话的也算），否则按
    /// "会话不存在"拒绝。读哪些行（在席还是成员）由各读接口的口径决定，与调用者核对无关：隐藏
    /// 了会话的人照样能发已读回执、点表情，这些事件的收件人读取会带着他的身份来，只是读出的
    /// 收件人按在席口径不含隐藏者。
    pub(super) async fn ensure_caller_participant(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        app_id: &str,
        conversation_id: &str,
    ) -> Result<()> {
        let user_id = require_user_id(ctx)?;
        let membership_exists: Option<i64> = sqlx::query_scalar(
            r#"
            SELECT 1::BIGINT
            FROM conversation_participants
            WHERE app_id = $1
              AND conversation_id = $2
              AND user_id = $3
              AND quit_at IS NULL
            LIMIT 1
            "#,
        )
        .bind(app_id)
        .bind(conversation_id)
        .bind(&user_id)
        .fetch_optional(&*self.pool)
        .await
        .map_err(|e| {
            map_infra_error(e, ErrorCode::DatabaseError, "check participant membership")
        })?;
        if membership_exists.is_none() {
            return Err(flare_im_server_runtime::error::ErrorBuilder::new(
                ErrorCode::MessageNotFound,
                "conversation not found",
            )
            .build_error());
        }
        Ok(())
    }
}

impl PostgresConversationRepository {
    /// `user_ids` 中仍是成员（未退出；隐藏了会话的也算）的参与者，主键上的 ANY 查找：O(ids)。
    pub(super) async fn members_among(
        &self,
        app_id: &str,
        conversation_id: &str,
        user_ids: &[String],
    ) -> Result<Vec<ConversationParticipant>> {
        let sql = format!(
            r#"
            SELECT {PARTICIPANT_COLUMNS}
            FROM conversation_participants
            WHERE app_id = $1
              AND conversation_id = $2
              AND user_id = ANY($3)
              AND quit_at IS NULL
            ORDER BY joined_at ASC, user_id ASC
            "#
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(app_id)
            .bind(conversation_id)
            .bind(user_ids)
            .fetch_all(&*self.pool)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "find members"))?;
        Ok(rows.iter().map(participant_from_row).collect())
    }
}
