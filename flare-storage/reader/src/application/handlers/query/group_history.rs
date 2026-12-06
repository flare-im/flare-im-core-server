//! 群通知的历史可见性：读出的时间线里，名册策略不许看完整名单的群，群通知按读者裁剪（M6）。

use flare_im_core_service_kit::roster_policy::trusted_internal_reader;

use super::MessageStorageQueryHandler;
use crate::domain::aggregate::group_notice::{
    GroupNoticeCarrier, group_notice_channel, protect_group_notice,
};
use crate::domain::read_repo::MessageStorage;

pub(super) fn carrier<T: GroupNoticeCarrier>(message: &mut T) -> &mut dyn GroupNoticeCarrier {
    message
}

impl<M> MessageStorageQueryHandler<M>
where
    M: MessageStorage + Send + Sync,
{
    /// Core 自己的服务与系统读者看原样；其余读者问一次名册策略，策略没配或查询失败时一个群都
    /// 不放（fail closed）。
    pub(super) async fn protect_group_history<'a>(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        messages: impl Iterator<Item = &'a mut dyn GroupNoticeCarrier>,
    ) {
        if trusted_internal_reader(ctx) {
            return;
        }
        let notices: Vec<_> = messages
            .filter_map(|message| {
                let channel = group_notice_channel(message)?.to_owned();
                Some((channel, message))
            })
            .collect();
        if notices.is_empty() {
            return;
        }
        let mut channels: Vec<_> = notices.iter().map(|(channel, _)| channel.clone()).collect();
        channels.sort_unstable();
        channels.dedup();
        channels.retain(|channel| !channel.is_empty());
        let full_roster = match (&self.roster_policy, channels.is_empty()) {
            (Some(policy), false) => policy
                .full_roster_channels(ctx, &channels)
                .await
                .unwrap_or_default(),
            _ => Default::default(),
        };
        for (channel, message) in notices {
            protect_group_notice(message, ctx.user_id(), full_roster.contains(&channel));
        }
    }
}
