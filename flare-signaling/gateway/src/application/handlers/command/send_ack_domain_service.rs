//! 客户端 ACK 领域服务。
//!
//! 送达确认（单独上报或在批里）只有网关用得上：它清掉这条连接在 [`DeliveryWatch`] 里等确认的
//! 条目，不出网关。其余回执（已读、PushAck）照旧上报路由。上行 `Ack` 里哪些种类允许上行、
//! 哪些是送达确认，由入口层在转换成 [`crate::domain::aggregate::ClientAck`] 时拆好。

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_transport::error::{Result, TransportError};
use tracing::instrument;

use crate::application::commands::SendAckCommand;
use crate::application::handlers::DeliveryWatch;
use crate::domain::ports::IAckReportPort;

pub struct SendAckDomainService {
    ack_port: Arc<dyn IAckReportPort>,
    delivery_watch: Arc<DeliveryWatch>,
}

impl SendAckDomainService {
    pub fn new(ack_port: Arc<dyn IAckReportPort>, delivery_watch: Arc<DeliveryWatch>) -> Self {
        Self {
            ack_port,
            delivery_watch,
        }
    }

    /// 在网关消化这条上行 ACK 里的送达确认，返回仍要上报路由的部分；没有剩余时返回 `None`。
    ///
    /// 不需要请求上下文也不做任何 I/O：客户端每隔几百毫秒就回一批送达确认，这条路径要够轻。
    pub fn absorb_delivery_acks(&self, cmd: &SendAckCommand) -> Option<Vec<u8>> {
        for delivered in &cmd.ack.delivered {
            self.delivery_watch.confirm(&cmd.connection_id, delivered);
        }
        cmd.ack.upstream.clone()
    }

    /// 把 [`Self::absorb_delivery_acks`] 留下的部分上报路由。
    #[instrument(skip(self, tx, upstream))]
    pub async fn report_upstream(&self, tx: &Ctx, upstream: Vec<u8>) -> Result<()> {
        self.ack_port
            .report_ack(tx, upstream)
            .await
            .map_err(|e| TransportError::system(format!("report ack failed: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::handlers::command::delivery_watch::testing::{device, fixture};
    use crate::application::handlers::{DeliveryItem, DeliveryWatchConfig};
    use crate::domain::aggregate::{ClientAck, DeliveryAck, DeviceLinkState};
    use async_trait::async_trait;
    use std::sync::Mutex;

    /// 记下上报给路由的回执。
    #[derive(Default)]
    struct RecordingAckPort {
        reported: Mutex<Vec<Vec<u8>>>,
    }

    #[async_trait]
    impl IAckReportPort for RecordingAckPort {
        async fn report_ack(
            &self,
            _tx: &Ctx,
            ack: Vec<u8>,
        ) -> flare_im_server_runtime::error::Result<()> {
            self.reported.lock().unwrap().push(ack);
            Ok(())
        }
    }

    fn command(delivered: Vec<DeliveryAck>, upstream: Option<&[u8]>) -> SendAckCommand {
        SendAckCommand::new(
            "c1".to_string(),
            ClientAck {
                delivered,
                upstream: upstream.map(<[u8]>::to_vec),
            },
            None,
        )
    }

    fn delivered(conversation_id: &str, last_delivered_seq: u64) -> DeliveryAck {
        DeliveryAck {
            conversation_id: conversation_id.to_string(),
            last_delivered_seq,
            ..Default::default()
        }
    }

    fn item(conversation_id: &str, seq: u64) -> DeliveryItem {
        DeliveryItem::new(conversation_id, seq, "")
    }

    /// 只有送达确认的 ACK 整个在网关消化：清掉这条连接的环，没有任何东西上报路由；重放同一批
    /// （重连后的补发）也一样。
    #[test]
    fn delivery_confirmations_alone_never_leave_the_gateway() {
        let f = fixture(DeliveryWatchConfig::default());
        f.watch
            .register("c1", device("u1"), DeviceLinkState::FOREGROUND);
        let mut targets = vec!["c1".to_string()];
        f.watch
            .admit(&mut targets, &[item("g1", 5), item("g1", 6), item("g2", 3)]);
        let port = Arc::new(RecordingAckPort::default());
        let service = SendAckDomainService::new(port.clone(), f.watch.clone());
        let confirmations = || command(vec![delivered("g1", 5), delivered("g2", 3)], None);

        assert_eq!(service.absorb_delivery_acks(&confirmations()), None);
        assert_eq!(f.watch.pending("c1"), [item("g1", 6)]);
        assert_eq!(service.absorb_delivery_acks(&confirmations()), None);
        assert_eq!(f.watch.pending("c1"), [item("g1", 6)]);
        assert!(port.reported.lock().unwrap().is_empty());
    }

    /// 带别的回执的 ACK：送达确认就地消化，上报路由的只有其余部分。
    #[tokio::test]
    async fn a_mixed_ack_forwards_only_the_parts_that_are_not_delivery_confirmations() {
        let f = fixture(DeliveryWatchConfig::default());
        f.watch
            .register("c1", device("u1"), DeviceLinkState::FOREGROUND);
        let mut targets = vec!["c1".to_string()];
        f.watch.admit(&mut targets, &[item("g1", 6), item("g2", 3)]);
        let port = Arc::new(RecordingAckPort::default());
        let service = SendAckDomainService::new(port.clone(), f.watch.clone());

        let upstream = service
            .absorb_delivery_acks(&command(
                vec![delivered("g1", 6), delivered("g2", 3)],
                Some(b"read and push acks"),
            ))
            .expect("the read and push acks still go upstream");
        assert!(f.watch.pending("c1").is_empty());

        let ctx: Ctx = Arc::new(flare_im_server_runtime::Context::root());
        service
            .report_upstream(&ctx, upstream.clone())
            .await
            .expect("reported");
        assert_eq!(*port.reported.lock().unwrap(), vec![upstream]);
    }
}
