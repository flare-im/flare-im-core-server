use flare_im_core_contracts::timeline::TimelineMetadata;
use flare_im_core_protocol::common::Message;

#[derive(Clone, Debug)]
pub struct MessageSubmission {
    pub message: Message,
    pub message_id: String,
    pub timeline: TimelineMetadata,
}
