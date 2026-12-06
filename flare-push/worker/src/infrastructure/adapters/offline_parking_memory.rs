//! 离线推送停车场：进程内有界队列。

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use flare_im_core_contracts::domain::push_task::PushTask;

use crate::domain::ports::OfflineParkingPort;

#[allow(dead_code)]
#[derive(Clone)]
struct ParkedOfflinePush {
    app_id: String,
    user_id: String,
    device_id: String,
    message_id: String,
    conversation_id: String,
    payload_len: usize,
    parked_at_ms: i64,
}

/// 未配置离线投递后端时暂存的离线推送（有上限，满了由调用方改走死信）。
pub struct OfflineParkingLot {
    capacity: usize,
    queue: Mutex<VecDeque<ParkedOfflinePush>>,
}

impl OfflineParkingLot {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            queue: Mutex::new(VecDeque::with_capacity(capacity.min(1024))),
        }
    }
}

impl OfflineParkingPort for OfflineParkingLot {
    fn park(&self, envelope: &PushTask, payload_len: usize) -> bool {
        let Ok(mut queue) = self.queue.lock() else {
            return false;
        };
        if queue.len() >= self.capacity {
            return false;
        }
        queue.push_back(ParkedOfflinePush {
            app_id: envelope.app_id.clone(),
            user_id: envelope.user_id.clone(),
            device_id: envelope.device_id.clone(),
            message_id: envelope.message_id.clone(),
            conversation_id: envelope.conversation_id.clone(),
            payload_len,
            parked_at_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_millis() as i64)
                .unwrap_or_default(),
        });
        true
    }

    fn capacity(&self) -> usize {
        self.capacity
    }

    fn parked(&self) -> usize {
        self.queue
            .lock()
            .map(|queue| queue.len())
            .unwrap_or_default()
    }
}
