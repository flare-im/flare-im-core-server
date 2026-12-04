use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Serialize)]
pub enum KickTarget<'a> {
    App,
    User { user: &'a str },
    Device { user: &'a str, device: &'a str },
}

impl KickTarget<'_> {
    pub fn operation(self) -> &'static str {
        match self {
            Self::App => "online.kick_app",
            Self::User { .. } => "online.kick_user",
            Self::Device { .. } => "online.kick_device",
        }
    }
}

pub struct StaffKick<'a> {
    pub app: &'a str,
    pub employee: &'a str,
    pub key: &'a str,
    pub reason: &'a str,
    pub target: KickTarget<'a>,
}

#[derive(Deserialize, Serialize)]
pub struct PhysicalKick {
    pub command_id: String,
    pub user: String,
    pub device: String,
}

#[derive(Deserialize, Serialize)]
pub struct KickPlan {
    pub cutoff_ms: i64,
    pub targets: Vec<PhysicalKick>,
}
