//! Command: a service publishes an app configuration notice in its own namespace.

pub struct PublishAppNotice {
    /// The signed service name.
    pub service: String,
    /// The signed app, or `*` for every app.
    pub app_id: String,
    pub topic: String,
    pub version: u64,
}
