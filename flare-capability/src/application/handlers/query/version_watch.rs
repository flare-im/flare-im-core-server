//! Long-poll of a projection version: answers as soon as the version moves, or with the
//! unchanged version at the heartbeat, and gives up at the deadline.

use std::future::Future;
use std::time::Duration;

use flare_im_server_runtime::error::Result;
use tokio::time::{Instant, sleep, timeout};

const HEARTBEAT: Duration = Duration::from_secs(15);
const DEADLINE: Duration = Duration::from_secs(18);
const POLL: Duration = Duration::from_secs(1);

/// The current version once it differs from `after` or the heartbeat is due; `None` when the
/// reads did not finish before the deadline.
pub async fn watch_version<F, Fut>(after: u64, mut current: F) -> Result<Option<u64>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<u64>>,
{
    let heartbeat = Instant::now() + HEARTBEAT;
    let poll = async {
        loop {
            let version = current().await?;
            if version != after || Instant::now() >= heartbeat {
                return Ok(version);
            }
            sleep(POLL).await;
        }
    };
    timeout(DEADLINE, poll).await.ok().transpose()
}
