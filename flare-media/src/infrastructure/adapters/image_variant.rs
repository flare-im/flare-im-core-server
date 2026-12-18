//! One supervised worker. No disk, object credentials or signed user context in the codec.
use crate::domain::image_variant::*;
use crate::domain::ports::Renderer;
use flare_im_server_runtime::error::Result;
use std::{process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::{mpsc, oneshot},
};

mod codec;
pub use codec::run_child;
pub const CHILD_ARG: &str = "--render-clipboard-image";

struct Job {
    bytes: Vec<u8>,
    reply: oneshot::Sender<Result<Rendered>>,
}

pub struct Worker(mpsc::Receiver<Job>);
struct Sender(mpsc::Sender<Job>);

pub fn channel() -> (Arc<dyn Renderer>, Worker) {
    let (tx, rx) = mpsc::channel(1);
    (Arc::new(Sender(tx)), Worker(rx))
}

#[async_trait::async_trait]
impl Renderer for Sender {
    async fn render(&self, bytes: Vec<u8>) -> Result<Rendered> {
        let (reply, result) = oneshot::channel();
        self.0
            .try_send(Job { bytes, reply })
            .map_err(|_| unavailable())?;
        result.await.map_err(|_| unavailable())?
    }
}

impl Worker {
    pub async fn run(self, shutdown: impl Future, executable: std::path::PathBuf) -> Result<()> {
        let mut rx = self.0;
        tokio::pin!(shutdown);
        loop {
            let job = tokio::select! {
                biased;
                _ = &mut shutdown => break,
                Some(job) = rx.recv() => job,
            };
            let Job { bytes, mut reply } = job;
            if reply.is_closed() {
                continue;
            }
            let child = Command::new(&executable)
                .arg(CHILD_ARG)
                .env_clear()
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn();
            let Ok(mut child) = child else {
                let _ = reply.send(Err(unavailable()));
                continue;
            };
            let mut stopping = false;
            let result = tokio::select! {
                biased;
                _ = &mut shutdown => { stopping = true; Err(unavailable()) },
                _ = reply.closed() => Err(unavailable()),
                _ = tokio::time::sleep(Duration::from_secs(8)) => Err(unavailable()),
                result = exchange(&mut child, bytes) => result,
            };
            if result.is_err() {
                let _ = child.start_kill();
                child.wait().await.map_err(|_| unavailable())?;
            }
            let _ = reply.send(result);
            if stopping {
                break;
            }
        }
        Ok(())
    }
}

async fn exchange(child: &mut tokio::process::Child, bytes: Vec<u8>) -> Result<Rendered> {
    let mut input = child.stdin.take().ok_or_else(unavailable)?;
    input.write_all(&bytes).await.map_err(|_| unavailable())?;
    drop(input);
    drop(bytes);
    let mut output = child.stdout.take().ok_or_else(unavailable)?;
    let mut header = [0; 16];
    let received = output.read_exact(&mut header).await;
    let mut png = Vec::new();
    output
        .take(OUTPUT_LIMIT + 1)
        .read_to_end(&mut png)
        .await
        .map_err(|_| unavailable())?;
    if png.len() as u64 > OUTPUT_LIMIT {
        return Err(over_limit());
    }
    match child.wait().await.map_err(|_| unavailable())?.code() {
        Some(0) => (),
        Some(2) => return Err(invalid_image()),
        Some(3) | None => return Err(over_limit()),
        _ => return Err(unavailable()),
    }
    received.map_err(|_| invalid_image())?;
    let [source_width, source_height, width, height] = header
        .as_chunks::<4>()
        .0
        .try_into()
        .map(|fields: [[u8; 4]; 4]| fields.map(u32::from_be_bytes))
        .map_err(|_| invalid_image())?;
    let details = Details {
        source_width,
        source_height,
        width,
        height,
        size: png.len() as u64,
    };
    details.validate()?;
    if !png.starts_with(b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR")
        || png.get(16..20) != Some(width.to_be_bytes().as_slice())
        || png.get(20..24) != Some(height.to_be_bytes().as_slice())
        || !png.ends_with(b"IEND\xaeB\x60\x82")
    {
        return Err(invalid_image());
    }
    Ok(Rendered {
        details,
        png: png.into(),
    })
}
