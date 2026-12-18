use super::MediaService;
use crate::domain::ports::VariantStore;
use crate::domain::{
    aggregate::{require_app, require_owner},
    image_variant::*,
};
use chrono::{DateTime, Utc};
use flare_im_server_runtime::VerifiedContext;
use flare_im_server_runtime::{context::Context, error::Result};
use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::{Mutex, OnceCell, OwnedMutexGuard};

/// Only live requests own this work. The registry holds weak references and
/// neither the shared future nor the worker carries a user's signed context.
pub(super) struct Flight {
    slot: OnceCell<OwnedMutexGuard<()>>,
    output: Shared<BoxFuture<'static, Result<Option<Rendered>>>>,
    published: Mutex<bool>,
}

fn authorized_until(ctx: &Context) -> Result<DateTime<Utc>> {
    ctx.get_data::<VerifiedContext>()
        .and_then(VerifiedContext::claims)
        .and_then(|claims| i64::try_from(claims.exp).ok())
        .and_then(|exp| DateTime::from_timestamp(exp, 0))
        .filter(|until| *until > Utc::now())
        .ok_or_else(denied)
}

async fn within<T>(
    ctx: &Context,
    seconds: u64,
    operation: impl Future<Output = Result<T>>,
) -> Result<T> {
    let lifetime = (authorized_until(ctx)? - Utc::now())
        .to_std()
        .map_err(|_| denied())?;
    let limit = Duration::from_secs(seconds).min(lifetime);
    let budget = ctx.deadline().map_or(limit, |at| {
        at.saturating_duration_since(std::time::Instant::now())
            .min(limit)
    });
    if budget.is_zero() {
        return Err(unavailable());
    }
    tokio::select! {
        biased;
        _ = ctx.cancelled() => Err(unavailable()),
        result = tokio::time::timeout(budget, operation) => match result {
            Ok(result) => result,
            Err(_) if lifetime <= budget => Err(denied()),
            Err(_) => Err(unavailable()),
        },
    }
}

impl MediaService {
    fn variant_store(&self) -> Result<&dyn VariantStore> {
        self.object_repo
            .as_ref()
            .and_then(|r| r.variants())
            .ok_or_else(unavailable)
    }

    async fn authorized_source(&self, ctx: &Context, reference: &Reference) -> Result<Source> {
        require_owner(ctx)?;
        let app = require_app(ctx)?;
        reference.validate()?;
        let file = self
            .metadata_store
            .as_ref()
            .ok_or_else(unavailable)?
            .load_metadata(ctx, &reference.file_id)
            .await?
            .ok_or_else(denied)?;
        let message = self
            .message_reader
            .as_ref()
            .ok_or_else(unavailable)?
            .read_visible_message(ctx, &reference.conversation_id, reference.seq)
            .await?
            .ok_or_else(denied)?;
        if !reference.allows(&file, &message) {
            return Err(denied());
        }
        self.variant_store()?.source(app, &file).await
    }

    async fn recheck(&self, ctx: &Context, reference: &Reference, source: &Source) -> Result<()> {
        authorized_until(ctx)?;
        if self.authorized_source(ctx, reference).await? != *source
            || ctx.is_cancelled()
            || ctx
                .deadline()
                .is_some_and(|at| at <= std::time::Instant::now())
        {
            return Err(unavailable());
        }
        authorized_until(ctx)?;
        Ok(())
    }

    pub async fn resolve_variant(
        &self,
        ctx: &Context,
        reference: &Reference,
    ) -> Result<Option<Ticket>> {
        within(ctx, 5, async {
            let source = self.authorized_source(ctx, reference).await?;
            let store = self.variant_store()?;
            let Some(details) = store.inspect(&source).await? else {
                return Ok(None);
            };
            self.recheck(ctx, reference, &source).await?;
            let until = authorized_until(ctx)?;
            let ticket = store.sign(&source, details, until).await?;
            if ticket.expires_at > until || ticket.expires_at <= Utc::now() {
                return Err(denied());
            }
            self.usage.media_egress(require_app(ctx)?, details.size);
            Ok(Some(ticket))
        })
        .await
    }

    async fn join_variant(&self, source: &Source) -> Result<Arc<Flight>> {
        let mut jobs = self.variant_jobs.lock().await;
        if let Some(job) = jobs.get(&source.digest).and_then(Weak::upgrade) {
            return Ok(job);
        }
        jobs.retain(|_, job| job.strong_count() > 0);
        let repository = self.object_repo.clone().ok_or_else(unavailable)?;
        let renderer = self.renderer.clone().ok_or_else(unavailable)?;
        let input = source.clone();
        let output = async move {
            let store = repository.variants().ok_or_else(unavailable)?;
            if store.inspect(&input).await?.is_some() {
                return Ok(None);
            }
            let image = renderer.render(store.read(&input).await?).await?;
            image.details.validate()?;
            if image.details.size != image.png.len() as u64 {
                return Err(invalid_image());
            }
            Ok(Some(image))
        }
        .boxed()
        .shared();
        let job = Arc::new(Flight {
            slot: OnceCell::new(),
            output,
            published: Mutex::new(false),
        });
        jobs.insert(source.digest.clone(), Arc::downgrade(&job));
        Ok(job)
    }

    pub async fn prepare_variant(&self, ctx: &Context, reference: &Reference) -> Result<()> {
        within(ctx, 15, async {
            let source = self.authorized_source(ctx, reference).await?;
            let store = self.variant_store()?;
            if store.inspect(&source).await?.is_some() {
                return Ok(());
            }
            // Admission covers followers too. There is one slot across all
            // versions, held from the bounded read through publication.
            let _admission = self
                .variant_capacity
                .try_acquire()
                .map_err(|_| unavailable())?;
            let job = self.join_variant(&source).await?;
            job.slot
                .get_or_init(|| self.variant_slot.clone().lock_owned())
                .await;
            self.recheck(ctx, reference, &source).await?;
            let Some(output) = job.output.clone().await? else {
                return Ok(());
            };
            // Only a still-authorized waiter can start the conditional PUT.
            // Dropping a publisher releases the lock; another waiter can retry
            // against the same immutable bytes and validate a competing winner.
            let mut published = job.published.lock().await;
            self.recheck(ctx, reference, &source).await?;
            if !*published {
                store.publish(&source, output).await?;
                *published = true;
            }
            Ok(())
        })
        .await
    }
}
