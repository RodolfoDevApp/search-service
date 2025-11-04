// Application: casos de uso minimos y puertos para mantener hexagonal.

use anyhow::Result;
use async_trait::async_trait;
use search_domain::CatalogEvent;

#[async_trait]
pub trait IdempotencyPort: Send + Sync {
    async fn already_processed(&self, key: &str, ttl_ms: u64) -> Result<bool>;
    async fn mark_processed(&self, key: &str, ttl_ms: u64) -> Result<()>;
}

#[async_trait]
pub trait SearchIndexPort: Send + Sync {
    async fn apply(&self, evt: &CatalogEvent) -> Result<()>;
}

pub struct IngestEventUseCase<I, X>
where
    I: IdempotencyPort,
    X: SearchIndexPort,
{
    idem: I,
    index: X,
    ttl_ms: u64,
}

impl<I, X> IngestEventUseCase<I, X>
where
    I: IdempotencyPort,
    X: SearchIndexPort,
{
    pub fn new(idem: I, index: X, ttl_ms: u64) -> Self {
        Self { idem, index, ttl_ms }
    }

    pub async fn handle(&self, evt: &CatalogEvent, event_key: &str) -> Result<()> {
        if self.idem.already_processed(event_key, self.ttl_ms).await? {
            return Ok(());
        }
        self.index.apply(evt).await?;
        self.idem.mark_processed(event_key, self.ttl_ms).await?;
        Ok(())
    }
}
