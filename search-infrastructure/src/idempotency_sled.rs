use anyhow::Result;
use async_trait::async_trait;
use search_application::IdempotencyPort;
use sled::Db;

pub struct SledIdempotency {
    db: Db,
}

impl SledIdempotency {
    pub fn open(path: &str) -> Result<Self> {
        let db = sled::open(path)?;
        Ok(Self { db })
    }

    fn now_ms() -> u64 {
        chrono::Utc::now().timestamp_millis() as u64
    }
}

#[async_trait]
impl IdempotencyPort for SledIdempotency {
    async fn already_processed(&self, key: &str, ttl_ms: u64) -> Result<bool> {
        if let Some(val) = self.db.get(key)? {
            let ts = u64::from_le_bytes(val.as_ref().try_into().unwrap_or(0u64.to_le_bytes()));
            let now = Self::now_ms();
            if now.saturating_sub(ts) <= ttl_ms {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn mark_processed(&self, key: &str, _ttl_ms: u64) -> Result<()> {
        let now = Self::now_ms().to_le_bytes();
        self.db.insert(key, &now)?;
        self.db.flush()?;
        Ok(())
    }
}
