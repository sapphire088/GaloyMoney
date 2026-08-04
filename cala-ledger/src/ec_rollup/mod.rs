//! Incremental eventually-consistent account set balance rollups driven by
//! the ledger outbox and a durable background job.

mod consumer;
mod processor;

pub use consumer::{EcBalanceRollupConfig, EcBalanceRollupInitializer, EC_BALANCE_ROLLUP_JOB_TYPE};
pub use processor::{EcBalanceProcessor, EcRollupError, ExecutionState};

use std::sync::Arc;

use ::job::{JobId, JobOutcome, JobSvcConfig, Jobs};
use sqlx::PgPool;

use crate::ledger::{error::LedgerError, CalaLedger};

/// Fixed job id for the singleton EC balance consumer (`spawn_unique`).
pub fn ec_balance_consumer_job_id() -> JobId {
    JobId::from(uuid::uuid!("00000000-0000-4000-8000-000000000001"))
}

/// Background job service plus helpers to drain the outbox in tests.
pub struct EcBalanceRollupService {
    jobs: Arc<Jobs>,
    consumer_job_id: JobId,
}

impl EcBalanceRollupService {
    /// Register the consumer job and start the job poller.
    pub async fn start(ledger: &CalaLedger, pool: &PgPool) -> Result<Self, LedgerError> {
        let config = JobSvcConfig::builder()
            .pool(pool.clone())
            .build()
            .map_err(|e| LedgerError::ConfigError(e.to_string()))?;

        let mut jobs = Jobs::init(config)
            .await
            .map_err(|e| LedgerError::ConfigError(e.to_string()))?;

        let spawner = jobs.add_initializer(EcBalanceRollupInitializer {
            ledger: ledger.clone(),
        });

        let consumer_job_id = ec_balance_consumer_job_id();

        spawner
            .spawn_unique(consumer_job_id, EcBalanceRollupConfig {})
            .await
            .map_err(|e| LedgerError::ConfigError(e.to_string()))?;

        jobs.start_poll()
            .await
            .map_err(|e| LedgerError::ConfigError(e.to_string()))?;

        Ok(Self {
            jobs: Arc::new(jobs),
            consumer_job_id,
        })
    }

    pub async fn wait_for_job_round(
        &self,
        timeout: std::time::Duration,
    ) -> Result<JobOutcome, LedgerError> {
        self.jobs
            .await_completion(self.consumer_job_id, Some(timeout))
            .await
            .map_err(|e| LedgerError::ConfigError(e.to_string()))
    }
}

/// Convenience wrapper for callers holding a [`CalaLedger`].
pub struct EcBalanceRollup<'a> {
    ledger: &'a CalaLedger,
}

impl<'a> EcBalanceRollup<'a> {
    pub fn new(ledger: &'a CalaLedger) -> Self {
        Self { ledger }
    }

    pub async fn sync(&self) -> Result<(), EcRollupError> {
        EcBalanceProcessor::process_until_idle(self.ledger, 10_000).await
    }
}
