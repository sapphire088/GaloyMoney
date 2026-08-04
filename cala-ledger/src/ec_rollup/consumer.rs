use async_trait::async_trait;
use ::job::{
    CurrentJob, Job, JobCompletion, JobInitializer, JobRunner, JobSpawner, JobType, RetrySettings,
};
use serde::{Deserialize, Serialize};

use crate::ledger::CalaLedger;

use super::{processor::EcBalanceProcessor, ec_balance_consumer_job_id};

pub const EC_BALANCE_ROLLUP_JOB_TYPE: &str = "cala-ec-balance-rollup";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EcBalanceRollupConfig {}

pub struct EcBalanceRollupInitializer {
    pub(super) ledger: CalaLedger,
}

impl JobInitializer for EcBalanceRollupInitializer {
    type Config = EcBalanceRollupConfig;

    fn job_type(&self) -> JobType {
        JobType::new(EC_BALANCE_ROLLUP_JOB_TYPE)
    }

    fn retry_on_error_settings(&self) -> RetrySettings {
        RetrySettings {
            n_attempts: None,
            ..Default::default()
        }
    }

    fn init(
        &self,
        _job: &Job,
        _spawner: JobSpawner<Self::Config>,
    ) -> Result<Box<dyn JobRunner>, Box<dyn std::error::Error>> {
        Ok(Box::new(EcBalanceRollupRunner {
            ledger: self.ledger.clone(),
        }))
    }
}

struct EcBalanceRollupRunner {
    ledger: CalaLedger,
}

#[async_trait]
impl JobRunner for EcBalanceRollupRunner {
    async fn run(
        &self,
        mut current_job: CurrentJob,
    ) -> Result<JobCompletion, Box<dyn std::error::Error>> {
        if *current_job.id() != ec_balance_consumer_job_id() {
            return Ok(JobCompletion::Complete);
        }

        let mut job_ctx = Some(&mut current_job);
        let processed = EcBalanceProcessor::run_once(&self.ledger, &mut job_ctx)
            .await
            .map_err(|e| -> Box<dyn std::error::Error> { Box::new(e) })?;

        if processed == 0 {
            Ok(JobCompletion::RescheduleIn(std::time::Duration::from_millis(
                100,
            )))
        } else {
            Ok(JobCompletion::RescheduleNow)
        }
    }
}
