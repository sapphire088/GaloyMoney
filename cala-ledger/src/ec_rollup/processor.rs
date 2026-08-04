use std::collections::{HashMap, HashSet};

use futures::{FutureExt, StreamExt};
use obix::EventSequence;
use serde::{Deserialize, Serialize};
use tracing::instrument;

use cala_types::outbox::OutboxEventPayload;

use crate::{
    account_set::error::AccountSetError, ledger::CalaLedger, primitives::*,
};

const MAX_EVENTS_PER_RUN: usize = 2_000;
/// Test `sync()` drain: wait for PG backfill when nothing is buffered yet.
const BACKLOG_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExecutionState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sequence: Option<EventSequence>,
}

/// Incrementally fold outbox events into eventually-consistent set balances.
pub struct EcBalanceProcessor;

impl EcBalanceProcessor {
    #[instrument(name = "cala_ledger.ec_rollup.run_once", skip(ledger, current_job))]
    pub async fn run_once(
        ledger: &CalaLedger,
        current_job: &mut Option<&mut ::job::CurrentJob>,
    ) -> Result<usize, EcRollupError> {
        let sync_in_memory = current_job.is_none();
        let mut state = if let Some(job) = current_job.as_mut() {
            job.execution_state::<ExecutionState>()
                .map_err(EcRollupError::Json)?
                .unwrap_or_default()
        } else {
            ledger.ec_rollup_state().lock().await.clone()
        };

        let start_after = state
            .last_sequence
            .unwrap_or(EventSequence::BEGIN);
        let mut listener = ledger.register_outbox_listener(Some(start_after));

        let mut pending: HashMap<JournalId, HashSet<AccountSetId>> = HashMap::new();
        let mut last_sequence = state.last_sequence;
        let mut count = 0usize;

        while count < MAX_EVENTS_PER_RUN {
            let item = match listener.next().now_or_never() {
                Some(Some(item)) => Some(item),
                Some(None) => None,
                None if count > 0 => None,
                None if !sync_in_memory => None,
                None => match tokio::time::timeout(BACKLOG_WAIT, listener.next()).await {
                    Ok(Some(item)) => Some(item),
                    _ => None,
                },
            };
            let Some(item) = item else {
                break;
            };
            let event = item.map_err(EcRollupError::Outbox)?;
            let sequence = event.sequence;
            let payload = event
                .payload
                .as_ref()
                .ok_or(EcRollupError::MissingPayload)?;

            collect_affected_ec_sets(ledger, payload, &mut pending).await?;

            last_sequence = Some(sequence);
            count += 1;
        }

        if count == 0 {
            return Ok(0);
        }

        let mut op = ledger.begin_operation().await.map_err(EcRollupError::Ledger)?;

        for (journal_id, set_ids) in pending {
            if set_ids.is_empty() {
                continue;
            }
            let mut ids: Vec<AccountSetId> = set_ids.into_iter().collect();
            ids.sort_by_key(|id| uuid::Uuid::from(*id));
            ledger
                .account_sets()
                .rollup_ec_account_sets_in_op(&mut op, journal_id, &ids)
                .await
                .map_err(EcRollupError::AccountSet)?;
        }

        state.last_sequence = last_sequence;

        if let Some(job) = current_job.as_mut() {
            job.update_execution_state_in_op(&mut op, &state)
                .await
                .map_err(EcRollupError::Job)?;
        }

        op.commit().await.map_err(EcRollupError::Sqlx)?;

        if sync_in_memory {
            *ledger.ec_rollup_state().lock().await = state;
        }

        Ok(count)
    }

    pub async fn process_until_idle(
        ledger: &CalaLedger,
        max_rounds: u32,
    ) -> Result<(), EcRollupError> {
        let mut job_ctx = None;
        for _ in 0..max_rounds {
            let n = Self::run_once(ledger, &mut job_ctx).await?;
            if n == 0 {
                return Ok(());
            }
        }
        Err(EcRollupError::DidNotConverge)
    }
}

async fn collect_affected_ec_sets(
    ledger: &CalaLedger,
    payload: &OutboxEventPayload,
    pending: &mut HashMap<JournalId, HashSet<AccountSetId>>,
) -> Result<(), EcRollupError> {
    match payload {
        OutboxEventPayload::EntryCreated { entry } => {
            extend_ec_sets_for_account_activity(
                ledger,
                pending,
                entry.journal_id,
                entry.account_id,
            )
            .await?;
        }
        OutboxEventPayload::AccountSetMemberCreated {
            account_set_id,
            member_id,
        }
        | OutboxEventPayload::AccountSetMemberRemoved {
            account_set_id,
            member_id,
        } => {
            let journal_id = ledger
                .account_sets()
                .find(*account_set_id)
                .await
                .map_err(EcRollupError::AccountSet)?
                .values()
                .journal_id;
            extend_ec_sets_for_membership_change(
                ledger,
                pending,
                journal_id,
                *account_set_id,
                member_id,
            )
            .await?;
        }
        OutboxEventPayload::EffectiveBalanceCreated { balance }
        | OutboxEventPayload::EffectiveBalanceUpdated { balance } => {
            extend_ec_sets_for_account_activity(
                ledger,
                pending,
                balance.journal_id,
                balance.account_id,
            )
            .await?;
        }
        _ => {}
    }
    Ok(())
}

/// EC sets that must be rolled up when a leaf account's balance changes:
/// direct owners plus EC ancestors of each owner (e.g. root above `set_a`).
async fn extend_ec_sets_for_account_activity(
    ledger: &CalaLedger,
    pending: &mut HashMap<JournalId, HashSet<AccountSetId>>,
    journal_id: JournalId,
    account_id: AccountId,
) -> Result<(), EcRollupError> {
    let owning = ledger
        .account_sets()
        .find_ec_owning_set_ids(journal_id, account_id)
        .await
        .map_err(EcRollupError::AccountSet)?;
    for set_id in owning {
        pending.entry(journal_id).or_default().insert(set_id);
        let ancestors = ledger
            .account_sets()
            .find_ec_ancestor_set_ids(journal_id, AccountId::from(set_id))
            .await
            .map_err(EcRollupError::AccountSet)?;
        pending.entry(journal_id).or_default().extend(ancestors);
    }
    Ok(())
}

async fn extend_ec_sets_for_membership_change(
    ledger: &CalaLedger,
    pending: &mut HashMap<JournalId, HashSet<AccountSetId>>,
    journal_id: JournalId,
    account_set_id: AccountSetId,
    member_id: &cala_types::account_set::AccountSetMemberId,
) -> Result<(), EcRollupError> {
    let ancestor_sets = ledger
        .account_sets()
        .find_ec_ancestor_set_ids(journal_id, AccountId::from(account_set_id))
        .await
        .map_err(EcRollupError::AccountSet)?;
    pending.entry(journal_id).or_default().extend(ancestor_sets);

    match member_id {
        cala_types::account_set::AccountSetMemberId::Account(account_id) => {
            extend_ec_sets_for_account_activity(ledger, pending, journal_id, *account_id).await?;
        }
        cala_types::account_set::AccountSetMemberId::AccountSet(nested) => {
            let nested_ancestors = ledger
                .account_sets()
                .find_ec_ancestor_set_ids(journal_id, AccountId::from(*nested))
                .await
                .map_err(EcRollupError::AccountSet)?;
            pending.entry(journal_id).or_default().extend(nested_ancestors);
        }
    }
    Ok(())
}

#[derive(thiserror::Error, Debug)]
pub enum EcRollupError {
    #[error("EcRollupError - Ledger: {0}")]
    Ledger(#[from] crate::ledger::error::LedgerError),
    #[error("EcRollupError - AccountSet: {0}")]
    AccountSet(#[from] AccountSetError),
    #[error("EcRollupError - Job: {0}")]
    Job(#[from] ::job::error::JobError),
    #[error("EcRollupError - Json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("EcRollupError - Sqlx: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("EcRollupError - Outbox: {0}")]
    Outbox(obix::UndecodableEventError),
    #[error("EcRollupError - missing outbox payload")]
    MissingPayload,
    #[error("EcRollupError - rollup did not converge within max rounds")]
    DidNotConverge,
}
