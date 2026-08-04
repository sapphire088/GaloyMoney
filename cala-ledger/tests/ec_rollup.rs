//! Integration test: EC balances converge via outbox-driven rollup (not batch recalc).

mod helpers;

use rand::distr::{Alphanumeric, SampleString};

use cala_ledger::{account_set::*, tx_template::*, primitives::BalanceRollup, *};

#[tokio::test]
async fn ec_balances_converge_via_outbox_rollup() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool.clone())
            .exec_migrations(false)
            .build()?,
    )
    .await?;

    let journal = cala.journals().create(helpers::test_journal()).await?;
    let (sender, receiver) = helpers::test_accounts();
    let sender = cala.accounts().create(sender).await?;
    let receiver = cala.accounts().create(receiver).await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await?;

    let ec_set = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("EC rollup test set")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::EventuallyConsistent)
                .build()?,
        )
        .await?;

    cala.account_sets()
        .add_member(ec_set.id(), receiver.id())
        .await?;

    let mut params = Params::new();
    params.insert("journal_id", journal.id().to_string());
    params.insert("sender", sender.id());
    params.insert("recipient", receiver.id());
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    assert!(
        cala.balances()
            .find(journal.id(), ec_set.id(), "BTC".parse()?)
            .await
            .is_err()
    );

    helpers::sync_ec_balances(&cala).await?;

    assert!(
        cala.balances()
            .find(journal.id(), ec_set.id(), "BTC".parse()?)
            .await
            .is_ok()
    );

    Ok(())
}
