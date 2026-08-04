# Take-home: Streaming EC account set balance rollups

This document describes the implementation on branch **`feat/ec-rollup`**: what changed, why, and how to run and verify it locally.

---

## Executive summary

**Eventually-consistent (EC) account sets** do not update their aggregated balance synchronously on every post. Balances are folded in by a **rollup** that replays member history using a per-set **watermark** (`latest_seq`) and **PostgreSQL advisory locks** (see `cala-ledger/src/balance/mod.rs`).

**Before:** Applications and tests called public **`recalculate_balances*`** APIs to pull recalculation for chosen set IDs (including a “deep” walk of EC descendants).

**After:** A **stream consumer** reads the **persisted ledger outbox** (`obix`), maps each relevant event to the **minimal set of EC account sets** that may be stale, and applies rollup through the **same internal batch recalc path** as before. In production this runs as a **singleton background job** (`job` crate); in tests, **`CalaLedger::ec_balance_rollup().sync()`** drains the outbox synchronously.

The balance math, watermarks, and lock rules are **unchanged**. Only **triggering and set selection** are new.

---

## What was built

### New module: `cala-ledger/src/ec_rollup/`

| Component | Role |
|-----------|------|
| **`EcBalanceProcessor`** | Reads outbox from `last_sequence`, aggregates affected EC set IDs, commits rollups + cursor in one DB operation. |
| **`EcBalanceRollupInitializer` / job runner** | Job type `cala-ec-balance-rollup`, fixed job id (singleton). Reschedules immediately when work was done, otherwise after 100ms. Retries without a fixed attempt limit. |
| **`EcBalanceRollupService`** | Registers the job and starts the job poller (for embedding apps). |
| **`EcBalanceRollup::sync()`** | Test-oriented drain: repeated `run_once` until idle (in-memory cursor on `CalaLedger`). |

### Event → affected EC sets

Handled outbox payloads (others are ignored):

- **`EntryCreated`** — EC sets that **own** the entry’s account, plus EC **ancestors** of those sets.
- **`EffectiveBalanceCreated` / `EffectiveBalanceUpdated`** — same as entry activity on the balance’s account.
- **`AccountSetMemberCreated` / `AccountSetMemberRemoved`** — EC ancestors of the changed set; if the member is an account or nested set, additional owner/ancestor fan-out.

SQL helpers in `cala-ledger/src/account_set/repo.rs`:

- **`find_ec_owning_set_ids`** — direct EC membership for a leaf account.
- **`find_ec_ancestor_set_ids`** — recursive walk **up** the set-in-set graph, EC sets only.

### Apply path (existing engine)

`rollup_ec_account_sets_in_op` (crate-internal, was the batch recalc body) validates journal + EC flag, then calls:

`balances.recalculate_account_set_balances_batch_in_op`

### Public API changes

**Removed** (callers must migrate):

- `AccountSets::recalculate_balances`, `recalculate_balances_batch`, `recalculate_balances_deep`, and `_in_op` variants.

**Added:**

- `CalaLedger::ec_balance_rollup()` → `.sync()` for synchronous catch-up.
- `EcBalanceRollupService::start(&ledger, &pool)` to run the durable background consumer.
- Re-exports: `EcBalanceProcessor`, `EcBalanceRollup`, `EcBalanceRollupService`, `EcRollupError`.

`list_eventually_consistent_ids` remains for inventory / ops; it is no longer tied to a periodic deep-recalc workflow.

---

## End-to-end behavior

1. A **post**, **membership change**, or **effective balance** write persists domain events to the **outbox** (monotonic sequence).
2. EC set balances may still be **missing or stale** until rollup runs (expected for EC).
3. The consumer reads events with **sequence > last processed**.
4. For each event, it adds EC set IDs to a per-journal batch (deduplicated).
5. In one transaction: **batch rollup** for those sets, then **advance `last_sequence`** (stored in job execution state when using the job; in-memory when using `sync()` in tests).
6. Readers can use `balances().find(...)` on EC sets after catch-up.

---

## How to test locally

### Prerequisites

Same as the main [README](./README.md): **Nix** (and **direnv** if you use it), then from the repo root:

```bash
make reset-deps
cargo nextest run -p cala-ledger
```

### Tests that best demonstrate the feature

| Test | File | What it proves |
|------|------|----------------|
| **`ec_balances_converge_via_outbox_rollup`** | `cala-ledger/tests/ec_rollup.rs` | Post to a member of an EC set → balance absent → `sync_ec_balances` → balance present. |
| EC incremental / idempotency | `cala-ledger/tests/account_set.rs` (existing cases using `helpers::sync_ec_balances`) | Watermark-based incremental rollup still matches inline sets. |
| **`ec_recalc_race_under_concurrency`** | `cala-ledger/tests/ec_recalc_race.rs` | Concurrent posts + rollups; final sync reaches full expected total (lock/watermark invariant). |

Run only the new integration test:

```bash
cargo nextest run -p cala-ledger --test ec_rollup
```

Run the race test (uses an isolated DB per run):

```bash
cargo nextest run -p cala-ledger --test ec_recalc_race
```

### What tests use instead of `recalculate_balances`

`cala-ledger/tests/helpers.rs`:

- **`sync_ec_balances`** — `cala.ec_balance_rollup().sync()` under a mutex when tests share one database.
- **`sync_ec_balances_concurrent`** — same without mutex; for isolated DBs (race tests).

---

## Using the background job in an application

Tests call **`sync()`** and do not require the job migrations in the default test pool helper. A long-running service should:

1. Initialize **`CalaLedger`** with a **`PgPool`** (include **job** crate migrations in your app if not already).
2. Call **`EcBalanceRollupService::start(&cala, &pool).await?`** once at startup.
3. Ensure only **one** instance runs the consumer (enforced by fixed job id + `spawn_unique`).

**Not implemented in this take-home:** auto-start from `CalaLedgerConfig` (documented as a follow-up).

---

## Files touched (review guide)

| Area | Paths |
|------|--------|
| Consumer + job | `cala-ledger/src/ec_rollup/` |
| Wiring | `cala-ledger/src/lib.rs`, `cala-ledger/src/ledger/mod.rs` |
| Set selection SQL + internal rollup | `cala-ledger/src/account_set/repo.rs`, `mod.rs` |
| Tests | `cala-ledger/tests/ec_rollup.rs`, `helpers.rs`, updates in `account_set.rs`, `balance.rs`, `ec_recalc_race.rs`, `effective_balance.rs` |
| Deps | `cala-ledger/Cargo.toml` (`async-trait` for job runner), root `Cargo.lock` |
| Benchmarks | `cala-perf/benches/ledger_benchmarks.rs` (uses `sync()` after public recalc API removal) |

---

## Correctness (for reviewers)

- Rollup still goes through **`recalculate_account_set_balances_batch_in_op`** with the same advisory lock and watermark semantics documented at the top of **`cala-ledger/src/balance/mod.rs`**.
- **`last_sequence`** is updated in the **same atomic operation** as rollup when the job path is used, so progress is not committed without applying work for that batch of events.
- Under load, a rollup pass may **lag** a just-committed post until the next event or job tick; **`ec_recalc_race`** asserts full correctness after a final sync.

---

## Follow-ups (out of scope)

- Metrics: consumer lag (outbox head vs `last_sequence`).
- Tunables: `MAX_EVENTS_PER_RUN` (currently 2000), idle/backoff intervals.
- Optional **`EcBalanceRollupService`** auto-start from ledger config.
- Production runbook: job DB migrations, single-leader deployment.
