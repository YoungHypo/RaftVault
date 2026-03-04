use std::collections::HashMap;
use std::time::Duration;

use proto::domain::{TransferCommand, TxIdentity};
use proto::raftvault::Decision;
use shard::engine::{DecideStatus, EngineError, PrepareStatus, ShardEngine, ShardEngineHandle, now_unix_ms};

fn new_engine() -> ShardEngine {
    let balances = [(1_u64, 10_u64), (2_u64, 10_u64), (3_u64, 10_u64), (4_u64, 10_u64)]
        .into_iter()
        .collect::<HashMap<_, _>>();
    ShardEngine::new(balances)
}

fn id(tx_id: &str, index: u64, term: u64) -> TxIdentity {
    TxIdentity {
        tx_id: tx_id.to_string(),
        raft_index: index,
        raft_term: term,
    }
}

fn tx(tx_id: &str, from: u64, to: u64, amount: u64) -> TransferCommand {
    TransferCommand {
        tx_id: tx_id.to_string(),
        from_account: from,
        to_account: to,
        amount,
        client_id: 10,
        serial_number: 20,
    }
}

#[test]
fn phase3_prepare_commit_updates_balances() {
    let mut engine = new_engine();
    let tx_id = id("tx-commit", 100, 8);
    let deadline = now_unix_ms() + 1_000;

    assert_eq!(
        engine.prepare(tx_id.clone(), tx("tx-commit", 1, 2, 3), deadline),
        Ok(PrepareStatus::Prepared)
    );
    assert_eq!(engine.decide(tx_id, Decision::Commit), Ok(DecideStatus::Applied));
    assert_eq!(engine.balance_of(1), Some(7));
    assert_eq!(engine.balance_of(2), Some(13));
}

#[test]
fn phase3_prepare_abort_keeps_balances() {
    let mut engine = new_engine();
    let tx_id = id("tx-abort", 101, 8);
    let before_1 = engine.balance_of(1);
    let before_2 = engine.balance_of(2);

    assert_eq!(
        engine.prepare(tx_id.clone(), tx("tx-abort", 1, 2, 3), now_unix_ms() + 1_000),
        Ok(PrepareStatus::Prepared)
    );
    assert_eq!(engine.decide(tx_id, Decision::Abort), Ok(DecideStatus::Applied));
    assert_eq!(engine.balance_of(1), before_1);
    assert_eq!(engine.balance_of(2), before_2);
}

#[test]
fn phase3_prepare_rejects_missing_account() {
    let mut engine = new_engine();
    let result = engine.prepare(
        id("tx-missing-account", 102, 8),
        tx("tx-missing-account", 1, 9999, 1),
        now_unix_ms() + 1_000,
    );
    assert!(matches!(
        result,
        Err(EngineError::AccountNotFound { account_id: 9999 })
    ));
}

#[test]
fn phase3_prepare_rejects_insufficient_funds() {
    let mut engine = new_engine();
    let result = engine.prepare(
        id("tx-insufficient", 103, 8),
        tx("tx-insufficient", 1, 2, 100),
        now_unix_ms() + 1_000,
    );
    assert!(matches!(result, Err(EngineError::InsufficientFunds { .. })));
}

#[test]
fn phase3_prepare_idempotent_with_same_identity_and_payload() {
    let mut engine = new_engine();
    let tx_id = id("tx-idempotent-prepare", 104, 8);
    let payload = tx("tx-idempotent-prepare", 1, 2, 2);

    assert_eq!(
        engine.prepare(tx_id.clone(), payload.clone(), now_unix_ms() + 1_000),
        Ok(PrepareStatus::Prepared)
    );
    assert_eq!(
        engine.prepare(tx_id, payload, now_unix_ms() + 2_000),
        Ok(PrepareStatus::AlreadyPrepared)
    );
}

#[test]
fn phase3_prepare_rejects_same_identity_but_different_payload() {
    let mut engine = new_engine();
    let tx_id = id("tx-prepare-conflict", 105, 8);

    assert_eq!(
        engine.prepare(
            tx_id.clone(),
            tx("tx-prepare-conflict", 1, 2, 2),
            now_unix_ms() + 1_000
        ),
        Ok(PrepareStatus::Prepared)
    );

    let second = engine.prepare(
        tx_id,
        tx("tx-prepare-conflict", 1, 3, 2),
        now_unix_ms() + 2_000,
    );
    assert!(matches!(second, Err(EngineError::PrepareConflict { .. })));
}

#[test]
fn phase3_decide_idempotent_for_same_decision() {
    let mut engine = new_engine();
    let tx_id = id("tx-idempotent-decide", 106, 8);

    assert_eq!(
        engine.prepare(
            tx_id.clone(),
            tx("tx-idempotent-decide", 1, 2, 1),
            now_unix_ms() + 1_000
        ),
        Ok(PrepareStatus::Prepared)
    );
    assert_eq!(
        engine.decide(tx_id.clone(), Decision::Commit),
        Ok(DecideStatus::Applied)
    );
    assert_eq!(
        engine.decide(tx_id, Decision::Commit),
        Ok(DecideStatus::AlreadyApplied)
    );
}

#[test]
fn phase3_decide_rejects_conflicting_decision() {
    let mut engine = new_engine();
    let tx_id = id("tx-decision-mismatch", 107, 8);

    assert_eq!(
        engine.prepare(
            tx_id.clone(),
            tx("tx-decision-mismatch", 1, 2, 1),
            now_unix_ms() + 1_000
        ),
        Ok(PrepareStatus::Prepared)
    );
    assert_eq!(engine.decide(tx_id.clone(), Decision::Commit), Ok(DecideStatus::Applied));

    let conflicting = engine.decide(tx_id, Decision::Abort);
    assert!(matches!(conflicting, Err(EngineError::DecisionMismatch { .. })));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn phase3_concurrent_prepare_keeps_lock_mutex() {
    let balances = [(1_u64, 10_u64), (2_u64, 10_u64), (3_u64, 10_u64)]
        .into_iter()
        .collect::<HashMap<_, _>>();
    let engine = ShardEngineHandle::new(balances);
    let now = now_unix_ms();

    let e1 = engine.clone();
    let t1 = tokio::spawn(async move {
        e1.prepare(id("tx-a", 108, 8), tx("tx-a", 1, 2, 1), now + 5_000)
            .await
    });
    let e2 = engine.clone();
    let t2 = tokio::spawn(async move {
        e2.prepare(id("tx-b", 109, 8), tx("tx-b", 1, 3, 1), now + 5_000)
            .await
    });

    let r1 = t1.await.expect("task1 should finish");
    let r2 = t2.await.expect("task2 should finish");
    let successes = [r1.is_ok(), r2.is_ok()]
        .into_iter()
        .filter(|ok| *ok)
        .count();
    assert_eq!(successes, 1, "only one tx should acquire account 1 lock");
}

#[test]
fn phase3_lease_sweep_reclaims_expired_prepare_and_allows_retry() {
    let mut engine = new_engine();
    let now = now_unix_ms();

    assert_eq!(
        engine.prepare(id("tx-lock-1", 110, 8), tx("tx-lock-1", 1, 2, 1), now + 5),
        Ok(PrepareStatus::Prepared)
    );
    let blocked = engine.prepare(id("tx-lock-2", 111, 8), tx("tx-lock-2", 1, 3, 1), now + 1_000);
    assert!(matches!(blocked, Err(EngineError::LockConflict { .. })));

    std::thread::sleep(Duration::from_millis(10));
    assert_eq!(engine.sweep_expired(now_unix_ms()), 1);

    assert_eq!(
        engine.prepare(
            id("tx-lock-2", 111, 8),
            tx("tx-lock-2", 1, 3, 1),
            now_unix_ms() + 1_000
        ),
        Ok(PrepareStatus::Prepared)
    );
}
