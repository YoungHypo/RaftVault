use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use ::common::telemetry;
use async_trait::async_trait;
use coordinator::twopc::{
    ShardTransport, TwoPhaseCoordinator, TwoPhaseOptions, TxState,
};
use proto::domain::{TransferCommand, TxIdentity};
use proto::raftvault::{
    DecideRequest, DecideResponse, Decision, ErrorCode, ErrorDetail, PrepareRequest, PrepareResponse,
};

#[derive(Clone, Copy)]
enum PrepareBehavior {
    Yes,
    No,
    Timeout,
}

#[derive(Clone)]
struct MockShardTransport {
    behavior_by_shard: HashMap<String, PrepareBehavior>,
}

#[async_trait]
impl ShardTransport for MockShardTransport {
    async fn prepare(
        &self,
        shard_addr: &str,
        request: PrepareRequest,
    ) -> Result<PrepareResponse, ErrorDetail> {
        let Some(id) = request.id else {
            return Err(ErrorDetail {
                code: ErrorCode::InvalidArgument as i32,
                message: "missing id".to_string(),
                retriable: false,
            });
        };
        let mode = self
            .behavior_by_shard
            .get(shard_addr)
            .copied()
            .unwrap_or(PrepareBehavior::Yes);
        match mode {
            PrepareBehavior::Yes => Ok(PrepareResponse {
                id: Some(id),
                yes: true,
                reason: String::new(),
                error: None,
            }),
            PrepareBehavior::No => Ok(PrepareResponse {
                id: Some(id),
                yes: false,
                reason: "mock NO vote".to_string(),
                error: Some(ErrorDetail {
                    code: ErrorCode::LockConflict as i32,
                    message: "lock conflict".to_string(),
                    retriable: false,
                }),
            }),
            PrepareBehavior::Timeout => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok(PrepareResponse {
                    id: Some(id),
                    yes: true,
                    reason: String::new(),
                    error: None,
                })
            }
        }
    }

    async fn decide(
        &self,
        _shard_addr: &str,
        request: DecideRequest,
    ) -> Result<DecideResponse, ErrorDetail> {
        Ok(DecideResponse {
            id: request.id,
            applied: true,
            error: None,
        })
    }
}

fn tx_identity(tx_id: &str, index: u64, term: u64) -> TxIdentity {
    TxIdentity {
        tx_id: tx_id.to_string(),
        raft_index: index,
        raft_term: term,
    }
}

fn transfer(tx_id: &str, from: u64, to: u64, amount: u64) -> TransferCommand {
    TransferCommand {
        tx_id: tx_id.to_string(),
        from_account: from,
        to_account: to,
        amount,
        client_id: 1,
        serial_number: 1,
    }
}

fn options() -> TwoPhaseOptions {
    TwoPhaseOptions {
        account_to_shard: HashMap::from([
            (100_u64, "shard-a".to_string()),
            (200_u64, "shard-b".to_string()),
            (300_u64, "shard-c".to_string()),
        ]),
        per_rpc_timeout: Duration::from_millis(20),
        max_prepare_retries: 1,
        prepare_lease_ms: 5_000,
    }
}

#[tokio::test]
async fn phase4_success_path_commits() -> anyhow::Result<()> {
    telemetry::init_tracing("coordinator");
    let coordinator = TwoPhaseCoordinator::new(
        options(),
        Arc::new(MockShardTransport {
            behavior_by_shard: HashMap::new(),
        }),
    );
    let id = tx_identity("tx-phase4-success", 10, 2);
    let outcome = coordinator
        .execute(id.clone(), transfer("tx-phase4-success", 100, 200, 1))
        .await
        .map_err(|e| anyhow::anyhow!("2pc execute failed: {}", e.message))?;

    assert_eq!(outcome.decision, Decision::Commit);
    let status = coordinator
        .get_status(&id)
        .await
        .ok_or_else(|| anyhow::anyhow!("missing status"))?;
    assert_eq!(status.state, TxState::Finalized);
    assert_eq!(status.decision, Some(Decision::Commit));
    Ok(())
}

#[tokio::test]
async fn phase4_abort_when_any_participant_votes_no() -> anyhow::Result<()> {
    telemetry::init_tracing("coordinator");
    let coordinator = TwoPhaseCoordinator::new(
        options(),
        Arc::new(MockShardTransport {
            behavior_by_shard: HashMap::from([("shard-b".to_string(), PrepareBehavior::No)]),
        }),
    );
    let id = tx_identity("tx-phase4-abort-no", 11, 2);
    let outcome = coordinator
        .execute(id.clone(), transfer("tx-phase4-abort-no", 100, 200, 1))
        .await
        .map_err(|e| anyhow::anyhow!("2pc execute failed: {}", e.message))?;

    assert_eq!(outcome.decision, Decision::Abort);
    let status = coordinator
        .get_status(&id)
        .await
        .ok_or_else(|| anyhow::anyhow!("missing status"))?;
    assert_eq!(status.state, TxState::Finalized);
    assert_eq!(status.decision, Some(Decision::Abort));
    Ok(())
}

#[tokio::test]
async fn phase4_abort_on_prepare_timeout_after_retries() -> anyhow::Result<()> {
    telemetry::init_tracing("coordinator");
    let coordinator = TwoPhaseCoordinator::new(
        options(),
        Arc::new(MockShardTransport {
            behavior_by_shard: HashMap::from([("shard-b".to_string(), PrepareBehavior::Timeout)]),
        }),
    );
    let id = tx_identity("tx-phase4-timeout", 12, 2);
    let outcome = coordinator
        .execute(id.clone(), transfer("tx-phase4-timeout", 100, 200, 1))
        .await
        .map_err(|e| anyhow::anyhow!("2pc execute failed: {}", e.message))?;

    assert_eq!(outcome.decision, Decision::Abort);
    assert!(
        outcome.prepare_attempts >= 2,
        "should retry prepare before aborting"
    );
    let status = coordinator
        .get_status(&id)
        .await
        .ok_or_else(|| anyhow::anyhow!("missing status"))?;
    assert_eq!(status.state, TxState::Finalized);
    assert_eq!(status.decision, Some(Decision::Abort));
    Ok(())
}
