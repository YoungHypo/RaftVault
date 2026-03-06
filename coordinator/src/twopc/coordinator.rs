use std::collections::HashMap;
use std::sync::Arc;

use common::time::now_unix_ms;
use proto::domain::{TransferCommand, TxIdentity, TxKey};
use proto::raftvault::{Decision, ErrorCode, ErrorDetail, PrepareRequest, DecideRequest};
use tokio::sync::Mutex;

use super::transport::ShardTransport;
use super::types::{PrepareRound, TwoPhaseOptions, TwoPhaseOutcome, TxState, TxStatus};

/// Two-Phase Commit Coordinator.
/// 
/// - Determining which shards participate in a transaction
/// - Executing the prepare phase with retry logic
/// - Broadcasting the final decision (commit/abort) to all participants
/// - Tracking transaction status throughout the protocol
pub struct TwoPhaseCoordinator {
    /// Configuration options for the coordinator
    pub options: TwoPhaseOptions,
    /// Transport layer for shard communication
    pub transport: Arc<dyn ShardTransport>,
    /// In-memory storage for transaction statuses
    tx_status: Mutex<HashMap<TxKey, TxStatus>>,
}

impl TwoPhaseCoordinator {
    /// Creates a new TwoPhaseCoordinator with the given options and transport.
    pub fn new(options: TwoPhaseOptions, transport: Arc<dyn ShardTransport>) -> Self {
        Self {
            options,
            transport,
            tx_status: Mutex::new(HashMap::new()),
        }
    }

    /// Executes a distributed transaction using the two-phase commit protocol.
    /// 
    /// This is the main entry point for coordinating a transaction. It:
    /// 1. Checks if the transaction was already finalized (short-circuit)
    /// 2. Determines participant shards from account mappings
    /// 3. Runs the prepare phase with retry logic
    /// 4. Broadcasts the final decision to all participants
    pub async fn execute(
        &self,
        id: TxIdentity,
        transfer: TransferCommand,
    ) -> Result<TwoPhaseOutcome, ErrorDetail> {
        // Create a unique key for this transaction
        let tx_key = TxKey::from(&id);
        
        // Check if this transaction was already finalized - if so, return cached result
        if let Some(outcome) = self.try_short_circuit_finalized(&tx_key).await {
            return Ok(outcome);
        }

        // Initialize the transaction status
        self.upsert_status(&tx_key, TxState::Init, None, None, Some(0))
            .await;
        
        // Determine which shards participate in this transfer
        let participants = self.participants_for(&transfer)?;

        // Execute prepare rounds with retry logic
        let mut attempt: u32 = 0;
        let decision = loop {
            attempt += 1;
            let prepare = self.run_prepare_round(&id, &transfer, &participants).await;
            
            // If all participants voted yes, we can commit
            if prepare.all_yes {
                self.upsert_status(
                    &tx_key,
                    TxState::Prepared,
                    None,
                    None,
                    Some(attempt),
                )
                .await;
                break Decision::Commit;
            }

            // Check if we should abort (non-retriable or max retries exceeded)
            if !prepare.retriable_failure || attempt > self.options.max_prepare_retries + 1 {
                self.upsert_status(
                    &tx_key,
                    TxState::Aborted,
                    Some(prepare.reason.clone()),
                    Some(Decision::Abort),
                    Some(attempt),
                )
                .await;
                tracing::warn!(
                    tx_id = id.tx_id,
                    raft_index = id.raft_index,
                    raft_term = id.raft_term,
                    attempt,
                    reason = prepare.reason,
                    "2pc prepare round failed, aborting transaction"
                );
                break Decision::Abort;
            }

            // Log retryable failure and continue loop
            tracing::warn!(
                tx_id = id.tx_id,
                raft_index = id.raft_index,
                raft_term = id.raft_term,
                attempt,
                reason = prepare.reason,
                "2pc prepare round retriable failure, retrying"
            );
            self.upsert_status(
                &tx_key,
                TxState::Init,
                Some(prepare.reason),
                None,
                Some(attempt),
            )
            .await;
        };

        // Update status to committed if we decided to commit
        if decision == Decision::Commit {
            self.upsert_status(
                &tx_key,
                TxState::Committed,
                None,
                Some(Decision::Commit),
                Some(attempt),
            )
            .await;
        }

        // Broadcast the final decision to all participants
        let decide_acks = self.broadcast_decision(&id, decision, &participants).await;
        self.upsert_status(&tx_key, TxState::Finalized, None, Some(decision), None)
            .await;
        
        tracing::info!(
            tx_id = id.tx_id,
            raft_index = id.raft_index,
            raft_term = id.raft_term,
            ?decision,
            prepare_attempts = attempt,
            prepare_yes = if decision == Decision::Commit {
                participants.len()
            } else {
                0
            },
            prepare_total = participants.len(),
            decide_acks,
            decide_total = participants.len(),
            "2pc transaction finalized"
        );

        Ok(TwoPhaseOutcome {
            decision,
            prepare_attempts: attempt,
            prepare_yes: if decision == Decision::Commit {
                participants.len()
            } else {
                0
            },
            prepare_total: participants.len(),
            decide_acks,
            decide_total: participants.len(),
        })
    }

    /// Retrieves the current status of a transaction.
    pub async fn get_status(&self, id: &TxIdentity) -> Option<TxStatus> {
        let guard = self.tx_status.lock().await;
        guard.get(&TxKey::from(id)).cloned()
    }

    /// Attempts to short-circuit by returning cached outcome for finalized transactions.
    async fn try_short_circuit_finalized(&self, key: &TxKey) -> Option<TwoPhaseOutcome> {
        let guard = self.tx_status.lock().await;
        let status = guard.get(key)?;
        let decision = status.decision?;
        // Only short-circuit if already finalized
        if status.state != TxState::Finalized {
            return None;
        }
        Some(TwoPhaseOutcome {
            decision,
            prepare_attempts: status.attempts,
            prepare_yes: 0,
            prepare_total: 0,
            decide_acks: 0,
            decide_total: 0,
        })
    }

    /// Determines which shards participate in a transfer.
    /// 
    /// Looks up the shard addresses for both the source and destination accounts.
    /// If both accounts are on the same shard, only one participant is returned.
    /// 
    /// # Returns
    /// * `Ok(Vec<String>)` - List of shard addresses that participate
    /// * `Err(ErrorDetail)` - If either account is not mapped to a shard
    pub fn participants_for(&self, transfer: &TransferCommand) -> Result<Vec<String>, ErrorDetail> {
        // Look up the shard for the source account
        let from = self
            .options
            .account_to_shard
            .get(&transfer.from_account)
            .cloned()
            .ok_or_else(|| {
                invalid_argument(format!(
                    "missing shard mapping for from_account={}",
                    transfer.from_account
                ))
            })?;
        // Look up the shard for the destination account
        let to = self
            .options
            .account_to_shard
            .get(&transfer.to_account)
            .cloned()
            .ok_or_else(|| {
                invalid_argument(format!(
                    "missing shard mapping for to_account={}",
                    transfer.to_account
                ))
            })?;
        // If same shard, return single participant; otherwise return both
        if from == to {
            return Ok(vec![from]);
        }
        Ok(vec![from, to])
    }

    /// Executes a single prepare round across all participants.
    /// 
    /// Sends prepare requests to all participant shards and collects their votes.
    /// The round fails immediately if any participant votes "no" or has a non-retriable error.
    pub async fn run_prepare_round(
        &self,
        id: &TxIdentity,
        transfer: &TransferCommand,
        participants: &[String],
    ) -> PrepareRound {
        // Calculate the lease deadline for this prepare round
        let prepare_deadline_unix_ms = now_unix_ms().saturating_add(self.options.prepare_lease_ms);
        let mut yes = 0usize;
        
        // Send prepare request to each participant
        for shard_addr in participants {
            let req = PrepareRequest {
                id: Some(id.clone().into()),
                tx: Some(transfer.clone().into()),
                prepare_deadline_unix_ms,
            };
            // Apply per-RPC timeout
            let result = tokio::time::timeout(
                self.options.per_rpc_timeout,
                self.transport.prepare(shard_addr, req),
            )
            .await;

            match result {
                Ok(Ok(resp)) => {
                    // Check the vote from this participant
                    if resp.yes {
                        yes += 1;
                    } else {
                        // Participant voted no - fail the round
                        return PrepareRound {
                            all_yes: false,
                            retriable_failure: false,
                            reason: format!(
                                "participant {shard_addr} voted NO: {}",
                                if resp.reason.is_empty() {
                                    "unknown".to_string()
                                } else {
                                    resp.reason
                                }
                            ),
                        };
                    }
                }
                Ok(Err(err)) => {
                    // Transport error - retriable
                    return PrepareRound {
                        all_yes: false,
                        retriable_failure: true,
                        reason: format!("participant {shard_addr} transport error: {}", err.message),
                    };
                }
                Err(_) => {
                    // Timeout - retriable
                    return PrepareRound {
                        all_yes: false,
                        retriable_failure: true,
                        reason: format!("participant {shard_addr} prepare timeout"),
                    };
                }
            }
        }

        tracing::info!(
            tx_id = id.tx_id,
            raft_index = id.raft_index,
            raft_term = id.raft_term,
            prepare_yes = yes,
            prepare_total = participants.len(),
            "2pc prepare round completed"
        );
        // All participants voted yes
        PrepareRound {
            all_yes: yes == participants.len(),
            retriable_failure: false,
            reason: String::new(),
        }
    }

    /// Broadcasts the final decision to all participant shards.
    /// 
    /// Sends decide requests to all participants and counts acknowledgments.
    /// Failures are logged but don't stop the broadcast to remaining participants.
    pub async fn broadcast_decision(
        &self,
        id: &TxIdentity,
        decision: Decision,
        participants: &[String],
    ) -> usize {
        let mut acked = 0usize;
        
        // Send decision to each participant
        for shard_addr in participants {
            let req = DecideRequest {
                id: Some(id.clone().into()),
                decision: decision as i32,
                leader_term: id.raft_term,
            };
            // Apply per-RPC timeout
            let result = tokio::time::timeout(
                self.options.per_rpc_timeout,
                self.transport.decide(shard_addr, req),
            )
            .await;
            match result {
                Ok(Ok(resp)) if resp.applied => {
                    // Successfully applied
                    acked += 1;
                }
                Ok(Ok(_)) => {
                    // Response received but not applied
                    tracing::warn!(
                        tx_id = id.tx_id,
                        shard = shard_addr,
                        ?decision,
                        "2pc decision not applied by participant"
                    );
                }
                Ok(Err(err)) => {
                    // Transport error
                    tracing::warn!(
                        tx_id = id.tx_id,
                        shard = shard_addr,
                        ?decision,
                        error = err.message,
                        "2pc decision transport error"
                    );
                }
                Err(_) => {
                    // Timeout
                    tracing::warn!(
                        tx_id = id.tx_id,
                        shard = shard_addr,
                        ?decision,
                        "2pc decision timeout"
                    );
                }
            }
        }
        tracing::info!(
            tx_id = id.tx_id,
            raft_index = id.raft_index,
            raft_term = id.raft_term,
            ?decision,
            decide_acks = acked,
            decide_total = participants.len(),
            "2pc decision broadcast finished"
        );
        acked
    }

    /// Updates or inserts the status for a transaction.
    /// 
    /// # Arguments
    /// * `key` - Transaction key
    /// * `state` - New state to set
    /// * `last_error` - Error message if any
    /// * `decision` - Final decision if any
    /// * `attempts` - Number of attempts (optional)
    pub async fn upsert_status(
        &self,
        key: &TxKey,
        state: TxState,
        last_error: Option<String>,
        decision: Option<Decision>,
        attempts: Option<u32>,
    ) {
        let mut guard = self.tx_status.lock().await;
        let entry = guard.entry(key.clone()).or_insert(TxStatus {
            state: TxState::Init,
            attempts: 0,
            last_error: None,
            decision: None,
            updated_at_unix_ms: now_unix_ms(),
        });
        entry.state = state;
        if let Some(val) = attempts {
            entry.attempts = val;
        }
        if let Some(err) = last_error {
            entry.last_error = Some(err);
        }
        if let Some(decision) = decision {
            entry.decision = Some(decision);
        }
        entry.updated_at_unix_ms = now_unix_ms();
    }
}

/// Creates an invalid argument error detail.
pub(crate) fn invalid_argument(message: String) -> ErrorDetail {
    ErrorDetail {
        code: ErrorCode::InvalidArgument as i32,
        message,
        retriable: false,
    }
}
