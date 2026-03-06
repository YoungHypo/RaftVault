use std::collections::HashMap;
use std::time::Duration;

use proto::raftvault::Decision;

/// Represents the lifecycle state of a distributed transaction.
/// 
/// A transaction progresses through these states during the two-phase commit protocol:
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxState {
    /// Initial state after transaction is created
    Init,
    /// All participants have successfully prepared
    Prepared,
    /// Coordinator decided to commit (before broadcasting)
    Committed,
    /// Transaction was aborted
    Aborted,
    /// Decision has been broadcast to all participants
    Finalized,
}

/// Tracks the current status and history of a transaction.
/// 
/// This struct maintains all metadata about a transaction including its current state,
/// retry count, last error encountered, and final decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxStatus {
    /// Current state of the transaction in the 2PC protocol
    pub state: TxState,
    /// Number of prepare round attempts made
    pub attempts: u32,
    /// Last error message encountered (if any)
    pub last_error: Option<String>,
    /// Final decision (Commit or Abort) if decided
    pub decision: Option<Decision>,
    /// Unix timestamp of last status update
    pub updated_at_unix_ms: u64,
}

/// Configuration options for the TwoPhaseCoordinator.
#[derive(Debug, Clone)]
pub struct TwoPhaseOptions {
    /// Mapping from account IDs to shard addresses.
    /// Used to determine which shards participate in a given transfer.
    pub account_to_shard: HashMap<u64, String>,
    /// Timeout for each individual RPC call to a shard.
    pub per_rpc_timeout: Duration,
    /// Maximum number of retry attempts for the prepare phase.
    pub max_prepare_retries: u32,
    /// Lease duration in milliseconds for prepared transactions.
    pub prepare_lease_ms: u64,
    /// Deadline for leader-side global consensus before timing out the transaction.
    pub consensus_timeout_ms: u64,
}

impl Default for TwoPhaseOptions {
    /// Returns default configuration values for the coordinator.
    fn default() -> Self {
        Self {
            account_to_shard: HashMap::new(),
            per_rpc_timeout: Duration::from_millis(300),
            max_prepare_retries: 2,
            prepare_lease_ms: 5_000,
            consensus_timeout_ms: 1_500,
        }
    }
}

/// Result of a completed two-phase commit transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwoPhaseOutcome {
    pub decision: Decision,
    pub prepare_attempts: u32,
    /// Number of shards that voted "yes" in the final prepare round
    pub prepare_yes: usize,
    /// Total number of participating shards
    pub prepare_total: usize,
    /// Number of shards that acknowledged the decision
    pub decide_acks: usize,
    /// Total number of shards the decision was sent to
    pub decide_total: usize,
}

/// Result of a single prepare round.
#[derive(Debug)]
pub struct PrepareRound {
    pub all_yes: bool,
    pub retriable_failure: bool,
    pub reason: String,
}
