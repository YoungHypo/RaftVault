use std::collections::HashSet;
use std::sync::Arc;

use proto::domain::TransferCommand;
use proto::raftvault::{
    AppendEntriesRequest, AppendEntriesResponse, Decision, QueryLeaderResponse, RaftLogEntry,
    RequestVoteRequest, RequestVoteResponse, TxRecord,
};
use tokio::sync::oneshot;
use anyhow::Result;

use crate::models::state::PersistLogEntry;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone)]
pub(crate) struct ElectionState {
    pub term: u64,
    pub granted: HashSet<u64>,
}

/// Data needed to run a single 2PC Prepare for one log entry, in a spawned task.
pub(crate) struct PrepareTask {
    pub tx_id: proto::domain::TxIdentity,
    pub transfer: proto::domain::TransferCommand,
    pub participants: Vec<String>,
    /// If true, broadcast Decide immediately after Prepare (entry already committed by leader).
    pub broadcast_decide_after: bool,
    /// If Some, use this decision for broadcast instead of deriving it from the Prepare result.
    /// Used when recovering already-committed entries that local shards never saw (follower catch-up).
    pub forced_decision: Option<Decision>,
    pub twopc: Arc<crate::twopc::TwoPhaseCoordinator>,
}

/// Result of `on_append_entries_raft`: the Raft-only synchronous part.
pub(crate) enum OnAppendResult {
    /// Return this response to the gRPC caller immediately (early reject or heartbeat).
    Immediate(AppendEntriesResponse),
    /// Raft log work done; spawn these Prepare tasks, then respond via `reply`.
    NeedPrepare {
        /// Partially-filled response (twopc_vote_yes/twopc_reason filled by spawn).
        base: AppendEntriesResponse,
        tasks: Vec<PrepareTask>,
    },
}

#[derive(Debug)]
pub enum RaftCommand {
    RpcRequestVote {
        request: RequestVoteRequest,
        reply: oneshot::Sender<RequestVoteResponse>,
    },
    RpcAppendEntries {
        request: AppendEntriesRequest,
        reply: oneshot::Sender<AppendEntriesResponse>,
    },
    VoteResponse {
        peer_id: u64,
        term: u64,
        granted: bool,
    },
    AppendResponse {
        peer_id: u64,
        term: u64,
        success: bool,
        match_index: u64,
        twopc_vote_yes: bool,
        twopc_reason: String,
    },
    TickElection,
    TickHeartbeat,
    TickConsensus,
    SubmitTransfer {
        transfer: TransferCommand,
        reply: oneshot::Sender<Result<(proto::raftvault::TxIdentity, bool), proto::raftvault::ErrorDetail>>,
    },
    QueryDatastore {
        reply: oneshot::Sender<Vec<TxRecord>>,
    },
    QueryLeader {
        reply: oneshot::Sender<QueryLeaderResponse>,
    },
    /// Result from async local 2PC Prepare (spawned outside actor loop).
    /// Sent back to the actor so it can record its own vote and advance commit.
    LocalPrepareResult {
        log_index: u64,
        vote_yes: bool,
        reason: String,
    },
    DecisionBroadcastComplete {
        log_index: u64,
    },
}

impl From<PersistLogEntry> for RaftLogEntry {
    fn from(value: PersistLogEntry) -> Self {
        Self {
            index: value.index,
            term: value.term,
            decision: value.decision.unwrap_or(0),
            transfer: value.transfer.map(|t| proto::raftvault::Transfer {
                tx_id: t.tx_id,
                from_account: t.from_account,
                to_account: t.to_account,
                amount: t.amount,
                client_id: t.client_id,
                serial_number: t.serial_number,
            }),
        }
    }
}

impl From<RaftLogEntry> for PersistLogEntry {
    fn from(value: RaftLogEntry) -> Self {
        Self {
            index: value.index,
            term: value.term,
            decision: Some(value.decision),
            transfer: value.transfer.map(|t| crate::models::state::PersistTransfer {
                tx_id: t.tx_id,
                from_account: t.from_account,
                to_account: t.to_account,
                amount: t.amount,
                client_id: t.client_id,
                serial_number: t.serial_number,
            }),
        }
    }
}
