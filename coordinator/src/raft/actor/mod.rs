//! RaftActor: Core state machine for a single Raft node.
//!
//! This module implements the Raft consensus protocol as a single-threaded actor.
//! All state modifications happen sequentially through the `run()` method, ensuring
//! consistency without requiring complex locking mechanisms.

mod client_path;
mod election;
mod persist;
pub(crate) mod replication;
mod rpc_client;

use std::collections::HashMap;
use std::path::PathBuf;

use anyhow::Result;
use common::config::NodeConfig;
use common::time::now_unix_ms;
use proto::raftvault::{ErrorCode, ErrorDetail, RaftLogEntry, TxRecord};
use tokio::sync::mpsc;

use crate::models::state::PersistState;
use crate::raft::types::{ElectionState, OnAppendResult, PrepareTask, RaftCommand, Role};

pub(crate) struct PendingConsensus {
    pub reply: tokio::sync::oneshot::Sender<
        Result<(proto::raftvault::TxIdentity, bool), proto::raftvault::ErrorDetail>,
    >,
    pub deadline_unix_ms: u64,
    pub decision_ready: Option<proto::raftvault::Decision>,
    pub reply_error: Option<proto::raftvault::ErrorDetail>,
    pub announce_started: bool,
}

/// RaftActor is the core state machine for a Raft node.
/// It handles all Raft protocol logic including:
/// - Leader election
/// - Log replication
/// - Client request handling
///
/// The actor runs in a single task, processing commands sequentially from its
/// receiver channel. This ensures thread-safety without explicit locking.
pub(crate) struct RaftActor {
    /// Local node configuration (node_id, address, etc.)
    config: NodeConfig,

    /// Map of peer node_id to their gRPC address.
    /// Used for sending RPC requests to other Raft nodes.
    peers: HashMap<u64, String>,

    /// Path to persist Raft state (term, voted_for, log).
    /// Used for surviving node restarts.
    storage_path: PathBuf,

    /// Sender for sending commands back to ourselves.
    /// Used by spawned tasks to send responses back to the actor.
    tx: mpsc::Sender<RaftCommand>,

    /// Receiver for receiving commands from CoordinatorService and other tasks.
    /// The actor processes commands sequentially from this channel.
    rx: mpsc::Receiver<RaftCommand>,

    /// Current role in Raft protocol (Follower, Candidate, or Leader).
    role: Role,

    /// Current term number. Incremented on election start or when receiving
    /// a higher term from another node.
    current_term: u64,

    /// Node ID that we voted for in the current term.
    /// None means we haven't voted yet in this term.
    voted_for: Option<u64>,

    /// Log entries. Each entry contains a command and the term when it was created.
    /// Indexed from 1, entry at index 0 is always empty (sentinel).
    log: Vec<RaftLogEntry>,

    /// Highest log index that has been committed (applied to state machine).
    /// Entries with index <= commit_index are considered committed.
    commit_index: u64,

    /// Highest log index that has been applied to the local state machine.
    /// Used to track progress and avoid re-applying entries.
    last_applied: u64,

    /// Real commit timestamp per log index (unix ms).
    /// Populated when commit_index advances.
    committed_at_unix_ms_by_index: HashMap<u64, u64>,

    /// Current leader's node ID, if known.
    /// None means leader is unknown (we are Follower or Candidate).
    leader_id: Option<u64>,

    /// Deadline for starting an election.
    /// If current time exceeds this deadline without receiving valid RPCs,
    /// we will start a new election.
    election_deadline: std::time::Instant,

    /// Election state when we are a Candidate.
    /// None when we are not currently campaigning for leadership.
    /// Contains: current term, set of nodes that have granted our vote.
    election: Option<ElectionState>,

    /// For each peer, the next log index to send to that peer.
    /// Only used when this node is the Leader.
    next_index: HashMap<u64, u64>,

    /// For each peer, the highest log index known to be replicated on that peer.
    /// Only used when this node is the Leader.
    match_index: HashMap<u64, u64>,

    /// TwoPhase Commit Coordinator for local shards
    pub(crate) twopc: std::sync::Arc<crate::twopc::TwoPhaseCoordinator>,

    /// Tracker for 2PC YES votes per log index. Map: `log_index` -> `HashSet<peer_id>`
    /// If an index collects majority YES votes, it can be decided as Commit.
    pub(crate) twopc_votes_yes: HashMap<u64, std::collections::HashSet<u64>>,
    
    pub(crate) twopc_votes_no: HashMap<u64, std::collections::HashSet<u64>>,

    /// Deduplication store mapping (client_id, serial_number) to the assigned TxIdentity.
    pub(crate) dedup_store: HashMap<(u64, u64), proto::raftvault::TxIdentity>,

    /// Pending consensus state waiting for final decision announcement.
    pub(crate) pending_consensus: HashMap<u64, PendingConsensus>,
}

impl RaftActor {
    /// Create a new RaftActor with the given configuration and persisted state.
    ///
    /// # Arguments
    /// * `config` - Local node configuration
    /// * `peers` - Map of peer node IDs to their addresses
    /// * `storage_path` - Path for persisting Raft state
    /// * `tx` - Channel sender for sending commands back to this actor
    /// * `rx` - Channel receiver for receiving commands
    /// * `persisted` - Previously persisted Raft state (term, voted_for, log)
    /// * `twopc` - TwoPhaseCoordinator module instance
    pub(crate) fn new(
        config: NodeConfig,
        peers: HashMap<u64, String>,
        storage_path: PathBuf,
        tx: mpsc::Sender<RaftCommand>,
        rx: mpsc::Receiver<RaftCommand>,
        persisted: PersistState,
        twopc: std::sync::Arc<crate::twopc::TwoPhaseCoordinator>,
    ) -> Self {
        // Convert persisted log entries to RaftLogEntry format
        let log = persisted.log.into_iter().map(|e: crate::models::state::PersistLogEntry| e.into()).collect::<Vec<RaftLogEntry>>();
        
        // Reconstruct dedup_store from logs
        let mut dedup_store = HashMap::new();
        for entry in &log {
            if let Some(transfer) = &entry.transfer {
                dedup_store.insert(
                    (transfer.client_id, transfer.serial_number),
                    proto::raftvault::TxIdentity {
                        tx_id: transfer.tx_id.clone(),
                        raft_index: entry.index,
                        raft_term: entry.term,
                    }
                );
            }
        }

        Self {
            config,
            peers,
            storage_path,
            tx,
            rx,
            role: Role::Follower,  // Start as Follower by default
            current_term: persisted.current_term,
            voted_for: persisted.voted_for,
            log,
            commit_index: persisted.commit_index,
            last_applied: persisted.commit_index,
            leader_id: None,
            election_deadline: Self::next_deadline(300),  // Default 300ms election timeout
            election: None,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            committed_at_unix_ms_by_index: persisted.committed_at_unix_ms_by_index,
            twopc,
            twopc_votes_yes: HashMap::new(),
            twopc_votes_no: HashMap::new(),
            dedup_store,
            pending_consensus: HashMap::new(),
        }
    }

    /// Main event loop for the RaftActor.
    /// Processes commands sequentially from the receiver channel.
    ///
    /// This is the core of the Actor pattern:
    /// - Receive a command
    /// - Process it based on command type
    /// - Update state
    /// - Publish debug state
    /// - Repeat
    ///
    /// The loop exits when the receiver channel is closed (disconnected).
    pub(crate) async fn run(mut self) -> Result<()> {
        // Initialize election deadline on startup
        self.reset_election_deadline();

        // Main event loop: process commands one at a time
        while let Some(command) = self.rx.recv().await {
            match command {
                // Handle RequestVote RPC from Candidate
                RaftCommand::RpcRequestVote { request, reply } => {
                    let response = self.on_request_vote(request).await;
                    let _ = reply.send(response);
                }

                // Handle AppendEntries RPC from Leader.
                // The Raft-only part runs synchronously (fast, no I/O).
                // 2PC Prepare is spawned so the actor loop stays unblocked.
                RaftCommand::RpcAppendEntries { request, reply } => {
                    match self.on_append_entries_raft(request).await {
                        OnAppendResult::Immediate(response) => {
                            let _ = reply.send(response);
                        }
                        OnAppendResult::NeedPrepare { base, tasks } => {
                            // Move reply and tasks into a spawned task.
                            // The actor is free to process other commands while Prepare is in-flight.
                            tokio::spawn(async move {
                                let (vote_yes, reason) =
                                    run_prepare_tasks(tasks).await;
                                let _ = reply.send(proto::raftvault::AppendEntriesResponse {
                                    twopc_vote_yes: vote_yes,
                                    twopc_reason: reason,
                                    ..base
                                });
                            });
                        }
                    }
                }

                // Handle VoteResponse from a peer (after we sent RequestVote)
                RaftCommand::VoteResponse {
                    peer_id,
                    term,
                    granted,
                } => {
                    if let Err(err) = self.on_vote_response(peer_id, term, granted).await {
                        tracing::warn!(node_id = self.config.node_id, error = %err, "vote response handling failed");
                    }
                }

                // Handle AppendResponse from a peer (after we sent AppendEntries)
                RaftCommand::AppendResponse {
                    peer_id,
                    term,
                    success,
                    match_index,
                    twopc_vote_yes,
                    twopc_reason,
                } => {
                    if let Err(err) = self
                        .on_append_response(peer_id, term, success, match_index, twopc_vote_yes, twopc_reason)
                        .await
                    {
                        tracing::warn!(node_id = self.config.node_id, error = %err, "append response handling failed");
                    }
                }

                // Election timeout tick: check if we need to start election
                RaftCommand::TickElection => {
                    // Only start election if not already Leader and timeout expired
                    if self.role != Role::Leader && std::time::Instant::now() >= self.election_deadline {
                        if let Err(err) = self.start_election().await {
                            tracing::warn!(node_id = self.config.node_id, error = %err, "election start failed");
                        }
                    }
                }

                // Heartbeat tick: send empty AppendEntries to all peers (if Leader)
                RaftCommand::TickHeartbeat => {
                    if self.role == Role::Leader {
                        self.broadcast_append_entries().await;
                        self.start_ready_decision_broadcasts();
                    }
                }

                RaftCommand::TickConsensus => {
                    if self.role == Role::Leader {
                        self.on_consensus_tick().await;
                    }
                }

                // Handle client request to submit a transfer
                RaftCommand::SubmitTransfer { transfer, reply } => {
                    self.on_submit_transfer(transfer, reply).await;
                }

                // Result from spawned local 2PC Prepare (Leader's own vote).
                RaftCommand::LocalPrepareResult { log_index, vote_yes, reason } => {
                    if self.role == Role::Leader {
                        if vote_yes {
                            self.twopc_votes_yes
                                .entry(log_index)
                                .or_default()
                                .insert(self.config.node_id);
                        } else {
                            self.twopc_votes_no
                                .entry(log_index)
                                .or_default()
                                .insert(self.config.node_id);
                            tracing::warn!(
                                log_index,
                                reason = %reason,
                                "local 2PC prepare voted NO"
                            );
                        }
                        self.advance_commit_index().await;
                    }
                }

                RaftCommand::DecisionBroadcastComplete { log_index } => {
                    self.finish_decision_broadcast(log_index);
                }

                // Handle client request to query current leader status
                RaftCommand::QueryLeader { reply } => {
                    let role_str = match self.role {
                        Role::Leader    => "Leader",
                        Role::Candidate => "Candidate",
                        Role::Follower  => "Follower",
                    };
                    let _ = reply.send(proto::raftvault::QueryLeaderResponse {
                        node_id:   self.config.node_id,
                        role:      role_str.to_string(),
                        leader_id: self.leader_id.unwrap_or(0),
                        error:     None,
                    });
                }

                // Handle client request to query all committed transactions
                RaftCommand::QueryDatastore { reply } => {
                    let mut records = Vec::new();

                    // Iterate through committed log entries
                    for entry in self
                        .log
                        .iter()
                        .filter(|entry| entry.index <= self.commit_index)
                    {
                        records.push(TxRecord {
                            id: Some(proto::raftvault::TxIdentity {
                                tx_id: entry
                                    .transfer
                                    .as_ref()
                                    .map(|t| t.tx_id.clone())
                                    .unwrap_or_else(|| format!("log-{}", entry.index)),
                                raft_index: entry.index,
                                raft_term: entry.term,
                            }),
                            decision: entry.decision, // use actual decision (Commit or Abort)
                            committed_at_unix_ms: self
                                .committed_at_unix_ms_by_index
                                .get(&entry.index)
                                .copied()
                                .unwrap_or(0),
                        });
                    }
                    let _ = reply.send(records);
                }
            }

            // After processing each command, update debug state for monitoring
            self.publish_debug_state().await;
        }

        Ok(())
    }
}

/// Run a list of PrepareTask sequentially in a spawned context.
/// Returns `(vote_yes, reason)` — the AND of all individual votes.
/// If `broadcast_decide_after` is set on a task, broadcasts Decide once Prepare finishes.
/// If `forced_decision` is Some, that decision is used for broadcast regardless of Prepare result
/// (used during follower catch-up where consensus is already final).
async fn run_prepare_tasks(tasks: Vec<PrepareTask>) -> (bool, String) {
    let mut vote_yes = true;
    let mut reason = String::new();

    for task in tasks {
        let result = task
            .twopc
            .run_prepare_round(&task.tx_id, &task.transfer, &task.participants)
            .await;

        let this_yes = result.all_yes;
        // For forced-decision tasks (catch-up), don't let a local Prepare failure
        // affect the overall vote — the consensus result is already final.
        if task.forced_decision.is_none() && !this_yes {
            vote_yes = false;
            reason = result.reason.clone();
        }

        if task.broadcast_decide_after {
            let decision = if let Some(forced) = task.forced_decision {
                // Use the already-committed decision from the Raft log.
                forced
            } else if this_yes {
                proto::raftvault::Decision::Commit
            } else {
                proto::raftvault::Decision::Abort
            };
            task.twopc
                .broadcast_decision(&task.tx_id, decision, &task.participants)
                .await;
        }
    }

    (vote_yes, reason)
}

/// Create an ErrorDetail for stale term situation.
/// This is returned when a peer's term is lower than our current term.
pub(super) fn stale_term_error(current_term: u64) -> ErrorDetail {
    ErrorDetail {
        code: ErrorCode::StaleTerm as i32,
        message: format!("stale term; current term is {current_term}"),
        retriable: true,
    }
}

/// Create an ErrorDetail for internal errors.
pub(super) fn internal_error(err: anyhow::Error) -> ErrorDetail {
    ErrorDetail {
        code: ErrorCode::Internal as i32,
        message: err.to_string(),
        retriable: true,
    }
}
