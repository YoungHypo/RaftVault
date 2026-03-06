use std::collections::HashSet;
use std::time::{Duration, Instant};

use anyhow::Result;
use proto::raftvault::{RequestVoteRequest, RequestVoteResponse};
use rand::Rng;

use super::rpc_client::request_vote_rpc;
use super::{RaftActor, stale_term_error};
use crate::raft::types::{ElectionState, RaftCommand, Role};

impl RaftActor {
    /// Handle incoming RequestVote RPC from a candidate.
    /// This is called when this node receives a vote request from another node.
    /// Implements Raft's voting rules (term check, log up-to-date check).
    pub(super) async fn on_request_vote(
        &mut self,
        request: RequestVoteRequest,
    ) -> RequestVoteResponse {
        // Step 1: Reject if candidate's term is stale (we have a newer term)
        if request.term < self.current_term {
            return RequestVoteResponse {
                term: self.current_term,
                vote_granted: false,
                error: Some(stale_term_error(self.current_term)),
            };
        }

        // Step 2: If candidate has newer term, become Follower and update term
        if request.term > self.current_term {
            self.become_follower(request.term, None).await.ok();
        }

        // Step 3: Get our last log info to compare with candidate
        let (last_log_index, last_log_term) = self.last_log_info();
        // Raft rule: only vote for candidates with log >= ours
        // Log is more up-to-date if: higher term, or same term with >= index
        let up_to_date = request.last_log_term > last_log_term
            || (request.last_log_term == last_log_term && request.last_log_index >= last_log_index);
        // Can vote if: haven't voted yet, or already voted for this candidate
        let can_vote = self.voted_for.is_none() || self.voted_for == Some(request.candidate_id);

        // Step 4: Grant vote only if both conditions are met
        let vote_granted = can_vote && up_to_date;
        if vote_granted {
            self.voted_for = Some(request.candidate_id);
            // Reset election deadline since we received a valid request
            self.reset_election_deadline();
            // Persist state to survive restarts
            self.persist_state().await.ok();
        }

        // Step 5: Return response
        RequestVoteResponse {
            term: self.current_term,
            vote_granted,
            error: None,
        }
    }

    /// Handle VoteResponse from a peer after sending RequestVote RPC.
    /// Called when we (as Candidate) receive vote response from another node.
    /// This is how we know if we won the election.
    pub(super) async fn on_vote_response(
        &mut self,
        peer_id: u64,
        term: u64,
        granted: bool,
    ) -> Result<()> {
        // Step 1: If peer's term is newer, step down as Follower
        if term > self.current_term {
            self.become_follower(term, None).await?;
            return Ok(());
        }
        // Step 2: If we're not Candidate anymore, ignore the vote response
        // (e.g., we became Leader or another election started)
        if self.role != Role::Candidate {
            return Ok(());
        }
        // Step 3: Process the vote response
        if let Some(election) = &mut self.election {
            // Step 4: If this response is from an old term, ignore it
            if election.term != self.current_term {
                return Ok(());
            }
            // Step 5: If peer granted us a vote, record it
            if granted {
                election.granted.insert(peer_id);
                // Step 6: Check if we have majority votes to become Leader
                if election.granted.len() >= self.majority() {
                    self.become_leader();
                    // Send initial heartbeat to notify all nodes we are the new Leader
                    self.broadcast_append_entries().await;
                }
            }
        }
        Ok(())
    }

    /// Start a new election (called when election timeout expires).
    /// Transitions from Follower/Candidate to Candidate and requests votes from peers.
    pub(super) async fn start_election(&mut self) -> Result<()> {
        // Transition to Candidate and increment term
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.config.node_id);
        self.leader_id = None;
        self.reset_election_deadline();
        self.persist_state().await?;

        // Track votes: start with our own vote
        let mut granted = HashSet::new();
        granted.insert(self.config.node_id);
        self.election = Some(ElectionState {
            term: self.current_term,
            granted,
        });

        // Special case: single node cluster becomes Leader immediately
        if self.majority() == 1 {
            self.become_leader();
            return Ok(());
        }

        // Send RequestVote RPC to all peers
        let (last_log_index, last_log_term) = self.last_log_info();
        for (peer_id, addr) in self.peers.clone() {
            let tx = self.tx.clone();
            let request = RequestVoteRequest {
                term: self.current_term,
                candidate_id: self.config.node_id,
                last_log_index,
                last_log_term,
            };
            // Spawn async task to send RPC (don't block)
            tokio::spawn(async move {
                let response = request_vote_rpc(addr, request).await;
                match response {
                    Ok(resp) => {
                        // Send response back to self for processing
                        let _ = tx
                            .send(RaftCommand::VoteResponse {
                                peer_id,
                                term: resp.term,
                                granted: resp.vote_granted,
                            })
                            .await;
                    }
                    Err(_) => {
                        // On RPC failure, treat as vote denied
                        let _ = tx
                            .send(RaftCommand::VoteResponse {
                                peer_id,
                                term: 0,
                                granted: false,
                            })
                            .await;
                    }
                }
            });
        }
        Ok(())
    }

    /// Transition from Candidate to Leader.
    /// Initialize next_index and match_index for all peers.
    pub(super) fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader_id = Some(self.config.node_id);
        self.election = None;
        // Initialize next_index to last_log_index + 1 for each peer
        let next = self.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        for peer_id in self.peers.keys() {
            self.next_index.insert(*peer_id, next);
            self.match_index.insert(*peer_id, 0);
        }

        // Re-broadcast all finalized decisions to ensure shards cleanly release locks
        for entry in &self.log {
            if entry.decision == proto::raftvault::Decision::Commit as i32 || entry.decision == proto::raftvault::Decision::Abort as i32 {
                if let Some(transfer) = &entry.transfer {
                    if let Ok(xfer_cmd) = proto::domain::TransferCommand::try_from(transfer.clone()) {
                        let tx_id = proto::domain::TxIdentity {
                            tx_id: transfer.tx_id.clone(),
                            raft_index: entry.index,
                            raft_term: entry.term,
                        };
                        let decision = proto::raftvault::Decision::try_from(entry.decision).unwrap_or(proto::raftvault::Decision::Unspecified);
                        if let Ok(participants) = self.twopc.participants_for(&xfer_cmd) {
                            let twopc_clone = self.twopc.clone();
                            tokio::spawn(async move {
                                twopc_clone.broadcast_decision(&tx_id, decision, &participants).await;
                            });
                        }
                    }
                }
            }
        }

        tracing::info!(
            node_id = self.config.node_id,
            term = self.current_term,
            "became leader"
        );
    }

    /// Transition to Follower (from Candidate or Leader).
    /// Called when we discover a node with higher term.
    pub(super) async fn become_follower(&mut self, new_term: u64, leader_id: Option<u64>) -> Result<()> {
        let was_leader = self.role == Role::Leader;
        self.role = Role::Follower;
        self.current_term = new_term;
        self.voted_for = None;
        self.leader_id = leader_id;
        self.election = None;
        self.reset_election_deadline();
        if was_leader {
            self.fail_all_pending_consensus(
                proto::raftvault::ErrorCode::NotLeader,
                format!(
                    "node {} stepped down before the transaction decision was announced",
                    self.config.node_id
                ),
                true,
            );
        }
        self.persist_state().await
    }

    /// Get the last log index (0 if log is empty).
    pub(super) fn last_log_index(&self) -> u64 {
        self.log.last().map(|entry| entry.index).unwrap_or(0)
    }

    /// Get (last_log_index, last_log_term) tuple.
    pub(super) fn last_log_info(&self) -> (u64, u64) {
        self.log
            .last()
            .map(|entry| (entry.index, entry.term))
            .unwrap_or((0, 0))
    }

    /// Calculate majority count (quorum) for this cluster.
    pub(super) fn majority(&self) -> usize {
        (self.peers.len() + 1) / 2 + 1
    }

    /// Reset election deadline with random timeout to avoid split-vote.
    /// Uses random jitter: [election_timeout_ms, 2 * election_timeout_ms)
    pub(super) fn reset_election_deadline(&mut self) {
        let min = self.config.election_timeout_ms.max(100);
        self.election_deadline = Self::next_deadline(min);
    }

    /// Calculate next deadline with random jitter.
    /// Random jitter ensures different nodes have different timeouts,
    /// preventing multiple nodes from starting election at the same time.
    pub(super) fn next_deadline(base_ms: u64) -> Instant {
        // Use thread-local RNG for generating random values
        let mut rng = rand::thread_rng();
        // Ensure upper bound is at least base_ms + 1 to prevent edge cases
        // when base_ms is 0 or 1 (defensive programming)
        let upper = (base_ms * 2).max(base_ms + 1);
        // Random jitter: [base_ms, upper) to avoid split-vote
        // Different nodes get different timeouts, ensuring only one becomes Leader
        let jitter = rng.gen_range(base_ms..upper);
        Instant::now() + Duration::from_millis(jitter)
    }
}
