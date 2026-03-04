use anyhow::Result;
use proto::raftvault::{AppendEntriesRequest, AppendEntriesResponse};

use super::rpc_client::append_entries_rpc;
use super::{RaftActor, now_unix_ms, stale_term_error};
use crate::raft::types::{RaftCommand, Role};

impl RaftActor {
    /// Handle AppendEntries RPC from Leader (log replication + heartbeat).
    /// This is the core function for replicating logs from Leader to Followers.
    pub(super) async fn on_append_entries(
        &mut self,
        request: AppendEntriesRequest,
    ) -> AppendEntriesResponse {
        // Step 1: Reject if Leader's term is stale (we have newer term)
        if request.term < self.current_term {
            return AppendEntriesResponse {
                term: self.current_term,
                success: false,
                match_index: self.last_log_index(),
                error: Some(stale_term_error(self.current_term)),
                twopc_vote_yes: false,
                twopc_reason: "stale term".to_string(),
            };
        }

        // Step 2: If Leader has newer term, become Follower and update term/leader
        // Also convert to Follower if we're currently Candidate
        if request.term > self.current_term || self.role != Role::Follower {
            self.become_follower(request.term, Some(request.leader_id))
                .await
                .ok();
        } else {
            // Step 3: Update leader info (we already have same term and are Follower)
            self.leader_id = Some(request.leader_id);
        }
        // Reset election deadline since we received message from valid Leader
        self.reset_election_deadline();

        // Step 4: Check if Leader has log entries we don't have
        // If prev_log_index is beyond our log, we can't possibly match
        if request.prev_log_index > self.last_log_index() {
            return AppendEntriesResponse {
                term: self.current_term,
                success: false,
                match_index: self.last_log_index(),
                error: None,
                twopc_vote_yes: false,
                twopc_reason: "log mismatch (prev > ours)".to_string(),
            };
        }

        // Step 5: Verify log consistency at prev_log_index
        // If prev_log_index exists but term doesn't match, there's a conflict
        if request.prev_log_index > 0 {
            let prev_idx = (request.prev_log_index - 1) as usize;
            if self
                .log
                .get(prev_idx)
                .map(|e| e.term != request.prev_log_term)
                .unwrap_or(true)
            {
                // Term mismatch at previous index - Leader's log diverged from ours
                return AppendEntriesResponse {
                    term: self.current_term,
                    success: false,
                    match_index: self.last_log_index(),
                    error: None,
                    twopc_vote_yes: false,
                    twopc_reason: "log term mismatch".to_string(),
                };
            }
        }

        // Step 6: Append new log entries from Leader
        // This is the actual log replication
        let mut appended_new = false;
        if !request.entries.is_empty() {
            for incoming in &request.entries {
                let target = incoming.index as usize - 1;
                if let Some(existing) = self.log.get(target) {
                    // Conflict detected at this index - truncate and replace
                    if existing.term != incoming.term {
                        // Remove truncated entries from dedup_store
                        for removed_entry in self.log.drain(target..) {
                            if let Some(t) = removed_entry.transfer {
                                self.dedup_store.remove(&(t.client_id, t.serial_number));
                            }
                        }
                        self.log.push(incoming.clone());
                        if let Some(t) = &incoming.transfer {
                            self.dedup_store.insert(
                                (t.client_id, t.serial_number),
                                proto::raftvault::TxIdentity {
                                    tx_id: t.tx_id.clone(),
                                    raft_index: incoming.index,
                                    raft_term: incoming.term,
                                }
                            );
                        }
                        appended_new = true;
                    }
                } else {
                    // No conflict - just append new entry
                    self.log.push(incoming.clone());
                    if let Some(t) = &incoming.transfer {
                        self.dedup_store.insert(
                            (t.client_id, t.serial_number),
                            proto::raftvault::TxIdentity {
                                tx_id: t.tx_id.clone(),
                                raft_index: incoming.index,
                                raft_term: incoming.term,
                            }
                        );
                    }
                    appended_new = true;
                }
            }
            // Persist updated log after replication
            if appended_new {
                self.persist_state().await.ok();
            }
        }

        // Step 6.5: Run 2PC Prepare for newly appended transactions.
        // Even if Raft log replication succeeds (success = true), the business logic (2PC)
        // might still reject the transaction (e.g., due to insufficient funds or lock conflicts).
        let mut twopc_vote_yes = true;
        let mut twopc_reason = "success".to_string();

        if appended_new {
            for entry in &request.entries {
                if let Some(transfer) = &entry.transfer {
                    let id = proto::domain::TxIdentity {
                        tx_id: transfer.tx_id.clone(),
                        raft_index: entry.index,
                        raft_term: entry.term,
                    };
                    
                    // Convert proto Transfer to domain TransferCommand
                    let xfer_cmd = match proto::domain::TransferCommand::try_from(transfer.clone()) {
                        Ok(cmd) => cmd,
                        Err(e) => {
                            twopc_vote_yes = false;
                            twopc_reason = format!("invalid transfer format: {:?}", e);
                            break;
                        }
                    };

                    // The follower executes the 2PC Prepare phase locally and piggybacks its vote
                    // (twopc_vote_yes) onto the Raft AppendEntriesResponse.
                    match self.twopc.participants_for(&xfer_cmd) {
                        Ok(participants) => {
                            let result = self.twopc.run_prepare_round(&id, &xfer_cmd, &participants).await;
                            if !result.all_yes {
                                twopc_vote_yes = false;
                                twopc_reason = result.reason;
                                break;
                            }
                        }
                        Err(e) => {
                            twopc_vote_yes = false;
                            twopc_reason = e.message;
                            break;
                        }
                    }
                }
            }
        }

        // Step 7: Update commit index if Leader committed more entries
        // Cannot commit beyond our last log index
        if request.leader_commit > self.commit_index {
            let old_commit_index = self.commit_index;
            self.commit_index = request.leader_commit.min(self.last_log_index());
            self.last_applied = self.commit_index;
            let committed_at = now_unix_ms();
            for index in old_commit_index + 1..=self.commit_index {
                self.committed_at_unix_ms_by_index
                    .entry(index)
                    .or_insert(committed_at);
            }
            self.persist_state().await.ok();
        }

        // Step 8: Return success response with 2PC vote.
        // The `success` flag purely means "Raft log was replicated consistently".
        // The `twopc_vote_yes` flag indicates whether the local Shard permitted the transaction.
        AppendEntriesResponse {
            term: self.current_term,
            success: true,
            match_index: self.last_log_index(),
            error: None,
            twopc_vote_yes,
            twopc_reason,
        }
    }

    /// Handle AppendResponse from a peer (Follower).
    /// Called when Leader receives response after sending AppendEntries to a Follower.
    /// This is the core of Leader's log replication mechanism.
    pub(super) async fn on_append_response(
        &mut self,
        peer_id: u64,
        term: u64,
        success: bool,
        match_index: u64,
        twopc_vote_yes: bool,
        twopc_reason: String,
    ) -> Result<()> {
        // Step 1: Only Leader should handle append responses
        if self.role != Role::Leader {
            return Ok(());
        }
        
        // Step 2: If peer's term is newer, step down as Follower
        if term > self.current_term {
            self.become_follower(term, None).await?;
            return Ok(());
        }

        // Step 3: If Follower accepted the log entries (success = true)
        if success {
            // Update match_index: highest log index known to be replicated on this peer
            let old_match_index = self.match_index.get(&peer_id).copied().unwrap_or(0);
            if match_index > old_match_index {
                self.match_index.insert(peer_id, match_index);
                self.next_index.insert(peer_id, match_index + 1);
                
                // Process 2PC votes for newly replicated entries
                for idx in old_match_index + 1..=match_index {
                    if twopc_vote_yes {
                        self.twopc_votes_yes.entry(idx).or_default().insert(peer_id);
                    } else {
                        self.twopc_votes_no.entry(idx).or_default().insert(peer_id);
                        tracing::warn!(peer=peer_id, index=idx, reason=%twopc_reason, "peer voted NO for 2PC prepare");
                    }
                }
            }
            // Try to advance commit index and make 2PC decisions based on majority replication
            self.advance_commit_index().await;
        } else {
            // Step 4: If Follower rejected (log inconsistency), decrement next_index and retry
            // This is the "backoff" mechanism - try with earlier log entries
            let next = self.next_index.get(&peer_id).copied().unwrap_or(1);
            if next > 1 {
                self.next_index.insert(peer_id, next - 1);
            }
        }
        Ok(())
    }

    /// Broadcast AppendEntries RPC to all peers (for Leader to replicate logs or send heartbeat).
    /// Called periodically by Leader to maintain leadership and replicate logs.
    pub(super) async fn broadcast_append_entries(&mut self) {
        // Get all peer IDs and send AppendEntries to each one
        let peers = self.peers.keys().copied().collect::<Vec<_>>();
        for peer_id in peers {
            self.send_append_entries_to_peer(peer_id).await;
        }
    }

    /// Send AppendEntries RPC to a specific peer.
    /// This is the core function for Leader's log replication.
    pub(super) async fn send_append_entries_to_peer(&self, peer_id: u64) {
        // Step 1: Get peer's address from peers map
        let Some(addr) = self.peers.get(&peer_id).cloned() else {
            return;
        };
        
        // Step 2: Determine the next log index to send (next_index for this peer)
        let next_index = self.next_index.get(&peer_id).copied().unwrap_or(1);
        
        // Step 3: Calculate prev_log_index and prev_log_term for consistency check
        // prev_log_index is the index before the first entry we're sending
        let prev_log_index = next_index.saturating_sub(1);
        
        // Get the term at prev_log_index for the Follower to verify consistency
        // If prev_log_index is 0, term is 0 (no log)
        let prev_log_term = if prev_log_index == 0 {
            0
        } else {
            self.log
                .get((prev_log_index - 1) as usize)
                .map(|entry| entry.term)
                .unwrap_or(0)
        };
        
        // Step 4: Collect log entries to send (starting from next_index)
        let entries = self
            .log
            .iter()
            .filter(|entry| entry.index >= next_index)
            .cloned()
            .collect::<Vec<_>>();
        
        // Step 5: Build the AppendEntries request
        let request = AppendEntriesRequest {
            term: self.current_term,
            leader_id: self.config.node_id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: self.commit_index,
        };
        
        // Step 6: Send RPC asynchronously and handle response
        let tx = self.tx.clone();
        tokio::spawn(async move {
            match append_entries_rpc(addr.clone(), request).await {
                Ok(response) => {
                    // Send response back to self for processing
                    let _ = tx
                        .send(RaftCommand::AppendResponse {
                            peer_id,
                            term: response.term,
                            success: response.success,
                            match_index: response.match_index,
                            twopc_vote_yes: response.twopc_vote_yes,
                            twopc_reason: response.twopc_reason,
                        })
                        .await;
                }
                Err(err) => {
                    tracing::warn!(peer_id, peer = %addr, error = %err, "append_entries rpc failed");
                }
            }
        });
    }

    /// Advance commit index based on majority replication.
    /// Called after receiving successful AppendResponse from a peer.
    /// This is how Leader determines which log entries can be committed.
    pub(super) async fn advance_commit_index(&mut self) {
        // Get the last log index
        let last = self.last_log_index();
        
        // Iterate backwards from last entry to commit_index+1
        // Check each entry to see if it has been replicated on majority
        for n in (self.commit_index + 1..=last).rev() {
            // Count how many peers (including Leader) have replicated this entry
            // Leader counts as 1, plus count of match_index >= n
            let replicated = 1
                + self
                    .match_index
                    .values()
                    .filter(|&&peer_match_idx| peer_match_idx >= n)
                    .count();
            
            // Check if this entry is from current term
            // Raft rule: can only commit entries from current term
            let same_term = self
                .log
                .get((n - 1) as usize)
                .map(|entry| entry.term == self.current_term)
                .unwrap_or(false);

            // Check if majority of DC returned YES for 2PC and no DC returned NO
            // 1) Raft ensures majority `replicated` to safely record the attempt.
            // 2) 2PC ensures ZERO explicit rejections (`no_count == 0`) and majority YES before Committing.
            let mut twopc_passed = true;
            let mut explicit_no = false;
            let mut decision_made = false;
            let mut final_decision = proto::raftvault::Decision::Commit;
            
            if let Some(_transfer) = &self.log.get((n - 1) as usize).unwrap().transfer {
                let yes_count = 1 + self.twopc_votes_yes.get(&n).map(|m| m.len()).unwrap_or(0); // Leader always YES locally first
                let no_count = self.twopc_votes_no.get(&n).map(|m| m.len()).unwrap_or(0);
                
                if no_count > 0 {
                    explicit_no = true;
                    twopc_passed = false;
                } else if yes_count < self.majority() {
                    twopc_passed = false;
                }
                
                // If even a single follower explicitly rejected the operation (e.g. Insufficient Funds),
                // the overall transaction decision is forced to Abort, overriding the successful log replication.
                if explicit_no {
                    decision_made = true;
                    final_decision = proto::raftvault::Decision::Abort;
                } else if twopc_passed {
                    decision_made = true;
                    final_decision = proto::raftvault::Decision::Commit;
                }
            } else {
                decision_made = true;
                final_decision = proto::raftvault::Decision::Commit;
            }

            // If majority replicated AND entry is from current term, AND 2pc decided
            if replicated >= self.majority() && same_term && decision_made {
                let old_commit_index = self.commit_index;
                self.commit_index = n;
                self.last_applied = n;
                let committed_at = now_unix_ms();
                
                // Update decision in log
                let mut xfer_cmd_opt = None;
                let mut tx_id_opt = None;
                
                if let Some(entry) = self.log.get_mut((n - 1) as usize) {
                    entry.decision = final_decision as i32;
                    if let Some(transfer) = &entry.transfer {
                        xfer_cmd_opt = proto::domain::TransferCommand::try_from(transfer.clone()).ok();
                        tx_id_opt = Some(proto::domain::TxIdentity {
                            tx_id: transfer.tx_id.clone(),
                            raft_index: entry.index,
                            raft_term: entry.term,
                        });
                    }
                }

                for index in old_commit_index + 1..=self.commit_index {
                    self.committed_at_unix_ms_by_index
                        .entry(index)
                        .or_insert(committed_at);
                }
                self.persist_state().await.ok();
                
                // Once the logical decision (Commit/Abort) is persistently written as the final ruling 
                // in the Raft log, the Leader asynchronously broadcasts the Decide RPC to all participating
                // Shards, unlocking their resources and applying the ledger mutations.
                if let (Some(xfer_cmd), Some(tx_id)) = (xfer_cmd_opt, tx_id_opt) {
                    if let Ok(participants) = self.twopc.participants_for(&xfer_cmd) {
                        let twopc_clone = self.twopc.clone();
                        tokio::spawn(async move {
                            twopc_clone.broadcast_decision(&tx_id, final_decision.into(), &participants).await;
                        });
                    }
                }
                
                // Also trigger cleanup of tracking maps
                self.twopc_votes_yes.remove(&n);
                self.twopc_votes_no.remove(&n);
                
                break;  // Found the highest commit index, stop searching
            }
        }
    }
}
