use anyhow::Result;
use proto::raftvault::{AppendEntriesRequest, AppendEntriesResponse};

use super::rpc_client::append_entries_rpc;
use super::{RaftActor, now_unix_ms, stale_term_error};
use crate::raft::types::{OnAppendResult, PrepareTask, RaftCommand, Role};

impl RaftActor {
    /// Handle AppendEntries RPC from Leader — Raft-only synchronous portion.
    ///
    /// All 2PC work (Prepare/Decide) is either spawned or returned as `PrepareTask`s
    /// so the actor event loop is never blocked on network I/O.
    pub(super) async fn on_append_entries_raft(
        &mut self,
        request: AppendEntriesRequest,
    ) -> OnAppendResult {
        // Step 1: Reject if Leader's term is stale
        if request.term < self.current_term {
            return OnAppendResult::Immediate(AppendEntriesResponse {
                term: self.current_term,
                success: false,
                match_index: self.last_log_index(),
                error: Some(stale_term_error(self.current_term)),
                twopc_vote_yes: false,
                twopc_reason: "stale term".to_string(),
            });
        }

        // Step 2: Update term / become Follower if needed
        if request.term > self.current_term || self.role != Role::Follower {
            self.become_follower(request.term, Some(request.leader_id))
                .await
                .ok();
        } else {
            self.leader_id = Some(request.leader_id);
        }
        self.reset_election_deadline();

        // Step 3: Reject if prev_log_index is ahead of our log
        if request.prev_log_index > self.last_log_index() {
            return OnAppendResult::Immediate(AppendEntriesResponse {
                term: self.current_term,
                success: false,
                match_index: self.last_log_index(),
                error: None,
                twopc_vote_yes: false,
                twopc_reason: "log mismatch (prev > ours)".to_string(),
            });
        }

        // Step 4: Verify log consistency at prev_log_index
        if request.prev_log_index > 0 {
            let prev_idx = (request.prev_log_index - 1) as usize;
            if self
                .log
                .get(prev_idx)
                .map(|e| e.term != request.prev_log_term)
                .unwrap_or(true)
            {
                return OnAppendResult::Immediate(AppendEntriesResponse {
                    term: self.current_term,
                    success: false,
                    match_index: self.last_log_index(),
                    error: None,
                    twopc_vote_yes: false,
                    twopc_reason: "log term mismatch".to_string(),
                });
            }
        }

        // Step 5: Append / reconcile log entries
        let mut log_modified = false;
        // Indices of entries that were physically new to our log this batch (append or replace).
        // Used in Step 7 to decide which entries need Prepare (skip decision-only updates).
        let mut new_entry_indices: std::collections::HashSet<u64> = std::collections::HashSet::new();
        if !request.entries.is_empty() {
            for incoming in &request.entries {
                let target = incoming.index as usize - 1;
                if let Some(existing) = self.log.get(target) {
                    if existing.term != incoming.term {
                        // Conflict: truncate and replace
                        for removed in self.log.drain(target..) {
                            if let Some(t) = removed.transfer {
                                self.dedup_store.remove(&(t.client_id, t.serial_number));
                            }
                        }
                        self.log.push(incoming.clone());
                        new_entry_indices.insert(incoming.index);
                        if let Some(t) = &incoming.transfer {
                            self.dedup_store.insert(
                                (t.client_id, t.serial_number),
                                proto::raftvault::TxIdentity {
                                    tx_id: t.tx_id.clone(),
                                    raft_index: incoming.index,
                                    raft_term: incoming.term,
                                },
                            );
                        }
                        log_modified = true;
                    } else if existing.decision != incoming.decision {
                        // Decision field changed. Only advance (Unspecified → Commit/Abort).
                        // Never regress to Unspecified: a stale in-flight batch carries
                        // decision=Unspecified and must NOT overwrite a Commit/Abort that
                        // we already wrote from a newer batch.
                        let decision =
                            proto::raftvault::Decision::try_from(incoming.decision)
                                .unwrap_or(proto::raftvault::Decision::Unspecified);
                        if decision != proto::raftvault::Decision::Unspecified {
                            self.log[target].decision = incoming.decision;
                            log_modified = true;
                            if let Some(transfer) = &incoming.transfer {
                                if let Ok(xfer_cmd) =
                                    proto::domain::TransferCommand::try_from(transfer.clone())
                                {
                                    let tx_id = proto::domain::TxIdentity {
                                        tx_id: transfer.tx_id.clone(),
                                        raft_index: incoming.index,
                                        raft_term: incoming.term,
                                    };
                                    if let Ok(participants) =
                                        self.twopc.participants_for(&xfer_cmd)
                                    {
                                        let twopc = self.twopc.clone();
                                        tokio::spawn(async move {
                                            twopc
                                                .broadcast_decision(&tx_id, decision, &participants)
                                                .await;
                                        });
                                    }
                                }
                            }
                        }
                        // else: incoming.decision == Unspecified — stale batch, skip
                    }
                    // else: same term + same decision → already have this entry, skip
                } else {
                    // New entry: just append
                    self.log.push(incoming.clone());
                    new_entry_indices.insert(incoming.index);
                    if let Some(t) = &incoming.transfer {
                        self.dedup_store.insert(
                            (t.client_id, t.serial_number),
                            proto::raftvault::TxIdentity {
                                tx_id: t.tx_id.clone(),
                                raft_index: incoming.index,
                                raft_term: incoming.term,
                            },
                        );
                    }
                    log_modified = true;
                }
            }
            if log_modified {
                self.persist_state().await.ok();
            }
        }

        // Step 6: Advance commit index (previously committed entries)
        if request.leader_commit > self.commit_index {
            let old_commit_index = self.commit_index;
            self.commit_index = request.leader_commit.min(self.last_log_index());
            self.last_applied = self.commit_index;
            let committed_at = now_unix_ms();

            for index in old_commit_index + 1..=self.commit_index {
                self.committed_at_unix_ms_by_index
                    .entry(index)
                    .or_insert(committed_at);

                // Clone what we need before taking a mutable borrow on self.log.
                let entry_info = self.log.get((index - 1) as usize).map(|e| {
                    (e.transfer.clone(), e.decision, e.index, e.term)
                });

                if let Some((Some(transfer), current_decision, entry_index, entry_term)) = entry_info {
                    let final_decision =
                        if self.twopc_votes_no.contains_key(&index) {
                            proto::raftvault::Decision::Abort
                        } else if current_decision == proto::raftvault::Decision::Abort as i32 {
                            proto::raftvault::Decision::Abort
                        } else {
                            proto::raftvault::Decision::Commit
                        };

                    // Write the decision back into the log so QueryDatastore sees it.
                    self.log[(index - 1) as usize].decision = final_decision as i32;

                    if let Ok(xfer_cmd) =
                        proto::domain::TransferCommand::try_from(transfer.clone())
                    {
                        let tx_identity = proto::domain::TxIdentity {
                            tx_id: transfer.tx_id.clone(),
                            raft_index: entry_index,
                            raft_term: entry_term,
                        };
                        if let Ok(participants) = self.twopc.participants_for(&xfer_cmd) {
                            let twopc = self.twopc.clone();
                            tokio::spawn(async move {
                                twopc
                                    .broadcast_decision(
                                        &tx_identity,
                                        final_decision,
                                        &participants,
                                    )
                                    .await;
                            });
                        }
                    }
                    self.twopc_votes_yes.remove(&index);
                    self.twopc_votes_no.remove(&index);
                }
            }
            self.persist_state().await.ok();
        }

        // Step 7: Collect Prepare tasks for newly appended entries.
        //
        // Two cases:
        //   A) Entry is new AND decision=Unspecified: normal follower Prepare path.
        //      broadcast_decide_after = (leader already committed it)
        //   B) Entry is new AND decision already set (Commit/Abort): follower catch-up
        //      recovery — the local shards never received Prepare for this transaction
        //      (e.g., this node was offline while the leader committed it). We must run
        //      Prepare + Decide to bring local shards up to date. Use forced_decision so
        //      the stored consensus result is applied, not the local Prepare outcome.
        let mut tasks: Vec<PrepareTask> = Vec::new();

        if log_modified {
            for entry in &request.entries {
                // Only process entries that were physically new (not decision-only updates).
                if !new_entry_indices.contains(&entry.index) {
                    continue;
                }
                let Some(transfer) = &entry.transfer else { continue };

                let xfer_cmd = match proto::domain::TransferCommand::try_from(transfer.clone()) {
                    Ok(cmd) => cmd,
                    Err(e) => {
                        // Invalid transfer: vote NO immediately
                        return OnAppendResult::Immediate(AppendEntriesResponse {
                            term: self.current_term,
                            success: true,
                            match_index: self.last_log_index(),
                            error: None,
                            twopc_vote_yes: false,
                            twopc_reason: format!("invalid transfer format: {:?}", e),
                        });
                    }
                };

                let participants = match self.twopc.participants_for(&xfer_cmd) {
                    Ok(p) => p,
                    Err(e) => {
                        return OnAppendResult::Immediate(AppendEntriesResponse {
                            term: self.current_term,
                            success: true,
                            match_index: self.last_log_index(),
                            error: None,
                            twopc_vote_yes: false,
                            twopc_reason: e.message,
                        });
                    }
                };

                let tx_id = proto::domain::TxIdentity {
                    tx_id: transfer.tx_id.clone(),
                    raft_index: entry.index,
                    raft_term: entry.term,
                };

                let already_decided = entry.decision != proto::raftvault::Decision::Unspecified as i32;

                if already_decided {
                    // Case B: follower catch-up — entry arrived with decision already set.
                    // Run Prepare then Decide using the committed decision.
                    let forced = proto::raftvault::Decision::try_from(entry.decision)
                        .unwrap_or(proto::raftvault::Decision::Abort);
                    tasks.push(PrepareTask {
                        tx_id,
                        transfer: xfer_cmd,
                        participants,
                        broadcast_decide_after: true,
                        forced_decision: Some(forced),
                        twopc: self.twopc.clone(),
                    });
                } else {
                    // Case A: normal undecided entry — run Prepare, Decide if already committed.
                    let broadcast_decide_after = request.leader_commit >= entry.index;
                    tasks.push(PrepareTask {
                        tx_id,
                        transfer: xfer_cmd,
                        participants,
                        broadcast_decide_after,
                        forced_decision: None,
                        twopc: self.twopc.clone(),
                    });
                }
            }
        }

        let base = AppendEntriesResponse {
            term: self.current_term,
            success: true,
            match_index: self.last_log_index(),
            error: None,
            twopc_vote_yes: true,   // placeholder, overridden by spawn
            twopc_reason: String::new(),
        };

        if tasks.is_empty() {
            OnAppendResult::Immediate(AppendEntriesResponse {
                twopc_vote_yes: true,
                twopc_reason: "success".to_string(),
                ..base
            })
        } else {
            OnAppendResult::NeedPrepare { base, tasks }
        }
    }

    /// Handle AppendResponse from a peer (Follower).
    pub(super) async fn on_append_response(
        &mut self,
        peer_id: u64,
        term: u64,
        success: bool,
        match_index: u64,
        twopc_vote_yes: bool,
        twopc_reason: String,
    ) -> Result<()> {
        if self.role != Role::Leader {
            return Ok(());
        }

        if term > self.current_term {
            self.become_follower(term, None).await?;
            return Ok(());
        }

        if success {
            let old_match_index = self.match_index.get(&peer_id).copied().unwrap_or(0);
            if match_index > old_match_index {
                self.match_index.insert(peer_id, match_index);
                self.next_index.insert(peer_id, match_index + 1);

                for idx in old_match_index + 1..=match_index {
                    if twopc_vote_yes {
                        self.twopc_votes_yes.entry(idx).or_default().insert(peer_id);
                    } else {
                        self.twopc_votes_no.entry(idx).or_default().insert(peer_id);
                        tracing::warn!(
                            peer = peer_id,
                            index = idx,
                            reason = %twopc_reason,
                            "peer voted NO for 2PC prepare"
                        );
                    }
                }
            }
            self.advance_commit_index().await;
        } else {
            let next = self.next_index.get(&peer_id).copied().unwrap_or(1);
            if next > 1 {
                self.next_index.insert(peer_id, next - 1);
            }
        }
        Ok(())
    }

    /// Broadcast AppendEntries to all peers.
    pub(super) async fn broadcast_append_entries(&mut self) {
        let peers = self.peers.keys().copied().collect::<Vec<_>>();
        for peer_id in peers {
            self.send_append_entries_to_peer(peer_id).await;
        }
    }

    /// Send AppendEntries to one peer.
    pub(super) async fn send_append_entries_to_peer(&self, peer_id: u64) {
        let Some(addr) = self.peers.get(&peer_id).cloned() else {
            return;
        };

        let next_index = self.next_index.get(&peer_id).copied().unwrap_or(1);
        let prev_log_index = next_index.saturating_sub(1);
        let prev_log_term = if prev_log_index == 0 {
            0
        } else {
            self.log
                .get((prev_log_index - 1) as usize)
                .map(|e| e.term)
                .unwrap_or(0)
        };

        let entries = self
            .log
            .iter()
            .filter(|e| e.index >= next_index)
            .cloned()
            .collect::<Vec<_>>();

        let request = AppendEntriesRequest {
            term: self.current_term,
            leader_id: self.config.node_id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: self.commit_index,
        };

        let tx = self.tx.clone();
        tokio::spawn(async move {
            match append_entries_rpc(addr.clone(), request).await {
                Ok(response) => {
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

    /// Advance commit index based on majority replication + 2PC votes.
    /// Called after receiving AppendResponse or LocalPrepareResult.
    pub(super) async fn advance_commit_index(&mut self) {
        let last = self.last_log_index();

        for n in (self.commit_index + 1..=last).rev() {
            let replicated = 1
                + self
                    .match_index
                    .values()
                    .filter(|&&m| m >= n)
                    .count();

            let same_term = self
                .log
                .get((n - 1) as usize)
                .map(|e| e.term == self.current_term)
                .unwrap_or(false);

            let mut twopc_passed = true;
            let mut explicit_no = false;
            let mut decision_made = false;
            let mut final_decision = proto::raftvault::Decision::Commit;

            if let Some(_transfer) =
                &self.log.get((n - 1) as usize).unwrap().transfer
            {
                let yes_count =
                    self.twopc_votes_yes.get(&n).map(|m| m.len()).unwrap_or(0);
                let no_count = self.twopc_votes_no.get(&n).map(|m| m.len()).unwrap_or(0);

                if no_count > 0 {
                    explicit_no = true;
                    twopc_passed = false;
                } else if yes_count < self.majority() {
                    twopc_passed = false;
                }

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

            if replicated >= self.majority() && same_term && decision_made {
                let old_commit_index = self.commit_index;
                self.commit_index = n;
                self.last_applied = n;
                let committed_at = now_unix_ms();

                let mut xfer_cmd_opt = None;
                let mut tx_id_opt = None;

                if let Some(entry) = self.log.get_mut((n - 1) as usize) {
                    entry.decision = final_decision as i32;
                    if let Some(transfer) = &entry.transfer {
                        xfer_cmd_opt =
                            proto::domain::TransferCommand::try_from(transfer.clone()).ok();
                        tx_id_opt = Some(proto::domain::TxIdentity {
                            tx_id: transfer.tx_id.clone(),
                            raft_index: entry.index,
                            raft_term: entry.term,
                        });
                    }
                }

                let mut replies_to_send = Vec::new();

                for index in old_commit_index + 1..=self.commit_index {
                    self.committed_at_unix_ms_by_index
                        .entry(index)
                        .or_insert(committed_at);

                    if let Some(reply_tx) = self.pending_client_replies.remove(&index) {
                        if let Some(entry) = self.log.get((index - 1) as usize) {
                            if let Some(transfer) = &entry.transfer {
                                let tx_id = proto::raftvault::TxIdentity {
                                    tx_id: transfer.tx_id.clone(),
                                    raft_index: entry.index,
                                    raft_term: entry.term,
                                };
                                let decision = entry.decision;
                                replies_to_send.push((reply_tx, tx_id, decision));
                            }
                        }
                    }
                }

                self.persist_state().await.ok();

                // Reply to client FIRST — commit is decided, no need to wait for Decide broadcast.
                for (reply_tx, tx_id, decision) in replies_to_send {
                    if decision == proto::raftvault::Decision::Commit as i32 {
                        let _ = reply_tx.send(Ok((tx_id, false)));
                    } else {
                        let _ = reply_tx.send(Err(proto::raftvault::ErrorDetail {
                            code: proto::raftvault::ErrorCode::Internal as i32,
                            message: format!(
                                "Transaction {} aborted by 2PC consensus",
                                tx_id.tx_id
                            ),
                            retriable: false,
                        }));
                    }
                }

                // Then spawn broadcast_decision (fire-and-forget: unlock shards, apply ledger).
                if let (Some(xfer_cmd), Some(tx_id)) = (xfer_cmd_opt, tx_id_opt) {
                    if let Ok(participants) = self.twopc.participants_for(&xfer_cmd) {
                        let twopc_clone = self.twopc.clone();
                        tokio::spawn(async move {
                            twopc_clone
                                .broadcast_decision(&tx_id, final_decision, &participants)
                                .await;
                        });
                    }
                }

                self.twopc_votes_yes.remove(&n);
                self.twopc_votes_no.remove(&n);

                // Re-replicate updated decision to followers.
                if self.role == Role::Leader {
                    let peer_ids: Vec<u64> = self.peers.keys().copied().collect();
                    for peer_id in peer_ids {
                        self.next_index.insert(peer_id, n);
                    }
                }

                break;
            }
        }
    }
}
