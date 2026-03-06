use proto::domain::TransferCommand;
use proto::raftvault::{ErrorCode, ErrorDetail, RaftLogEntry};

use super::{PendingConsensus, RaftActor, internal_error, now_unix_ms};
use crate::raft::types::{RaftCommand, Role};

impl RaftActor {
    /// Handle client SubmitTransfer request.
    /// Only the Leader can accept client requests.
    ///
    /// Design:
    /// 1. Validate leadership + dedup
    /// 2. Append entry to Raft log and persist
    /// 3. Broadcast AppendEntries to followers
    /// 4. Spawn local 2PC Prepare (non-blocking) — result returns as LocalPrepareResult
    /// 5. Store reply channel in pending_consensus; client is replied after decision is announced
    pub(super) async fn on_submit_transfer(
        &mut self,
        transfer: TransferCommand,
        reply: tokio::sync::oneshot::Sender<Result<(proto::raftvault::TxIdentity, bool), ErrorDetail>>,
    ) {
        // Step 1: Only Leader can accept client requests
        if self.role != Role::Leader {
            let _ = reply.send(Err(ErrorDetail {
                code: ErrorCode::NotLeader as i32,
                message: format!(
                    "node {} is not leader, current leader: {:?}",
                    self.config.node_id, self.leader_id
                ),
                retriable: true,
            }));
            return;
        }

        // Step 1.5: Idempotency check
        let dedup_key = (transfer.client_id, transfer.serial_number);
        if let Some(tx_id) = self.dedup_store.get(&dedup_key) {
            let _ = reply.send(Ok((tx_id.clone(), true)));
            return;
        }

        // Step 2a: Pre-check participants (fast, no network I/O)
        let participants = match self.twopc.participants_for(&transfer) {
            Ok(p) => p,
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };

        // Step 2b: Create log entry
        let index = self.last_log_index() + 1;
        let tx_identity = proto::domain::TxIdentity {
            tx_id: transfer.tx_id.clone(),
            raft_index: index,
            raft_term: self.current_term,
        };
        let entry = RaftLogEntry {
            index,
            term: self.current_term,
            decision: proto::raftvault::Decision::Unspecified as i32,
            transfer: Some(proto::raftvault::Transfer {
                tx_id: transfer.tx_id.clone(),
                from_account: transfer.from_account,
                to_account: transfer.to_account,
                amount: transfer.amount,
                client_id: transfer.client_id,
                serial_number: transfer.serial_number,
            }),
        };

        // Step 3: Append to local log
        self.log.push(entry);

        // Update dedup store
        self.dedup_store.insert(dedup_key, proto::raftvault::TxIdentity {
            tx_id: tx_identity.tx_id.clone(),
            raft_index: tx_identity.raft_index,
            raft_term: tx_identity.raft_term,
        });

        // Step 4: Persist log
        if let Err(err) = self.persist_state().await {
            let _ = reply.send(Err(internal_error(err)));
            return;
        }

        let deadline_unix_ms = now_unix_ms()
            .saturating_add(self.twopc.options.consensus_timeout_ms);
        self.pending_consensus.insert(index, PendingConsensus {
            reply,
            deadline_unix_ms,
            decision_ready: None,
            reply_error: None,
            announce_started: false,
        });

        // Step 5: Replicate log to followers
        self.broadcast_append_entries().await;

        // Step 5.5: Spawn local 2PC Prepare (non-blocking).
        // The actor loop is free to handle other commands while this runs.
        // The result arrives as RaftCommand::LocalPrepareResult and triggers advance_commit_index.
        {
            let twopc = self.twopc.clone();
            let tx_self = self.tx.clone();
            let tx_id_clone = tx_identity.clone();
            let transfer_clone = transfer.clone();
            tokio::spawn(async move {
                let result = twopc
                    .run_prepare_round(&tx_id_clone, &transfer_clone, &participants)
                    .await;
                let _ = tx_self
                    .send(RaftCommand::LocalPrepareResult {
                        log_index: tx_id_clone.raft_index,
                        vote_yes: result.all_yes,
                        reason: result.reason,
                    })
                    .await;
            });
        }

        // Step 6: Client reply is delayed until the decision is announced to local shards.
    }
}
