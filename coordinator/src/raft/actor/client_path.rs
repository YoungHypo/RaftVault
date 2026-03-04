use proto::domain::TransferCommand;
use proto::raftvault::{ErrorCode, ErrorDetail, RaftLogEntry};

use super::{RaftActor, internal_error};
use crate::raft::types::Role;

impl RaftActor {
    /// Handle client SubmitTransfer request.
    /// Called when a client submits a transfer transaction to the Raft cluster.
    /// Only Leader can accept client requests.
    pub(super) async fn on_submit_transfer(
        &mut self,
        transfer: TransferCommand,
    ) -> Result<proto::raftvault::TxIdentity, ErrorDetail> {
        // Step 1: Only Leader can accept client requests
        // If not Leader, return error with current leader info
        if self.role != Role::Leader {
            return Err(ErrorDetail {
                code: ErrorCode::NotLeader as i32,
                message: format!(
                    "node {} is not leader, current leader: {:?}",
                    self.config.node_id, self.leader_id
                ),
                retriable: true,
            });
        }

        // Step 1.5: Idempotency check via dedup_store
        let dedup_key = (transfer.client_id, transfer.serial_number);
        if let Some(tx_id) = self.dedup_store.get(&dedup_key) {
            return Ok(tx_id.clone());
        }

        // Step 2: Create a new log entry for this transfer
        // index = next available log position
        // term = current term when entry is created
        let index = self.last_log_index() + 1;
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

        // Step 2.5: Execute 2PC Prepare locally as the leader
        let tx_identity = proto::domain::TxIdentity {
            tx_id: transfer.tx_id.clone(),
            raft_index: index,
            raft_term: self.current_term,
        };

        match self.twopc.participants_for(&transfer) {
            Ok(participants) => {
                let prepare_res = self.twopc.run_prepare_round(&tx_identity, &transfer, &participants).await;
                if !prepare_res.all_yes {
                    return Err(ErrorDetail {
                        code: ErrorCode::Internal as i32,
                        message: format!("Local leader 2PC prepare failed: {}", prepare_res.reason),
                        retriable: prepare_res.retriable_failure,
                    });
                }
            }
            Err(e) => {
                return Err(e);
            }
        }

        // Step 3: Append entry to local log
        self.log.push(entry);
        
        // Record leader's own vote
        self.twopc_votes_yes.entry(index).or_default().insert(self.config.node_id);
        
        // Update dedup store
        self.dedup_store.insert(dedup_key, proto::raftvault::TxIdentity {
            tx_id: tx_identity.tx_id.clone(),
            raft_index: tx_identity.raft_index,
            raft_term: tx_identity.raft_term,
        });
        
        // Step 4: Persist log to disk (survive restarts)
        self.persist_state().await.map_err(internal_error)?;
        
        // Step 5: Replicate log to all followers
        // This triggers the log replication process
        self.broadcast_append_entries().await;

        // Step 6: Return transaction identity to client
        // Client can use this to track the transaction
        Ok(proto::raftvault::TxIdentity {
            tx_id: transfer.tx_id,
            raft_index: index,
            raft_term: self.current_term,
        })
    }
}
