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

        // Step 2: Create a new log entry for this transfer
        // index = next available log position
        // term = current term when entry is created
        let index = self.last_log_index() + 1;
        let entry = RaftLogEntry {
            index,
            term: self.current_term,
            transfer: Some(proto::raftvault::Transfer {
                tx_id: transfer.tx_id.clone(),
                from_account: transfer.from_account,
                to_account: transfer.to_account,
                amount: transfer.amount,
                client_id: transfer.client_id,
                serial_number: transfer.serial_number,
            }),
        };

        // Step 3: Append entry to local log
        self.log.push(entry);
        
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
