pub mod app;
pub mod config;
pub mod grpc;
pub mod models;
pub mod raft;
pub mod twopc;

pub use app::registry::{debug_state_map, remove_debug_state, remove_sender, sender_map};
pub use app::runtime::{run, run_with_options_and_shutdown, run_with_shutdown};
pub use config::CoordinatorOptions;
pub use models::state::DebugState;

use proto::domain::TransferCommand;
use proto::raftvault::{TxIdentity, ErrorDetail};

/// Fetch the current debug state of a node.
pub async fn debug_state(node_id: u64) -> Option<DebugState> {
    if let Some(map) = debug_state_map().get() {
        let guard = map.lock().await;
        return guard.get(&node_id).cloned();
    }
    None
}

/// Send a transfer request directly to the Raft actor using the global sender map.
pub async fn debug_submit_transfer(node_id: u64, transfer: TransferCommand) -> Result<TxIdentity, ErrorDetail> {
    let sender = {
        let map = sender_map().get().ok_or_else(|| ErrorDetail {
            code: 13,
            message: "sender_map not initialized".to_string(),
            retriable: false,
        })?;
        let guard = map.lock().await;
        guard.get(&node_id).cloned().ok_or_else(|| ErrorDetail {
            code: 5,
            message: "node not found".to_string(),
            retriable: false,
        })?
    };

    let (tx, rx) = tokio::sync::oneshot::channel();
    sender.send(crate::raft::types::RaftCommand::SubmitTransfer {
        transfer,
        reply: tx,
    }).await.map_err(|_| ErrorDetail {
        code: 13,
        message: "raft actor died".to_string(),
        retriable: false,
    })?;

    match rx.await {
        Ok(Ok((id, _cached))) => Ok(id),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(ErrorDetail {
            code: 13,
            message: "raft actor reply dropped".to_string(),
            retriable: false,
        }),
    }
}
