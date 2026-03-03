mod raft_actor;
mod runtime;
mod service;
mod storage;
pub mod twopc;
mod types;

use std::collections::HashMap;
use std::sync::OnceLock;

use proto::domain::TransferCommand;
use proto::raftvault::{ErrorCode, ErrorDetail};
use tokio::sync::{mpsc, oneshot};

pub use runtime::{run, run_with_options_and_shutdown, run_with_shutdown};
pub use types::{CoordinatorOptions, DebugState};
use types::RaftCommand;

/// Query the debug state of a Raft node.
/// This allows external code to inspect the current state of a running node.
pub async fn debug_state(node_id: u64) -> Option<DebugState> {
    let map = debug_state_map().get_or_init(|| tokio::sync::Mutex::new(HashMap::new()));
    let guard = map.lock().await;
    guard.get(&node_id).cloned()
}

/// Submit a transfer request to a specific Raft node.
/// This is a debug/testing API that bypasses normal client channels.
pub async fn debug_submit_transfer(
    node_id: u64,
    transfer: TransferCommand,
) -> Result<proto::raftvault::TxIdentity, ErrorDetail> {
    // Get the sender for the specified node
    let sender = {
        let map = sender_map().get_or_init(|| tokio::sync::Mutex::new(HashMap::new()));
        let guard = map.lock().await;
        guard.get(&node_id).cloned()
    };

    // Check if the node exists
    let Some(sender) = sender else {
        return Err(ErrorDetail {
            code: ErrorCode::Internal as i32,
            message: format!("node {node_id} sender not found"),
            retriable: true,
        });
    };

    // Create a oneshot channel for receiving the response
    let (tx, rx) = oneshot::channel();

    // Send the submit transfer command to the RaftActor
    sender
        .send(RaftCommand::SubmitTransfer {
            transfer,
            reply: tx,
        })
        .await
        .map_err(|_| ErrorDetail {
            code: ErrorCode::Internal as i32,
            message: "raft actor unavailable".to_string(),
            retriable: true,
        })?;

    // Wait for and return the result
    rx.await.map_err(|_| ErrorDetail {
        code: ErrorCode::Internal as i32,
        message: "failed to receive submit result".to_string(),
        retriable: true,
    })?
}

/// Remove a node's sender from the global map.
/// Called during node shutdown to clean up resources.
pub(crate) async fn remove_sender(node_id: u64) {
    let map = sender_map().get_or_init(|| tokio::sync::Mutex::new(HashMap::new()));
    let mut guard = map.lock().await;
    guard.remove(&node_id);
}

/// Remove a node's debug state from the global map.
/// Called during node shutdown to clean up resources.
pub(crate) async fn remove_debug_state(node_id: u64) {
    let map = debug_state_map().get_or_init(|| tokio::sync::Mutex::new(HashMap::new()));
    let mut guard = map.lock().await;
    guard.remove(&node_id);
}

/// Get the global sender map.
/// This map stores mpsc::Sender for each running Raft node,
/// allowing external code to send commands to specific nodes.
pub(crate) fn sender_map()
-> &'static OnceLock<tokio::sync::Mutex<HashMap<u64, mpsc::Sender<RaftCommand>>>> {
    // Static variable: initialized once and lives for the entire program
    static SENDERS: OnceLock<tokio::sync::Mutex<HashMap<u64, mpsc::Sender<RaftCommand>>>> =
        OnceLock::new();
    &SENDERS
}

/// Get the global debug state map.
/// This map stores DebugState for each running Raft node,
/// allowing external code to query node status.
pub(crate) fn debug_state_map() -> &'static OnceLock<tokio::sync::Mutex<HashMap<u64, DebugState>>>
{
    // Static variable: initialized once and lives for the entire program
    static STATES: OnceLock<tokio::sync::Mutex<HashMap<u64, DebugState>>> = OnceLock::new();
    &STATES
}
