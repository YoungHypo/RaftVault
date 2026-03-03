use std::collections::HashMap;
use std::sync::OnceLock;

use tokio::sync::{mpsc, Mutex};

use crate::raft::types::RaftCommand;
use crate::models::state::DebugState;

/// Get the global sender map.
/// This map stores mpsc::Sender for each running Raft node,
/// allowing external code to send commands to specific nodes.
pub fn sender_map() -> &'static OnceLock<Mutex<HashMap<u64, mpsc::Sender<RaftCommand>>>> {
    // Static variable: initialized once and lives for the entire program
    static SENDERS: OnceLock<Mutex<HashMap<u64, mpsc::Sender<RaftCommand>>>> = OnceLock::new();
    &SENDERS
}

/// Get the global debug state map.
/// This map stores DebugState for each running Raft node,
/// allowing external code to query node status.
pub fn debug_state_map() -> &'static OnceLock<Mutex<HashMap<u64, DebugState>>> {
    // Static variable: initialized once and lives for the entire program
    static STATES: OnceLock<Mutex<HashMap<u64, DebugState>>> = OnceLock::new();
    &STATES
}

/// Remove a node's sender from the global map.
/// Called during node shutdown to clean up resources.
pub async fn remove_sender(node_id: u64) {
    let map = sender_map().get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock().await;
    guard.remove(&node_id);
}

/// Remove a node's debug state from the global map.
/// Called during node shutdown to clean up resources.
pub async fn remove_debug_state(node_id: u64) {
    let map = debug_state_map().get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock().await;
    guard.remove(&node_id);
}
