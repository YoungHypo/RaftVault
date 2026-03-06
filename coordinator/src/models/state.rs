use std::collections::HashMap;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistLogEntry {
    pub index: u64,
    pub term: u64,
    pub transfer: Option<PersistTransfer>,
    #[serde(default)]
    pub decision: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistTransfer {
    pub tx_id: String,
    pub from_account: u64,
    pub to_account: u64,
    pub amount: u64,
    pub client_id: u64,
    pub serial_number: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistState {
    pub current_term: u64,
    pub voted_for: Option<u64>,
    pub log: Vec<PersistLogEntry>,
    #[serde(default)]
    pub committed_at_unix_ms_by_index: HashMap<u64, u64>,
    #[serde(default)]
    pub commit_index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DebugState {
    pub node_id: u64,
    pub role: String,
    pub current_term: u64,
    pub commit_index: u64,
    pub last_applied: u64,
    pub log_len: usize,
    pub leader_id: Option<u64>,
}
