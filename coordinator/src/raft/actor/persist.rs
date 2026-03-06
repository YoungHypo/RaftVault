//! Persistence and debug state management for RaftActor.
//!
//! This module handles:
//! - Persisting Raft state to disk (term, voted_for, log, commit timestamps)
//! - Publishing debug state for external monitoring

use anyhow::Result;

use super::RaftActor;
use crate::debug_state_map;
use crate::raft::storage;
use crate::models::state::DebugState;
use crate::raft::types::Role;

impl RaftActor {
    /// Persist Raft state to disk.
    /// This includes:
    /// - current_term: current term number
    /// - voted_for: who we voted for in current term
    /// - log: all log entries
    /// - committed_at_unix_ms_by_index: commit timestamp for each entry
    ///
    /// Called whenever state changes that need to survive restarts.
    pub(super) async fn persist_state(&self) -> Result<()> {
        storage::persist_state(
            &self.storage_path,
            self.current_term,
            self.voted_for,
            &self.log,
            &self.committed_at_unix_ms_by_index,
            self.commit_index,
        )
        .await
    }

    /// Publish current state to debug_state_map for external monitoring.
    /// This allows external code to query the node's current status.
    ///
    /// Called after processing each command in the main event loop.
    pub(super) async fn publish_debug_state(&self) {
        let state = DebugState {
            node_id: self.config.node_id,
            role: match self.role {
                Role::Follower => "Follower".to_string(),
                Role::Candidate => "Candidate".to_string(),
                Role::Leader => "Leader".to_string(),
            },
            current_term: self.current_term,
            commit_index: self.commit_index,
            last_applied: self.last_applied,
            log_len: self.log.len(),
            leader_id: self.leader_id,
        };
        let map = debug_state_map().get_or_init(|| tokio::sync::Mutex::new(std::collections::HashMap::new()));
        let mut guard = map.lock().await;
        guard.insert(self.config.node_id, state);
    }
}
