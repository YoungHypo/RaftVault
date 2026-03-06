use std::path::Path;

use anyhow::{Context, Result};
use proto::raftvault::RaftLogEntry;
use std::collections::HashMap;

use crate::models::state::PersistState;

pub(crate) async fn load_persist_state(path: &Path) -> Result<PersistState> {
    if !tokio::fs::try_exists(path).await.unwrap_or(false) {
        return Ok(PersistState {
            current_term: 0,
            voted_for: None,
            log: vec![],
            committed_at_unix_ms_by_index: HashMap::new(),
            commit_index: 0,
        });
    }
    let bytes = tokio::fs::read(path)
        .await
        .with_context(|| format!("failed to read {:?}", path))?;
    let state = serde_json::from_slice::<PersistState>(&bytes)
        .with_context(|| format!("failed to parse {:?}", path))?;
    Ok(state)
}

pub(crate) async fn persist_state(
    path: &Path,
    current_term: u64,
    voted_for: Option<u64>,
    log: &[RaftLogEntry],
    committed_at_unix_ms_by_index: &HashMap<u64, u64>,
    commit_index: u64,
) -> Result<()> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("failed to create {:?}", parent))?;
    }
    let payload = PersistState {
        current_term,
        voted_for,
        log: log.iter().cloned().map(Into::into).collect(),
        committed_at_unix_ms_by_index: committed_at_unix_ms_by_index.clone(),
        commit_index,
    };
    let bytes = serde_json::to_vec_pretty(&payload)?;
    tokio::fs::write(path, bytes)
        .await
        .with_context(|| format!("failed to write raft state {:?}", path))?;
    Ok(())
}
