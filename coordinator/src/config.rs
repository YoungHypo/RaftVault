use std::collections::HashMap;
use std::path::PathBuf;

use anyhow::{anyhow, Context, Result};
use common::config::NodeConfig;

/// Application configuration structure.
#[derive(Debug, Clone)]
pub struct CoordinatorOptions {
    pub config: NodeConfig,
    pub peers: HashMap<u64, String>,
    pub storage_path: PathBuf,
    pub twopc_options: crate::twopc::TwoPhaseOptions,
}

impl CoordinatorOptions {
    pub fn from_env(config: NodeConfig) -> Result<Self> {
        let peers = std::env::var("RAFT_PEERS")
            .ok()
            .map(parse_peers)
            .transpose()?
            .unwrap_or_default()
            .into_iter()
            .filter(|(id, _)| *id != config.node_id)
            .collect::<HashMap<_, _>>();
        let data_dir =
            std::env::var("RAFT_DATA_DIR").unwrap_or_else(|_| "target/raft-data".to_string());
        let storage_path = PathBuf::from(data_dir).join(format!("node-{}.json", config.node_id));
        Ok(Self {
            config,
            peers,
            storage_path,
            twopc_options: crate::twopc::TwoPhaseOptions::default(),
        })
    }
}

fn parse_peers(raw: String) -> Result<HashMap<u64, String>> {
    let mut peers = HashMap::new();
    for chunk in raw.split(',').filter(|it| !it.trim().is_empty()) {
        let mut iter = chunk.splitn(2, '=');
        let id_raw = iter
            .next()
            .ok_or_else(|| anyhow!("invalid RAFT_PEERS entry: {chunk}"))?;
        let addr = iter
            .next()
            .ok_or_else(|| anyhow!("invalid RAFT_PEERS entry: {chunk}"))?;
        let id = id_raw
            .trim()
            .parse::<u64>()
            .with_context(|| format!("invalid peer id in '{chunk}'"))?;
        peers.insert(id, addr.trim().to_string());
    }
    Ok(peers)
}
