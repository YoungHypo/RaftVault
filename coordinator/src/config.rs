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

        let mut twopc_options = crate::twopc::TwoPhaseOptions::default();
        if let Ok(mapping_str) = std::env::var("SHARD_MAPPING") {
            twopc_options.account_to_shard = parse_shard_mapping(mapping_str)?;
        }
        if let Ok(timeout_str) = std::env::var("CONSENSUS_TIMEOUT_MS") {
            twopc_options.consensus_timeout_ms = timeout_str
                .trim()
                .parse()
                .with_context(|| format!("invalid CONSENSUS_TIMEOUT_MS value: {timeout_str}"))?;
        }

        Ok(Self {
            config,
            peers,
            storage_path,
            twopc_options,
        })
    }
}

fn parse_shard_mapping(raw: String) -> Result<HashMap<u64, String>> {
    let mut map = HashMap::new();
    for chunk in raw.split(',').filter(|it| !it.trim().is_empty()) {
        let mut iter = chunk.splitn(2, '=');
        let range_raw = iter.next().ok_or_else(|| anyhow!("invalid mapping: {chunk}"))?;
        let addr = iter.next().ok_or_else(|| anyhow!("invalid mapping: {chunk}"))?;
        let mut range_iter = range_raw.split('-');
        let start_str = range_iter.next().ok_or_else(|| anyhow!("invalid range: {range_raw}"))?;
        let end_str = range_iter.next().unwrap_or(start_str);
        
        let start: u64 = start_str.trim().parse()?;
        let end: u64 = end_str.trim().parse()?;
        
        for i in start..=end {
            map.insert(i, addr.trim().to_string());
        }
    }
    Ok(map)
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
