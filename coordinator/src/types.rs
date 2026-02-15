use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use anyhow::{Context, Result, anyhow};
use common::config::NodeConfig;
use proto::domain::TransferCommand;
use proto::raftvault::{
    AppendEntriesRequest, AppendEntriesResponse, RaftLogEntry, RequestVoteRequest,
    RequestVoteResponse, TxRecord,
};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PersistLogEntry {
    pub index: u64,
    pub term: u64,
    pub transfer: Option<PersistTransfer>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PersistTransfer {
    pub tx_id: String,
    pub from_account: u64,
    pub to_account: u64,
    pub amount: u64,
    pub client_id: u64,
    pub serial_number: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PersistState {
    pub current_term: u64,
    pub voted_for: Option<u64>,
    pub log: Vec<PersistLogEntry>,
    #[serde(default)]
    pub committed_at_unix_ms_by_index: HashMap<u64, u64>,
}

#[derive(Debug, Clone)]
pub(crate) struct ElectionState {
    pub term: u64,
    pub granted: HashSet<u64>,
}

#[derive(Debug)]
pub(crate) enum RaftCommand {
    RpcRequestVote {
        request: RequestVoteRequest,
        reply: oneshot::Sender<RequestVoteResponse>,
    },
    RpcAppendEntries {
        request: AppendEntriesRequest,
        reply: oneshot::Sender<AppendEntriesResponse>,
    },
    VoteResponse {
        peer_id: u64,
        term: u64,
        granted: bool,
    },
    AppendResponse {
        peer_id: u64,
        term: u64,
        success: bool,
        match_index: u64,
    },
    TickElection,
    TickHeartbeat,
    SubmitTransfer {
        transfer: TransferCommand,
        reply: oneshot::Sender<Result<proto::raftvault::TxIdentity, proto::raftvault::ErrorDetail>>,
    },
    QueryDatastore {
        reply: oneshot::Sender<Vec<TxRecord>>,
    },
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

#[derive(Debug, Clone)]
pub struct CoordinatorOptions {
    pub config: NodeConfig,
    pub peers: HashMap<u64, String>,
    pub storage_path: PathBuf,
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

impl From<PersistLogEntry> for RaftLogEntry {
    fn from(value: PersistLogEntry) -> Self {
        Self {
            index: value.index,
            term: value.term,
            transfer: value.transfer.map(|t| proto::raftvault::Transfer {
                tx_id: t.tx_id,
                from_account: t.from_account,
                to_account: t.to_account,
                amount: t.amount,
                client_id: t.client_id,
                serial_number: t.serial_number,
            }),
        }
    }
}

impl From<RaftLogEntry> for PersistLogEntry {
    fn from(value: RaftLogEntry) -> Self {
        Self {
            index: value.index,
            term: value.term,
            transfer: value.transfer.map(|t| PersistTransfer {
                tx_id: t.tx_id,
                from_account: t.from_account,
                to_account: t.to_account,
                amount: t.amount,
                client_id: t.client_id,
                serial_number: t.serial_number,
            }),
        }
    }
}
