use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use ::common::config::{NodeConfig, NodeRole};
use coordinator::CoordinatorOptions;
use proto::domain::TransferCommand;
use proto::raftvault::client_api_client::ClientApiClient;
use proto::raftvault::{QueryDatastoreRequest, TxIdentity};
use tempfile::TempDir;
use tokio::sync::oneshot;

pub struct RunningNode {
    pub node_id: u64,
    pub shutdown: Option<oneshot::Sender<()>>,
    pub join: tokio::task::JoinHandle<anyhow::Result<()>>,
}

pub fn addresses_with_base(base_port: u16) -> Vec<(u64, String)> {
    vec![
        (1_u64, format!("127.0.0.1:{}", base_port + 1)),
        (2_u64, format!("127.0.0.1:{}", base_port + 2)),
        (3_u64, format!("127.0.0.1:{}", base_port + 3)),
    ]
}

pub fn create_data_dirs(addresses: &[(u64, String)]) -> Result<HashMap<u64, TempDir>> {
    let mut map = HashMap::new();
    for (node_id, _) in addresses {
        map.insert(*node_id, tempfile::tempdir()?);
    }
    Ok(map)
}

pub fn storage_path(data_dirs: &HashMap<u64, TempDir>, node_id: u64) -> Result<PathBuf> {
    let path = data_dirs
        .get(&node_id)
        .ok_or_else(|| anyhow::anyhow!("missing tempdir for node {node_id}"))?
        .path()
        .join("raft_state.json");
    Ok(path)
}

pub async fn spawn_node(
    node_id: u64,
    addresses: &[(u64, String)],
    storage_path: PathBuf,
) -> Result<RunningNode> {
    spawn_node_with_twopc(node_id, addresses, storage_path, coordinator::twopc::TwoPhaseOptions::default()).await
}

pub async fn spawn_node_with_twopc(
    node_id: u64,
    addresses: &[(u64, String)],
    storage_path: PathBuf,
    twopc_options: coordinator::twopc::TwoPhaseOptions,
) -> Result<RunningNode> {
    let addr = addresses
        .iter()
        .find(|(id, _)| *id == node_id)
        .map(|(_, addr)| addr.clone())
        .ok_or_else(|| anyhow::anyhow!("addr for node {node_id} not found"))?;
    let peers = peer_map(node_id, addresses);
    let config = NodeConfig {
        node_id,
        dc_id: node_id,
        host: "127.0.0.1".to_string(),
        port: addr
            .rsplit(':')
            .next()
            .ok_or_else(|| anyhow::anyhow!("invalid addr"))?
            .parse::<u16>()?,
        role: NodeRole::Coordinator,
        election_timeout_ms: 900 + ((node_id % 10) * 200),
        heartbeat_interval_ms: 150,
    };
    let options = CoordinatorOptions {
        config,
        peers,
        storage_path,
        twopc_options,
    };
    let (tx, rx) = oneshot::channel::<()>();
    let join = tokio::spawn(async move {
        coordinator::run_with_options_and_shutdown(options, async move {
            let _ = rx.await;
        })
        .await
    });
    Ok(RunningNode {
        node_id,
        shutdown: Some(tx),
        join,
    })
}

/// Helper function to configure a shard and start it.
pub async fn spawn_shard(node_id: u64, port: u16) -> (tokio::task::JoinHandle<anyhow::Result<()>>, oneshot::Sender<()>) {
    let shard_cfg = NodeConfig {
        node_id,
        dc_id: 1,
        host: "127.0.0.1".to_string(),
        port,
        role: NodeRole::Shard,
        election_timeout_ms: 300,
        heartbeat_interval_ms: 100,
    };
    let (shard_tx, shard_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        shard::run_with_shutdown(shard_cfg, async {
            let _ = shard_rx.await;
        })
        .await
    });
    (handle, shard_tx)
}

pub fn collect_node_ids(nodes: &[RunningNode]) -> Vec<u64> {
    nodes.iter().map(|n| n.node_id).collect()
}

pub async fn shutdown_node(nodes: &mut Vec<RunningNode>, node_id: u64, timeout: Duration) -> Result<()> {
    let pos = nodes
        .iter()
        .position(|n| n.node_id == node_id)
        .ok_or_else(|| anyhow::anyhow!("node {node_id} not found"))?;
    let mut node = nodes.remove(pos);
    if let Some(tx) = node.shutdown.take() {
        let _ = tx.send(());
    }
    match tokio::time::timeout(timeout, node.join).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(e))) => return Err(anyhow::anyhow!("node shutdown failed: {e}")),
        Ok(Err(e)) => return Err(anyhow::anyhow!("node join failed: {e}")),
        Err(_) => {}
    }
    Ok(())
}

pub async fn shutdown_all_nodes(nodes: &mut Vec<RunningNode>, timeout: Duration) -> Result<()> {
    for node in nodes.iter_mut() {
        if let Some(tx) = node.shutdown.take() {
            let _ = tx.send(());
        }
    }
    while let Some(node) = nodes.pop() {
        match tokio::time::timeout(timeout, node.join).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(e))) => return Err(anyhow::anyhow!("node shutdown failed: {e}")),
            Ok(Err(e)) => return Err(anyhow::anyhow!("node join failed: {e}")),
            Err(_) => {}
        }
    }
    Ok(())
}

pub async fn wait_for_leader_id(node_ids: &[u64], timeout: Duration) -> Result<u64> {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        for node_id in node_ids {
            if let Some(state) = coordinator::debug_state(*node_id).await {
                if state.role == "Leader" {
                    return Ok(*node_id);
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    Err(anyhow::anyhow!("failed to find leader in time"))
}

pub async fn wait_for_majority_commit_index(
    node_ids: &[u64],
    index: u64,
    timeout: Duration,
) -> Result<()> {
    let majority = node_ids.len() / 2 + 1;
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        let mut committed = 0usize;
        for node_id in node_ids {
            if let Some(state) = coordinator::debug_state(*node_id).await {
                if state.commit_index >= index {
                    committed += 1;
                }
            }
        }
        if committed >= majority {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    Err(anyhow::anyhow!(
        "log index {index} not committed on majority in time"
    ))
}

pub async fn assert_cluster_shape(
    node_ids: &[u64],
    expected_leader: u64,
    expected_term: u64,
    phase: &str,
) -> Result<()> {
    let mut states = Vec::with_capacity(node_ids.len());
    for node_id in node_ids {
        let state = coordinator::debug_state(*node_id)
            .await
            .ok_or_else(|| anyhow::anyhow!("debug state missing for node {node_id}"))?;
        states.push(state);
    }
    assert_eq!(
        states.len(),
        node_ids.len(),
        "node count mismatch at phase={phase}"
    );
    let leaders = states.iter().filter(|s| s.role == "Leader").count();
    assert_eq!(leaders, 1, "expected exactly one leader at phase={phase}");
    let leader = states
        .iter()
        .find(|s| s.node_id == expected_leader)
        .ok_or_else(|| anyhow::anyhow!("expected leader node {expected_leader} missing at phase={phase}"))?;
    assert_eq!(
        leader.role, "Leader",
        "expected node {expected_leader} to be Leader at phase={phase}"
    );
    for state in &states {
        assert_eq!(
            state.current_term, expected_term,
            "expected term={expected_term} at phase={phase}, node={}",
            state.node_id
        );
    }
    Ok(())
}

pub async fn log_cluster_state(label: &str, node_ids: &[u64]) -> Result<()> {
    for node_id in node_ids {
        let state = coordinator::debug_state(*node_id)
            .await
            .ok_or_else(|| anyhow::anyhow!("debug state missing for node {node_id}"))?;
        tracing::info!(
            phase = label,
            node_id = state.node_id,
            role = %state.role,
            current_term = state.current_term,
            commit_index = state.commit_index,
            last_applied = state.last_applied,
            log_len = state.log_len,
            leader_id = ?state.leader_id,
            "cluster state snapshot"
        );
    }
    Ok(())
}

pub async fn submit_transfer(node_id: u64, tx_id: &str, serial: u64) -> Result<TxIdentity> {
    coordinator::debug_submit_transfer(
        node_id,
        TransferCommand {
            tx_id: tx_id.to_string(),
            from_account: 100,
            to_account: 1500,
            amount: 1,
            client_id: 9,
            serial_number: serial,
        },
    )
    .await
    .map_err(|e| anyhow::anyhow!("submit failed: {}", e.message))
}

pub async fn tx_visible_on_node(addr: &str, node_id: u64, tx_id: &str) -> Result<bool> {
    let mut client = ClientApiClient::connect(format!("http://{addr}")).await?;
    let response = client
        .query_datastore(QueryDatastoreRequest { node_id })
        .await?
        .into_inner();
    Ok(response.records.iter().any(|record| {
        record
            .id
            .as_ref()
            .map(|id| id.tx_id == tx_id)
            .unwrap_or(false)
    }))
}

fn peer_map(node_id: u64, all: &[(u64, String)]) -> HashMap<u64, String> {
    all.iter()
        .filter(|(id, _)| *id != node_id)
        .map(|(id, addr)| (*id, addr.clone()))
        .collect()
}
