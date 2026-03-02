mod common;

use std::time::Duration;

use ::common::telemetry::init_tracing;
use common::{
    RunningNode, addresses_with_base, assert_cluster_shape, collect_node_ids, create_data_dirs,
    log_cluster_state, shutdown_all_nodes, shutdown_node, spawn_node, storage_path, submit_transfer,
    wait_for_leader_id, wait_for_majority_commit_index,
};
use proto::raftvault::client_api_client::ClientApiClient;
use proto::raftvault::QueryDatastoreRequest;

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn leader_election_failover_and_replication() -> anyhow::Result<()> {
    init_tracing("raft_phase2_election_failover_replication");
    let addresses = addresses_with_base(52050);
    let data_dirs = create_data_dirs(&addresses)?;
    let mut nodes: Vec<RunningNode> = Vec::new();

    for (node_id, _) in &addresses {
        nodes.push(spawn_node(*node_id, &addresses, storage_path(&data_dirs, *node_id)?).await?);
    }

    tokio::time::sleep(Duration::from_millis(1500)).await;

    let leader_id = wait_for_leader_id(&collect_node_ids(&nodes), Duration::from_secs(8)).await?;
    assert_cluster_shape(&collect_node_ids(&nodes), leader_id, 1, "after_initial_election").await?;
    tracing::info!(leader_id, "initial leader elected");
    log_cluster_state("after_initial_election", &collect_node_ids(&nodes)).await?;

    let first = submit_transfer(leader_id, "tx-phase2-1", 1).await?;
    assert_cluster_shape(&collect_node_ids(&nodes), leader_id, 1, "after_submit_transfer").await?;
    tracing::info!(
        leader_id,
        raft_index = first.raft_index,
        raft_term = first.raft_term,
        tx_id = "tx-phase2-1",
        "submitted transfer to leader"
    );  
    log_cluster_state("after_submit_transfer", &collect_node_ids(&nodes)).await?;

    wait_for_majority_commit_index(&collect_node_ids(&nodes), first.raft_index, Duration::from_secs(8)).await?;
    assert_cluster_shape(&collect_node_ids(&nodes), leader_id, 1, "after_majority_commit").await?;
    tracing::info!(raft_index = first.raft_index, "transaction committed on majority");
    log_cluster_state("after_majority_commit", &collect_node_ids(&nodes)).await?;

    assert_committed_timestamp_stable(&addresses, leader_id, "tx-phase2-1").await?;

    shutdown_node(&mut nodes, leader_id, Duration::from_millis(600)).await?;
    tokio::time::sleep(Duration::from_millis(2200)).await;

    let new_leader = wait_for_leader_id(&collect_node_ids(&nodes), Duration::from_secs(8)).await?;
    assert_ne!(leader_id, new_leader);
    assert_cluster_shape(&collect_node_ids(&nodes), new_leader, 2, "after_new_leader_election").await?;
    tracing::info!(new_leader, "new leader elected");
    log_cluster_state("after_new_leader_election", &collect_node_ids(&nodes)).await?;

    shutdown_all_nodes(&mut nodes, Duration::from_secs(2)).await?;
    drop(data_dirs);
    Ok(())
}

async fn assert_committed_timestamp_stable(
    addresses: &[(u64, String)],
    node_id: u64,
    tx_id: &str,
) -> anyhow::Result<()> {
    let addr = addresses
        .iter()
        .find(|(id, _)| *id == node_id)
        .map(|(_, addr)| addr.clone())
        .ok_or_else(|| anyhow::anyhow!("node {node_id} address not found"))?;
    let mut client = ClientApiClient::connect(format!("http://{addr}")).await?;

    let first = client
        .query_datastore(QueryDatastoreRequest { node_id })
        .await?
        .into_inner();
    let t1 = first
        .records
        .iter()
        .find_map(|record| record.id.as_ref().filter(|id| id.tx_id == tx_id).map(|_| record.committed_at_unix_ms))
        .ok_or_else(|| anyhow::anyhow!("tx {tx_id} not found in first query"))?;

    tokio::time::sleep(Duration::from_millis(250)).await;

    let second = client
        .query_datastore(QueryDatastoreRequest { node_id })
        .await?
        .into_inner();
    let t2 = second
        .records
        .iter()
        .find_map(|record| record.id.as_ref().filter(|id| id.tx_id == tx_id).map(|_| record.committed_at_unix_ms))
        .ok_or_else(|| anyhow::anyhow!("tx {tx_id} not found in second query"))?;

    assert!(t1 > 0, "committed timestamp should be > 0");
    assert_eq!(t1, t2, "committed timestamp should be stable across queries");
    Ok(())
}
