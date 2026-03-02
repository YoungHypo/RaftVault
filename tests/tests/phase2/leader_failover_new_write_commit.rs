mod common;

use std::time::Duration;

use ::common::telemetry::init_tracing;
use common::{
    RunningNode, addresses_with_base, assert_cluster_shape, collect_node_ids, create_data_dirs, log_cluster_state,
    shutdown_all_nodes, shutdown_node, spawn_node, storage_path, submit_transfer, wait_for_leader_id,
    wait_for_majority_commit_index,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn leader_failover_then_new_write_commit() -> anyhow::Result<()> {
    init_tracing("raft_phase2_failover_new_write");
    let addresses = addresses_with_base(52100);
    let data_dirs = create_data_dirs(&addresses)?;
    let mut nodes: Vec<RunningNode> = Vec::new();

    for (node_id, _) in &addresses {
        nodes.push(spawn_node(*node_id, &addresses, storage_path(&data_dirs, *node_id)?).await?);
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let leader_1 = wait_for_leader_id(&collect_node_ids(&nodes), Duration::from_secs(8)).await?;
    assert_cluster_shape(&collect_node_ids(&nodes), leader_1, 1, "leader_1_elected").await?;
    tracing::info!(leader_1, "leader 1 elected");
    log_cluster_state("leader_1_elected", &collect_node_ids(&nodes)).await?;

    let tx1 = submit_transfer(leader_1, "tx-phase2-1", 1).await?;
    tracing::info!(
        leader_1,
        raft_index = tx1.raft_index,
        raft_term = tx1.raft_term,
        tx_id = "tx-phase2-1",
        "submitted transfer to leader"
    );
    wait_for_majority_commit_index(&collect_node_ids(&nodes), tx1.raft_index, Duration::from_secs(8)).await?;
    tracing::info!(raft_index = tx1.raft_index, "transaction committed on majority");
    log_cluster_state("tx1_committed", &collect_node_ids(&nodes)).await?;

    shutdown_node(&mut nodes, leader_1, Duration::from_millis(600)).await?;
    tokio::time::sleep(Duration::from_millis(2200)).await;

    let leader_2 = wait_for_leader_id(&collect_node_ids(&nodes), Duration::from_secs(8)).await?;
    assert_ne!(leader_1, leader_2, "new leader should be different after failover");
    assert_cluster_shape(&collect_node_ids(&nodes), leader_2, 2, "leader_2_elected").await?;
    tracing::info!(leader_2, "leader 2 elected");
    log_cluster_state("leader_2_elected", &collect_node_ids(&nodes)).await?;

    let tx2 = submit_transfer(leader_2, "tx-phase2-2", 2).await?;
    tracing::info!(
        leader_2,
        raft_index = tx2.raft_index,
        raft_term = tx2.raft_term,
        tx_id = "tx-phase2-2",
        "submitted transfer to leader"
    );
    wait_for_majority_commit_index(&collect_node_ids(&nodes), tx2.raft_index, Duration::from_secs(8)).await?;
    tracing::info!(raft_index = tx2.raft_index, "transaction committed on majority");
    log_cluster_state("tx2_committed", &collect_node_ids(&nodes)).await?;

    shutdown_all_nodes(&mut nodes, Duration::from_secs(2)).await?;
    drop(data_dirs);
    Ok(())
}
