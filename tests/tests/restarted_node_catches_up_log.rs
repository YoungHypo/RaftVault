mod common;

use std::time::Duration;

use ::common::telemetry::init_tracing;
use common::{
    RunningNode, addresses_with_base, collect_node_ids, create_data_dirs, log_cluster_state, shutdown_all_nodes,
    shutdown_node, spawn_node, storage_path, submit_transfer, tx_visible_on_node, wait_for_leader_id,
    wait_for_majority_commit_index,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn restarted_node_catches_up_log() -> anyhow::Result<()> {
    init_tracing("raft_phase2_restarted_node_catches_up_log");
    let addresses = addresses_with_base(52200);
    let data_dirs = create_data_dirs(&addresses)?;
    let mut nodes: Vec<RunningNode> = Vec::new();

    for (node_id, _) in &addresses {
        nodes.push(spawn_node(*node_id, &addresses, storage_path(&data_dirs, *node_id)?).await?);
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let leader_id = wait_for_leader_id(&collect_node_ids(&nodes), Duration::from_secs(8)).await?;
    tracing::info!(leader_id, "leader elected");
    let follower_to_restart = collect_node_ids(&nodes)
        .into_iter()
        .find(|id| *id != leader_id)
        .ok_or_else(|| anyhow::anyhow!("no follower available"))?;

    shutdown_node(&mut nodes, follower_to_restart, Duration::from_millis(600)).await?;

    let tx1 = submit_transfer(leader_id, "tx-phase2-restart-1", 1).await?;
    let tx2 = submit_transfer(leader_id, "tx-phase2-restart-2", 2).await?;
    wait_for_majority_commit_index(&collect_node_ids(&nodes), tx2.raft_index, Duration::from_secs(8)).await?;
    assert!(tx2.raft_index >= tx1.raft_index);

    tracing::info!(
        leader_id,
        raft_index = tx1.raft_index,
        raft_term = tx1.raft_term,
        tx_id = "tx-phase2-restart-1",
        "submitted transfer to leader"
    );
    tracing::info!(
        leader_id,
        raft_index = tx2.raft_index,
        raft_term = tx2.raft_term,
        tx_id = "tx-phase2-restart-2",
        "submitted transfer to leader"
    );

    log_cluster_state("after_submit_transfers", &collect_node_ids(&nodes)).await?;

    nodes.push(
        spawn_node(
            follower_to_restart,
            &addresses,
            storage_path(&data_dirs, follower_to_restart)?,
        )
        .await?,
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while tokio::time::Instant::now() < deadline {
        if let Some(state) = coordinator::debug_state(follower_to_restart).await {
            if state.commit_index >= tx2.raft_index {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let restarted = coordinator::debug_state(follower_to_restart)
        .await
        .ok_or_else(|| anyhow::anyhow!("restarted follower state missing"))?;
    assert!(
        restarted.commit_index >= tx2.raft_index,
        "restarted node should catch up committed log"
    );

    log_cluster_state("after_restarted_node_catches_up_log", &collect_node_ids(&nodes)).await?;

    let restart_addr = addresses
        .iter()
        .find(|(id, _)| *id == follower_to_restart)
        .map(|(_, addr)| addr.clone())
        .ok_or_else(|| anyhow::anyhow!("restart node addr not found"))?;
    assert!(tx_visible_on_node(&restart_addr, follower_to_restart, "tx-phase2-restart-2").await?);

    shutdown_all_nodes(&mut nodes, Duration::from_secs(2)).await?;
    drop(data_dirs);
    Ok(())
}
