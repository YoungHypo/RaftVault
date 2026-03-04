mod common;

use std::time::Duration;

use ::common::telemetry::init_tracing;
use common::{
    RunningNode, addresses_with_base, collect_node_ids, create_data_dirs, log_cluster_state, shutdown_all_nodes,
    shutdown_node, spawn_node, storage_path, submit_transfer, wait_for_leader_id,
};
use proto::raftvault::ErrorCode;

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn old_leader_steps_down_on_higher_term() -> anyhow::Result<()> {
    init_tracing("raft_phase2_old_leader_steps_down_on_higher_term");
    let addresses = addresses_with_base(52250);
    let data_dirs = create_data_dirs(&addresses)?;
    let mut nodes: Vec<RunningNode> = Vec::new();

    for (node_id, _) in &addresses {
        nodes.push(spawn_node(*node_id, &addresses, storage_path(&data_dirs, *node_id)?).await?);
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let old_leader = wait_for_leader_id(&collect_node_ids(&nodes), Duration::from_secs(8)).await?;
    tracing::info!(old_leader, "old leader elected");
    log_cluster_state("old_leader_elected", &collect_node_ids(&nodes)).await?;
    shutdown_node(&mut nodes, old_leader, Duration::from_millis(600)).await?;

    tokio::time::sleep(Duration::from_millis(2200)).await;
    let new_leader = wait_for_leader_id(&collect_node_ids(&nodes), Duration::from_secs(8)).await?;
    assert_ne!(old_leader, new_leader, "new leader should be different after step down");
    tracing::info!(new_leader, "new leader elected");
    log_cluster_state("new_leader_elected", &collect_node_ids(&nodes)).await?;

    nodes.push(spawn_node(old_leader, &addresses, storage_path(&data_dirs, old_leader)?).await?);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    log_cluster_state("old_leader_restarted", &collect_node_ids(&nodes)).await?;

    let old_state = coordinator::debug_state(old_leader)
        .await
        .ok_or_else(|| anyhow::anyhow!("old leader state missing after restart"))?;
    assert_eq!(old_state.role, "Follower", "old leader should step down to follower");
    assert!(
        old_state.current_term >= 2,
        "old leader term should advance after seeing higher term leader"
    );

    let err = submit_transfer(old_leader, "tx-phase2-stepdown", 1)
        .await
        .expect_err("old leader should reject client write after step down");
    let message = err.to_string();
    assert!(
        message.contains(&(ErrorCode::NotLeader as i32).to_string()) || message.contains("not leader"),
        "expected NotLeader style rejection, got: {message}"
    );

    shutdown_all_nodes(&mut nodes, Duration::from_secs(2)).await?;
    drop(data_dirs);
    Ok(())
}
