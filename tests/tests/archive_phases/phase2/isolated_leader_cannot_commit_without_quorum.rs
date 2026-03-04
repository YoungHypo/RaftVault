mod common;

use std::time::Duration;

use ::common::telemetry::init_tracing;
use common::{
    RunningNode, addresses_with_base, assert_cluster_shape, collect_node_ids, create_data_dirs, log_cluster_state, shutdown_all_nodes,
    shutdown_node, spawn_node, storage_path, submit_transfer, wait_for_leader_id,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn isolated_leader_cannot_commit_without_quorum() -> anyhow::Result<()> {
    init_tracing("raft_phase2_isolated_leader_cannot_commit_without_quorum");
    let addresses = addresses_with_base(52150);
    let data_dirs = create_data_dirs(&addresses)?;
    let mut nodes: Vec<RunningNode> = Vec::new();

    for (node_id, _) in &addresses {
        nodes.push(spawn_node(*node_id, &addresses, storage_path(&data_dirs, *node_id)?).await?);
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let leader_id = wait_for_leader_id(&collect_node_ids(&nodes), Duration::from_secs(8)).await?;
    assert_cluster_shape(&collect_node_ids(&nodes), leader_id, 1, "leader_elected").await?;
    tracing::info!(leader_id, "leader elected");
    log_cluster_state("leader_elected", &collect_node_ids(&nodes)).await?;

    let follower_ids = collect_node_ids(&nodes)
        .into_iter()
        .filter(|id| *id != leader_id)
        .collect::<Vec<_>>();
    shutdown_node(&mut nodes, follower_ids[0], Duration::from_millis(600)).await?;
    shutdown_node(&mut nodes, follower_ids[1], Duration::from_millis(600)).await?;

    let tx = submit_transfer(leader_id, "tx-phase2-noquorum", 1).await?;
    tracing::info!(
        leader_id,
        raft_index = tx.raft_index,
        raft_term = tx.raft_term,
        tx_id = "tx-phase2-noquorum",
        "submitted transfer to leader"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        let state = coordinator::debug_state(leader_id)
            .await
            .ok_or_else(|| anyhow::anyhow!("leader state missing"))?;
        assert!(
            state.commit_index < tx.raft_index,
            "isolated leader must not commit without quorum"
        );
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    shutdown_all_nodes(&mut nodes, Duration::from_secs(2)).await?;
    drop(data_dirs);
    Ok(())
}
