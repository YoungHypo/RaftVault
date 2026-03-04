mod common;

use std::collections::HashMap;
use std::time::Duration;

use common::{
    RunningNode, addresses_with_base, assert_cluster_shape, collect_node_ids, create_data_dirs,
    shutdown_all_nodes, spawn_node_with_twopc, storage_path, submit_transfer,
    wait_for_leader_id, log_cluster_state,
};
use ::common::config::{NodeConfig, NodeRole};
use coordinator::twopc::TwoPhaseOptions;
use proto::raftvault::Decision;
use tokio::sync::oneshot;
use ::common::telemetry::init_tracing;

/// Helper function to configure a shard and start it.
async fn spawn_shard(node_id: u64, port: u16) -> (tokio::task::JoinHandle<anyhow::Result<()>>, oneshot::Sender<()>) {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_phase5_commit_on_all_yes() -> anyhow::Result<()> {
    init_tracing("raft_phase5_commit_yes");

    // 1. Start a Shard on port 51061.
    // By default, the shard sets balance of accounts 1-30 to 10 (configurable via env, but default is fine).
    let (shard_handle, shard_tx) = spawn_shard(100, 51061).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // 2. Start a 3-node Coordinator cluster that maps accounts to this shard.
    let addresses = addresses_with_base(53050);
    let data_dirs = create_data_dirs(&addresses)?;
    let mut coordinator_nodes: Vec<RunningNode> = Vec::new();

    let twopc_options = TwoPhaseOptions {
        account_to_shard: HashMap::from([
            (10, "127.0.0.1:51061".to_string()),
            (20, "127.0.0.1:51061".to_string()),
        ]),
        per_rpc_timeout: Duration::from_millis(300),
        max_prepare_retries: 1,
        prepare_lease_ms: 5000,
    };

    for (node_id, _) in &addresses {
        coordinator_nodes.push(
            spawn_node_with_twopc(
                *node_id,
                &addresses,
                storage_path(&data_dirs, *node_id)?,
                twopc_options.clone(),
            )
            .await?,
        );
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let leader_id = wait_for_leader_id(&collect_node_ids(&coordinator_nodes), Duration::from_secs(8)).await?;
    assert_cluster_shape(&collect_node_ids(&coordinator_nodes), leader_id, 1, "after_election").await?;
    tracing::info!(leader_id, "cluster elected leader");

    // 3. Submit a valid transfer (within balance limits of 10).
    // In Phase 5, the Leader locally runs 2PC Prepare, logs it, replicates it.
    // Followers run 2PC Prepare locally and vote YES.
    let first = coordinator::debug_submit_transfer(
        leader_id,
        proto::domain::TransferCommand {
            tx_id: "tx-phase5-commit".to_string(),
            from_account: 10,
            to_account: 20,
            amount: 1,
            client_id: 1,
            serial_number: 1,
        },
    ).await.map_err(|e| anyhow::anyhow!("submit failed: {}", e.message))?;

    tokio::time::sleep(Duration::from_millis(500)).await;

    // 4. Verify that the transaction advanced to Commit decision.
    let leader_addr = coordinator_nodes
        .iter()
        .find(|n| n.node_id == leader_id)
        .map(|n| addresses.iter().find(|(id, _)| *id == leader_id).unwrap().1.clone())
        .expect("leader addr");

    let mut client = proto::raftvault::client_api_client::ClientApiClient::connect(format!("http://{}", leader_addr))
        .await?;
    let response = client
        .query_datastore(proto::raftvault::QueryDatastoreRequest { node_id: leader_id })
        .await?
        .into_inner();

    let record = response.records.iter().find(|r| r.id.as_ref().unwrap().tx_id == "tx-phase5-commit");
    tracing::info!(?response.records, "datastore records on leader after transfer");
    assert!(record.is_some(), "transaction should be COMMITTED and visible in datastore");
    assert_eq!(record.unwrap().decision, Decision::Commit as i32, "transaction should be COMMITTED");

    // Teardown
    shutdown_all_nodes(&mut coordinator_nodes, Duration::from_secs(2)).await?;
    let _ = shard_tx.send(());
    shard_handle.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_phase5_abort_on_explicit_no() -> anyhow::Result<()> {
    init_tracing("raft_phase5_abort_no");

    // 1. Start a Shard on port 51062.
    let (shard_handle, shard_tx) = spawn_shard(101, 51062).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // 2. Start a 3-node Coordinator cluster.
    let addresses = vec![
        (4, "127.0.0.1:54051".to_string()),
        (5, "127.0.0.1:54052".to_string()),
        (6, "127.0.0.1:54053".to_string()),
    ];
    let data_dirs = create_data_dirs(&addresses)?;
    let mut coordinator_nodes: Vec<RunningNode> = Vec::new();

    let twopc_options = TwoPhaseOptions {
        account_to_shard: HashMap::from([
            (10, "127.0.0.1:51062".to_string()),
            (20, "127.0.0.1:51062".to_string()),
        ]),
        per_rpc_timeout: Duration::from_millis(300),
        max_prepare_retries: 1,
        prepare_lease_ms: 5000,
    };

    for (node_id, _) in &addresses {
        coordinator_nodes.push(
            spawn_node_with_twopc(
                *node_id,
                &addresses,
                storage_path(&data_dirs, *node_id)?,
                twopc_options.clone(),
            )
            .await?,
        );
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let leader_id = wait_for_leader_id(&collect_node_ids(&coordinator_nodes), Duration::from_secs(8)).await?;
    tracing::info!(leader_id, "cluster elected leader");

    // 3. Submit an INVALID transfer (amount = 9999, which exceeds balance 10).
    // The shard will immediately reply NO during Prepare.
    let res = coordinator::debug_submit_transfer(
        leader_id,
        proto::domain::TransferCommand {
            tx_id: "tx-phase5-abort".to_string(),
            from_account: 10,
            to_account: 20,
            amount: 9999, // Insufficient funds!
            client_id: 1,
            serial_number: 1,
        },
    )
    .await;

    // The transfer should be rejected straight away or aborted internally.
    // If the local leader's 2PC Prepare rejects it immediately, it will return an error on submit!
    tracing::info!(?res, "transfer result");
    assert!(res.is_err(), "transfer should be immediately rejected or aborted due to NO vote from shard");

    // Teardown
    shutdown_all_nodes(&mut coordinator_nodes, Duration::from_secs(2)).await?;
    let _ = shard_tx.send(());
    shard_handle.abort();
    Ok(())
}
