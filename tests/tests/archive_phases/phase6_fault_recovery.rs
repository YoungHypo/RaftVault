mod common;

use std::collections::HashMap;
use std::time::Duration;

use common::{
    RunningNode, collect_node_ids, create_data_dirs,
    shutdown_all_nodes, spawn_node_with_twopc, storage_path,
    wait_for_leader_id, spawn_shard
};
use ::common::config::{NodeConfig, NodeRole};
use coordinator::twopc::TwoPhaseOptions;
use proto::domain::TransferCommand;
use tokio::sync::oneshot;
use ::common::telemetry::init_tracing;

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_phase6_idempotency_same_transfer() -> anyhow::Result<()> {
    init_tracing("phase6_idempotency");

    let shard_node_id = 399;
    let _ = std::fs::remove_file(format!("./data/wal_{}.log", shard_node_id));
    let (shard_handle, shard_tx) = spawn_shard(shard_node_id, 56061).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let addresses = vec![
        (301, format!("127.0.0.1:{}", 56051)),
        (302, format!("127.0.0.1:{}", 56052)),
        (303, format!("127.0.0.1:{}", 56053)),
    ];
    let data_dirs = create_data_dirs(&addresses)?;
    let mut coordinator_nodes: Vec<RunningNode> = Vec::new();

    let twopc_options = TwoPhaseOptions {
        account_to_shard: HashMap::from([
            (10, "127.0.0.1:56061".to_string()),
            (20, "127.0.0.1:56061".to_string()),
        ]),
        per_rpc_timeout: Duration::from_millis(300),
        max_prepare_retries: 2,
        prepare_lease_ms: 10000,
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
    
    tokio::time::sleep(Duration::from_millis(500)).await; 

    // 1st request
    let first = coordinator::debug_submit_transfer(
        leader_id,
        TransferCommand {
            tx_id: "tx-idem-1".to_string(),
            from_account: 10,
            to_account: 20,
            amount: 1,
            client_id: 999,
            serial_number: 1,
        },
    ).await.map_err(|e| anyhow::anyhow!("submit failed: {}", e.message))?;

    // 2nd request (duplicate)
    let second = coordinator::debug_submit_transfer(
        leader_id,
        TransferCommand {
            tx_id: "tx-idem-1-duplicate".to_string(), // different tx_id but same client+serial
            from_account: 10,
            to_account: 20,
            amount: 1,
            client_id: 999,
            serial_number: 1,
        },
    ).await.map_err(|e| anyhow::anyhow!("submit failed: {}", e.message))?;

    assert_eq!(first.tx_id, second.tx_id, "idempotency failed: should return first TxIdentity");
    assert_eq!(first.raft_index, second.raft_index);

    // Wait for the background Raft entries and logic to fully replicate before aggressively terminating the servers.
    tokio::time::sleep(Duration::from_millis(500)).await;

    shutdown_all_nodes(&mut coordinator_nodes, Duration::from_secs(2)).await?;
    let _ = shard_tx.send(());
    shard_handle.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_phase6_coordinator_crash_recovery() -> anyhow::Result<()> {
    init_tracing("phase6_coord_crash_recovery");

    let shard_node_id = 499;
    let _ = std::fs::remove_file(format!("./data/wal_{}.log", shard_node_id));
    let (shard_handle, shard_tx) = spawn_shard(shard_node_id, 57061).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let addresses = vec![
        (401, format!("127.0.0.1:{}", 57051)),
        (402, format!("127.0.0.1:{}", 57052)),
        (403, format!("127.0.0.1:{}", 57053)),
    ];
    let data_dirs = create_data_dirs(&addresses)?;
    
    let twopc_options = TwoPhaseOptions {
        account_to_shard: HashMap::from([
            (10, "127.0.0.1:57061".to_string()),
            (20, "127.0.0.1:57061".to_string()),
        ]),
        per_rpc_timeout: Duration::from_millis(300),
        max_prepare_retries: 2,
        prepare_lease_ms: 10000,
    };

    // Start Phase
    let mut coordinator_nodes: Vec<RunningNode> = Vec::new();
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
    
    tokio::time::sleep(Duration::from_millis(500)).await;

    let first = coordinator::debug_submit_transfer(
        leader_id,
        TransferCommand {
            tx_id: "tx-crash-1".to_string(),
            from_account: 10,
            to_account: 20,
            amount: 1,
            client_id: 888,
            serial_number: 2,
        },
    ).await.map_err(|e| anyhow::anyhow!("submit failed: {}", e.message))?;

    // Wait slightly to ensure disk sync
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Shutdown entirely
    shutdown_all_nodes(&mut coordinator_nodes, Duration::from_secs(2)).await?;
    
    // Restart Phase (reusing same data_dirs)
    let mut coordinator_nodes: Vec<RunningNode> = Vec::new();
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

    let new_leader_id = wait_for_leader_id(&collect_node_ids(&coordinator_nodes), Duration::from_secs(8)).await?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    
    // Resend duplicated request that was logged before crash
    let duplicate = coordinator::debug_submit_transfer(
        new_leader_id,
        TransferCommand {
            tx_id: "tx-crash-retry".to_string(),
            from_account: 10,
            to_account: 20,
            amount: 1,
            client_id: 888,
            serial_number: 2,
        },
    ).await.map_err(|e| anyhow::anyhow!("submit failed: {}", e.message))?;

    assert_eq!(first.tx_id, duplicate.tx_id, "crash recovery failed: did not restore dedup_store");
    assert_eq!(first.raft_index, duplicate.raft_index);

    tokio::time::sleep(Duration::from_millis(500)).await;

    shutdown_all_nodes(&mut coordinator_nodes, Duration::from_secs(2)).await?;
    let _ = shard_tx.send(());
    shard_handle.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_phase6_shard_crash_recovery() -> anyhow::Result<()> {
    init_tracing("phase6_shard_crash_recovery");

    // We will spawn a shard, send a transfer via a coordinator, wait for commit, crash shard, respawn, check DB.
    let shard_node_id = 599;
    let _ = std::fs::remove_file(format!("./data/wal_{}.log", shard_node_id));
    let (shard_handle, shard_tx) = spawn_shard(shard_node_id, 58061).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    let addresses = vec![
        (501, format!("127.0.0.1:{}", 58051)),
        (502, format!("127.0.0.1:{}", 58052)),
        (503, format!("127.0.0.1:{}", 58053)),
    ];
    let data_dirs = create_data_dirs(&addresses)?;
    let mut coordinator_nodes: Vec<RunningNode> = Vec::new();

    let twopc_options = TwoPhaseOptions {
        account_to_shard: HashMap::from([
            (10, "127.0.0.1:58061".to_string()),
            (20, "127.0.0.1:58061".to_string()),
        ]),
        per_rpc_timeout: Duration::from_millis(300),
        max_prepare_retries: 2,
        prepare_lease_ms: 10000,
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
    
    tokio::time::sleep(Duration::from_millis(500)).await;

    let _first = coordinator::debug_submit_transfer(
        leader_id,
        TransferCommand {
            tx_id: "tx-shard-crash-1".to_string(),
            from_account: 10,
            to_account: 20,
            amount: 5,
            client_id: 777,
            serial_number: 3,
        },
    ).await.map_err(|e| anyhow::anyhow!("submit failed: {}", e.message))?;

    tokio::time::sleep(Duration::from_millis(1000)).await; // wait for commit and apply

    // Crash the Shard
    let _ = shard_tx.send(());
    shard_handle.abort();

    // Respawn the Shard (it will read wal_599.log implicitly if it's in ./data, so let's hope it's intact!)
    // Assuming DATA_DIR=./data
    let (shard_handle_2, shard_tx_2) = spawn_shard(shard_node_id, 58061).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // Send another overlapping transfer that will test balances (account 10 should have 5 left)
    // Try sending amount=6, should fail with InsufficientFunds
    let second_res = coordinator::debug_submit_transfer(
        leader_id,
        TransferCommand {
            tx_id: "tx-shard-crash-2".to_string(),
            from_account: 10,
            to_account: 20,
            amount: 6,
            client_id: 777,
            serial_number: 4,
        },
    ).await;

    // It should be rejected if Shard correctly recovered balances!
    assert!(second_res.is_err(), "Shard should have rejected transfer because logic should reflect 5 < 6");

    tokio::time::sleep(Duration::from_millis(500)).await;

    shutdown_all_nodes(&mut coordinator_nodes, Duration::from_secs(2)).await?;
    let _ = shard_tx_2.send(());
    shard_handle_2.abort();
    
    Ok(())
}
