use std::collections::HashMap;
use std::time::Duration;

use coordinator::twopc::TwoPhaseOptions;
use proto::domain::TransferCommand;
mod common;
use common::{
    create_data_dirs, shutdown_all_nodes, shutdown_node,
    spawn_node_with_twopc, spawn_shard, storage_path, wait_for_leader_id, RunningNode,
};

// Architecture configuration:
// 3 Coordinators (Raft cluster representing 3 Data Centers)
// Each Coordinator maps to 3 local shards (handling accounts 1-10, 11-20, 21-30)

struct TestCluster {
    pub coordinators: Vec<RunningNode>,
    pub sh_channels: Vec<tokio::sync::oneshot::Sender<()>>,
    pub data_dirs: HashMap<u64, tempfile::TempDir>,
    pub addresses: Vec<(u64, String)>,
}

impl TestCluster {
    async fn shutdown(&mut self) -> anyhow::Result<()> {
        shutdown_all_nodes(&mut self.coordinators, Duration::from_secs(3)).await?;
        for tx in self.sh_channels.drain(..) {
            let _ = tx.send(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        Ok(())
    }
}

async fn setup_full_cluster(cluster_id: u64, base_port: u16) -> anyhow::Result<TestCluster> {
    let mut sh_channels = Vec::new();
    
    // Cleanup old WAL files
    for sid in 11..=33 {
        let full_sid = cluster_id * 1000 + sid;
        let _ = std::fs::remove_file(format!("./data/wal_{}.log", full_sid));
    }

    // DC1 Shards
    let s11 = spawn_shard(cluster_id * 1000 + 11, base_port + 11).await;
    let s12 = spawn_shard(cluster_id * 1000 + 12, base_port + 12).await;
    let s13 = spawn_shard(cluster_id * 1000 + 13, base_port + 13).await;
    sh_channels.push(s11.1); sh_channels.push(s12.1); sh_channels.push(s13.1);

    // DC2 Shards
    let s21 = spawn_shard(cluster_id * 1000 + 21, base_port + 21).await;
    let s22 = spawn_shard(cluster_id * 1000 + 22, base_port + 22).await;
    let s23 = spawn_shard(cluster_id * 1000 + 23, base_port + 23).await;
    sh_channels.push(s21.1); sh_channels.push(s22.1); sh_channels.push(s23.1);

    // DC3 Shards
    let s31 = spawn_shard(cluster_id * 1000 + 31, base_port + 31).await;
    let s32 = spawn_shard(cluster_id * 1000 + 32, base_port + 32).await;
    let s33 = spawn_shard(cluster_id * 1000 + 33, base_port + 33).await;
    sh_channels.push(s31.1); sh_channels.push(s32.1); sh_channels.push(s33.1);

    // Let shards initialize
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let c1 = cluster_id * 1000 + 401;
    let c2 = cluster_id * 1000 + 402;
    let c3 = cluster_id * 1000 + 403;

    // Coordinators (Raft cross-DC)
    let addresses = vec![
        (c1, format!("127.0.0.1:{}", base_port + 1)), // DC1
        (c2, format!("127.0.0.1:{}", base_port + 2)), // DC2
        (c3, format!("127.0.0.1:{}", base_port + 3)), // DC3
    ];
    let data_dirs = create_data_dirs(&addresses)?;

    let mut map1 = HashMap::new();
    let mut map2 = HashMap::new();
    let mut map3 = HashMap::new();

    for i in 1..=10 {
        map1.insert(i, format!("127.0.0.1:{}", base_port + 11));
        map2.insert(i, format!("127.0.0.1:{}", base_port + 21));
        map3.insert(i, format!("127.0.0.1:{}", base_port + 31));
    }
    for i in 11..=20 {
        map1.insert(i, format!("127.0.0.1:{}", base_port + 12));
        map2.insert(i, format!("127.0.0.1:{}", base_port + 22));
        map3.insert(i, format!("127.0.0.1:{}", base_port + 32));
    }
    for i in 21..=30 {
        map1.insert(i, format!("127.0.0.1:{}", base_port + 13));
        map2.insert(i, format!("127.0.0.1:{}", base_port + 23));
        map3.insert(i, format!("127.0.0.1:{}", base_port + 33));
    }

    let default_opts = TwoPhaseOptions {
        account_to_shard: HashMap::new(),
        per_rpc_timeout: Duration::from_millis(300),
        max_prepare_retries: 2,
        prepare_lease_ms: 10000,
    };
    let coords = vec![
        spawn_node_with_twopc(c1, &addresses, storage_path(&data_dirs, c1)?, TwoPhaseOptions { account_to_shard: map1, ..default_opts.clone() }).await?,
        spawn_node_with_twopc(c2, &addresses, storage_path(&data_dirs, c2)?, TwoPhaseOptions { account_to_shard: map2, ..default_opts.clone() }).await?,
        spawn_node_with_twopc(c3, &addresses, storage_path(&data_dirs, c3)?, TwoPhaseOptions { account_to_shard: map3, ..default_opts }).await?,
    ];

    Ok(TestCluster {
        coordinators: coords,
        sh_channels,
        data_dirs,
        addresses,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_1_basic_intra_shard_success() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_1");
    let mut cluster = setup_full_cluster(1, 56100).await?;

    let leader = wait_for_leader_id(&[1401, 1402, 1403], Duration::from_secs(8)).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let id = coordinator::debug_submit_transfer(
        leader,
        TransferCommand {
            tx_id: "tx1".to_string(),
            from_account: 5,
            to_account: 7,
            amount: 3,
            client_id: 1,
            serial_number: 1,
        },
    ).await.map_err(|e| anyhow::anyhow!("submit failed: {}", e.message))?;

    assert_eq!(id.tx_id, "tx1");

    // Wait for Raft replication and 2PC Decide broadcast
    tokio::time::sleep(Duration::from_millis(1500)).await;

    // Determine which shard corresponds to the leader's DC for Account 5 and 7 (Shard 1).
    let leader_idx = match leader % 1000 {
        401 => 1, // DC1
        402 => 2, // DC2
        403 => 3, // DC3
        _ => panic!("Unknown leader"),
    };
    let leader_shard_1_id = 1000 + leader_idx * 10 + 1;

    let balance_5 = shard::debug_balance(leader_shard_1_id, 5).await;
    let balance_7 = shard::debug_balance(leader_shard_1_id, 7).await;

    assert_eq!(balance_5, Some(7), "Account 5 should decrease to 7");
    assert_eq!(balance_7, Some(13), "Account 7 should increase to 13");

    cluster.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_2_basic_cross_shard_success() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_2");
    let mut cluster = setup_full_cluster(2, 56200).await?;

    let leader = wait_for_leader_id(&[2401, 2402, 2403], Duration::from_secs(8)).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let id = coordinator::debug_submit_transfer(
        leader,
        TransferCommand {
            tx_id: "tx2".to_string(),
            from_account: 5,
            to_account: 15,
            amount: 2,
            client_id: 1,
            serial_number: 2,
        },
    ).await.map_err(|e| anyhow::anyhow!("submit failed: {}", e.message))?;

    assert_eq!(id.tx_id, "tx2");

    tokio::time::sleep(Duration::from_millis(500)).await;
    cluster.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_3_basic_cross_shard_failure() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_3");
    let mut cluster = setup_full_cluster(3, 56300).await?;

    let leader = wait_for_leader_id(&[3401, 3402, 3403], Duration::from_secs(8)).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let res = coordinator::debug_submit_transfer(
        leader,
        TransferCommand {
            tx_id: "tx3".to_string(),
            from_account: 5,
            to_account: 15,
            amount: 15, // > initial 10
            client_id: 1,
            serial_number: 3,
        },
    ).await;

    assert!(res.is_err(), "Should abort due to insufficient funds");

    tokio::time::sleep(Duration::from_millis(500)).await;
    cluster.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_4_concurrent_intra_shard() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_4");
    let mut cluster = setup_full_cluster(4, 56400).await?;

    let leader = wait_for_leader_id(&[4401, 4402, 4403], Duration::from_secs(8)).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let f1 = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx4_1".to_string(), from_account: 5, to_account: 7, amount: 4, client_id: 2, serial_number: 1 },
    );
    let f2 = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx4_2".to_string(), from_account: 12, to_account: 14, amount: 2, client_id: 2, serial_number: 2 },
    );

    let (res1, res2) = tokio::join!(f1, f2);
    assert!(res1.is_ok());
    assert!(res2.is_ok());

    tokio::time::sleep(Duration::from_millis(500)).await;
    cluster.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_5_concurrent_intra_shard_failure() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_5");
    let mut cluster = setup_full_cluster(5, 56500).await?;
    let leader = wait_for_leader_id(&[5401, 5402, 5403], Duration::from_secs(8)).await?;
    
    // (5, 7, 12) -> should fail (insufficient funds)
    let f1 = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx5_1".to_string(), from_account: 5, to_account: 7, amount: 12, client_id: 3, serial_number: 1 },
    );
    // (12, 14, 2) -> should succeed
    let f2 = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx5_2".to_string(), from_account: 12, to_account: 14, amount: 2, client_id: 3, serial_number: 2 },
    );

    let (res1, res2) = tokio::join!(f1, f2);
    assert!(res1.is_err(), "First should abort");
    assert!(res2.is_ok(), "Second should commit");

    cluster.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_6_concurrent_cross_shard_success() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_6");
    let mut cluster = setup_full_cluster(6, 56600).await?;
    let leader = wait_for_leader_id(&[6401, 6402, 6403], Duration::from_secs(8)).await?;
    
    let f1 = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx6_1".to_string(), from_account: 5, to_account: 15, amount: 1, client_id: 4, serial_number: 1 },
    );
    let f2 = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx6_2".to_string(), from_account: 7, to_account: 18, amount: 4, client_id: 4, serial_number: 2 },
    );

    let (res1, res2) = tokio::join!(f1, f2);
    assert!(res1.is_ok());
    assert!(res2.is_ok());

    cluster.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_7_concurrent_cross_shard_failure() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_7");
    let mut cluster = setup_full_cluster(7, 56700).await?;
    let leader = wait_for_leader_id(&[7401, 7402, 7403], Duration::from_secs(8)).await?;
    
    // (5, 15, 1) -> success
    let f1 = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx7_1".to_string(), from_account: 5, to_account: 15, amount: 1, client_id: 5, serial_number: 1 },
    );
    // (7, 18, 11) -> fail
    let f2 = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx7_2".to_string(), from_account: 7, to_account: 18, amount: 11, client_id: 5, serial_number: 2 },
    );

    let (res1, res2) = tokio::join!(f1, f2);
    assert!(res1.is_ok());
    assert!(res2.is_err());

    cluster.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_8_crash_one_shard_in_dc() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_8");
    let mut cluster = setup_full_cluster(8, 56800).await?;
    let leader = wait_for_leader_id(&[8401, 8402, 8403], Duration::from_secs(8)).await?;
    
    // Crash 1 out of 3 shards in DC1 - let's crash Shard 3 (accounts 21-30)
    // Actually we just drop its channel to abort it.
    // sh_channels layout: [s11, s12, s13, s21, s22, s23, s31, s32, s33]
    // s13 is index 2
    let s13_tx = cluster.sh_channels.remove(2);
    let _ = s13_tx.send(()); 
    // Wait for it to die
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Send transaction (7, 5, 1) which involves Shard 1 (accounts 1-10)
    // It should proceed as majority of DCs (actually all involved components) are available
    let res = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx8".to_string(), from_account: 7, to_account: 5, amount: 1, client_id: 6, serial_number: 1 },
    ).await;

    assert!(res.is_ok(), "Transaction should proceed");

    cluster.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_9_raft_failure_loses_majority() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_9");
    let mut cluster = setup_full_cluster(9, 56900).await?;
    let leader = wait_for_leader_id(&[9401, 9402, 9403], Duration::from_secs(8)).await?;
    
    // Raft failure: lose majority (2+ nodes down). We crash 2 coordinators.
    // Find followers to kill.
    let mut followers = vec![];
    for nid in &[9401, 9402, 9403] {
        if *nid != leader { followers.push(*nid); }
    }
    shutdown_node(&mut cluster.coordinators, followers[0], Duration::from_secs(2)).await?;
    shutdown_node(&mut cluster.coordinators, followers[1], Duration::from_secs(2)).await?;
    
    let initial_state = coordinator::debug_state(leader).await.unwrap();
    let initial_commit_index = initial_state.commit_index;

    // Now send transaction. Since leader can't get majority 2/3 for Raft, it will timeout/abort
    // Note: The submit_transfer API might return Ok(TxIdentity) because the local prepare succeeds
    // before the Raft broadcast. But it will never commit.
    let _res = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx9".to_string(), from_account: 7, to_account: 5, amount: 1, client_id: 7, serial_number: 1 },
    ).await;

    // Wait for a while to allow Raft to attempt replication 
    tokio::time::sleep(Duration::from_millis(1500)).await;

    // Check that it didn't commit
    let state = coordinator::debug_state(leader).await.unwrap();
    assert_eq!(state.commit_index, initial_commit_index, "Transaction should not commit due to loss of Raft consensus");

    cluster.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_10_partition_leader_election() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_10");
    let mut cluster = setup_full_cluster(10, 57000).await?;
    let leader = wait_for_leader_id(&[10401, 10402, 10403], Duration::from_secs(8)).await?;
    
    // Partition the leader: crash the current leader
    shutdown_node(&mut cluster.coordinators, leader, Duration::from_secs(2)).await?;
    
    // Wait for new leader election
    let mut remaining = vec![10401, 10402, 10403];
    remaining.retain(|&x| x != leader);
    let new_leader = wait_for_leader_id(&remaining, Duration::from_secs(8)).await?;
    
    // Transaction continues with new leader
    let res = coordinator::debug_submit_transfer(
        new_leader,
        TransferCommand { tx_id: "tx10".to_string(), from_account: 7, to_account: 5, amount: 1, client_id: 8, serial_number: 1 },
    ).await;

    assert!(res.is_ok(), "Transaction should succeed after new leader elected");

    cluster.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_11_twopc_participant_down() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_11");
    let mut cluster = setup_full_cluster(11, 57100).await?;
    let leader = wait_for_leader_id(&[11401, 11402, 11403], Duration::from_secs(8)).await?;
    
    let leader_idx = match leader % 1000 {
        401 => 0,
        402 => 1,
        403 => 2,
        _ => panic!("Unknown leader"),
    };
    // Shards for each DC are offset by 3.
    // Index of Shard 3 for the given leader: leader_idx * 3 + 2.
    let shard_ch_idx = leader_idx * 3 + 2;
    let stx = cluster.sh_channels.remove(shard_ch_idx);
    let _ = stx.send(()); 
    tokio::time::sleep(Duration::from_millis(500)).await;

    // The Coordinator sending 2PC Prepare to its Shard 3 will fail 
    // so it returns Err immediately.
    let res = coordinator::debug_submit_transfer(
        leader,
        TransferCommand { tx_id: "tx11".to_string(), from_account: 5, to_account: 25, amount: 2, client_id: 9, serial_number: 1 },
    ).await;

    assert!(res.is_err(), "Transaction should abort as the Data Center holding destination shard is unavailable");

    cluster.shutdown().await;
    Ok(())
}

/// testcase_12: Idempotency (deduplication) test.
///
/// Submits the same (client_id, serial_number) twice with different tx_id values.
/// Only the first should be executed; the balance change should happen exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn testcase_12_idempotency() -> anyhow::Result<()> {
    ::common::telemetry::init_tracing("testcase_12");
    let mut cluster = setup_full_cluster(12, 57200).await?;
    let leader = wait_for_leader_id(&[12401, 12402, 12403], Duration::from_secs(8)).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let leader_idx = match leader % 1000 {
        401 => 1,
        402 => 2,
        403 => 3,
        _ => panic!("Unknown leader"),
    };
    let leader_shard_1_id = 12000 + leader_idx * 10 + 1;

    // First submit: (client_id=10, serial_number=1) — should succeed
    let r1 = coordinator::debug_submit_transfer(
        leader,
        TransferCommand {
            tx_id: "tx12a".to_string(),
            from_account: 5,
            to_account: 7,
            amount: 2,
            client_id: 10,
            serial_number: 1,
        },
    ).await;
    assert!(r1.is_ok(), "First submission should succeed: {:?}", r1.err());

    // Wait for execution
    tokio::time::sleep(Duration::from_millis(1500)).await;

    // Second submit: same (client_id=10, serial_number=1) but different tx_id — should be deduped
    let r2 = coordinator::debug_submit_transfer(
        leader,
        TransferCommand {
            tx_id: "tx12b_dup".to_string(),
            from_account: 5,
            to_account: 7,
            amount: 2,
            client_id: 10,
            serial_number: 1,
        },
    ).await;
    // The dedup store returns the original TxIdentity — this is still Ok, not an error
    assert!(r2.is_ok(), "Second submission (dup) should return Ok with cached tx identity");

    // Wait to ensure no second execution happens
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // Account 5 should only decrease by 2 (not 4), confirming dedup worked
    let balance_5 = shard::debug_balance(leader_shard_1_id, 5).await;
    let balance_7 = shard::debug_balance(leader_shard_1_id, 7).await;
    assert_eq!(balance_5, Some(8), "Account 5 should decrease exactly once (8 = 10 - 2), got: {:?}", balance_5);
    assert_eq!(balance_7, Some(12), "Account 7 should increase exactly once (12 = 10 + 2), got: {:?}", balance_7);

    cluster.shutdown().await;
    Ok(())
}

