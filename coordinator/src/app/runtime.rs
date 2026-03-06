use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result};
use common::config::NodeConfig;
use proto::raftvault::client_api_server::ClientApiServer;
use proto::raftvault::health_server::HealthServer;
use proto::raftvault::raft_rpc_server::RaftRpcServer;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::app::registry::{debug_state_map, remove_debug_state, remove_sender, sender_map};
use crate::config::CoordinatorOptions;
use crate::grpc::service::CoordinatorService;
use crate::raft::actor::RaftActor;
use crate::raft::storage::load_persist_state;
use crate::raft::types::RaftCommand;
use crate::models::state::DebugState;
use crate::twopc::{TwoPhaseCoordinator, GrpcShardTransport};
use std::sync::Arc;

/// Entry point to run coordinator with config loaded from environment variables.
/// Wraps run_with_options_and_shutdown for convenience.
pub async fn run_with_shutdown<F>(config: NodeConfig, shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    // Load configuration from environment variables (RAFT_PEERS, RAFT_DATA_DIR)
    let options = CoordinatorOptions::from_env(config)?;
    run_with_options_and_shutdown(options, shutdown).await
}

/// Main runtime function that orchestrates all coordinator components.
pub async fn run_with_options_and_shutdown<F>(
    options: CoordinatorOptions,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    // Step 1: Parse bind address from config (e.g., "127.0.0.1:51051")
    let addr: SocketAddr = options
        .config
        .addr()
        .parse()
        .with_context(|| format!("invalid coordinator bind address: {}", options.config.addr()))?;

    // Step 2: Load persisted Raft state from disk
    // This includes: current_term, voted_for, and log entries
    let persisted = load_persist_state(&options.storage_path).await?;

    // Step 3: Create mpsc channel for communication between gRPC service and RaftActor
    // - tx (Sender): used by gRPC service to send commands to RaftActor
    // - rx (Receiver): used by RaftActor to receive commands
    // Buffer size of 256 allows queuing multiple commands
    let (tx, rx) = mpsc::channel::<RaftCommand>(256);

    // Step 4: Register this node's sender in global sender_map
    // This allows external code to send commands to this node's RaftActor
    // Use scoped block to ensure lock is released immediately after insert
    {
        let map = sender_map().get_or_init(|| tokio::sync::Mutex::new(HashMap::new()));
        let mut guard: tokio::sync::MutexGuard<'_, HashMap<u64, mpsc::Sender<RaftCommand>>> = map.lock().await;
        guard.insert(options.config.node_id, tx.clone());
    }

    // Step 5: Register this node's debug state in global debug_state_map
    // This allows external code to query the node's current state (role, term, etc.)
    {
        let map = debug_state_map().get_or_init(|| tokio::sync::Mutex::new(HashMap::new()));
        let mut guard: tokio::sync::MutexGuard<'_, HashMap<u64, DebugState>> = map.lock().await;
        guard.insert(
            options.config.node_id,
            DebugState {
                node_id: options.config.node_id,
                role: "Follower".to_string(),
                current_term: persisted.current_term,
                commit_index: 0,
                last_applied: 0,
                log_len: persisted.log.len(),
                leader_id: None,
            },
        );
    }

    // Step 5.5: Create TwoPhaseCoordinator
    let twopc_options = options.twopc_options.clone();
    let transport = Arc::new(GrpcShardTransport::default());
    let coordinator = Arc::new(TwoPhaseCoordinator::new(twopc_options, transport));

    // Step 6: Create RaftActor with persisted state and channel endpoints
    // RaftActor runs the core Raft state machine (election, replication, etc.)
    let actor = RaftActor::new(
        options.config.clone(),
        options.peers.clone(),
        options.storage_path.clone(),
        tx.clone(),
        rx,
        persisted,
        coordinator.clone(),
    );
    // Spawn RaftActor as a background task - it will run independently
    let actor_task = tokio::spawn(async move { actor.run().await });

    // Step 7: Create cancellation token for managing background tasks
    // This allows graceful shutdown of election and heartbeat tasks
    let cancel = CancellationToken::new();

    // Step 8: Spawn election timeout task
    // Periodically sends TickElection to trigger leader election if needed
    // Interval of 25ms provides fine-grained election timeout checking
    let election_task = spawn_election_task(tx.clone(), cancel.clone(), Duration::from_millis(25));

    // Step 9: Spawn heartbeat task (only if this node becomes Leader)
    // Periodically sends TickHeartbeat to maintain leadership
    let heartbeat_task = spawn_heartbeat_task(
        tx.clone(),
        cancel.clone(),
        Duration::from_millis(options.config.heartbeat_interval_ms.max(20)),
    );
    let consensus_task = spawn_consensus_task(
        tx.clone(),
        cancel.clone(),
        Duration::from_millis(25),
    );

    // Step 10: Create CoordinatorService (gRPC service implementation)
    // This service handles Health, RaftRpc, and ClientApi requests
    let service = CoordinatorService {
        raft_tx: tx.clone(),
        config: options.config.clone(),
        twopc: coordinator.clone(),
    };

    // Step 11: Set up graceful shutdown mechanism
    // - shutdown_tx: signal to stop gRPC server
    // - shutdown_task: monitors external shutdown future and sends signal
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let shutdown_task = tokio::spawn(async move {
        shutdown.await;  // Wait for external shutdown signal (e.g., Ctrl+C)
        let _ = shutdown_tx.send(());
    });

    // Step 12: Log startup information
    tracing::info!(
        node_id = options.config.node_id,
        dc_id = options.config.dc_id,
        addr = %addr,
        peers = options.peers.len(),
        "starting coordinator raft service"
    );

    // Step 13: Start gRPC server and wait for shutdown
    // The server handles three services:
    //   - Health: health check endpoints
    //   - RaftRpc: inter-node communication (RequestVote, AppendEntries)
    //   - ClientApi: client-facing API (SubmitTransfer, QueryBalance, etc.)
    let result = tonic::transport::Server::builder()
        .add_service(HealthServer::new(service.clone()))
        .add_service(RaftRpcServer::new(service.clone()))
        .add_service(ClientApiServer::new(service))
        .serve_with_shutdown(addr, async {
            let _ = shutdown_rx.await;
        })
        .await
        .context("coordinator server stopped with error");

    // Step 14: Cleanup - shutdown all background tasks
    // Cancel election and heartbeat tasks first
    cancel.cancel();

    // Drop the sender to signal RaftActor that no more commands will be sent
    // This will cause the actor's receiver to return None
    drop(tx);

    // Wait for all background tasks to complete
    let _ = shutdown_task.await;
    let _ = election_task.await;
    let _ = heartbeat_task.await;
    let _ = consensus_task.await;

    // Step 15: Remove this node from global maps
    remove_sender(options.config.node_id).await;

    // Wait for RaftActor to finish
    let actor_result = actor_task.await.context("raft actor task join failed")?;

    // Remove debug state
    remove_debug_state(options.config.node_id).await;

    // Return final results
    actor_result?;
    result
}

/// Run coordinator with default shutdown (Ctrl+C signal).
pub async fn run(config: NodeConfig) -> Result<()> {
    run_with_shutdown(config, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}

/// Spawn a background task that periodically sends TickElection commands.
/// This triggers the RaftActor to check if election timeout has expired.
/// Uses CancellationToken for graceful shutdown.
fn spawn_election_task(
    tx: mpsc::Sender<RaftCommand>,
    cancel: CancellationToken,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                // Exit if cancellation is requested
                _ = cancel.cancelled() => break,
                // Send election tick at specified interval
                _ = tokio::time::sleep(interval) => {
                    if tx.send(RaftCommand::TickElection).await.is_err() {
                        // Channel closed, exit loop
                        break;
                    }
                }
            }
        }
    })
}

/// Spawn a background task that periodically sends TickHeartbeat commands.
/// This triggers the Leader to send AppendEntries to all peers.
/// Only active when this node is the Leader.
fn spawn_heartbeat_task(
    tx: mpsc::Sender<RaftCommand>,
    cancel: CancellationToken,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                // Exit if cancellation is requested
                _ = cancel.cancelled() => break,
                // Send heartbeat tick at specified interval
                _ = tokio::time::sleep(interval) => {
                    if tx.send(RaftCommand::TickHeartbeat).await.is_err() {
                        // Channel closed, exit loop
                        break;
                    }
                }
            }
        }
    })
}

/// Spawn a background task that periodically checks leader-side consensus deadlines.
fn spawn_consensus_task(
    tx: mpsc::Sender<RaftCommand>,
    cancel: CancellationToken,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(interval) => {
                    if tx.send(RaftCommand::TickConsensus).await.is_err() {
                        break;
                    }
                }
            }
        }
    })
}
