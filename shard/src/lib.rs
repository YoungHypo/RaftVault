use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result};
use common::config::NodeConfig;
use common::time::now_unix_ms;
use proto::raftvault::health_server::{Health, HealthServer};
use proto::raftvault::shard_rpc_server::{ShardRpc, ShardRpcServer};
use proto::raftvault::{
    DecideRequest, DecideResponse, Decision, HealthCheckRequest, HealthCheckResponse, PrepareRequest,
    PrepareResponse,
};
use tonic::{Request, Response, Status};
use std::sync::OnceLock;
use tokio::sync::Mutex;
use std::collections::HashMap;

/// Global map for ShardEngine handles for debug/testing purposes
pub fn debug_shard_map() -> &'static OnceLock<Mutex<HashMap<u64, ShardEngineHandle>>> {
    static SHARDS: OnceLock<Mutex<HashMap<u64, ShardEngineHandle>>> = OnceLock::new();
    &SHARDS
}

/// Helper function to fetch account balances directly for testing logic
pub async fn debug_balance(node_id: u64, account_id: u64) -> Option<u64> {
    if let Some(map) = debug_shard_map().get() {
        let guard = map.lock().await;
        if let Some(engine) = guard.get(&node_id) {
            return engine.balance_of(account_id).await;
        }
    }
    None
}

pub mod engine;

use crate::engine::{DecideStatus, PrepareStatus, ShardEngineHandle};

/// ShardHealthService implements the gRPC health check service for the shard.
/// It provides health status information including node ID and data center ID.
#[derive(Clone)]
struct ShardHealthService {
    /// Configuration for this node including node_id and dc_id
    config: NodeConfig,
    /// Handle to the shard engine for processing transactions
    engine: ShardEngineHandle,
}

/// Performs a health check on the shard service.
#[tonic::async_trait]
impl Health for ShardHealthService {
    async fn check(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        let reply = HealthCheckResponse {
            service: "shard".to_string(),
            status: "SERVING".to_string(),
            node_id: self.config.node_id,
            dc_id: self.config.dc_id,
        };
        Ok(Response::new(reply))
    }
}

/// Handles the prepare phase of a two-phase transaction.
/// 
/// This is the first phase of the two-phase commit protocol where the shard
/// attempts to acquire locks on the accounts involved in the transfer.
/// 
/// # Arguments
/// * `request` - The prepare request containing:
///   - `id`: Transaction identity (tx_id, raft_index, raft_term)
///   - `tx`: Transfer command (from_account, to_account, amount)
///   - `prepare_deadline_unix_ms`: Lease expiration timestamp
/// 
/// # Returns
/// Returns a `PrepareResponse` containing:
/// - `yes`: Whether preparation succeeded
/// - `reason`: Error message if preparation failed
/// - `error`: Detailed error information
#[tonic::async_trait]
impl ShardRpc for ShardHealthService {
    async fn prepare(
        &self,
        request: Request<PrepareRequest>,
    ) -> Result<Response<PrepareResponse>, Status> {
        let req = request.into_inner();
        // Parse and validate transaction identity from the request
        let id: proto::domain::TxIdentity = req
            .id
            .ok_or_else(|| Status::invalid_argument("missing id"))?
            .try_into()
            .map_err(|e: proto::domain::ValidationError| Status::invalid_argument(e.to_string()))?;
        // Parse and validate transfer command from the request
        let tx: proto::domain::TransferCommand = req
            .tx
            .ok_or_else(|| Status::invalid_argument("missing tx"))?
            .try_into()
            .map_err(|e: proto::domain::ValidationError| Status::invalid_argument(e.to_string()))?;
        // Calculate deadline: use provided deadline or default to 5 seconds from now
        let deadline = if req.prepare_deadline_unix_ms == 0 {
            now_unix_ms() + default_prepare_lease_ms()
        } else {
            req.prepare_deadline_unix_ms
        };

        // Attempt to prepare the transaction through the engine
        // Returns Prepared or AlreadyPrepared on success, error on failure
        match self.engine.prepare(id.clone(), tx, deadline).await {
            Ok(PrepareStatus::Prepared) | Ok(PrepareStatus::AlreadyPrepared) => {
                Ok(Response::new(PrepareResponse {
                    id: Some(id.into()),
                    yes: true,
                    reason: String::new(),
                    error: None,
                }))
            }
            Err(err) => Ok(Response::new(PrepareResponse {
                id: Some(id.into()),
                yes: false,
                reason: err.to_string(),
                error: Some(err.to_error_detail()),
            })),
        }
    }

    /// Handles the decide phase of a two-phase transaction.
    /// 
    /// This is the second phase of the two-phase commit protocol where the shard
    /// either commits (applies the transfer) or aborts (releases locks without applying).
    /// 
    /// # Arguments
    /// * `request` - The decide request containing:
    ///   - `id`: Transaction identity (tx_id, raft_index, raft_term)
    ///   - `decision`: The decision (Commit or Abort)
    /// 
    /// # Returns
    /// Returns a `DecideResponse` containing:
    /// - `applied`: Whether the decision was applied
    /// - `error`: Detailed error information if application failed
    async fn decide(
        &self,
        request: Request<DecideRequest>,
    ) -> Result<Response<DecideResponse>, Status> {
        let req = request.into_inner();
        // Parse and validate transaction identity
        let id: proto::domain::TxIdentity = req
            .id
            .ok_or_else(|| Status::invalid_argument("missing id"))?
            .try_into()
            .map_err(|e: proto::domain::ValidationError| Status::invalid_argument(e.to_string()))?;
        // Parse and validate decision value (Commit or Abort)
        let decision = Decision::try_from(req.decision)
            .map_err(|_| Status::invalid_argument("invalid decision value"))?;

        // Apply the decision through the engine
        match self.engine.decide(id.clone(), decision).await {
            Ok(DecideStatus::Applied) | Ok(DecideStatus::AlreadyApplied) => {
                Ok(Response::new(DecideResponse {
                    id: Some(id.into()),
                    applied: true,
                    error: None,
                }))
            }
            Err(err) => Ok(Response::new(DecideResponse {
                id: Some(id.into()),
                applied: false,
                error: Some(err.to_error_detail()),
            })),
        }
    }

    /// Handles a balance query for a specific account.
    async fn query_balance(
        &self,
        request: Request<proto::raftvault::QueryShardBalanceRequest>,
    ) -> Result<Response<proto::raftvault::QueryShardBalanceResponse>, Status> {
        let account_id = request.into_inner().account_id;
        match self.engine.balance_of(account_id).await {
            Some(balance) => Ok(Response::new(proto::raftvault::QueryShardBalanceResponse {
                account_id,
                balance,
                found: true,
                error: None,
            })),
            None => Ok(Response::new(proto::raftvault::QueryShardBalanceResponse {
                account_id,
                balance: 0,
                found: false,
                error: None,
            })),
        }
    }
}

/// Runs the shard server with a custom shutdown signal.
/// 
/// This function initializes the shard engine, starts the gRPC server,
/// and runs the lease reaper background task to clean up expired transactions.
pub async fn run_with_shutdown<F>(config: NodeConfig, shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    // Parse the bind address from configuration
    let addr: SocketAddr = config
        .addr()
        .parse()
        .with_context(|| format!("invalid shard bind address: {}", config.addr()))?;

    // Initialize the shard engine with default account balances
    let data_dir_str = std::env::var("DATA_DIR").unwrap_or_else(|_| "./data".to_string());
    let data_dir = std::path::Path::new(&data_dir_str);
    let engine = ShardEngineHandle::new(default_balances(), config.node_id, data_dir)
        .context("failed to initialize shard engine")?;
    let svc = ShardHealthService {
        config: config.clone(),
        engine: engine.clone(),
    };
    // Set up periodic lease reaping to clean up expired transactions
    let sweep_interval = Duration::from_millis(default_lease_sweep_interval_ms());
    let reaper = engine.clone().spawn_lease_reaper(sweep_interval);

    let map = debug_shard_map().get_or_init(|| Mutex::new(HashMap::new()));
    map.lock().await.insert(config.node_id, engine.clone());

    tracing::info!(
        node_id = config.node_id,
        dc_id = config.dc_id,
        addr = %addr,
        "starting shard health service"
    );

    // Start the gRPC server with both health and shard RPC services
    tonic::transport::Server::builder()
        .add_service(HealthServer::new(svc))
        .add_service(ShardRpcServer::new(ShardHealthService {
            config: config.clone(),
            engine: engine.clone(),
        }))
        .serve_with_shutdown(addr, shutdown)
        .await
        .context("shard server stopped with error")?;
    // Abort the lease reaper when server shuts down
    reaper.abort();

    if let Some(map) = debug_shard_map().get() {
        let mut guard = map.lock().await;
        guard.remove(&config.node_id);
    }

    Ok(())
}

/// Runs the shard server with default Ctrl+C shutdown handling.
pub async fn run(config: NodeConfig) -> Result<()> {
    run_with_shutdown(config, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}

/// Reads a u64 environment variable with a default fallback.
/// 
/// This helper function attempts to parse an environment variable as a u64.
/// If the variable is not set or cannot be parsed, it returns the default value.
fn read_u64_env(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(default)
}

/// Gets the default prepare lease duration in milliseconds.
/// 
/// This determines how long a prepared transaction holds locks before
/// they expire. Can be overridden via the PREPARE_LEASE_MS environment variable.
fn default_prepare_lease_ms() -> u64 {
    read_u64_env("PREPARE_LEASE_MS", 5_000)
}

/// Gets the default interval for sweeping expired leases in milliseconds.
/// 
/// This determines how often the lease reaper runs to clean up expired
/// prepared transactions. Can be overridden via LEASE_SWEEP_INTERVAL_MS.
fn default_lease_sweep_interval_ms() -> u64 {
    read_u64_env("LEASE_SWEEP_INTERVAL_MS", 250)
}

/// Creates the default account balances for the shard.
/// 
/// Initializes a set of accounts with an initial balance for testing/demo purposes.
/// The account range and initial balance can be configured via environment variables:
/// - SHARD_ACCOUNT_START: Starting account ID (default: 1)
/// - SHARD_ACCOUNT_END: Ending account ID (default: 30)
/// - SHARD_INITIAL_BALANCE: Initial balance for each account (default: 10)
/// 
/// # Returns
/// A HashMap mapping account IDs to their initial balances
fn default_balances() -> std::collections::HashMap<u64, u64> {
    let start = read_u64_env("SHARD_ACCOUNT_START", 1);
    let end = read_u64_env("SHARD_ACCOUNT_END", 30);
    let initial_balance = read_u64_env("SHARD_INITIAL_BALANCE", 10);
    let mut balances = std::collections::HashMap::new();
    // Return empty map if range is invalid
    if start > end {
        return balances;
    }
    // Initialize each account with the starting balance
    for account_id in start..=end {
        balances.insert(account_id, initial_balance);
    }
    balances
}
