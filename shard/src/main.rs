use common::config::{NodeConfig, NodeRole};
use common::telemetry::init_tracing;

/// Main entry point for the shard server.
/// 
/// This function:
/// 1. Initializes tracing/logging for the shard service
/// 2. Loads node configuration from environment variables
/// 3. Starts the shard server with the loaded configuration
/// 
/// # Environment Variables
/// The shard requires configuration via environment variables:
/// - NODE_ID: Unique identifier for this node
/// - DC_ID: Data center identifier
/// - SHARD_ADDR: Bind address for the gRPC server
/// - RAFT_ADDR: Address for Raft consensus (used by coordinator)
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize distributed tracing for observability
    init_tracing("shard");

    // Load node configuration from environment, specifying Shard role
    let config = NodeConfig::from_env(NodeRole::Shard)
        .map_err(common::error::AppError::Config)
        .map_err(anyhow::Error::from)?;

    // Run the shard server with the loaded configuration
    shard::run(config).await
}
