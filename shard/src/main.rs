use common::config::{NodeConfig, NodeRole};
use common::telemetry::init_tracing;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing("shard");

    let config = NodeConfig::from_env(NodeRole::Shard)
        .map_err(common::error::AppError::Config)
        .map_err(anyhow::Error::from)?;

    shard::run(config).await
}
