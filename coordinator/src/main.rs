use common::config::{NodeConfig, NodeRole};
use common::telemetry::init_tracing;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing("coordinator");

    let config = NodeConfig::from_env(NodeRole::Coordinator)
        .map_err(common::error::AppError::Config)
        .map_err(anyhow::Error::from)?;

    coordinator::run(config).await
}
