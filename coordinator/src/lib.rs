use std::future::Future;
use std::net::SocketAddr;

use anyhow::{Context, Result};
use common::config::NodeConfig;
use proto::raftvault::health_server::{Health, HealthServer};
use proto::raftvault::{HealthCheckRequest, HealthCheckResponse};
use tonic::{Request, Response, Status};

#[derive(Clone)]
struct CoordinatorHealthService {
    config: NodeConfig,
}

#[tonic::async_trait]
impl Health for CoordinatorHealthService {
    async fn check(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        let reply = HealthCheckResponse {
            service: "coordinator".to_string(),
            status: "SERVING".to_string(),
            node_id: self.config.node_id,
            dc_id: self.config.dc_id,
        };
        Ok(Response::new(reply))
    }
}

pub async fn run_with_shutdown<F>(config: NodeConfig, shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let addr: SocketAddr = config
        .addr()
        .parse()
        .with_context(|| format!("invalid coordinator bind address: {}", config.addr()))?;

    let svc = CoordinatorHealthService {
        config: config.clone(),
    };

    tracing::info!(
        node_id = config.node_id,
        dc_id = config.dc_id,
        addr = %addr,
        "starting coordinator health service"
    );

    tonic::transport::Server::builder()
        .add_service(HealthServer::new(svc))
        .serve_with_shutdown(addr, shutdown)
        .await
        .context("coordinator server stopped with error")?;

    Ok(())
}

pub async fn run(config: NodeConfig) -> Result<()> {
    run_with_shutdown(config, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}
