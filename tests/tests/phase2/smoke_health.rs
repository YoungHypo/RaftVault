use std::time::Duration;

use common::config::{NodeConfig, NodeRole};
use proto::raftvault::health_client::HealthClient;
use proto::raftvault::HealthCheckRequest;
use tokio::sync::oneshot;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coordinator_and_shard_health_smoke() -> anyhow::Result<()> {
    let coordinator_cfg = NodeConfig {
        node_id: 1,
        dc_id: 1,
        host: "127.0.0.1".to_string(),
        port: 51051,
        role: NodeRole::Coordinator,
        election_timeout_ms: 300,
        heartbeat_interval_ms: 100,
    };
    let shard_cfg = NodeConfig {
        node_id: 11,
        dc_id: 1,
        host: "127.0.0.1".to_string(),
        port: 51061,
        role: NodeRole::Shard,
        election_timeout_ms: 300,
        heartbeat_interval_ms: 100,
    };

    let (coord_tx, coord_rx) = oneshot::channel::<()>();
    let (shard_tx, shard_rx) = oneshot::channel::<()>();

    let coord_handle = tokio::spawn(async move {
        coordinator::run_with_shutdown(coordinator_cfg, async {
            let _ = coord_rx.await;
        })
        .await
    });

    let shard_handle = tokio::spawn(async move {
        shard::run_with_shutdown(shard_cfg, async {
            let _ = shard_rx.await;
        })
        .await
    });

    tokio::time::sleep(Duration::from_millis(250)).await;

    let mut coord_client = HealthClient::connect("http://127.0.0.1:51051").await?;
    let mut shard_client = HealthClient::connect("http://127.0.0.1:51061").await?;

    let coord_resp = coord_client
        .check(HealthCheckRequest {
            service: "coordinator".to_string(),
        })
        .await?
        .into_inner();
    let shard_resp = shard_client
        .check(HealthCheckRequest {
            service: "shard".to_string(),
        })
        .await?
        .into_inner();

    assert_eq!(coord_resp.service, "coordinator");
    assert_eq!(coord_resp.status, "SERVING");
    assert_eq!(shard_resp.service, "shard");
    assert_eq!(shard_resp.status, "SERVING");

    // Close active client channels before graceful shutdown.
    drop(coord_client);
    drop(shard_client);

    let _ = coord_tx.send(());
    let _ = shard_tx.send(());

    // Abort background servers to keep this smoke test bounded.
    coord_handle.abort();
    shard_handle.abort();

    Ok(())
}
