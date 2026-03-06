use anyhow::{Context, Result};
use clap::Args;
use proto::raftvault::{client_api_client::ClientApiClient, QueryLeaderRequest};

#[derive(Args, Debug)]
pub struct LeaderArgs {
    /// Coordinator endpoints, comma-separated (e.g. 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003)
    #[arg(long, value_delimiter = ',')]
    pub coordinators: Vec<String>,
}

pub async fn run(args: LeaderArgs) -> Result<()> {
    let mut leader_id: Option<u64> = None;
    let mut leader_ep: Option<String> = None;

    for ep in &args.coordinators {
        let url = format!("http://{}", ep);
        let mut client = ClientApiClient::connect(url)
            .await
            .with_context(|| format!("cannot connect to coordinator at {}", ep))?;
        let resp = client
            .query_leader(QueryLeaderRequest {})
            .await
            .with_context(|| format!("query_leader RPC failed for {}", ep))?
            .into_inner();

        if resp.role == "Leader" {
            leader_id = Some(resp.leader_id);
            leader_ep = Some(ep.clone());
            break;
        }
        if resp.leader_id != 0 && leader_id.is_none() {
            leader_id = Some(resp.leader_id);
        }
    }

    if let Some(id) = leader_id {
        let ep = leader_ep.unwrap_or_else(|| {
            // Derive endpoint from leader_id when Leader was not in our query list
            let port = 51000 + (id - 400);
            format!("127.0.0.1:{}", port)
        });
        println!("leader_id: {}", id);
        println!("leader_endpoint: {}", ep);
    } else {
        anyhow::bail!("No leader elected yet.");
    }

    Ok(())
}
