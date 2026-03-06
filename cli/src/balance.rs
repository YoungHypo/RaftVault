use anyhow::Result;
use clap::Args;
use proto::raftvault::{
    client_api_client::ClientApiClient,
    QueryBalanceRequest,
};

#[derive(Args, Debug)]
pub struct BalanceArgs {
    /// Account ID to query (1–30)
    #[arg(long)]
    pub account: u64,

    /// Comma-separated list of coordinator endpoints to query.
    /// Each coordinator will proxy the request to its local shard.
    /// Example: 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
    #[arg(long, value_delimiter = ',')]
    pub coordinators: Vec<String>,
}

/// PrintBalance: query the balance of a given account from every specified coordinator.
pub async fn run(args: BalanceArgs) -> Result<()> {
    if args.coordinators.is_empty() {
        anyhow::bail!("--coordinators must not be empty");
    }
    
    println!("{:-<66}", "");
    println!("PrintBalance: Account {}", args.account);

    let mut any_found = false;
    for endpoint in &args.coordinators {
        let url = format!("http://{}", endpoint);
        match ClientApiClient::connect(url).await {
            Err(e) => {
                println!("  {:<28} UNREACHABLE ({})", endpoint, e);
            }
            Ok(mut client) => {
                match client
                    .query_balance(QueryBalanceRequest { account_id: args.account })
                    .await
                {
                    Err(e) => {
                        println!("  {:<28} RPC ERROR ({})", endpoint, e);
                    }
                    Ok(resp) => {
                        let r = resp.into_inner();
                        if let Some(err) = r.error {
                            println!("  {:<28} ERROR: {}", endpoint, err.message);
                        } else {
                            for snap in &r.snapshots {
                                println!(
                                    "  {:<28} node={:<6} dc={:<4} balance={}",
                                    endpoint, snap.node_id, snap.dc_id, snap.balance
                                );
                                any_found = true;
                            }
                        }
                    }
                }
            }
        }
    }

    if !any_found {
        eprintln!("No balance data returned for account {}", args.account);
    }
    Ok(())
}
