use anyhow::{Context, Result};
use clap::Args;
use proto::raftvault::{
    client_api_client::ClientApiClient,
    SubmitTransferRequest, Transfer,
};

#[derive(Args, Debug)]
pub struct TransferArgs {
    /// gRPC endpoint of the coordinator (must be the current Raft leader).
    #[arg(long)]
    pub endpoint: String,

    /// Source account ID (from_account)
    #[arg(long)]
    pub from: u64,

    /// Destination account ID (to_account)
    #[arg(long)]
    pub to: u64,

    /// Amount to transfer
    #[arg(long)]
    pub amount: u64,

    /// Client ID (used for idempotency together with --serial)
    #[arg(long, default_value = "1")]
    pub client_id: u64,

    /// Serial number (unique per client, used for exactly-once semantics)
    #[arg(long)]
    pub serial: u64,

    /// Optional transaction ID string (default: auto-generated from client_id + serial)
    #[arg(long)]
    pub tx_id: Option<String>,
}

pub async fn run(args: TransferArgs) -> Result<()> {
    let tx_id = args
        .tx_id
        .clone()
        .unwrap_or_else(|| format!("cli-{}-{}", args.client_id, args.serial));

    let transfer = Transfer {
        tx_id: tx_id.clone(),
        from_account: args.from,
        to_account: args.to,
        amount: args.amount,
        client_id: args.client_id,
        serial_number: args.serial,
    };

    let url = format!("http://{}", args.endpoint);
    let mut client = ClientApiClient::connect(url)
        .await
        .with_context(|| format!("Cannot connect to coordinator at {}", args.endpoint))?;

    let response = client
        .submit_transfer(SubmitTransferRequest {
            transfer: Some(transfer.clone()),
        })
        .await
        .with_context(|| "SubmitTransfer RPC failed")?
        .into_inner();

    if response.accepted {
        let id = response.id.unwrap_or_default();
        if response.cached {
            println!("The transaction {} was cached. The previous transaction is:", id.tx_id);
        } else {
            println!("Committed transaction");
        }
        println!("   tx_id      : {}", id.tx_id);
        println!("   raft_index : {}", id.raft_index);
        println!("   raft_term  : {}", id.raft_term);
        return Ok(());
    }

    // Handle error / NOT_LEADER
    if let Some(err) = &response.error {
        if err.retriable {
            eprintln!("{}", err.message);
            eprintln!();
            eprintln!("The endpoint is not the leader. Use the leader command to find the current leader:");
            eprintln!("  cargo run --bin raftvault-cli -- leader --coordinators <coordinator_endpoints>");
            anyhow::bail!("Endpoint {} is not the Raft leader", args.endpoint);
        }
        anyhow::bail!(
            "Transaction aborted: [code={}] {}",
            err.code,
            err.message
        );
    }

    anyhow::bail!("Unknown error: transaction not accepted");
}
