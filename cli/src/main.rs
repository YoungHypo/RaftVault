mod balance;
mod datastore;
mod leader;
mod perf;
mod transfer;

use anyhow::Result;
use clap::{Parser, Subcommand};

/// RaftVault CLI — interact with a running RaftVault cluster.
///
/// Commands:
///   transfer   Submit a fund transfer transaction
///   balance    Print account balance (PrintBalance)
///   datastore  Print committed transactions on a node (PrintDatastore)
///   perf       Measure throughput and latency (Performance)
///   leader     Query which coordinator is the current Raft leader
#[derive(Parser)]
#[command(name = "raftvault-cli", version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Submit a transfer transaction (x -> y, amount).
    /// The endpoint must be the current Raft leader (use `leader` to find it).
    Transfer(transfer::TransferArgs),

    /// PrintBalance: query the current balance of an account across all specified coordinators.
    /// Each coordinator queries its local shard and returns the balance for the given account.
    Balance(balance::BalanceArgs),

    /// PrintDatastore: print all committed transactions recorded on a coordinator node.
    Datastore(datastore::DatastoreArgs),

    /// Performance: send N concurrent transfer transactions and report throughput / latency.
    Perf(perf::PerfArgs),

    /// Leader: query each coordinator for its Raft role and identify the current leader.
    Leader(leader::LeaderArgs),
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Transfer(args) => transfer::run(args).await,
        Commands::Balance(args) => balance::run(args).await,
        Commands::Datastore(args) => datastore::run(args).await,
        Commands::Perf(args) => perf::run(args).await,
        Commands::Leader(args) => leader::run(args).await,
    }
}
