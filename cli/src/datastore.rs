use anyhow::Result;
use clap::Args;
use proto::raftvault::{
    client_api_client::ClientApiClient,
    QueryDatastoreRequest,
};

#[derive(Args, Debug)]
pub struct DatastoreArgs {
    /// Comma-separated list of coordinator endpoints (e.g. 127.0.0.1:51001,127.0.0.1:51002)
    #[arg(long, value_delimiter = ',')]
    pub coordinators: Vec<String>,
}

/// PrintDatastore: display all committed transactions on the target coordinator nodes.
pub async fn run(args: DatastoreArgs) -> Result<()> {
    for endpoint in &args.coordinators {
        let url = format!("http://{}", endpoint);
        
        let client_res = ClientApiClient::connect(url.clone()).await;
        let mut client = match client_res {
            Ok(c) => c,
            Err(e) => {
                println!("PrintDatastore: {} (ERROR: cannot connect: {})", endpoint, e);
                println!("{:-<60}\n", "");
                continue;
            }
        };

        let resp_res = client
            .query_datastore(QueryDatastoreRequest { node_id: 0 })
            .await;
            
        let resp = match resp_res {
            Ok(r) => r.into_inner(),
            Err(e) => {
                println!("PrintDatastore: {} (ERROR: QueryDatastore RPC failed: {})", endpoint, e);
                println!("{:-<60}\n", "");
                continue;
            }
        };

        if let Some(err) = resp.error {
            println!("PrintDatastore: {} (Server error: {})", endpoint, err.message);
            println!("{:-<60}\n", "");
            continue;
        }

        let records = resp.records;
        println!("PrintDatastore: {} ({})", endpoint, records.len());
        println!("{:-<100}", "");

        if records.is_empty() {
            println!("  (no committed transactions)");
            println!("{:-<60}\n", "");
            continue;
        }

        for (i, rec) in records.iter().enumerate() {
            let id = rec.id.as_ref();
            let tx_id = id.map(|x| x.tx_id.as_str()).unwrap_or("?");
            let raft_index = id.map(|x| x.raft_index).unwrap_or(0);
            let raft_term = id.map(|x| x.raft_term).unwrap_or(0);
            let decision = match rec.decision {
                1 => "COMMIT",
                2 => "ABORT",
                _ => "UNSPECIFIED",
            };
            // Convert unix ms to human-readable time
            let ts = if rec.committed_at_unix_ms > 0 {
                let secs = rec.committed_at_unix_ms / 1000;
                let ms = rec.committed_at_unix_ms % 1000;
                format!("{}.{:03}s (unix)", secs, ms)
            } else {
                "-".to_string()
            };
            println!(
                "  [{:>3}] tx={:<15}  index={:<5} term={:<5} decision={:<10} at={}",
                i + 1, tx_id, raft_index, raft_term, decision, ts
            );
        }
        println!("{:-<100}", "");
        println!("  Total: {} records\n", records.len());
    }
    
    Ok(())
}
