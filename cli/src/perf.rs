use anyhow::Result;
use clap::Args;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use proto::raftvault::{
    client_api_client::ClientApiClient,
    SubmitTransferRequest, Transfer,
};

#[derive(Args, Debug, Clone)]
pub struct PerfArgs {
    /// Coordinator endpoint to send transfers to (should be or redirect to the leader)
    #[arg(long)]
    pub endpoint: String,

    /// Total number of transfer transactions to send
    #[arg(long, default_value = "50")]
    pub transactions: u64,

    /// Number of concurrent tasks sending transactions simultaneously
    #[arg(long, default_value = "5")]
    pub concurrency: u64,
}

/// Performance: measure throughput and latency of the cluster.
pub async fn run(args: PerfArgs) -> Result<()> {
    println!("Performance Test");
    println!("  endpoint     : {}", args.endpoint);
    println!("  transactions : {}", args.transactions);
    println!("  concurrency  : {}", args.concurrency);
    println!("  mode         : random cross-shard (amount=1)");
    println!("{:-<50}", "");

    let success_count = Arc::new(AtomicU64::new(0));
    let abort_count = Arc::new(AtomicU64::new(0));
    let error_count = Arc::new(AtomicU64::new(0));

    // Collect per-transaction latencies in microseconds
    let latencies: Arc<tokio::sync::Mutex<Vec<u64>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::with_capacity(args.transactions as usize)));

    let total = args.transactions;
    let concurrency = args.concurrency;
    let per_worker = total / concurrency;
    let remainder = total % concurrency;

    let start = Instant::now();
    let mut handles = Vec::new();

    for worker_id in 0..concurrency {
        // Last worker takes remainder transactions
        let count = per_worker + if worker_id == concurrency - 1 { remainder } else { 0 };

        let endpoint = args.endpoint.clone();
        let base_serial = worker_id * per_worker;
        let sc = success_count.clone();
        let ac = abort_count.clone();
        let ec = error_count.clone();
        let lat = latencies.clone();

        let handle = tokio::spawn(async move {
            let url = format!("http://{}", endpoint);
            let mut client = match ClientApiClient::connect(url).await {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("Worker {} connect error: {}", worker_id, e);
                    ec.fetch_add(count, Ordering::Relaxed);
                    return;
                }
            };

            for i in 0..count {
                let serial = base_serial + i + 1;
                let tx_id = format!("perf-w{}-{}", worker_id, serial);
                
                // 固定为从 Shard 1 (1-10) 向 Shard 2 (11-20) 转账
                // 利用 worker_id 和 i 散列，分布到所有 10 对账户上，实现真实的无锁排队大并发
                let actual_from = 1 + ((worker_id as u64 + i as u64) % 10);
                let actual_to = 11 + ((worker_id as u64 + i as u64) % 10);
                let amount = 1;

                let req = SubmitTransferRequest {
                    transfer: Some(Transfer {
                        tx_id,
                        from_account: actual_from,
                        to_account: actual_to,
                        amount,
                        client_id: worker_id + 100,
                        serial_number: serial,
                    }),
                };
                let t0 = Instant::now();
                match client.submit_transfer(req).await {
                    Err(_) => {
                        ec.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(resp) => {
                        let elapsed_us = t0.elapsed().as_micros() as u64;
                        let r = resp.into_inner();
                        if r.accepted {
                            sc.fetch_add(1, Ordering::Relaxed);
                        } else {
                            ac.fetch_add(1, Ordering::Relaxed);
                        }
                        lat.lock().await.push(elapsed_us);
                    }
                }
            }
        });
        handles.push(handle);
    }

    for h in handles {
        let _ = h.await;
    }
    let elapsed = start.elapsed();

    // Compute statistics
    let success = success_count.load(Ordering::Relaxed);
    let abort = abort_count.load(Ordering::Relaxed);
    let errors = error_count.load(Ordering::Relaxed);
    let mut lats = latencies.lock().await;
    lats.sort_unstable();

    let avg_ms = if lats.is_empty() {
        0.0
    } else {
        lats.iter().sum::<u64>() as f64 / lats.len() as f64 / 1000.0
    };
    let p50_ms = percentile(&lats, 50);
    let p99_ms = percentile(&lats, 99);
    let tps = total as f64 / elapsed.as_secs_f64();

    println!("Performance Report");
    println!("{:-<50}", "");
    println!("  Total sent   : {}", total);
    println!("  Success      : {}", success);
    println!("  Abort        : {}", abort);
    println!("  Error        : {}", errors);
    println!("  Elapsed      : {:.2}s", elapsed.as_secs_f64());
    println!("  Throughput   : {:.2} TPS", tps);
    println!("  Avg Latency  : {:.1} ms", avg_ms);
    println!("  P50 Latency  : {:.1} ms", p50_ms);
    println!("  P99 Latency  : {:.1} ms", p99_ms);

    Ok(())
}

/// Returns the Nth percentile value (in milliseconds) from a sorted slice of microseconds.
fn percentile(sorted: &[u64], p: usize) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((p as f64 / 100.0) * (sorted.len() - 1) as f64).round() as usize;
    sorted[idx] as f64 / 1000.0
}
