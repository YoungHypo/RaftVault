# RaftVault CLI Demo Guide

Here is the running sequence of CLI commands to demonstrate the RaftVault system. All commands are ready to be copied and pasted directly during the demo.

### 1. Identify the Raft Leader
First, determine the current Raft leader among the coordinators. The leader endpoint will be used in subsequent commands.

```bash
cargo run -p cli -- leader --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### 2. Check Initial Balances
Check the existing balances of the target accounts (e.g., Account `1` and Account `11` on different shards) across all coordinators.

```bash
cargo run -p cli -- balance --account 1 --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```
```bash
cargo run -p cli -- balance --account 11 --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### 3. Submit a Cross-Shard Transfer Transaction
Execute the transfer by sending the request to the leader node (assumed `127.0.0.1:51001` here).

```bash
cargo run -p cli -- transfer --endpoint 127.0.0.1:51001 --from 1 --to 11 --amount 10 --client-id 1 --serial 1
```

*(Note: To test exactly-once/idempotency behavior, you can rerun this exact command again and observe the "Cached" response).*

### 4. Verify Committed Records (Datastore)
Print all committed transactions on the target coordinator nodes to observe the Raft log and 2PC status.

```bash
cargo run -p cli -- datastore --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### 5. Check Final Balances
Verify that the account balances have correctly updated.

```bash
cargo run -p cli -- balance --account 1 --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```
```bash
cargo run -p cli -- balance --account 11 --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### 6. Run Performance Test (Optional)
Run a concurrent workload test of random cross-shard operations to observe cluster throughput and latency.

```bash
cargo run -p cli -- perf --endpoint 127.0.0.1:51001 --transactions 100 --concurrency 10
```
