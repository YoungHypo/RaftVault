# RaftVault CLI Demo Guide

Here is the running sequence of CLI commands to demonstrate the RaftVault system. All commands are ready to be copied and pasted directly during the demo.

### 1. Identify the Raft Leader
First, determine the current Raft leader among the coordinators. The leader endpoint will be used in subsequent commands.

```bash
cargo run -p raftvault-cli -- leader --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### 2. Check Initial Balances
Check the existing balances of the target accounts (e.g., Account `1` and Account `11` on different shards) across all coordinators.

```bash
cargo run -p raftvault-cli -- balance --account 1 --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```
```bash
cargo run -p raftvault-cli -- balance --account 11 --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### 3. Submit a Cross-Shard Transfer Transaction
Execute the transfer by sending the request to the leader node (assumed `127.0.0.1:51001` here).

```bash
cargo run -p raftvault-cli -- transfer --endpoint 127.0.0.1:51001 --from 1 --to 11 --amount 10 --client-id 1 --serial 1
```

*(Note: To test exactly-once/idempotency behavior, you can rerun this exact command again and observe the "Cached" response).*

### 4. Verify Committed Records (Datastore)
Print all committed transactions on the target coordinator nodes to observe the Raft log and 2PC status.

```bash
cargo run -p raftvault-cli -- datastore --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### 5. Check Final Balances
Verify that the account balances have correctly updated.

```bash
cargo run -p raftvault-cli -- balance --account 1 --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```
```bash
cargo run -p raftvault-cli -- balance --account 11 --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### 6. Run Performance Test (Optional)
Run a concurrent workload test of random cross-shard operations to observe cluster throughput and latency.

```bash
cargo run -p raftvault-cli -- perf --endpoint 127.0.0.1:51001 --transactions 100 --concurrency 10
```

---

## Node Management (scripts/node.sh)

The `scripts/node.sh` script provides manual control over individual coordinator and shard nodes. This is useful for testing fault tolerance, Raft leader election, and WAL recovery scenarios.

### Check Node Status
View the running status of all coordinators and shards:

```bash
./scripts/node.sh status
```

### Stop a Node

**Stop a coordinator** (DC1/2/3):
```bash
./scripts/node.sh stop coordinator 1    # Stop DC1 coordinator (port 51001)
./scripts/node.sh stop coordinator 2    # Stop DC2 coordinator (port 51002)
./scripts/node.sh stop coordinator 3    # Stop DC3 coordinator (port 51003)
```

**Stop a shard** (DC + Shard number):
```bash
./scripts/node.sh stop shard 1 1        # Stop DC1 shard1 (port 51011)
./scripts/node.sh stop shard 2 3        # Stop DC2 shard3 (port 51023)
```

### Start a Node

**Start a coordinator** (preserves data, triggers Raft recovery):
```bash
./scripts/node.sh start coordinator 1   # Start DC1 coordinator
./scripts/node.sh start coordinator 2   # Start DC2 coordinator
./scripts/node.sh start coordinator 3   # Start DC3 coordinator
```

**Start a shard** (preserves WAL, triggers recovery):
```bash
./scripts/node.sh start shard 1 1       # Start DC1 shard1
./scripts/node.sh start shard 2 3       # Start DC2 shard3
```

### Port Reference Table

| Node Type    | DC | Shard | Port  |
|--------------|:--:|:-----:|:-----:|
| Coordinator  | 1  | -     | 51001 |
| Coordinator  | 2  | -     | 51002 |
| Coordinator  | 3  | -     | 51003 |
| Shard        | 1  | 1     | 51011 |
| Shard        | 1  | 2     | 51012 |
| Shard        | 1  | 3     | 51013 |
| Shard        | 2  | 1     | 51021 |
| Shard        | 2  | 2     | 51022 |
| Shard        | 2  | 3     | 51023 |
| Shard        | 3  | 1     | 51031 |
| Shard        | 3  | 2     | 51032 |
| Shard        | 3  | 3     | 51033 |

### Example: Test Leader Failover

1. Identify the current leader:
   ```bash
   cargo run -p raftvault-cli -- leader --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
   ```

2. Stop the leader node (e.g., if DC1 is leader):
   ```bash
   ./scripts/node.sh stop coordinator 1
   ```

3. Observe new leader election:
   ```bash
   cargo run -p raftvault-cli -- leader --coordinators 127.0.0.1:51002,127.0.0.1:51003
   ```

4. Restart the stopped node:
   ```bash
   ./scripts/node.sh start coordinator 1
   ```
