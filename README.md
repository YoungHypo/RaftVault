

# RaftVault

> A distributed banking transfer system that combines Raft consensus with Two-Phase Commit (2PC) across replicated data centers.

## Project Overview

RaftVault is a course-style distributed systems project implemented in Rust. It models a replicated banking platform where transfer requests must remain consistent even under node failures, leader changes, shard crashes, and partial data center outages.

The system combines two core protocols:

- **Raft** for cross-data-center consensus among coordinator nodes
- **Two-Phase Commit (2PC)** for transactional updates across the shards involved in a transfer

The design goal is straightforward:

- keep a single replicated transaction history across coordinators
- preserve atomic money transfer semantics across shard boundaries
- recover cleanly after failures through persistent Raft state and shard WAL replay
- provide an easy-to-demo CLI and scripts for classroom presentation

## System Architecture

At runtime, the repository is organized as **3 data centers**, each with:

- `1` coordinator node participating in the Raft cluster
- `3` shard nodes storing account ranges `1-10`, `11-20`, and `21-30`

Clients talk to the current Raft leader. The leader replicates the transaction log to follower coordinators, and each coordinator drives local shard execution through 2PC.

```mermaid
flowchart LR
    C["Clients / CLI"]

    subgraph DC1["Data Center 1"]
        R1["Coordinator 401<br/>Raft Leader or Follower"]
        S11["Shard 1011<br/>Accounts 1-10"]
        S12["Shard 1012<br/>Accounts 11-20"]
        S13["Shard 1013<br/>Accounts 21-30"]
        R1 --> S11
        R1 --> S12
        R1 --> S13
    end

    subgraph DC2["Data Center 2"]
        R2["Coordinator 402<br/>Raft Follower"]
        S21["Shard 2011<br/>Accounts 1-10"]
        S22["Shard 2012<br/>Accounts 11-20"]
        S23["Shard 2013<br/>Accounts 21-30"]
        R2 --> S21
        R2 --> S22
        R2 --> S23
    end

    subgraph DC3["Data Center 3"]
        R3["Coordinator 403<br/>Raft Follower"]
        S31["Shard 3011<br/>Accounts 1-10"]
        S32["Shard 3012<br/>Accounts 11-20"]
        S33["Shard 3013<br/>Accounts 21-30"]
        R3 --> S31
        R3 --> S32
        R3 --> S33
    end

    C --> R1
    R1 <--> R2
    R1 <--> R3
    R2 <--> R3
```

### Architectural Notes

- **Coordinator service** exposes `Health`, `RaftRpc`, and `ClientApi`
- **Shard service** exposes `Health` and `ShardRpc`
- **Raft state** is persisted as JSON under `RAFT_DATA_DIR`
- **Shard state** is protected by locks and persisted through a write-ahead log under `DATA_DIR`
- **Idempotency** is tracked through `(client_id, serial_number)` request identity

## Transaction Workflow

The following sequence summarizes how one transfer moves through the system.

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant Leader as Raft Leader
    participant F1 as Follower Coordinator
    participant F2 as Follower Coordinator
    participant LS as Leader Local Shards
    participant FS as Follower Local Shards

    Client->>Leader: SubmitTransfer(from, to, amount)
    Leader->>Leader: Append transfer to local Raft log
    Leader->>LS: 2PC Prepare on involved shard(s)
    par Replicate log entry
        Leader->>F1: AppendEntries(transfer)
        F1->>FS: 2PC Prepare on local shard replicas
        F1-->>Leader: AppendEntriesResponse(vote / status)
    and Replicate log entry
        Leader->>F2: AppendEntries(transfer)
        F2->>FS: 2PC Prepare on local shard replicas
        F2-->>Leader: AppendEntriesResponse(vote / status)
    end
    Leader->>Leader: Advance commit index after majority + local readiness
    Leader->>LS: 2PC Decide(COMMIT or ABORT)
    Leader->>F1: AppendEntries(decision, commit index)
    Leader->>F2: AppendEntries(decision, commit index)
    F1->>FS: 2PC Decide(COMMIT or ABORT)
    F2->>FS: 2PC Decide(COMMIT or ABORT)
    Leader-->>Client: TxIdentity + final outcome
```

## Tech Stack

- **Rust** (`edition = 2021`)
- **Tokio** for async runtime and task orchestration
- **Tonic + Prost** for gRPC and protobuf contracts
- **Raft consensus** for replicated coordinator state
- **Two-Phase Commit (2PC)** for shard-level transactional execution
- **JSON persistence** for coordinator state snapshots
- **Write-Ahead Logging (WAL)** for shard recovery
- **Clap-based CLI** for demos, balance checks, leader discovery, and basic performance runs
- **Shell scripts** for cluster startup, shutdown, fault injection, and course demo flows

## Project Structure

```text
.
├── cli/            # CLI commands: transfer, balance, datastore, leader, perf
├── common/         # Shared config, error handling, telemetry, time helpers
├── coordinator/    # Raft coordinator, gRPC services, 2PC coordinator logic
├── docs/           # Demo guide and supporting documentation
├── proto/          # Protobuf definitions and generated RPC/domain bindings
├── scripts/        # Cluster lifecycle, demos, node-level fault control
├── shard/          # Shard RPC service, lock table, WAL-backed execution engine
├── tests/          # System and archived phase tests
├── data/           # Runtime logs and persisted state created by scripts
└── Cargo.toml      # Rust workspace definition
```

## How to Run

### Prerequisites

- Rust toolchain with Cargo
- A Unix-like shell environment
- `lsof` and `pkill` available for helper scripts

### 1. Build the Workspace

```bash
cargo build --workspace
```

### 2. Start the Full Cluster

This boots:

- `3` coordinators on `127.0.0.1:51001-51003`
- `9` shards on `127.0.0.1:51011-51013, 127.0.0.1:51021-51023, 127.0.0.1:51031-51033`

```bash
bash scripts/start_cluster.sh
```

### 3. Discover the Current Leader

```bash
cargo run --bin raftvault-cli -- leader \
  --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### 4. Submit a Transfer

```bash
cargo run --bin raftvault-cli -- transfer \
  --endpoint 127.0.0.1:51001 \
  --from 5 \
  --to 15 \
  --amount 2 \
  --client-id 1 \
  --serial 1
```

### 5. Stop the Cluster

```bash
bash scripts/stop_cluster.sh
```

## Testing

For presentation and functional validation, the repository already includes runnable demo scripts.

### `demo.sh`

```bash
bash scripts/demo.sh
```

Covers 12 practical scenarios, including:

- basic intra-shard and cross-shard transfers
- insufficient-funds aborts
- concurrent transactions
- coordinator crash with remaining quorum
- unrelated shard crash
- leader failure and re-election
- Raft majority loss
- data center or destination-shard outage causing 2PC abort

### `demo2.sh`

```bash
bash scripts/demo2.sh
```

Covers advanced recovery behavior, including:

- old leader crash and log catch-up after restart
- duplicate request idempotency
- shard WAL crash recovery
- quorum loss followed by quorum restoration
- new leader replaying decided transactions
- full datastore consistency comparison across coordinators

## CLI Commands

The CLI binary is `raftvault-cli`.

### Find the Raft Leader

```bash
cargo run --bin raftvault-cli -- leader \
  --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### Query Account Balance

```bash
cargo run --bin raftvault-cli -- balance \
  --account 5 \
  --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### Print Committed Datastore Records

```bash
cargo run --bin raftvault-cli -- datastore \
  --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003
```

### Submit a Transfer

```bash
cargo run --bin raftvault-cli -- transfer \
  --endpoint 127.0.0.1:51001 \
  --from 1 \
  --to 11 \
  --amount 10 \
  --client-id 1 \
  --serial 1
```

### Run a Simple Performance Workload

```bash
cargo run --bin raftvault-cli -- perf \
  --endpoint 127.0.0.1:51001 \
  --transactions 100 \
  --concurrency 10
```

## Failure Scenarios

The current implementation and scripts demonstrate the following fault-tolerance behaviors:

- **Leader failure:** followers elect a new leader and continue serving writes
- **Follower crash / restart:** restarted coordinators recover persisted Raft state and catch up missing logs
- **Shard crash:** shard nodes replay WAL records and restore prepared/finalized transaction state
- **Loss of quorum:** writes stop when Raft majority is unavailable
- **Consensus timeout:** isolated leaders eventually abort requests rather than hanging forever
- **Data center outage:** transfers touching unavailable destination shards abort safely
- **Duplicate client submission:** repeated `(client_id, serial_number)` requests return cached results instead of double-applying money movement
- **Recovery replay:** new leaders can replay already-decided transactions to keep local shard replicas aligned

## Why This Works Well for a Course Project

- It demonstrates **two classic distributed protocols in one system**
- It has a **clear separation of concerns** between consensus and transaction execution
- It includes **observable failure drills** through ready-to-run scripts
- It offers both **operator-facing commands** and **implementation-facing Rust modules**
- It is compact enough for presentation, but concrete enough to show real recovery behavior

## Additional References

- CLI walkthrough: [`docs/CLI_DEMO_GUIDE.md`](docs/CLI_DEMO_GUIDE.md)
- Protobuf contract: [`proto/protos/raftvault.proto`](proto/protos/raftvault.proto)
