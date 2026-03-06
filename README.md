# RaftVault

Phase 2 baseline for a Rust distributed system using `tokio` + `tonic`.

## Workspace Layout

- `common/`: shared config, errors, telemetry
- `proto/`: protobuf definitions and generated gRPC code
- `coordinator/`: coordinator service (Health + RaftRpc + ClientApi)
- `shard/`: shard service (Health RPC)
- `tests/`: workspace smoke tests

## Quick Start

```bash
cargo check --workspace
cargo test --workspace
```

Run services manually:

```bash
RAFT_PEERS="2=127.0.0.1:50052,3=127.0.0.1:50053" \
RAFT_DATA_DIR=target/raft-data \
NODE_ROLE=coordinator NODE_ID=1 DC_ID=1 PORT=50051 cargo run -p coordinator

RAFT_PEERS="1=127.0.0.1:50051,3=127.0.0.1:50053" \
RAFT_DATA_DIR=target/raft-data \
NODE_ROLE=coordinator NODE_ID=2 DC_ID=2 PORT=50052 cargo run -p coordinator

RAFT_PEERS="1=127.0.0.1:50051,2=127.0.0.1:50052" \
RAFT_DATA_DIR=target/raft-data \
NODE_ROLE=coordinator NODE_ID=3 DC_ID=3 PORT=50053 cargo run -p coordinator

NODE_ROLE=shard NODE_ID=11 DC_ID=1 PORT=50061 cargo run -p shard
```

Or run helper script:

```bash
bash scripts/start_phase0.sh
```

## Coordinator RPCs

Coordinator exposes:

- `Health.Check`
- `RaftRpc.RequestVote`
- `RaftRpc.AppendEntries`
- `ClientApi.SubmitTransfer`
- `ClientApi.QueryDatastore`

Shard exposes:

- `Health.Check`

## Test Coverage

- `tests/tests/smoke_health.rs`
  - coordinator + shard 启动与健康检查
- `tests/tests/raft_phase2.rs`
  - 3 节点选主
  - leader 故障后重选
  - 日志复制与多数提交可见性

运行：

```bash
cargo test --workspace
```
