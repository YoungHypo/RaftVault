#!/bin/bash
# scripts/start_cluster.sh
set -e

# Build all binaries
echo "Building binaries..."
cargo build --bins

mkdir -p ./data
# Clean old data if needed (comment out if you want to test persistence)
rm -f ./data/*.json ./data/*.log

# Start 9 Shards (3 datacenters, 3 shards each)
echo "Starting Shards..."
for DC in 1 2 3; do
    for SHARD in 1 2 3; do
        NODE_ID=$(( DC * 1000 + 10 + SHARD ))
        PORT=$(( 51000 + DC * 10 + SHARD ))
        
        # Accounts range:
        # Shard 1: 1-10
        # Shard 2: 11-20
        # Shard 3: 21-30
        START=$(( (SHARD-1) * 10 + 1 ))
        END=$(( SHARD * 10 ))

        echo "  -> Shard node_id=$NODE_ID port=$PORT accounts=$START-$END"
        NODE_ROLE=shard NODE_ID=$NODE_ID DC_ID=$DC PORT=$PORT \
        SHARD_ACCOUNT_START=$START SHARD_ACCOUNT_END=$END \
        DATA_DIR=./data \
        RUST_LOG=info \
        ./target/debug/shard &> data/shard_${NODE_ID}.log &
    done
done

sleep 2

echo "Starting Coordinators..."
RAFT_PEERS="401=127.0.0.1:51001,402=127.0.0.1:51002,403=127.0.0.1:51003"
for DC in 1 2 3; do
    NODE_ID=$(( 400 + DC ))
    PORT=$(( 51000 + DC ))
    # Each DC's coordinator routes to its local shards
    MAPPING="1-10=127.0.0.1:510${DC}1,11-20=127.0.0.1:510${DC}2,21-30=127.0.0.1:510${DC}3"
    
    echo "  -> Coordinator node_id=$NODE_ID port=$PORT (DC=$DC)"
    NODE_ROLE=coordinator NODE_ID=$NODE_ID DC_ID=$DC PORT=$PORT \
    RAFT_PEERS=$RAFT_PEERS \
    RAFT_DATA_DIR=./data \
    SHARD_MAPPING=$MAPPING \
    RUST_LOG=info \
    ./target/debug/coordinator &> data/coord_${NODE_ID}.log &
done

echo ""
echo "Querying Raft leader (waiting for leader election)..."
sleep 2
cargo run -q --bin raftvault-cli -- leader \
    --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003

echo ""
echo "======================================================================================================================"
echo "Cluster is running!"
echo "Data and Logs are stored in ./data"
echo "You can now run CLI commands, for example:"
echo "  cargo run --bin raftvault-cli -- transfer --endpoint 127.0.0.1:51001 --from 5 --to 15 --amount 2 --serial 1"
echo "  cargo run --bin raftvault-cli -- balance --account 5 --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003"
echo "  cargo run --bin raftvault-cli -- leader --coordinators 127.0.0.1:51001,127.0.0.1:51002,127.0.0.1:51003"
echo "======================================================================================================================"
echo ""
echo "To shut down the cluster, run:"
echo "  ./scripts/stop_cluster.sh"
