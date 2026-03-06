#!/bin/bash
# scripts/lib.sh — RaftVault Common Function Library
# All scripts include this file via source "$(dirname "$0")/lib.sh"

COORD1="127.0.0.1:51001"
COORD2="127.0.0.1:51002"
COORD3="127.0.0.1:51003"
COORDS="$COORD1,$COORD2,$COORD3"
RAFT_PEERS_ENV="401=127.0.0.1:51001,402=127.0.0.1:51002,403=127.0.0.1:51003"

# Call raftvault-cli, --quiet suppresses cargo build output
cmd_cli() {
    cargo run --bin raftvault-cli --quiet -- "$@"
}

# Kill process listening on specified port
kill_port() {
    local port=$1
    local pid
    pid=$(lsof -ti :"$port")
    if [ -n "$pid" ]; then
        kill -9 "$pid" 2>/dev/null || true
    fi
}

# Query leader endpoint from specified coordinator list
# Usage: get_leader_endpoint "127.0.0.1:51001,127.0.0.1:51002"
# Output: "127.0.0.1:51002" or empty string (no leader elected)
get_leader_endpoint() {
    local coordinators=$1
    cmd_cli leader --coordinators "$coordinators" 2>/dev/null \
        | grep "^leader_endpoint:" \
        | awk '{print $NF}'
}

# Return remaining coordinator list based on killed coordinator port
# Usage: get_remaining_coords 51001  ->  "127.0.0.1:51002,127.0.0.1:51003"
get_remaining_coords() {
    local port=$1
    case $port in
        51001) echo "$COORD2,$COORD3" ;;
        51002) echo "$COORD1,$COORD3" ;;
        51003) echo "$COORD1,$COORD2" ;;
        *) echo "Unknown coordinator port: $port" >&2; return 1 ;;
    esac
}

# Poll and wait for leader election, return empty string and exit non-zero on timeout
# Usage: LEADER=$(wait_leader "127.0.0.1:51001,127.0.0.1:51003" 10)
wait_leader() {
    local coords=$1
    local timeout=${2:-10}
    local elapsed=0
    while [ "$elapsed" -lt "$timeout" ]; do
        local ep
        ep=$(get_leader_endpoint "$coords" 2>/dev/null)
        if [ -n "$ep" ]; then
            echo "$ep"
            return 0
        fi
        sleep 1
        elapsed=$((elapsed + 1))
    done
    echo ""
    return 1
}

# Print test case header
print_header() {
    local index=$1
    local name=$2
    local expected=$3
    echo ""
    echo "================================================================================"
    echo "  Test Case $index: $name"
    echo "  Expected: $expected"
    echo "================================================================================"
}

# Clean old data and restart cluster, wait for leader election
reset_cluster() {
    echo "[System] Cleaning and Restarting Cluster..."
    ./scripts/stop_cluster.sh > /dev/null 2>&1 || true
    rm -rf ./data/*.log ./data/*.json
    ./scripts/start_cluster.sh > /dev/null 2>&1
    sleep 4
}

# Start single Coordinator (dc = 1/2/3), keep data directory (append logs with &>>)
# Usage: start_coordinator 1   # Start DC1 coordinator
start_coordinator() {
    local dc=$1
    local node_id=$(( 400 + dc ))
    local port=$(( 51000 + dc ))
    local mapping="1-10=127.0.0.1:510${dc}1,11-20=127.0.0.1:510${dc}2,21-30=127.0.0.1:510${dc}3"
    NODE_ROLE=coordinator NODE_ID=$node_id DC_ID=$dc PORT=$port \
    RAFT_PEERS=$RAFT_PEERS_ENV RAFT_DATA_DIR=./data SHARD_MAPPING=$mapping \
    RUST_LOG=info ./target/debug/coordinator >> "data/coord_${node_id}.log" 2>&1 &
    echo $!
}

# Start single Shard (dc = 1/2/3, shard = 1/2/3), keep data directory (append logs with &>>)
# Usage: start_shard 1 2   # Start DC1 shard2
start_shard() {
    local dc=$1
    local shard=$2
    local node_id=$(( dc * 1000 + 10 + shard ))
    local port=$(( 51000 + dc * 10 + shard ))
    local start=$(( (shard - 1) * 10 + 1 ))
    local end=$(( shard * 10 ))
    NODE_ROLE=shard NODE_ID=$node_id DC_ID=$dc PORT=$port \
    SHARD_ACCOUNT_START=$start SHARD_ACCOUNT_END=$end \
    DATA_DIR=./data RUST_LOG=info ./target/debug/shard >> "data/shard_${node_id}.log" 2>&1 &
    echo $!
}
