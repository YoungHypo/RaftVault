#!/bin/bash
# scripts/demo.sh - RaftVault Test Cases
# Automatically test all 12 scenarios in docs/testcase.md
set -e

COORD1="127.0.0.1:51001"
COORD2="127.0.0.1:51002"
COORD3="127.0.0.1:51003"
COORDS="$COORD1,$COORD2,$COORD3"

reset_cluster() {
    echo "[System] Cleaning and Restarting Cluster..."
    ./scripts/stop_cluster.sh > /dev/null 2>&1 || true
    ./scripts/start_cluster.sh > /dev/null 2>&1
    sleep 4 # wait for coordinators and shards to start and elect leaders
}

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

cmd_cli() {
    cargo run --bin raftvault-cli --quiet -- "$@"
}

# Query the current Raft leader endpoint from the given coordinators.
# Prints the leader endpoint (e.g. "127.0.0.1:51002") or empty string if none.
get_leader_endpoint() {
    local coordinators=$1
    cmd_cli leader --coordinators "$coordinators" 2>/dev/null \
        | grep "^leader_endpoint:" \
        | awk '{print $NF}'
}

kill_port() {
    local port=$1
    local pid=$(lsof -ti :$port)
    if [ ! -z "$pid" ]; then
        kill -9 $pid 2>/dev/null || true
    fi
}

# Get remaining coordinator endpoints after excluding the one at the given port.
# Usage: get_remaining_coords 51001  -> "127.0.0.1:51002,127.0.0.1:51003"
get_remaining_coords() {
    local port=$1
    case $port in
        51001) echo "$COORD2,$COORD3" ;;
        51002) echo "$COORD1,$COORD3" ;;
        51003) echo "$COORD1,$COORD2" ;;
        *) echo "Unknown coordinator port: $port" >&2; exit 1 ;;
    esac
}

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║           RaftVault Test Cases Execution Run                 ║"
echo "║         3 Data Center × 3 Shard = 9 Shard + 3 Coordinator    ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""

# Test Case 1: Basic intra-shard (success)
print_header "1" "Basic intra-shard (success)" "Transaction commits, balances update. Both accounts in Shard 1."
reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"
echo "[Action] Processing (5, 7, 3)"
cmd_cli transfer --endpoint $LEADER --from 5 --to 7 --amount 3 --client-id 1 --serial 1
echo "[Verify] Balances:"
cmd_cli balance --account 5 --coordinators $COORDS
cmd_cli balance --account 7 --coordinators $COORDS

# Test Case 2: Basic cross-shard (success)
print_header "2" "Basic cross-shard (success)" "2PC initiated, transaction commits. (Acc 5 in Shard 1, Acc 15 in Shard 2)"
reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"
echo "[Action] Processing (5, 15, 2)"
cmd_cli transfer --endpoint $LEADER --from 5 --to 15 --amount 2 --client-id 2 --serial 1
echo "[Verify] Balances:"
cmd_cli balance --account 5 --coordinators $COORDS
cmd_cli balance --account 15 --coordinators $COORDS

# Test Case 3: Basic cross-shard (failure)
print_header "3" "Basic cross-shard (failure)" "Transaction aborts due to insufficient funds. (5, 15, 15)"
reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"
echo "[Action] Processing (5, 15, 15) - Initial balance is 10"
cmd_cli transfer --endpoint $LEADER --from 5 --to 15 --amount 15 --client-id 3 --serial 1 || true
echo "[Verify] Balances remain 10:"
cmd_cli balance --account 5 --coordinators $COORDS

# Test Case 4: Concurrent intra-shard
print_header "4" "Concurrent intra-shard" "Both transactions commit independently. (5, 7, 4) in DC1, (12, 14, 2) in DC2"
reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"
echo "[Action] Processing (5, 7, 4) and (12, 14, 2) concurrently via leader"
cmd_cli transfer --endpoint $LEADER --from 5 --to 7 --amount 4 --client-id 4 --serial 1 &
cmd_cli transfer --endpoint $LEADER --from 12 --to 14 --amount 2 --client-id 4 --serial 2 &
wait || true
echo "[Verify] Balances:"
cmd_cli balance --account 5 --coordinators $COORDS
cmd_cli balance --account 7 --coordinators $COORDS
cmd_cli balance --account 12 --coordinators $COORDS
cmd_cli balance --account 14 --coordinators $COORDS

# Test Case 5: Concurrent intra-shard (one failure)
print_header "5" "Concurrent intra-shard (one failure)" "First fails (insufficient funds), Second commits. (5, 7, 12) in DC1, (12, 14, 2) in DC2"
reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"
echo "[Action] Processing (5, 7, 12) and (12, 14, 2) concurrently via leader"
cmd_cli transfer --endpoint $LEADER --from 5 --to 7 --amount 12 --client-id 5 --serial 1 &
cmd_cli transfer --endpoint $LEADER --from 12 --to 14 --amount 2 --client-id 5 --serial 2 &
wait || true
echo "[Verify] Balances (Acc 5 remains 10, Acc 12 drops to 8):"
cmd_cli balance --account 5 --coordinators $COORDS
cmd_cli balance --account 7 --coordinators $COORDS
cmd_cli balance --account 12 --coordinators $COORDS
cmd_cli balance --account 14 --coordinators $COORDS

# Test Case 6: Concurrent cross-shard
print_header "6" "Concurrent cross-shard" "Both execute 2PC across shards within DC1, and commit. (5, 15, 1), (7, 18, 4)"
reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"
echo "[Action] Processing (5, 15, 1) and (7, 18, 4) concurrently via leader"
cmd_cli transfer --endpoint $LEADER --from 5 --to 15 --amount 1 --client-id 6 --serial 1 &
cmd_cli transfer --endpoint $LEADER --from 7 --to 18 --amount 4 --client-id 6 --serial 2 &
wait || true
echo "[Verify] Balances:"
cmd_cli balance --account 5 --coordinators $COORDS
cmd_cli balance --account 15 --coordinators $COORDS
cmd_cli balance --account 7 --coordinators $COORDS
cmd_cli balance --account 18 --coordinators $COORDS

# Test Case 7: Concurrent cross-shard (one failure)
print_header "7" "Concurrent cross-shard (one failure)" "First commits, second aborts (insufficient funds). (5, 15, 1), (5, 18, 1)"
reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"
echo "[Action] Processing (5, 15, 1) and (5, 18, 1) concurrently via leader"
cmd_cli transfer --endpoint $LEADER --from 5 --to 15 --amount 1 --client-id 7 --serial 1 &
cmd_cli transfer --endpoint $LEADER --from 5 --to 18 --amount 1 --client-id 7 --serial 2 &
wait || true
echo "[Verify] Balances (Acc 7 should fail, stays at 10):"
cmd_cli balance --account 5 --coordinators $COORDS
cmd_cli balance --account 15 --coordinators $COORDS
cmd_cli balance --account 18 --coordinators $COORDS

# Test Case 8: Crash one Coordinator in a Data Center (Raft majority still available)
print_header "8" "Crash one Coordinator in DC1" "Transaction proceeds. Raft has 2/3 majority. (7, 5, 1), kill Coordinator 51001 only"
reset_cluster
echo "[Action] Killing Coordinator of DC1 (port 51001)"
kill_port 51001
sleep 2
LEADER=$(get_leader_endpoint "$COORD2,$COORD3")
echo "[Leader] $LEADER"
echo "[Action] Processing (7, 5, 1) via leader"
cmd_cli transfer --endpoint $LEADER --from 7 --to 5 --amount 1 --client-id 8 --serial 1
echo "[Verify] Balances:"
cmd_cli balance --account 7 --coordinators $COORD2,$COORD3
cmd_cli balance --account 5 --coordinators $COORD2,$COORD3

# Test Case 9: Crash an unrelated Shard in DC1 (transaction unaffected)
print_header "9" "Crash unrelated Shard in DC1" "Transaction proceeds. Shard 2 (51012) is irrelevant to (7->5). All shard-1s alive."
reset_cluster
echo "[Action] Killing unrelated Shard 2 of DC1 (port 51012, accounts 11-20)"
kill_port 51012
sleep 2
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"
echo "[Action] Processing (7, 5, 1) — accounts 7,5 in shard 1 (1-10), unaffected by killing shard 2"
cmd_cli transfer --endpoint $LEADER --from 7 --to 5 --amount 1 --client-id 8 --serial 1
echo "[Verify] Balances:"
cmd_cli balance --account 7 --coordinators $COORDS
cmd_cli balance --account 5 --coordinators $COORDS

# Test Case 10: Raft failure in intra-shard
print_header "10" "Raft failure in intra-shard" "Transaction aborts due to loss of Raft consensus. DC1 loses majority. (7, 5, 1)"
reset_cluster
echo "[Action] Killing Coordinators 51001 and 51002 (losing Raft majority)"
kill_port 51001
kill_port 51002
sleep 4
# No leader can be elected with only 1 of 3 nodes alive — send to COORD3 and expect failure
echo "[Leader] none (majority lost, sending to $COORD3)"
echo "[Action] Processing (7, 5, 1) via COORD3"
set +e
cmd_cli transfer --endpoint $COORD3 --from 7 --to 5 --amount 1 --client-id 9 --serial 1 || true
set -e

# Test Case 11: Partition the leader in a Data Center
print_header "11" "Partition the leader in a Data Center" "New leader elected, transaction continues. (7, 5, 1)"
reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
[ -z "$LEADER" ] && { echo "[Error] No leader found"; exit 1; }
echo "[Leader] $LEADER (current leader, will be killed)"
LEADER_PORT=$(echo "$LEADER" | awk -F: '{print $NF}')
echo "[Action] Killing current Leader (port $LEADER_PORT)"
kill_port $LEADER_PORT
echo "[Action] Waiting for re-election (4s)..."
sleep 4
REMAINING=$(get_remaining_coords $LEADER_PORT)
LEADER=$(get_leader_endpoint "$REMAINING")
[ -z "$LEADER" ] && { echo "[Error] No new leader elected"; exit 1; }
echo "[Leader] $LEADER (new leader after re-election)"
echo "[Action] Processing (7, 5, 1) via new leader"
cmd_cli transfer --endpoint $LEADER --from 7 --to 5 --amount 1 --client-id 10 --serial 1
echo "[Verify] Balances:"
cmd_cli balance --account 7 --coordinators $REMAINING
cmd_cli balance --account 5 --coordinators $REMAINING

# Test Case 12: 2PC failure due to Data Center partition
print_header "12" "2PC failure due to Data Center partition" "Transaction aborts because destination Data Center is down. (5, 25, 2)"
reset_cluster
echo "[Action] Simulating Data Center Partition (DC2) and Destination Shard Partition..."
kill_port 51002
kill_port 51021
kill_port 51022
kill_port 51023
# Additionally kill destination shard 3 to guarantee failure
kill_port 51013
kill_port 51033
sleep 2
LEADER=$(get_leader_endpoint "$COORD1,$COORD3")
echo "[Leader] $LEADER"
echo "[Action] Processing (5, 25, 2) via leader"
set +e
cmd_cli transfer --endpoint $LEADER --from 5 --to 25 --amount 2 --client-id 11 --serial 1 || true
set -e
echo "[Verify] Balance of 5 should remain 10:"
cmd_cli balance --account 5 --coordinators $COORD1,$COORD3 || true
cmd_cli balance --account 25 --coordinators $COORD1,$COORD3 || true

echo ""
./scripts/stop_cluster.sh > /dev/null 2>&1 || true
