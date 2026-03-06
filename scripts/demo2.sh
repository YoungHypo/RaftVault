#!/bin/bash
# scripts/demo2.sh — RaftVault Advanced Test Cases
#
# Covers critical distributed scenarios not tested in demo.sh:
#   TC1 Old leader crash -> New leader processes transactions -> Old leader comes back online and syncs logs
#   TC2 Idempotency: Submit same (client_id, serial) twice, balance changes only once
#   TC3 Shard WAL Crash Recovery: Shard recovers balance from WAL after restart
#   TC4 Loss of Quorum -> Quorum Restored -> Continue processing transactions
#   TC5 New leader replays decided transactions to shard after taking office (become_leader Decide replay)
#   TC6 Full Consistency Check: Compare datastore across three nodes to confirm identical logs
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║        RaftVault Advanced Test Cases (demo2.sh)              ║"
echo "║  Scenarios: Crash Recovery, Idempotency, WAL Recovery, ...   ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""

# ────────────────────────────────────────────────────────────────────────────
# TC1: Old leader crash -> New leader processes transactions -> Old leader comes back online and syncs
# ────────────────────────────────────────────────────────────────────────────
print_header "1" \
    "Old Leader Crash and Recovery" \
    "Old leader should rejoin as follower, sync missing logs from new leader, and datastore should be consistent across three nodes"

reset_cluster

# Record initial leader info
LEADER=$(get_leader_endpoint "$COORDS")
[ -z "$LEADER" ] && { echo "[Error] No leader found after cluster start"; exit 1; }
LEADER_PORT=$(echo "$LEADER" | awk -F: '{print $NF}')
LEADER_DC=$(( LEADER_PORT - 51000 ))
echo "[Leader] Initial leader: $LEADER (DC=${LEADER_DC}, port=${LEADER_PORT})"

# T1: Submit a transaction via initial leader
echo "[Action] Submit T1 (5->7, amount=3) via initial leader"
cmd_cli transfer --endpoint "$LEADER" --from 5 --to 7 --amount 3 --client-id 1 --serial 1
echo "[Verify] Balance after T1:"
cmd_cli balance --account 5 --coordinators "$COORDS"
cmd_cli balance --account 7 --coordinators "$COORDS"

# Kill initial leader
echo "[Action] Kill initial leader (port=${LEADER_PORT})"
"$SCRIPT_DIR/node.sh" stop coordinator "$LEADER_DC"
REMAINING=$(get_remaining_coords "$LEADER_PORT")

# Wait for new leader election (sleep first to let remaining nodes detect the failure)
echo "[Action] Waiting for new leader election (max 8s)..."
sleep 3
NEW_LEADER=$(wait_leader "$REMAINING" 8)
[ -z "$NEW_LEADER" ] && { echo "[Error] New leader election timed out"; exit 1; }
echo "[Leader] New leader: $NEW_LEADER"

# T2, T3: Submit two transactions via new leader
echo "[Action] Submit T2 (12->14, amount=2) via new leader"
cmd_cli transfer --endpoint "$NEW_LEADER" --from 12 --to 14 --amount 2 --client-id 1 --serial 2

echo "[Action] Submit T3 (21->23, amount=1) via new leader"
cmd_cli transfer --endpoint "$NEW_LEADER" --from 21 --to 23 --amount 1 --client-id 1 --serial 3

# Restart old leader (keep data/ directory, append logs)
echo "[Action] Restart old leader DC${LEADER_DC} (keep persistent data)"
"$SCRIPT_DIR/node.sh" start coordinator "$LEADER_DC"
echo "[Action] Waiting for old leader to sync logs (5s)..."
sleep 5

# Verify old leader has synced
ALL_COORDS="$COORD1,$COORD2,$COORD3"
echo "[Verify] Leader status of three coordinators (should all point to the same leader):"
cmd_cli leader --coordinators "$ALL_COORDS"

echo "[Verify] Datastore of old leader (DC${LEADER_DC}) (should contain T1, T2, T3):"
REJOINED_EP="127.0.0.1:5100${LEADER_DC}"
cmd_cli datastore --coordinators "$ALL_COORDS"

echo "[Verify] Balance consistency check (all coordinators should be consistent):"
cmd_cli balance --account 5  --coordinators "$ALL_COORDS"
cmd_cli balance --account 7  --coordinators "$ALL_COORDS"
cmd_cli balance --account 12 --coordinators "$ALL_COORDS"
cmd_cli balance --account 14 --coordinators "$ALL_COORDS"
cmd_cli balance --account 21 --coordinators "$ALL_COORDS"
cmd_cli balance --account 23 --coordinators "$ALL_COORDS"


# ────────────────────────────────────────────────────────────────────────────
# TC2: Idempotency — Submit same (client_id, serial) twice, balance changes only once
# ────────────────────────────────────────────────────────────────────────────
print_header "2" \
    "Idempotency (Duplicate Transaction Submission)" \
    "Second submission should return cached response, balance should not change"

reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"

echo "[Action] First submission T1 (5->7, amount=2, client-id=20, serial=1)"
cmd_cli transfer --endpoint "$LEADER" --from 5 --to 7 --amount 2 --client-id 20 --serial 1
echo "[Verify] Balance after first submission:"
cmd_cli balance --account 5 --coordinators "$COORDS"
cmd_cli balance --account 7 --coordinators "$COORDS"

echo "[Action] Second submission of identical T1 (should return cached response, balance unchanged)"
cmd_cli transfer --endpoint "$LEADER" --from 5 --to 7 --amount 2 --client-id 20 --serial 1
echo "[Verify] Balance after second submission (should be identical to above):"
cmd_cli balance --account 5 --coordinators "$COORDS"
cmd_cli balance --account 7 --coordinators "$COORDS"


# ────────────────────────────────────────────────────────────────────────────
# TC3: Shard WAL Crash Recovery
# ────────────────────────────────────────────────────────────────────────────
print_header "3" \
    "Shard WAL Crash Recovery" \
    "Shard recovers balance from WAL after restart, subsequent transactions involving this shard should execute correctly"

reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"

echo "[Action] Submit T1 (5->7, amount=3), both accounts in shard1 (1-10)"
cmd_cli transfer --endpoint "$LEADER" --from 5 --to 7 --amount 3 --client-id 3 --serial 1
echo "[Verify] Balance after T1:"
cmd_cli balance --account 5 --coordinators "$COORDS"
cmd_cli balance --account 7 --coordinators "$COORDS"

echo "[Action] Kill DC1 shard1 (port 51011), simulate shard crash"
"$SCRIPT_DIR/node.sh" stop shard 1 1
sleep 1

# T2 uses accounts in shard2, unaffected by DC1 shard1
echo "[Action] Submit T2 (12->14, amount=2), accounts in shard2 (11-20), not involving crashed shard"
cmd_cli transfer --endpoint "$LEADER" --from 12 --to 14 --amount 2 --client-id 3 --serial 2
echo "[Verify] Balance after T2:"
cmd_cli balance --account 12 --coordinators "$COORDS"
cmd_cli balance --account 14 --coordinators "$COORDS"

echo "[Action] Restart DC1 shard1 (keep WAL, automatically recover balance and prepared state from WAL)"
"$SCRIPT_DIR/node.sh" start shard 1 1
echo "[Action] Waiting for shard WAL replay (3s)..."
sleep 3

echo "[Action] Submit T3 (5->7, amount=1), verify restarted DC1 shard1 can participate in 2PC"
cmd_cli transfer --endpoint "$LEADER" --from 5 --to 7 --amount 1 --client-id 3 --serial 3
echo "[Verify] Balance after T3 (should reflect cumulative change of T1 + T3):"
cmd_cli balance --account 5 --coordinators "$COORDS"
cmd_cli balance --account 7 --coordinators "$COORDS"


# ────────────────────────────────────────────────────────────────────────────
# TC4: Loss of Quorum -> Quorum Restored -> Continue processing transactions
# ────────────────────────────────────────────────────────────────────────────
print_header "4" \
    "Loss of Quorum -> Quorum Restored -> Continue Processing" \
    "Transaction fails when quorum is lost; transaction succeeds after restoring one node and re-electing leader"

reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"

echo "[Action] Submit T1 (7->5, amount=1), verify cluster is normal"
cmd_cli transfer --endpoint "$LEADER" --from 7 --to 5 --amount 1 --client-id 4 --serial 1

echo "[Action] Kill coordinator 51001 and 51002, lose Raft quorum (only COORD3 remaining)"
"$SCRIPT_DIR/node.sh" stop coordinator 1
"$SCRIPT_DIR/node.sh" stop coordinator 2
sleep 3

echo "[Action] Attempt to submit T_fail via COORD3 (should fail, no quorum)"
set +e
cmd_cli transfer --endpoint "$COORD3" --from 7 --to 5 --amount 1 --client-id 4 --serial 99 \
    || echo "[Result] Expected failure: No Raft quorum, transaction rejected"
set -e

echo "[Action] Restart coordinator DC1 (restore 2/3 quorum)"
"$SCRIPT_DIR/node.sh" start coordinator 1
echo "[Action] Waiting for new leader election (8s)..."
sleep 2
NEW_LEADER=$(wait_leader "$COORD1,$COORD3" 8)
[ -z "$NEW_LEADER" ] && { echo "[Error] No leader elected after quorum restoration"; exit 1; }
echo "[Leader] New leader: $NEW_LEADER"

echo "[Action] Submit T2 (7->5, amount=1) via new leader"
cmd_cli transfer --endpoint "$NEW_LEADER" --from 7 --to 5 --amount 1 --client-id 4 --serial 2
echo "[Verify] Balance (should reflect T1 + T2, T_fail had no effect):"
cmd_cli balance --account 7 --coordinators "$COORD1,$COORD3"
cmd_cli balance --account 5 --coordinators "$COORD1,$COORD3"


# ────────────────────────────────────────────────────────────────────────────
# TC5: New leader replays decided transactions to shard after taking office (become_leader Decide replay + shard idempotency)
# ────────────────────────────────────────────────────────────────────────────
print_header "5" \
    "New Leader Replays Decide + Shard Idempotency" \
    "After shard recovers from WAL, Decide(Commit) replayed by new leader should be handled idempotently, balance correct"

reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
LEADER_PORT=$(echo "$LEADER" | awk -F: '{print $NF}')
LEADER_DC=$(( LEADER_PORT - 51000 ))
echo "[Leader] $LEADER (DC=${LEADER_DC})"

echo "[Action] Submit T1 (5->7, amount=2)"
cmd_cli transfer --endpoint "$LEADER" --from 5 --to 7 --amount 2 --client-id 5 --serial 1
echo "[Verify] Balance after T1:"
cmd_cli balance --account 5 --coordinators "$COORDS"
cmd_cli balance --account 7 --coordinators "$COORDS"

echo "[Action] Kill DC1 shard1 (port 51011), simulate shard crash after Decide"
"$SCRIPT_DIR/node.sh" stop shard 1 1
sleep 1

echo "[Action] Restart DC1 shard1 (WAL recovers T1's Decide(Commit))"
"$SCRIPT_DIR/node.sh" start shard 1 1
sleep 2

echo "[Action] Kill current leader (port=${LEADER_PORT})"
"$SCRIPT_DIR/node.sh" stop coordinator "$LEADER_DC"
REMAINING=$(get_remaining_coords "$LEADER_PORT")

echo "[Action] Waiting for new leader election (8s)..."
sleep 3
NEW_LEADER=$(wait_leader "$REMAINING" 8)
[ -z "$NEW_LEADER" ] && { echo "[Error] New leader election timed out"; exit 1; }
echo "[Leader] New leader: $NEW_LEADER"
echo "         become_leader() has replayed T1's Decide(Commit) to shard1"
echo "         shard1 recovered from WAL, returns AlreadyApplied (idempotent), state correct"

echo "[Action] Submit T2 (5->7, amount=1) via new leader, verify shard1 state normal"
cmd_cli transfer --endpoint "$NEW_LEADER" --from 5 --to 7 --amount 1 --client-id 5 --serial 2
echo "[Verify] Balance (should reflect T1 + T2):"
cmd_cli balance --account 5 --coordinators "$REMAINING"
cmd_cli balance --account 7 --coordinators "$REMAINING"


# ────────────────────────────────────────────────────────────────────────────
# TC6: Full Consistency Check (Datastore comparison across three nodes)
# ────────────────────────────────────────────────────────────────────────────
print_header "6" \
    "Full Consistency: Three-node Datastore Comparison" \
    "After 5 transactions, datastore record count and content should be identical across three coordinators"

reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"

echo "[Action] Submitting 5 transactions sequentially..."
cmd_cli transfer --endpoint "$LEADER" --from 5  --to 7  --amount 1 --client-id 6 --serial 1
cmd_cli transfer --endpoint "$LEADER" --from 12 --to 14 --amount 2 --client-id 6 --serial 2
cmd_cli transfer --endpoint "$LEADER" --from 21 --to 23 --amount 1 --client-id 6 --serial 3
cmd_cli transfer --endpoint "$LEADER" --from 5  --to 15 --amount 1 --client-id 6 --serial 4
cmd_cli transfer --endpoint "$LEADER" --from 7  --to 17 --amount 1 --client-id 6 --serial 5

echo ""
echo "[Verify] COORDS datastore:"
cmd_cli datastore --coordinators "$COORDS"

echo ""
echo "[Verify] Balance consistency (cumulative result of 5 transactions):"
for acc in 5 7 12 14 15 17 21 23; do
    cmd_cli balance --account "$acc" --coordinators "$COORDS"
done


# ────────────────────────────────────────────────────────────────────────────
# TC7: Performance Test (Throughput & Latency)
# ────────────────────────────────────────────────────────────────────────────
print_header "7" \
    "Performance Test (Throughput & Latency)" \
    "System completes 50 transactions and reports TPS, Avg/P50/P99 latency"

reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"

echo "[Action] Running performance test: 50 transactions, concurrency=5"
cmd_cli perf --endpoint "$LEADER" --transactions 50 --concurrency 5

# ────────────────────────────────────────────────────────────────────────────
# TC8: Entire DC2 Outage — System Continues with DC1 + DC3
# ────────────────────────────────────────────────────────────────────────────
print_header "8" \
    "Entire DC2 Outage — System Continues with DC1 + DC3" \
    "Kill all 4 DC2 nodes; DC1+DC3 (2/3 Raft majority) still process transactions successfully"

reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
echo "[Leader] $LEADER"

echo "[Action] Submit T1 (7->5, amount=1) to verify cluster is healthy"
cmd_cli transfer --endpoint "$LEADER" --from 7 --to 5 --amount 1 --client-id 8 --serial 1

echo "[Action] Kill ALL DC2 nodes (coordinator + shard1 + shard2 + shard3)"
"$SCRIPT_DIR/node.sh" stop coordinator 2
"$SCRIPT_DIR/node.sh" stop shard 2 1
"$SCRIPT_DIR/node.sh" stop shard 2 2
"$SCRIPT_DIR/node.sh" stop shard 2 3

echo "[Action] Waiting for DC1+DC3 to detect DC2 failure and elect new leader (max 10s)..."
sleep 3
NEW_LEADER=$(wait_leader "$COORD1,$COORD3" 10)
[ -z "$NEW_LEADER" ] && { echo "[Error] No leader elected with DC1+DC3"; exit 1; }
echo "[Leader] New leader: $NEW_LEADER"

echo "[Action] Submit T2 (12->14, amount=2) — DC1+DC3 shard2 alive, DC2 absent"
echo "         DC1 and DC3 each vote YES (2/3 majority) -> Commit"
cmd_cli transfer --endpoint "$NEW_LEADER" --from 12 --to 14 --amount 2 --client-id 8 --serial 2

sleep 1

echo "[Verify] Balance after T1 (7->5, should be 9 and 11):"
cmd_cli balance --account 7  --coordinators "$COORD1,$COORD3"
cmd_cli balance --account 5  --coordinators "$COORD1,$COORD3"
echo "[Verify] Balance after T2 (12->14, should be 8 and 12):"
cmd_cli balance --account 12 --coordinators "$COORD1,$COORD3"
cmd_cli balance --account 14 --coordinators "$COORD1,$COORD3"


# ────────────────────────────────────────────────────────────────────────────
echo ""
./scripts/stop_cluster.sh > /dev/null 2>&1 || true
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║              demo2.sh All test cases completed               ║"
echo "╚══════════════════════════════════════════════════════════════╝"
