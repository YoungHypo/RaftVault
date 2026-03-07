#!/bin/bash
# scripts/repro_dc_sync_bug.sh
#
# Reproduce the DC sync bug: When the LEADER DC (coordinator + shards) goes down
# and comes back up, it may not sync transactions that happened while it was offline.
#
# KEY CONDITION: The stopped DC must be the LEADER to trigger leader election and term change.
#
# Expected behavior: After rejoining, the old leader should sync and have consistent data
# Actual bug: Old leader shows stale balance data after rejoining
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║   Reproduce: Leader DC Crash and Rejoin Sync Bug             ║"
echo "║   (Stop the LEADER DC, not a follower DC)                    ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""

# ────────────────────────────────────────────────────────────────────────────
# Step 1: Reset cluster and identify the LEADER
# ────────────────────────────────────────────────────────────────────────────
echo "[Step 1] Reset cluster..."
reset_cluster

LEADER=$(get_leader_endpoint "$COORDS")
[ -z "$LEADER" ] && { echo "[Error] No leader found"; exit 1; }
LEADER_PORT=$(echo "$LEADER" | awk -F: '{print $NF}')
LEADER_DC=$(( LEADER_PORT - 51000 ))
echo "[Leader] Initial leader: $LEADER (DC=${LEADER_DC})"

# ────────────────────────────────────────────────────────────────────────────
# Step 2: Submit first transaction via leader
# ────────────────────────────────────────────────────────────────────────────
echo ""
echo "[Step 2] Submit T1 (account 5 -> account 27, amount=3) via leader..."
cmd_cli transfer --endpoint "$LEADER" --from 5 --to 27 --amount 3 --client-id 1 --serial 1

echo "[Verify] Balance after T1 (all DCs should be consistent):"
cmd_cli balance --account 5  --coordinators "$COORDS"
cmd_cli balance --account 27 --coordinators "$COORDS"

# ────────────────────────────────────────────────────────────────────────────
# Step 3: Stop the LEADER DC entirely (coordinator + all shards)
#         This is the KEY difference - we stop the LEADER, not a random follower!
# ────────────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║  [Step 3] Stop the LEADER DC${LEADER_DC} (not a follower!)            ║"
echo "╚══════════════════════════════════════════════════════════════╝"
"$SCRIPT_DIR/node.sh" stop coordinator "$LEADER_DC"
"$SCRIPT_DIR/node.sh" stop shard "$LEADER_DC" 1
"$SCRIPT_DIR/node.sh" stop shard "$LEADER_DC" 2
"$SCRIPT_DIR/node.sh" stop shard "$LEADER_DC" 3

echo "[Status] After stopping leader DC${LEADER_DC}:"
"$SCRIPT_DIR/node.sh" status

# ────────────────────────────────────────────────────────────────────────────
# Step 4: Wait for NEW leader election (term will increase!)
# ────────────────────────────────────────────────────────────────────────────
echo ""
echo "[Step 4] Wait for new leader election (term will change!)..."
sleep 3
# Build remaining coordinators list dynamically
case $LEADER_DC in
    1) REMAINING_COORDS="$COORD2,$COORD3" ;;
    2) REMAINING_COORDS="$COORD1,$COORD3" ;;
    3) REMAINING_COORDS="$COORD1,$COORD2" ;;
esac
NEW_LEADER=$(wait_leader "$REMAINING_COORDS" 8)
[ -z "$NEW_LEADER" ] && { echo "[Error] No leader after old leader stopped"; exit 1; }
echo "[Leader] NEW leader: $NEW_LEADER (old leader DC${LEADER_DC} is down)"

# ────────────────────────────────────────────────────────────────────────────
# Step 5: Submit second transaction (old leader DC is offline!)
# ────────────────────────────────────────────────────────────────────────────
echo ""
echo "[Step 5] Submit T2 (account 2 -> account 12, amount=3) via NEW leader..."
echo "         (NOTE: Old leader DC${LEADER_DC} is OFFLINE, won't see this!)"
cmd_cli transfer --endpoint "$NEW_LEADER" --from 2 --to 12 --amount 3 --client-id 1 --serial 2

echo "[Verify] Balance after T2 (only remaining DCs respond):"
cmd_cli balance --account 2  --coordinators "$REMAINING_COORDS"
cmd_cli balance --account 12 --coordinators "$REMAINING_COORDS"

# ────────────────────────────────────────────────────────────────────────────
# Step 6: Restart the OLD LEADER DC
# ────────────────────────────────────────────────────────────────────────────
echo ""
echo "[Step 6] Restart OLD LEADER DC${LEADER_DC} (coordinator + 3 shards)..."
"$SCRIPT_DIR/node.sh" start coordinator "$LEADER_DC"
"$SCRIPT_DIR/node.sh" start shard "$LEADER_DC" 1
"$SCRIPT_DIR/node.sh" start shard "$LEADER_DC" 2
"$SCRIPT_DIR/node.sh" start shard "$LEADER_DC" 3

# BUG TRIGGER: Query IMMEDIATELY after restart, NO waiting!
# In original manual test, user didn't wait - this is when bug appeared.
echo "[NO WAIT] Querying immediately (to match manual test conditions)..."

echo "[Status] After restarting DC${LEADER_DC}:"
"$SCRIPT_DIR/node.sh" status

# ────────────────────────────────────────────────────────────────────────────
# Step 7: Check consistency - THIS IS WHERE THE BUG APPEARS
# ────────────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║  [Step 7] CONSISTENCY CHECK - Bug should appear here!        ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""
echo "Expected: All 3 DCs should show the same balance"
echo "  - Account 2:  should be 7  (10 - 3)"
echo "  - Account 12: should be 13 (10 + 3)"
echo ""
echo "Bug: DC${LEADER_DC} (old leader) may show stale values:"
echo "     account 2 = 10, account 12 = 10"
echo ""

echo "[Check Account 2]"
cmd_cli balance --account 2 --coordinators "$COORDS"

echo "[Check Account 12]"
cmd_cli balance --account 12 --coordinators "$COORDS"

echo ""
echo "[Check Datastore - Raft log on each coordinator]"
cmd_cli datastore --coordinators "$COORDS"

echo ""
echo "════════════════════════════════════════════════════════════════"
echo "If DC${LEADER_DC} shows balance=10 while others show 7/13,"
echo "then the bug is reproduced: old leader did not sync T2."
echo ""
echo "KEY: T2 was committed with a NEW term (after leader election)."
echo "     The old leader's shards never received the Decide message."
echo "════════════════════════════════════════════════════════════════"
