#!/bin/bash
# scripts/demo_timeout.sh - Verify leader-side consensus timeout abort path
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║           RaftVault Consensus Timeout Verification          ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""

print_header "T" "Leader-side consensus timeout" \
    "Leader accepts request, cannot reach Raft/2PC majority, aborts with TIMEOUT, then a later transaction commits after quorum is restored"

reset_cluster
LEADER=$(get_leader_endpoint "$COORDS")
[ -z "$LEADER" ] && { echo "[Error] No leader found"; exit 1; }
LEADER_PORT=$(echo "$LEADER" | awk -F: '{print $NF}')
LEADER_DC=$(( LEADER_PORT - 51000 ))

FOLLOWER_DCS=()
for dc in 1 2 3; do
    if [ "$dc" -ne "$LEADER_DC" ]; then
        FOLLOWER_DCS+=("$dc")
    fi
done

echo "[Leader] $LEADER (DC=${LEADER_DC})"
echo "[Action] Stop both follower coordinators so the leader cannot reach majority"
for dc in "${FOLLOWER_DCS[@]}"; do
    "$SCRIPT_DIR/node.sh" stop coordinator "$dc"
done
sleep 1

echo "[Action] Submit T_timeout (5->15, amount=2) to isolated leader"
set +e
TIMEOUT_OUTPUT=$(cmd_cli transfer --endpoint "$LEADER" --from 5 --to 15 --amount 2 --client-id 99 --serial 1 2>&1)
TIMEOUT_STATUS=$?
set -e
echo "$TIMEOUT_OUTPUT"

if [ "$TIMEOUT_STATUS" -eq 0 ]; then
    echo "[Error] Expected timeout abort, but transfer succeeded"
    exit 1
fi
if ! echo "$TIMEOUT_OUTPUT" | grep -q "\[code=8\]"; then
    echo "[Error] Expected TIMEOUT error code (8), got different failure"
    exit 1
fi

echo "[Verify] Balance remains unchanged on isolated leader:"
cmd_cli balance --account 5 --coordinators "$LEADER"
cmd_cli balance --account 15 --coordinators "$LEADER"

echo "[Action] Restore one follower coordinator to recover quorum"
"$SCRIPT_DIR/node.sh" start coordinator "${FOLLOWER_DCS[0]}"
sleep 3

AVAILABLE_COORDS="$LEADER,127.0.0.1:5100${FOLLOWER_DCS[0]}"
NEW_LEADER=$(wait_leader "$AVAILABLE_COORDS" 8)
[ -z "$NEW_LEADER" ] && { echo "[Error] No leader elected after quorum restoration"; exit 1; }
echo "[Leader] $NEW_LEADER"

echo "[Action] Submit T_recover (5->15, amount=2) after quorum restoration"
cmd_cli transfer --endpoint "$NEW_LEADER" --from 5 --to 15 --amount 2 --client-id 99 --serial 2

echo "[Verify] Balances reflect only the recovered transaction (no stale lock from timeout path):"
cmd_cli balance --account 5 --coordinators "$AVAILABLE_COORDS"
cmd_cli balance --account 15 --coordinators "$AVAILABLE_COORDS"

echo ""
echo "[Result] Consensus timeout path verified."
./scripts/stop_cluster.sh > /dev/null 2>&1 || true
