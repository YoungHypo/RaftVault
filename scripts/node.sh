#!/bin/bash
# scripts/node.sh — RaftVault Single Node Manual Control Tool
#
# Usage:
#   ./scripts/node.sh start coordinator <dc>        Start DC<dc> coordinator (1/2/3)
#   ./scripts/node.sh stop  coordinator <dc>        Stop DC<dc> coordinator
#   ./scripts/node.sh start shard <dc> <shard>      Start DC<dc> shard<shard> (1/2/3)
#   ./scripts/node.sh stop  shard <dc> <shard>      Stop DC<dc> shard<shard>
#   ./scripts/node.sh status                        List all running coordinator and shard processes
#
# Examples:
#   ./scripts/node.sh stop  coordinator 1           # Stop DC1 coordinator (port 51001)
#   ./scripts/node.sh start coordinator 1           # Restart DC1 coordinator (keep data/)
#   ./scripts/node.sh stop  shard 2 3               # Stop DC2 shard3 (port 51023)
#   ./scripts/node.sh start shard 1 1               # Restart DC1 shard1 (WAL recovery)

set -e
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

usage() {
    sed -n '2,14p' "$0" | sed 's/^# //'
    exit 1
}

cmd_start_coordinator() {
    local dc=$1
    local node_id=$(( 400 + dc ))
    local port=$(( 51000 + dc ))
    echo "[node.sh] Starting coordinator DC${dc} (node_id=${node_id}, port=${port})..."
    local pid
    pid=$(start_coordinator "$dc")
    echo "[node.sh] PID=$pid — logs: data/coord_${node_id}.log"
}

cmd_stop_coordinator() {
    local dc=$1
    local port=$(( 51000 + dc ))
    echo "[node.sh] Stopping coordinator DC${dc} (port=${port})..."
    kill_port "$port"
    echo "[node.sh] Done."
}

cmd_start_shard() {
    local dc=$1
    local shard=$2
    local node_id=$(( dc * 1000 + 10 + shard ))
    local port=$(( 51000 + dc * 10 + shard ))
    echo "[node.sh] Starting shard DC${dc}/Shard${shard} (node_id=${node_id}, port=${port})..."
    local pid
    pid=$(start_shard "$dc" "$shard")
    echo "[node.sh] PID=$pid — logs: data/shard_${node_id}.log"
}

cmd_stop_shard() {
    local dc=$1
    local shard=$2
    local port=$(( 51000 + dc * 10 + shard ))
    echo "[node.sh] Stopping shard DC${dc}/Shard${shard} (port=${port})..."
    kill_port "$port"
    echo "[node.sh] Done."
}

cmd_status() {
    echo "=== Running Coordinators ==="
    printf "%-8s %-8s %-10s\n" "DC" "Port" "PID"
    for dc in 1 2 3; do
        local port=$(( 51000 + dc ))
        local pid
        pid=$(lsof -ti :"$port" 2>/dev/null || true)
        if [ -n "$pid" ]; then
            printf "%-8s %-8s %-10s\n" "$dc" "$port" "$pid"
        else
            printf "%-8s %-8s %-10s\n" "$dc" "$port" "(stopped)"
        fi
    done
    echo ""
    echo "=== Running Shards ==="
    printf "%-8s %-8s %-8s %-10s\n" "DC" "Shard" "Port" "PID"
    for dc in 1 2 3; do
        for shard in 1 2 3; do
            local port=$(( 51000 + dc * 10 + shard ))
            local pid
            pid=$(lsof -ti :"$port" 2>/dev/null || true)
            if [ -n "$pid" ]; then
                printf "%-8s %-8s %-8s %-10s\n" "$dc" "$shard" "$port" "$pid"
            else
                printf "%-8s %-8s %-8s %-10s\n" "$dc" "$shard" "$port" "(stopped)"
            fi
        done
    done
}

# ── Main Entry Point ──────────────────────────────────────────────────────────

ACTION=${1:-}
TYPE=${2:-}

case "$ACTION" in
    start)
        case "$TYPE" in
            coordinator)
                [ -z "${3:-}" ] && { echo "Error: dc required"; usage; }
                cmd_start_coordinator "$3"
                ;;
            shard)
                [ -z "${3:-}" ] || [ -z "${4:-}" ] && { echo "Error: dc and shard required"; usage; }
                cmd_start_shard "$3" "$4"
                ;;
            *) echo "Error: unknown type '$TYPE'"; usage ;;
        esac
        ;;
    stop)
        case "$TYPE" in
            coordinator)
                [ -z "${3:-}" ] && { echo "Error: dc required"; usage; }
                cmd_stop_coordinator "$3"
                ;;
            shard)
                [ -z "${3:-}" ] || [ -z "${4:-}" ] && { echo "Error: dc and shard required"; usage; }
                cmd_stop_shard "$3" "$4"
                ;;
            *) echo "Error: unknown type '$TYPE'"; usage ;;
        esac
        ;;
    status)
        cmd_status
        ;;
    *)
        usage
        ;;
esac
