#!/bin/bash
# scripts/stop_cluster.sh
set -e

echo "Stopping RaftVault cluster..."
pkill -f 'target/debug/shard' || true
pkill -f 'target/debug/coordinator' || true
echo "Check complete. All nodes should be stopped."
