use std::time::Duration;

use anyhow::{Result, anyhow};
use proto::raftvault::raft_rpc_client::RaftRpcClient;
use proto::raftvault::{
    AppendEntriesRequest, AppendEntriesResponse, RequestVoteRequest, RequestVoteResponse,
};

/// Send RequestVote RPC to a peer via gRPC.
/// Used by Candidate to request votes from other nodes during election.
/// Includes a 500ms timeout to prevent hanging on unresponsive peers.
pub(super) async fn request_vote_rpc(
    addr: String,
    request: RequestVoteRequest,
) -> Result<RequestVoteResponse> {
    let endpoint = format!("http://{addr}");
    let mut client = RaftRpcClient::connect(endpoint).await?;
    let response = tokio::time::timeout(Duration::from_millis(500), client.request_vote(request))
        .await
        .map_err(|_| anyhow!("request_vote timeout"))??;
    Ok(response.into_inner())
}

/// Send AppendEntries RPC to a peer via gRPC.
/// This is used for both log replication and heartbeat.
/// Includes a 500ms timeout to prevent hanging on unresponsive peers.
pub(super) async fn append_entries_rpc(
    addr: String,
    request: AppendEntriesRequest,
) -> Result<AppendEntriesResponse> {
    let endpoint = format!("http://{addr}");
    let mut client = RaftRpcClient::connect(endpoint).await?;
    let response = tokio::time::timeout(Duration::from_millis(500), client.append_entries(request))
        .await
        .map_err(|_| anyhow!("append_entries timeout"))??;
    Ok(response.into_inner())
}
