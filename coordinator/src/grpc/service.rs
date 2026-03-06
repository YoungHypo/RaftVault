use std::sync::Arc;

use common::config::NodeConfig;
use proto::domain::{SubmitTransfer, ValidationError};
use proto::raftvault::client_api_server::ClientApi;
use proto::raftvault::health_server::Health;
use proto::raftvault::raft_rpc_server::RaftRpc;
use proto::raftvault::{
    AppendEntriesRequest, AppendEntriesResponse, BalanceSnapshot, ErrorCode, ErrorDetail,
    HealthCheckRequest, HealthCheckResponse, QueryBalanceRequest, QueryBalanceResponse,
    QueryDatastoreRequest, QueryDatastoreResponse, QueryLeaderRequest, QueryLeaderResponse,
    RequestVoteRequest, RequestVoteResponse, SubmitTransferRequest, SubmitTransferResponse,
};
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use crate::raft::types::RaftCommand;
use crate::twopc::TwoPhaseCoordinator;

#[derive(Clone)]
pub(crate) struct CoordinatorService {
    pub raft_tx: mpsc::Sender<RaftCommand>,
    pub config: NodeConfig,
    pub twopc: Arc<TwoPhaseCoordinator>,
}

#[tonic::async_trait]
impl Health for CoordinatorService {
    async fn check(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        Ok(Response::new(HealthCheckResponse {
            service: "coordinator".to_string(),
            status: "SERVING".to_string(),
            node_id: self.config.node_id,
            dc_id: self.config.dc_id,
        }))
    }
}

#[tonic::async_trait]
impl RaftRpc for CoordinatorService {
    async fn request_vote(
        &self,
        request: Request<RequestVoteRequest>,
    ) -> Result<Response<RequestVoteResponse>, Status> {
        let (tx, rx) = oneshot::channel();
        self.raft_tx
            .send(RaftCommand::RpcRequestVote {
                request: request.into_inner(),
                reply: tx,
            })
            .await
            .map_err(|_| Status::unavailable("raft actor unavailable"))?;
        let response = rx
            .await
            .map_err(|_| Status::internal("failed to receive raft vote result"))?;
        Ok(Response::new(response))
    }

    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<AppendEntriesResponse>, Status> {
        let (tx, rx) = oneshot::channel();
        self.raft_tx
            .send(RaftCommand::RpcAppendEntries {
                request: request.into_inner(),
                reply: tx,
            })
            .await
            .map_err(|_| Status::unavailable("raft actor unavailable"))?;
        let response = rx
            .await
            .map_err(|_| Status::internal("failed to receive append result"))?;
        Ok(Response::new(response))
    }
}

#[tonic::async_trait]
impl ClientApi for CoordinatorService {
    async fn submit_transfer(
        &self,
        request: Request<SubmitTransferRequest>,
    ) -> Result<Response<SubmitTransferResponse>, Status> {
        let parsed: SubmitTransfer = request
            .into_inner()
            .try_into()
            .map_err(|e: ValidationError| Status::invalid_argument(e.to_string()))?;

        let (tx, rx) = oneshot::channel();
        self.raft_tx
            .send(RaftCommand::SubmitTransfer {
                transfer: parsed.transfer,
                reply: tx,
            })
            .await
            .map_err(|_| Status::unavailable("raft actor unavailable"))?;

        let result = rx
            .await
            .map_err(|_| Status::internal("failed to receive submit result"))?;

        match result {
            Ok((id, cached)) => Ok(Response::new(SubmitTransferResponse {
                accepted: true,
                id: Some(id),
                error: None,
                cached,
            })),
            Err(error) => Ok(Response::new(SubmitTransferResponse {
                accepted: false,
                id: None,
                error: Some(error),
                cached: false,
            })),
        }
    }

    /// QueryBalance: looks up the account's shard from account_to_shard mapping, then calls
    /// the shard's QueryBalance RPC to get the current balance.
    async fn query_balance(
        &self,
        request: Request<QueryBalanceRequest>,
    ) -> Result<Response<QueryBalanceResponse>, Status> {
        let account_id = request.into_inner().account_id;

        // Look up shard address for this account
        let shard_addr = match self.twopc.options.account_to_shard.get(&account_id) {
            Some(addr) => addr.clone(),
            None => {
                return Ok(Response::new(QueryBalanceResponse {
                    snapshots: vec![],
                    error: Some(ErrorDetail {
                        code: ErrorCode::InvalidArgument as i32,
                        message: format!("no shard mapping found for account {}", account_id),
                        retriable: false,
                    }),
                }));
            }
        };

        // Query balance from the shard via gRPC
        match self.twopc.transport.query_balance(&shard_addr, account_id).await {
            Ok(resp) if resp.found => Ok(Response::new(QueryBalanceResponse {
                snapshots: vec![BalanceSnapshot {
                    node_id: self.config.node_id,
                    dc_id: self.config.dc_id,
                    account_id,
                    balance: resp.balance,
                }],
                error: None,
            })),
            Ok(_) => Ok(Response::new(QueryBalanceResponse {
                snapshots: vec![],
                error: Some(ErrorDetail {
                    code: ErrorCode::InvalidArgument as i32,
                    message: format!("account {} not found in shard", account_id),
                    retriable: false,
                }),
            })),
            Err(err) => Ok(Response::new(QueryBalanceResponse {
                snapshots: vec![],
                error: Some(err),
            })),
        }
    }

    async fn query_datastore(
        &self,
        _request: Request<QueryDatastoreRequest>,
    ) -> Result<Response<QueryDatastoreResponse>, Status> {
        let (tx, rx) = oneshot::channel();
        self.raft_tx
            .send(RaftCommand::QueryDatastore { reply: tx })
            .await
            .map_err(|_| Status::unavailable("raft actor unavailable"))?;
        let records = rx
            .await
            .map_err(|_| Status::internal("failed to receive datastore result"))?;

        Ok(Response::new(QueryDatastoreResponse {
            records,
            error: None,
        }))
    }

    async fn query_leader(
        &self,
        _request: Request<QueryLeaderRequest>,
    ) -> Result<Response<QueryLeaderResponse>, Status> {
        let (tx, rx) = oneshot::channel();
        self.raft_tx
            .send(RaftCommand::QueryLeader { reply: tx })
            .await
            .map_err(|_| Status::unavailable("raft actor unavailable"))?;
        let resp = rx
            .await
            .map_err(|_| Status::internal("failed to receive leader info"))?;
        Ok(Response::new(resp))
    }
}
