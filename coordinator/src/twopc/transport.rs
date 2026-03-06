use async_trait::async_trait;
use proto::raftvault::{
    DecideRequest, DecideResponse, ErrorCode, ErrorDetail, PrepareRequest, PrepareResponse,
    QueryShardBalanceRequest, QueryShardBalanceResponse,
    shard_rpc_client::ShardRpcClient,
};

/// Trait defining the transport layer for communicating with shards.
/// 
/// This abstraction allows for different transport implementations (gRPC, HTTP, etc.)
/// to be plugged into the coordinator. The trait is async and uses tokio for
/// concurrent operations.
#[async_trait]
pub trait ShardTransport: Send + Sync {
    /// Sends a prepare request to a shard.
    async fn prepare(&self, shard_addr: &str, request: PrepareRequest)
    -> Result<PrepareResponse, ErrorDetail>;

    /// Sends a decide request to a shard.
    async fn decide(&self, shard_addr: &str, request: DecideRequest)
    -> Result<DecideResponse, ErrorDetail>;

    /// Queries the current balance of an account from a shard.
    async fn query_balance(&self, shard_addr: &str, account_id: u64)
    -> Result<QueryShardBalanceResponse, ErrorDetail>;
}

/// gRPC-based implementation of the ShardTransport trait.
#[derive(Debug, Default, Clone)]
pub struct GrpcShardTransport;

#[async_trait]
impl ShardTransport for GrpcShardTransport {
    /// Sends a prepare request via gRPC.
    /// 
    /// Establishes a connection to the shard and sends the prepare request.
    /// The connection is created fresh for each call.
    async fn prepare(
        &self,
        shard_addr: &str,
        request: PrepareRequest,
    ) -> Result<PrepareResponse, ErrorDetail> {
        // Format the endpoint URL for the gRPC connection
        let endpoint = format!("http://{shard_addr}");
        // Create a new gRPC client connection
        let mut client = ShardRpcClient::connect(endpoint)
            .await
            .map_err(|e| transport_error(e.to_string()))?;
        // Send the prepare request and get the response
        let response = client
            .prepare(request)
            .await
            .map_err(|e| transport_error(e.to_string()))?;
        Ok(response.into_inner())
    }

    /// Sends a decide request via gRPC.
    /// 
    /// Establishes a connection to the shard and sends the decide request.
    /// The connection is created fresh for each call.
    async fn decide(
        &self,
        shard_addr: &str,
        request: DecideRequest,
    ) -> Result<DecideResponse, ErrorDetail> {
        let endpoint = format!("http://{shard_addr}");
        let mut client = ShardRpcClient::connect(endpoint)
            .await
            .map_err(|e| transport_error(e.to_string()))?;
        let response = client
            .decide(request)
            .await
            .map_err(|e| transport_error(e.to_string()))?;
        Ok(response.into_inner())
    }

    async fn query_balance(
        &self,
        shard_addr: &str,
        account_id: u64,
    ) -> Result<QueryShardBalanceResponse, ErrorDetail> {
        let endpoint = format!("http://{shard_addr}");
        let mut client = ShardRpcClient::connect(endpoint)
            .await
            .map_err(|e| transport_error(e.to_string()))?;
        let response = client
            .query_balance(QueryShardBalanceRequest { account_id })
            .await
            .map_err(|e| transport_error(e.to_string()))?;
        Ok(response.into_inner())
    }
}

/// Creates a transport error detail.
pub(crate) fn transport_error(message: String) -> ErrorDetail {
    ErrorDetail {
        code: ErrorCode::Internal as i32,
        message,
        retriable: true,
    }
}
