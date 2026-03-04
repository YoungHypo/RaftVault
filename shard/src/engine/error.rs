use proto::raftvault::{Decision, ErrorCode, ErrorDetail};

/// EngineError represents all possible errors that can occur during
/// shard engine operations (prepare/decide phases).
/// 
/// These errors are categorized into:
/// - Account errors: AccountNotFound, InsufficientFunds
/// - Lock errors: LockConflict, LockNotOwned
/// - Transaction errors: TxNotFound, TxAlreadyFinalized, DecisionMismatch, PrepareConflict
/// - Arithmetic errors: ArithmeticOverflow, InvalidTransfer
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineError {
    /// Raised when attempting to access an account that doesn't exist
    AccountNotFound {
        account_id: u64,
    },
    /// Raised when an account has insufficient balance for a transfer
    InsufficientFunds {
        account_id: u64,
        balance: u64,
        required: u64,
    },
    /// Raised when trying to acquire a lock on an account already locked by another transaction
    LockConflict {
        account_id: u64,
        owner_tx_id: String,
    },
    /// Raised when trying to release or renew a lock not owned by the current transaction
    LockNotOwned {
        account_id: u64,
    },
    /// Raised when a prepared transaction cannot be found during decide phase
    TxNotFound {
        tx_id: String,
    },
    /// Raised when attempting to prepare/decide a transaction that is already finalized
    TxAlreadyFinalized {
        tx_id: String,
        decision: Decision,
    },
    /// Raised when the decision doesn't match what's already recorded for a transaction
    DecisionMismatch {
        tx_id: String,
        existing: Decision,
        requested: Decision,
    },
    /// Raised when a prepare request conflicts with existing state
    PrepareConflict {
        tx_id: String,
        reason: &'static str,
    },
    /// Raised when arithmetic operations on balances overflow
    ArithmeticOverflow,
    /// Raised when transfer parameters are invalid
    InvalidTransfer(&'static str),
    /// Raised when WAL append fails
    WalError(String),
}

impl EngineError {
    /// Maps the error type to a gRPC error code for client handling.
    pub fn code(&self) -> ErrorCode {
        match self {
            Self::AccountNotFound { .. } => ErrorCode::TxNotFound,
            Self::InsufficientFunds { .. } => ErrorCode::InsufficientFunds,
            Self::LockConflict { .. } | Self::LockNotOwned { .. } => ErrorCode::LockConflict,
            Self::TxNotFound { .. } => ErrorCode::TxNotFound,
            Self::TxAlreadyFinalized { .. }
            | Self::DecisionMismatch { .. }
            | Self::PrepareConflict { .. } => ErrorCode::InvalidArgument,
            Self::ArithmeticOverflow => ErrorCode::Internal,
            Self::InvalidTransfer(_) => ErrorCode::InvalidArgument,
            Self::WalError(_) => ErrorCode::Internal,
        }
    }

    /// Determines if this error is retriable (i.e., the operation might succeed on retry).
    /// 
    /// Retriable errors include lock conflicts, transaction not found, and arithmetic overflow.
    /// Non-retriable errors include account not found, insufficient funds, and invalid arguments.
    pub fn retriable(&self) -> bool {
        matches!(
            self,
            Self::LockConflict { .. }
                | Self::LockNotOwned { .. }
                | Self::TxNotFound { .. }
                | Self::ArithmeticOverflow
        )
    }

    /// Converts the error to an ErrorDetail protobuf message for transmission to clients.
    pub fn to_error_detail(&self) -> ErrorDetail {
        ErrorDetail {
            code: self.code() as i32,
            message: self.to_string(),
            retriable: self.retriable(),
        }
    }
}

/// Provides human-readable formatting for EngineError.
impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AccountNotFound { account_id } => write!(f, "account {account_id} not found"),
            Self::InsufficientFunds {
                account_id,
                balance,
                required,
            } => write!(
                f,
                "insufficient funds for account {account_id}: balance={balance}, required={required}"
            ),
            Self::LockConflict {
                account_id,
                owner_tx_id,
            } => write!(
                f,
                "lock conflict on account {account_id}, owned by tx {owner_tx_id}"
            ),
            Self::LockNotOwned { account_id } => {
                write!(f, "lock on account {account_id} is not owned by this transaction")
            }
            Self::TxNotFound { tx_id } => write!(f, "tx {tx_id} not found"),
            Self::TxAlreadyFinalized { tx_id, decision } => {
                write!(f, "tx {tx_id} already finalized as {decision:?}")
            }
            Self::DecisionMismatch {
                tx_id,
                existing,
                requested,
            } => write!(
                f,
                "tx {tx_id} already decided as {existing:?}, cannot apply {requested:?}"
            ),
            Self::PrepareConflict { tx_id, reason } => {
                write!(f, "prepare conflict for tx {tx_id}: {reason}")
            }
            Self::ArithmeticOverflow => write!(f, "balance arithmetic overflow"),
            Self::InvalidTransfer(msg) => write!(f, "{msg}"),
            Self::WalError(msg) => write!(f, "WAL error: {msg}"),
        }
    }
}

/// Enables EngineError to be used as a standard error type.
/// 
/// This allows EngineError to be used with anyhow, std::error::Error chaining,
/// and other error handling frameworks.
impl std::error::Error for EngineError {}
