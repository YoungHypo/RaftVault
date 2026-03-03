use thiserror::Error;

use crate::raftvault;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxIdentity {
    pub tx_id: String,
    pub raft_index: u64,
    pub raft_term: u64,
}

/// TxKey uniquely identifies a transaction within the shard.
/// 
/// The combination of tx_id, raft_index, and raft_term ensures that
/// each distinct transaction proposal has a unique key, even if the
/// same transaction ID is reused after a crash.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TxKey {
    /// Unique transaction identifier from the client
    pub tx_id: String,
    /// Raft log index at which this transaction was proposed
    pub raft_index: u64,
    /// Raft term when this transaction was proposed
    pub raft_term: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferCommand {
    pub tx_id: String,
    pub from_account: u64,
    pub to_account: u64,
    pub amount: u64,
    pub client_id: u64,
    pub serial_number: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitTransfer {
    pub transfer: TransferCommand,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    pub code: raftvault::ErrorCode,
    pub message: String,
    pub retriable: bool,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ValidationError {
    #[error("field '{0}' must be non-empty")]
    Empty(&'static str),
    #[error("field '{0}' must be greater than zero")]
    Zero(&'static str),
    #[error("from_account and to_account must be different")]
    SameAccount,
    #[error("invalid enum value for '{field}': {value}")]
    InvalidEnum { field: &'static str, value: i32 },
}

impl TryFrom<raftvault::TxIdentity> for TxIdentity {
    type Error = ValidationError;

    fn try_from(value: raftvault::TxIdentity) -> Result<Self, Self::Error> {
        if value.tx_id.trim().is_empty() {
            return Err(ValidationError::Empty("tx_id"));
        }
        if value.raft_index == 0 {
            return Err(ValidationError::Zero("raft_index"));
        }
        if value.raft_term == 0 {
            return Err(ValidationError::Zero("raft_term"));
        }
        Ok(Self {
            tx_id: value.tx_id,
            raft_index: value.raft_index,
            raft_term: value.raft_term,
        })
    }
}

impl From<TxIdentity> for raftvault::TxIdentity {
    fn from(value: TxIdentity) -> Self {
        Self {
            tx_id: value.tx_id,
            raft_index: value.raft_index,
            raft_term: value.raft_term,
        }
    }
}

/// Converts a TxIdentity to a TxKey for use as a map key.
impl From<&TxIdentity> for TxKey {
    fn from(value: &TxIdentity) -> Self {
        Self {
            tx_id: value.tx_id.clone(),
            raft_index: value.raft_index,
            raft_term: value.raft_term,
        }
    }
}

impl TryFrom<raftvault::Transfer> for TransferCommand {
    type Error = ValidationError;

    fn try_from(value: raftvault::Transfer) -> Result<Self, Self::Error> {
        if value.tx_id.trim().is_empty() {
            return Err(ValidationError::Empty("tx_id"));
        }
        if value.from_account == 0 {
            return Err(ValidationError::Zero("from_account"));
        }
        if value.to_account == 0 {
            return Err(ValidationError::Zero("to_account"));
        }
        if value.amount == 0 {
            return Err(ValidationError::Zero("amount"));
        }
        if value.client_id == 0 {
            return Err(ValidationError::Zero("client_id"));
        }
        if value.serial_number == 0 {
            return Err(ValidationError::Zero("serial_number"));
        }
        if value.from_account == value.to_account {
            return Err(ValidationError::SameAccount);
        }

        Ok(Self {
            tx_id: value.tx_id,
            from_account: value.from_account,
            to_account: value.to_account,
            amount: value.amount,
            client_id: value.client_id,
            serial_number: value.serial_number,
        })
    }
}

impl From<TransferCommand> for raftvault::Transfer {
    fn from(value: TransferCommand) -> Self {
        Self {
            tx_id: value.tx_id,
            from_account: value.from_account,
            to_account: value.to_account,
            amount: value.amount,
            client_id: value.client_id,
            serial_number: value.serial_number,
        }
    }
}

impl TryFrom<raftvault::SubmitTransferRequest> for SubmitTransfer {
    type Error = ValidationError;

    fn try_from(value: raftvault::SubmitTransferRequest) -> Result<Self, Self::Error> {
        let transfer = value
            .transfer
            .ok_or(ValidationError::Empty("transfer"))?
            .try_into()?;
        Ok(Self { transfer })
    }
}

impl From<SubmitTransfer> for raftvault::SubmitTransferRequest {
    fn from(value: SubmitTransfer) -> Self {
        Self {
            transfer: Some(value.transfer.into()),
        }
    }
}

impl TryFrom<raftvault::ErrorDetail> for ApiError {
    type Error = ValidationError;

    fn try_from(value: raftvault::ErrorDetail) -> Result<Self, Self::Error> {
        let code = raftvault::ErrorCode::try_from(value.code).map_err(|_| {
            ValidationError::InvalidEnum {
                field: "ErrorDetail.code",
                value: value.code,
            }
        })?;
        Ok(Self {
            code,
            message: value.message,
            retriable: value.retriable,
        })
    }
}

impl From<ApiError> for raftvault::ErrorDetail {
    fn from(value: ApiError) -> Self {
        Self {
            code: value.code as i32,
            message: value.message,
            retriable: value.retriable,
        }
    }
}
