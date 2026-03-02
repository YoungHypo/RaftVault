use std::collections::HashMap;

use proto::domain::{TransferCommand, TxIdentity};

use super::error::EngineError;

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

/// PreparedRecord represents a transaction that has completed the prepare phase.
/// 
/// This record is stored until a decision (commit/abort) is received.
/// It contains all information needed to either apply or rollback the transaction.
#[derive(Debug, Clone)]
pub struct PreparedRecord {
    /// Transaction identity
    pub id: TxIdentity,
    /// The transfer command to execute if committed
    pub transfer: TransferCommand,
    /// List of account IDs that are locked by this transaction
    pub locked_accounts: Vec<u64>,
    /// Unix timestamp when the lease expires
    pub lease_deadline_unix_ms: u64,
}

/// LockRecord represents an active lock on an account.
/// 
/// Each locked account has a record showing which transaction owns the lock
/// and when the lease expires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockRecord {
    /// The transaction that owns this lock
    pub owner: TxIdentity,
    /// Unix timestamp when this lock expires
    pub lease_deadline_unix_ms: u64,
}

/// BalanceStore manages account balances within a shard.
/// 
/// This is a simple key-value store mapping account IDs to their balances.
/// All balance operations use checked arithmetic to prevent overflow.
#[derive(Debug, Default, Clone)]
pub struct BalanceStore {
    /// Internal storage for account balances
    balances: HashMap<u64, u64>,
}

impl BalanceStore {
    /// Creates a BalanceStore from a HashMap of account balances.
    pub fn from_balances(balances: HashMap<u64, u64>) -> Self {
        Self { balances }
    }

    /// Checks if an account exists in the balance store.
    pub fn has_account(&self, account_id: u64) -> bool {
        self.balances.contains_key(&account_id)
    }

    /// Gets the balance of an account.
    pub fn get(&self, account_id: u64) -> Option<u64> {
        self.balances.get(&account_id).copied()
    }

    /// Transfers funds between two accounts.
    /// 
    /// This is the core operation executed when a transaction is committed.
    /// Uses checked arithmetic to prevent overflow/underflow.
    pub fn transfer(
        &mut self,
        from_account: u64,
        to_account: u64,
        amount: u64,
    ) -> Result<(), EngineError> {
        // Validate accounts are different
        if from_account == to_account {
            return Err(EngineError::InvalidTransfer(
                "from_account and to_account must be different",
            ));
        }
        // Get source balance
        let from_balance = self
            .balances
            .get(&from_account)
            .copied()
            .ok_or(EngineError::AccountNotFound {
                account_id: from_account,
            })?;
        // Check sufficient funds
        if from_balance < amount {
            return Err(EngineError::InsufficientFunds {
                account_id: from_account,
                balance: from_balance,
                required: amount,
            });
        }
        // Get destination balance
        let to_balance = self
            .balances
            .get(&to_account)
            .copied()
            .ok_or(EngineError::AccountNotFound {
                account_id: to_account,
            })?;

        // Use checked arithmetic to prevent overflow
        let new_from = from_balance
            .checked_sub(amount)
            .ok_or(EngineError::ArithmeticOverflow)?;
        let new_to = to_balance
            .checked_add(amount)
            .ok_or(EngineError::ArithmeticOverflow)?;
        // Apply the transfer
        self.balances.insert(from_account, new_from);
        self.balances.insert(to_account, new_to);
        Ok(())
    }
}

/// LockTable manages locks on accounts within a shard.
/// 
/// The lock table ensures that only one transaction can modify a given account
/// at any time. This prevents race conditions and ensures consistency.
#[derive(Debug, Default, Clone)]
pub struct LockTable {
    /// Maps account IDs to their lock records
    locks_by_account: HashMap<u64, LockRecord>,
}

impl LockTable {
    /// Acquires locks on multiple accounts for a transaction.
    /// 
    /// This method attempts to acquire locks on all specified accounts.
    /// If any account is already locked by a different transaction, the
    /// entire operation fails (no partial locks are acquired).
    /// 
    /// The accounts are sorted internally to prevent deadlocks.
    /// 
    /// # Arguments
    /// * `owner` - The transaction requesting the locks
    /// * `account_ids` - List of accounts to lock
    /// * `lease_deadline_unix_ms` - When the locks expire
    /// 
    /// # Returns
    /// Ok(locked_accounts) on success, Err(EngineError) on failure
    pub fn acquire_many(
        &mut self,
        owner: &TxIdentity,
        account_ids: &[u64],
        lease_deadline_unix_ms: u64,
    ) -> Result<Vec<u64>, EngineError> {
        // Sort accounts to ensure consistent lock ordering
        let ordered = super::ordered_accounts(account_ids);
        
        // First pass: check for conflicts without modifying state
        for account_id in &ordered {
            if let Some(existing) = self.locks_by_account.get(account_id) {
                // If locked by a different transaction, fail
                if existing.owner != *owner {
                    return Err(EngineError::LockConflict {
                        account_id: *account_id,
                        owner_tx_id: existing.owner.tx_id.clone(),
                    });
                }
            }
        }
        
        // Second pass: acquire all locks
        for account_id in &ordered {
            self.locks_by_account.insert(
                *account_id,
                LockRecord {
                    owner: owner.clone(),
                    lease_deadline_unix_ms,
                },
            );
        }
        Ok(ordered)
    }

    /// Renews the lease on already-locked accounts.
    /// 
    /// Used when a prepared transaction receives a new prepare request
    /// with an extended deadline.
    pub fn renew_many(
        &mut self,
        owner: &TxIdentity,
        account_ids: &[u64],
        lease_deadline_unix_ms: u64,
    ) -> Result<(), EngineError> {
        let ordered = super::ordered_accounts(account_ids);
        for account_id in &ordered {
            // Must hold the lock to renew it
            let Some(existing) = self.locks_by_account.get_mut(account_id) else {
                return Err(EngineError::LockNotOwned {
                    account_id: *account_id,
                });
            };
            // Verify ownership
            if existing.owner != *owner {
                return Err(EngineError::LockNotOwned {
                    account_id: *account_id,
                });
            }
            // Update expiration
            existing.lease_deadline_unix_ms = lease_deadline_unix_ms;
        }
        Ok(())
    }

    /// Releases locks on multiple accounts.
    /// 
    /// Only the owner of a lock can release it. Other transactions
    /// attempting to release locks they don't own are ignored.
    pub fn release_many(&mut self, owner: &TxIdentity, account_ids: &[u64]) {
        for account_id in super::ordered_accounts(account_ids) {
            // Only remove if we own the lock
            if let Some(existing) = self.locks_by_account.get(&account_id) {
                if existing.owner == *owner {
                    self.locks_by_account.remove(&account_id);
                }
            }
        }
    }
}

/// Result of a successful prepare operation.
/// 
/// - `Prepared`: The transaction was newly prepared and locks were acquired
/// - `AlreadyPrepared`: The same transaction was already prepared, lease was renewed
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrepareStatus {
    Prepared,
    AlreadyPrepared,
}

/// Result of a successful decide operation.
/// 
/// - `Applied`: The decision was applied (transfer executed or locks released)
/// - `AlreadyApplied`: The same decision was already applied (idempotent)
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecideStatus {
    Applied,
    AlreadyApplied,
}
