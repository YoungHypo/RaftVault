//! Shard Engine: Core state machine for handling transactions.
//!
//! This module provides the main engine for processing prepare/decide
//! operations on a shard, including locking and balance management.

mod error;
mod types;
pub mod wal;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;

use proto::domain::{TransferCommand, TxIdentity};
use proto::raftvault::Decision;
pub use error::EngineError;
pub use types::{
    BalanceStore, DecideStatus, LockRecord, LockTable, PrepareStatus, PreparedRecord, TxKey,
};
use wal::{ShardWal, ShardWalRecord, WalPreparedRecord};

pub use common::time::now_unix_ms;

/// ShardEngine is the core state machine for handling transactions on a single shard.
/// 
pub struct ShardEngine {
    /// Storage for account balances
    pub(crate) balances: BalanceStore,
    /// Table tracking which accounts are locked by which transactions
    pub(crate) lock_table: LockTable,
    /// Transactions that have been prepared (first phase complete)
    pub(crate) prepared: HashMap<TxKey, PreparedRecord>,
    /// Completed transactions with their final decision
    pub(crate) finalized: HashMap<TxKey, Decision>,
    /// Write-Ahead Log
    wal: ShardWal,
}

impl ShardEngine {
    /// Creates a new ShardEngine with the given initial account balances.
    pub fn new(initial_balances: HashMap<u64, u64>, node_id: u64, data_dir: &std::path::Path) -> anyhow::Result<Self> {
        let wal_path = data_dir.join(format!("wal_{}.log", node_id));
        if !data_dir.exists() {
            std::fs::create_dir_all(data_dir).ok();
        }
        let wal = ShardWal::new(&wal_path)?;

        let mut engine = Self {
            balances: BalanceStore::from_balances(initial_balances),
            lock_table: LockTable::default(),
            prepared: HashMap::new(),
            finalized: HashMap::new(),
            wal,
        };
        ShardWal::replay(&wal_path, &mut engine)?;
        Ok(engine)
    }

    pub(crate) fn reconstruct_balance(&mut self, account_id: u64, amount: u64) {
        self.balances.set_balance(account_id, amount);
    }
    
    pub(crate) fn reconstruct_prepare(&mut self, record: PreparedRecord) {
        for account in &record.locked_accounts {
            self.lock_table.acquire_many(&record.id, &[*account], record.lease_deadline_unix_ms).ok();
        }
        let key = TxKey::from(&record.id);
        self.prepared.insert(key, record);
    }

    /// Prepares a transaction for execution (first phase of two-phase commit).
    /// 
    /// This method:
    /// 1. Validates the transfer parameters (non-zero amount, different accounts)
    /// 2. Checks if the transaction was already finalized
    /// 3. Verifies all involved accounts exist
    /// 4. For new preparations: checks balance and acquires locks
    /// 5. For existing preparations: renews locks if same transaction
    /// 
    /// # Arguments
    /// * `id` - Transaction identity (includes tx_id, raft_index, raft_term)
    /// * `tx` - The transfer command (from_account, to_account, amount)
    /// * `prepare_deadline_unix_ms` - Lease expiration timestamp
    /// 
    /// # Returns
    /// - `Ok(PrepareStatus::Prepared)` - Transaction prepared successfully
    /// - `Ok(PrepareStatus::AlreadyPrepared)` - Same transaction already prepared
    /// - `Err(EngineError)` - Preparation failed
    pub fn prepare(
        &mut self,
        id: TxIdentity,
        tx: TransferCommand,
        prepare_deadline_unix_ms: u64,
    ) -> Result<PrepareStatus, EngineError> {
        // Validate transfer amount is non-zero
        if tx.amount == 0 {
            return Err(EngineError::InvalidTransfer(
                "amount must be greater than zero",
            ));
        }
        // Validate source and destination accounts are different
        if tx.from_account == tx.to_account {
            return Err(EngineError::InvalidTransfer(
                "from_account and to_account must be different",
            ));
        }
        let key = TxKey::from(&id);
        // Check if transaction is already finalized (committed or aborted)
        if let Some(existing_decision) = self.finalized.get(&key) {
            return Err(EngineError::TxAlreadyFinalized {
                tx_id: id.tx_id,
                decision: *existing_decision,
            });
        }

        // Collect only accounts that belong to this shard
        let mut involved_accounts = Vec::new();
        if self.balances.has_account(tx.from_account) {
            involved_accounts.push(tx.from_account);
        }
        if self.balances.has_account(tx.to_account) {
            involved_accounts.push(tx.to_account);
        }

        // If this shard doesn't own any of the accounts, reject
        if involved_accounts.is_empty() {
            return Err(EngineError::InvalidTransfer(
                "shard does not own any accounts in this transaction",
            ));
        }

        // Sort accounts to ensure consistent lock ordering (prevents deadlocks)
        let lock_accounts = ordered_accounts(&involved_accounts);

        // Check if this transaction was already prepared - if so, renew the lease
        if let Some(existing) = self.prepared.get_mut(&key) {
            // Verify the transfer payload matches to prevent conflicts
            if existing.transfer != tx {
                return Err(EngineError::PrepareConflict {
                    tx_id: id.tx_id,
                    reason: "transfer payload does not match existing prepared record",
                });
            }
            // Renew the lease on the locked accounts
            self.lock_table
                .renew_many(&id, &existing.locked_accounts, prepare_deadline_unix_ms)?;
            existing.lease_deadline_unix_ms = prepare_deadline_unix_ms;
            return Ok(PrepareStatus::AlreadyPrepared);
        }

        // Check if source account has sufficient balance (only if it belongs to this shard)
        if self.balances.has_account(tx.from_account) {
            let source_account_balance = self
                .balances
                .get(tx.from_account)
                .unwrap();
            if source_account_balance < tx.amount {
                return Err(EngineError::InsufficientFunds {
                    account_id: tx.from_account,
                    balance: source_account_balance,
                    required: tx.amount,
                });
            }
        }

        // Acquire locks on all involved accounts
        let locked_accounts =
            self.lock_table
                .acquire_many(&id, &lock_accounts, prepare_deadline_unix_ms)?;
                
        let prepared_record = PreparedRecord {
            id,
            transfer: tx,
            locked_accounts,
            lease_deadline_unix_ms: prepare_deadline_unix_ms,
        };
        
        // Append to WAL before saving to memory
        let wal_record = ShardWalRecord::Prepare(WalPreparedRecord::from(&prepared_record));
        self.wal.append(wal_record).map_err(|e| EngineError::WalError(e.to_string()))?;

        // Store the prepared record
        self.prepared.insert(key, prepared_record);
        Ok(PrepareStatus::Prepared)
    }

    /// Decides the outcome of a prepared transaction (second phase of two-phase commit).
    /// 
    /// This method:
    /// 1. Checks if transaction was already finalized
    /// 2. Removes the prepared record
    /// 3. If commit: transfers the balance
    /// 4. If abort: releases locks without changes
    /// 5. Records the final decision
    /// 
    /// # Arguments
    /// * `id` - Transaction identity
    /// * `decision` - The decision (Commit or Abort)
    /// 
    /// # Returns
    /// - `Ok(DecideStatus::Applied)` - Decision applied successfully
    /// - `Ok(DecideStatus::AlreadyApplied)` - Same decision already applied
    /// - `Err(EngineError)` - Decision application failed
    pub fn decide(
        &mut self,
        id: TxIdentity,
        decision: Decision,
    ) -> Result<DecideStatus, EngineError> {
        let key = TxKey::from(&id);
        // Check if transaction is already finalized
        if let Some(existing_decision) = self.finalized.get(&key) {
            // If same decision, this is a no-op (idempotent)
            if *existing_decision == decision {
                return Ok(DecideStatus::AlreadyApplied);
            }
            // Different decision is an error
            return Err(EngineError::DecisionMismatch {
                tx_id: id.tx_id,
                existing: *existing_decision,
                requested: decision,
            });
        }

        // Remove the prepared record - this ensures idempotency
        let prepared = self
            .prepared
            .remove(&key)
            .ok_or(EngineError::TxNotFound { tx_id: id.tx_id.clone() })?;
            
        // Append Decide to WAL
        let wal_record = ShardWalRecord::Decide((&id).into(), decision as i32);
        self.wal.append(wal_record).map_err(|e| EngineError::WalError(e.to_string()))?;

        // Apply the decision
        match decision {
            Decision::Commit => {
                // Execute the balance transfer
                self.balances.transfer(
                    prepared.transfer.from_account,
                    prepared.transfer.to_account,
                    prepared.transfer.amount,
                )?;
            }
            Decision::Abort => {
                // Abort releases locks without making changes
            }
            _ => {
                // Unknown decisions are treated as no-ops
            }
        }
        // Release all locks held by this transaction
        self.lock_table
            .release_many(&prepared.id, &prepared.locked_accounts);
        // Record the final decision
        self.finalized.insert(key, decision);
        Ok(DecideStatus::Applied)
    }

    /// Sweeps (cleans up) expired prepared transactions.
    /// 
    /// This method is called periodically by the lease reaper to clean up
    /// prepared transactions whose leases have expired. Expired transactions
    /// are automatically aborted (locks released, decision recorded as Abort).
    pub fn sweep_expired(&mut self, now_unix_ms: u64) -> usize {
        let expired_keys = self
            .prepared
            .iter()
            .filter(|(_, record)| record.lease_deadline_unix_ms <= now_unix_ms)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        let mut reclaimed = 0usize;
        for key in expired_keys {
            if let Some(record) = self.prepared.remove(&key) {
                if let Err(e) = self.wal.append(ShardWalRecord::Decide((&record.id).into(), Decision::Abort as i32)) {
                    tracing::error!(error = %e, "failed to append sweep Abort to WAL");
                }
                self.lock_table
                    .release_many(&record.id, &record.locked_accounts);
                self.finalized.insert(key, Decision::Abort);
                reclaimed += 1;
            }
        }
        reclaimed
    }

    /// Gets the current balance of an account.
    pub fn balance_of(&self, account_id: u64) -> Option<u64> {
        self.balances.get(account_id)
    }
}

/// ShardEngineHandle provides thread-safe access to the ShardEngine.
/// 
/// This handle wraps the engine in a Mutex and Arc for safe concurrent access
/// from multiple async tasks. All operations are serialized through the mutex.
#[derive(Clone)]
pub struct ShardEngineHandle {
    /// Thread-safe reference to the shard engine
    inner: Arc<Mutex<ShardEngine>>,
}

impl ShardEngineHandle {
    /// Creates a new ShardEngineHandle with the given initial balances.
    pub fn new(initial_balances: HashMap<u64, u64>, node_id: u64, data_dir: &std::path::Path) -> anyhow::Result<Self> {
        Ok(Self {
            inner: Arc::new(Mutex::new(ShardEngine::new(initial_balances, node_id, data_dir)?)),
        })
    }

    /// Asynchronously prepares a transaction.
    pub async fn prepare(
        &self,
        id: TxIdentity,
        tx: TransferCommand,
        prepare_deadline_unix_ms: u64,
    ) -> Result<PrepareStatus, EngineError> {
        let mut guard = self.inner.lock().await;
        guard.prepare(id, tx, prepare_deadline_unix_ms)
    }

    /// Safely fetches the balance of an account.
    pub async fn balance_of(&self, account_id: u64) -> Option<u64> {
        let guard = self.inner.lock().await;
        guard.balance_of(account_id)
    }

    /// Asynchronously decides the outcome of a transaction.
    pub async fn decide(
        &self,
        id: TxIdentity,
        decision: Decision,
    ) -> Result<DecideStatus, EngineError> {
        let mut guard = self.inner.lock().await;
        guard.decide(id, decision)
    }

    /// Asynchronously sweeps expired transactions.
    pub async fn sweep_expired(&self, now_unix_ms: u64) -> usize {
        let mut guard = self.inner.lock().await;
        guard.sweep_expired(now_unix_ms)
    }

    /// Spawns a background task that periodically sweeps expired leases.
    /// 
    /// The reaper runs indefinitely until aborted. It wakes up at the specified
    /// interval and aborts any prepared transactions whose leases have expired.
    pub fn spawn_lease_reaper(self, interval: Duration) -> tokio::task::JoinHandle<()> {
        use common::time::now_unix_ms;

        // Spawn background task that periodically cleans up expired transactions
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;
                let reclaimed = self.sweep_expired(now_unix_ms()).await;
                if reclaimed > 0 {
                    tracing::warn!(reclaimed, "reclaimed expired prepared transactions");
                }
            }
        })
    }
}

/// Sorts and deduplicates account IDs for consistent lock ordering.
/// 
/// This ordering is critical to prevent deadlocks - all shards must acquire
/// locks in the same order to avoid circular wait conditions.
fn ordered_accounts(account_ids: &[u64]) -> Vec<u64> {
    let mut ordered = account_ids.to_vec();
    ordered.sort_unstable();
    ordered.dedup();
    ordered
}
