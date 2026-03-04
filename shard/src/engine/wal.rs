use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

use anyhow::{Context, Result};
use proto::domain::{TransferCommand, TxIdentity, TxKey};
use proto::raftvault::Decision;
use serde::{Deserialize, Serialize};

use super::types::PreparedRecord;
use super::ShardEngine;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalTxIdentity {
    pub tx_id: String,
    pub raft_index: u64,
    pub raft_term: u64,
}

impl From<&TxIdentity> for WalTxIdentity {
    fn from(val: &TxIdentity) -> Self {
        WalTxIdentity {
            tx_id: val.tx_id.clone(),
            raft_index: val.raft_index,
            raft_term: val.raft_term,
        }
    }
}

impl Into<TxIdentity> for WalTxIdentity {
    fn into(self) -> TxIdentity {
        TxIdentity {
            tx_id: self.tx_id,
            raft_index: self.raft_index,
            raft_term: self.raft_term,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalTransferCommand {
    pub tx_id: String,
    pub from_account: u64,
    pub to_account: u64,
    pub amount: u64,
    pub client_id: u64,
    pub serial_number: u64,
}

impl From<&TransferCommand> for WalTransferCommand {
    fn from(val: &TransferCommand) -> Self {
        WalTransferCommand {
            tx_id: val.tx_id.clone(),
            from_account: val.from_account,
            to_account: val.to_account,
            amount: val.amount,
            client_id: val.client_id,
            serial_number: val.serial_number,
        }
    }
}

impl Into<TransferCommand> for WalTransferCommand {
    fn into(self) -> TransferCommand {
        TransferCommand {
            tx_id: self.tx_id,
            from_account: self.from_account,
            to_account: self.to_account,
            amount: self.amount,
            client_id: self.client_id,
            serial_number: self.serial_number,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalPreparedRecord {
    pub id: WalTxIdentity,
    pub transfer: WalTransferCommand,
    pub locked_accounts: Vec<u64>,
    pub lease_deadline_unix_ms: u64,
}

impl From<&PreparedRecord> for WalPreparedRecord {
    fn from(val: &PreparedRecord) -> Self {
        WalPreparedRecord {
            id: (&val.id).into(),
            transfer: (&val.transfer).into(),
            locked_accounts: val.locked_accounts.clone(),
            lease_deadline_unix_ms: val.lease_deadline_unix_ms,
        }
    }
}

impl Into<PreparedRecord> for WalPreparedRecord {
    fn into(self) -> PreparedRecord {
        PreparedRecord {
            id: self.id.into(),
            transfer: self.transfer.into(),
            locked_accounts: self.locked_accounts,
            lease_deadline_unix_ms: self.lease_deadline_unix_ms,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub enum ShardWalRecord {
    SetBalance(u64, u64),
    Prepare(WalPreparedRecord),
    Decide(WalTxIdentity, i32),
}

pub struct ShardWal {
    file: File,
}

impl ShardWal {
    pub fn new(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .context("failed to open shard WAL file")?;
            
        Ok(Self { file })
    }

    pub fn append(&mut self, record: ShardWalRecord) -> Result<()> {
        let mut json = serde_json::to_string(&record).context("failed to serialize WAL record")?;
        json.push('\n');
        self.file.write_all(json.as_bytes()).context("failed to write WAL record")?;
        self.file.sync_data().context("failed to sync WAL record")?;
        Ok(())
    }

    pub fn replay(path: &Path, engine: &mut ShardEngine) -> Result<()> {
        if !path.exists() {
            return Ok(());
        }

        let file = File::open(path).context("failed to open shard WAL for replay")?;
        let reader = BufReader::new(file);

        for (line_no, line_res) in reader.lines().enumerate() {
            let line = line_res.context("failed to read WAL line")?;
            if line.trim().is_empty() {
                continue;
            }
            
            let record: ShardWalRecord = serde_json::from_str(&line)
                .with_context(|| format!("failed to parse WAL line {}", line_no + 1))?;

            match record {
                ShardWalRecord::SetBalance(account, amount) => {
                    engine.reconstruct_balance(account, amount);
                }
                ShardWalRecord::Prepare(wal_prepared) => {
                    let prepared: PreparedRecord = wal_prepared.into();
                    // Recover prepared record to memory mapping and rebuild the locks to lock_table
                    engine.reconstruct_prepare(prepared);
                }
                ShardWalRecord::Decide(wal_id, decision_i32) => {
                    let id: TxIdentity = wal_id.into();
                    let decision = Decision::try_from(decision_i32).unwrap_or(Decision::Unspecified);
                    // Use the internal engine state directly to bypass WAL append on replay
                    let key = TxKey::from(&id);
                    if let Some(prepared) = engine.prepared.remove(&key) {
                        if decision == Decision::Commit {
                            engine.balances.transfer(
                                prepared.transfer.from_account,
                                prepared.transfer.to_account,
                                prepared.transfer.amount,
                            ).ok();
                        }
                        engine.lock_table.release_many(&prepared.id, &prepared.locked_accounts);
                        engine.finalized.insert(key, decision);
                    }
                }
            }
        }
        Ok(())
    }
}
