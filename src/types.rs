// Copyright 2026 PRAGMA
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{path::PathBuf, sync::Arc};

use amaru_kernel::{MemoizedTransactionOutput, NetworkName, TransactionInput};

pub const SCHEMA_VERSION: u32 = 1;
pub const INDEXER_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexerMode {
    CurrentOnly,
}

impl IndexerMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CurrentOnly => "current-only",
        }
    }
}

impl std::str::FromStr for IndexerMode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "current-only" => Ok(Self::CurrentOnly),
            _ => Err(format!("unsupported indexer mode {value:?}; supported mode: current-only")),
        }
    }
}

#[derive(Debug, Clone)]
pub struct IndexerConfig {
    pub network: NetworkName,
    pub ledger_dir: PathBuf,
    pub chain_dir: PathBuf,
    pub sqlite_path: PathBuf,
    pub mode: IndexerMode,
    pub seed_batch_size: usize,
    pub rebuild: bool,
}

#[derive(Debug, Clone, Default)]
pub struct IndexMeta {
    pub schema_version: u32,
    pub indexer_version: String,
    pub network: String,
    pub mode: String,
    pub live_utxo_count: u64,
    pub indexed_tip_slot: u64,
    pub indexed_tip_height: u64,
    pub indexed_tip_hash: Vec<u8>,
    pub ledger_stable_tip_slot: u64,
    pub ledger_stable_tip_hash: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddressIndexInfo {
    pub raw_address: Vec<u8>,
    pub address_text: String,
    pub address_type: String,
    pub payment_credential: Option<Vec<u8>>,
    pub payment_credential_type: Option<&'static str>,
    pub stake_ref_type: &'static str,
    pub stake_credential: Option<Vec<u8>>,
    pub stake_credential_type: Option<&'static str>,
    pub stake_address: Option<String>,
}

#[derive(Debug, Clone)]
pub struct IndexedOutput {
    pub input: TransactionInput,
    pub address: AddressIndexInfo,
    pub lovelace: u64,
    pub assets_cbor: Option<Vec<u8>>,
    pub datum_hash: Option<Vec<u8>>,
    pub script_ref_present: bool,
}

#[derive(Debug, Clone)]
pub struct ProducedUtxo {
    pub input: TransactionInput,
    pub output: Arc<MemoizedTransactionOutput>,
}

#[derive(Debug, Clone, Copy)]
pub struct ConsumedUtxo {
    pub input: TransactionInput,
}

#[derive(Debug, Clone)]
pub struct OwnedAdoptedBlock {
    pub slot: u64,
    pub block_height: u64,
    pub epoch: u64,
    pub block_hash: [u8; 32],
    pub tx_count: u32,
    pub produced: Vec<ProducedUtxo>,
    pub consumed: Vec<ConsumedUtxo>,
    /// Inputs produced and consumed again within this same block. They have no net effect on
    /// the live UTxO set, but must be remembered so a later undo can distinguish them from
    /// genuinely missing rows.
    pub ephemeral_consumed: Vec<ConsumedUtxo>,
}

#[derive(Debug, Clone)]
pub struct OwnedUndoneBlock {
    pub slot: u64,
    pub block_height: u64,
    pub epoch: u64,
    pub block_hash: [u8; 32],
    /// Out-points produced by the undone block; these must be removed from the index.
    pub produced: Vec<ConsumedUtxo>,
    /// Out-points consumed by the undone block; these must be re-admitted when their rows are still retained.
    /// Undo events do not carry the pre-spend output values, so rollback correctness depends on retaining
    /// spent rows for the rollback window.
    pub consumed: Vec<ConsumedUtxo>,
}

#[derive(Debug, Clone)]
pub enum OwnedLedgerEvent {
    Adopted(OwnedAdoptedBlock),
    Undone(OwnedUndoneBlock),
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileAction {
    FreshSeed,
    Continue,
    RollbackToStable { target_slot: u64 },
    BackfillToStable { target_slot: u64 },
    RebuildRequired { reason: String },
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SeedProgress {
    pub utxos_processed: u64,
    pub addresses_seen: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SeedReport {
    pub utxos_written: u64,
    pub addresses_written: u64,
    pub stable_tip_slot: u64,
    pub stable_tip_height: u64,
    pub stable_tip_hash: [u8; 32],
}

#[derive(Debug, Clone, Copy, Default)]
pub struct WorkerStats {
    pub blocks_applied: u64,
    pub blocks_undone: u64,
    pub utxos_written: u64,
    pub utxos_spent: u64,
    pub queue_len: u64,
    pub indexed_tip_slot: u64,
    pub indexed_tip_height: u64,
}
