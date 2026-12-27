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

pub mod account;
pub mod address;
pub mod apply;
pub mod backfill;
pub mod config;
pub mod export;
pub mod follow;
pub mod reconcile;
pub mod schema;
pub mod seed;
pub mod types;
pub mod worker;

pub use config::{DEFAULT_SEED_BATCH_SIZE, default_mode, validate_config};
pub use types::{
    AddressIndexInfo, ConsumedUtxo, IndexMeta, IndexedOutput, IndexerConfig, IndexerMode, OwnedAdoptedBlock,
    OwnedLedgerEvent, OwnedUndoneBlock, ProducedUtxo, ReconcileAction, SCHEMA_VERSION, SeedProgress, SeedReport,
    WorkerStats,
};
