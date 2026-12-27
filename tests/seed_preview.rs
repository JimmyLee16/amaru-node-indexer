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

use std::path::PathBuf;

use amaru_indexer::{IndexerConfig, IndexerMode, schema, seed::seed_from_ledger, types::SeedProgress};
use amaru_kernel::NetworkName;

fn preview_ledger_dir() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("AMARU_INDEXER_PREVIEW_LEDGER") {
        return Some(PathBuf::from(path));
    }

    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let node_root = manifest_dir.join("../../..");
    let candidates = [
        node_root.join("amaru-gui/test-data/preview/ledger.preview.db"),
        node_root.join("data/preview/ledger.preview.db"),
        manifest_dir.join("../../test-data/preview/ledger.preview.db"),
    ];

    candidates.into_iter().find(|path| path.is_dir())
}

#[test]
fn rejects_zero_batch_size_before_opening_ledger() {
    let tempdir = tempfile::tempdir().expect("temporary directory");
    let config = IndexerConfig {
        network: NetworkName::Preview,
        ledger_dir: tempdir.path().join("missing-ledger"),
        chain_dir: tempdir.path().join("missing-chain"),
        sqlite_path: tempdir.path().join("indexer.preview.sqlite"),
        mode: IndexerMode::CurrentOnly,
        seed_batch_size: 0,
        rebuild: true,
    };

    let error = seed_from_ledger(&config, |_| {}).expect_err("zero batch size must be rejected");
    assert!(format!("{error:#}").contains("seed batch size"), "unexpected error: {error:#}");
}

#[test]
#[ignore = "requires a local preview ledger RocksDB fixture"]
fn seeds_preview_fixture_when_available() -> anyhow::Result<()> {
    let Some(ledger_dir) = preview_ledger_dir() else {
        eprintln!("preview ledger fixture not found; set AMARU_INDEXER_PREVIEW_LEDGER to run this smoke test");
        return Ok(());
    };

    let chain_dir = ledger_dir.with_file_name("chain.preview.db");
    let tempdir = tempfile::tempdir()?;
    let config = IndexerConfig {
        network: NetworkName::Preview,
        ledger_dir,
        chain_dir,
        sqlite_path: tempdir.path().join("indexer.preview.sqlite"),
        mode: IndexerMode::CurrentOnly,
        seed_batch_size: 128,
        rebuild: true,
    };

    let mut callbacks = 0u64;
    let mut last_progress = SeedProgress::default();
    let report = seed_from_ledger(&config, |progress| {
        callbacks += 1;
        last_progress = progress;
    })?;

    assert!(report.utxos_written > 0, "preview fixture should contain at least one UTxO");
    assert!(callbacks > 0, "at least one batch progress callback is expected");
    assert_eq!(last_progress.utxos_processed, report.utxos_written);
    assert_eq!(last_progress.addresses_seen, report.addresses_written);

    let conn = schema::open_database(&config.sqlite_path)?;
    let meta = schema::read_meta(&conn)?;
    assert_eq!(meta.network, "preview");
    assert_eq!(meta.mode, "current-only");
    assert_eq!(meta.indexed_tip_slot, report.stable_tip_slot);
    assert_eq!(meta.indexed_tip_height, report.stable_tip_height);
    assert_eq!(meta.indexed_tip_hash, report.stable_tip_hash.to_vec());
    assert_eq!(meta.ledger_stable_tip_slot, report.stable_tip_slot);
    assert_eq!(meta.ledger_stable_tip_hash, report.stable_tip_hash.to_vec());

    let utxo_count: i64 = conn.query_row("SELECT COUNT(*) FROM utxos", [], |row| row.get(0))?;
    let address_count: i64 = conn.query_row("SELECT COUNT(*) FROM addresses", [], |row| row.get(0))?;
    assert_eq!(utxo_count, report.utxos_written as i64);
    assert_eq!(address_count, report.addresses_written as i64);

    for index_name in [
        "idx_addresses_payment",
        "idx_addresses_stake",
        "idx_addresses_stake_address",
        "idx_utxos_address",
        "idx_addresses_address_text",
        "idx_utxos_created_slot",
        "idx_utxos_spent_slot",
    ] {
        let exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ?1)",
            [index_name],
            |row| row.get(0),
        )?;
        assert!(exists, "seed must recreate index {index_name}");
    }

    Ok(())
}
