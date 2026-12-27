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

use std::{fs, io::Read};

use amaru_indexer::{
    export::export_snapshot,
    schema::{insert_block, open_database, read_meta, write_meta},
    types::{IndexMeta, SCHEMA_VERSION},
};
use sha2::Digest;

#[test]
fn export_snapshot_writes_consistent_backup_manifest_and_checksums() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let sqlite_path = dir.path().join("indexer.sqlite3");
    let output_dir = dir.path().join("exports");
    let tip_hash = [0x42; 32];

    {
        let conn = open_database(&sqlite_path).expect("open source database");
        insert_block(&conn, 100, &tip_hash, 10, 1, 0).expect("insert tip block");
        write_meta(
            &conn,
            &IndexMeta {
                schema_version: SCHEMA_VERSION,
                indexer_version: "0.1.0".to_string(),
                network: "preprod".to_string(),
                mode: "current-only".to_string(),
                live_utxo_count: 0,
                indexed_tip_slot: 100,
                indexed_tip_height: 10,
                indexed_tip_hash: tip_hash.to_vec(),
                ledger_stable_tip_slot: 100,
                ledger_stable_tip_hash: tip_hash.to_vec(),
            },
        )
        .expect("write metadata");
    }

    let report = export_snapshot(&sqlite_path, &output_dir).expect("export snapshot");

    assert!(report.sqlite_path.is_file());
    assert!(report.compressed_path.is_file());
    assert!(report.manifest_path.is_file());
    assert!(report.uncompressed_size > 0);
    assert!(report.compressed_size > 0);

    let snapshot = open_database(&report.sqlite_path).expect("open exported SQLite snapshot");
    let meta = read_meta(&snapshot).expect("read exported metadata");
    assert_eq!(meta.network, "preprod");
    assert_eq!(meta.indexed_tip_slot, 100);
    assert_eq!(meta.indexed_tip_hash, tip_hash.to_vec());

    let compressed = fs::read(&report.compressed_path).expect("read compressed export");
    assert_eq!(hex::encode(sha2::Sha256::digest(&compressed)), report.sha256);

    let mut decompressed = Vec::new();
    zstd::stream::read::Decoder::new(compressed.as_slice())
        .expect("open zstd decoder")
        .read_to_end(&mut decompressed)
        .expect("decompress exported sqlite");
    assert_eq!(hex::encode(sha2::Sha256::digest(&decompressed)), report.sqlite_sha256);

    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&report.manifest_path).expect("read manifest")).expect("parse manifest");
    assert_eq!(manifest["network"], "preprod");
    assert_eq!(manifest["schema_version"], SCHEMA_VERSION);
    assert_eq!(manifest["tip"]["slot"], 100);
    assert_eq!(manifest["tip"]["height"], 10);
    assert_eq!(manifest["tip"]["hash"], hex::encode(tip_hash));
    assert_eq!(manifest["sha256"], report.sha256);
    assert_eq!(manifest["sqlite_sha256"], report.sqlite_sha256);
}
