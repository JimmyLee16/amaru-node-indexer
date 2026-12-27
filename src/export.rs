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

use std::{
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Context;
use rusqlite::{Connection, OpenFlags, backup::Backup};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{schema, types::IndexMeta};

/// Files produced by a snapshot export.
#[derive(Debug, Clone)]
pub struct ExportReport {
    /// Consistent uncompressed SQLite backup.
    pub sqlite_path: PathBuf,
    /// Zstd-compressed SQLite snapshot.
    pub compressed_path: PathBuf,
    /// JSON metadata describing the snapshot.
    pub manifest_path: PathBuf,
    /// SHA-256 of the compressed artifact, hex encoded.
    pub sha256: String,
    /// SHA-256 of the uncompressed SQLite snapshot, hex encoded.
    pub sqlite_sha256: String,
    pub uncompressed_size: u64,
    pub compressed_size: u64,
}

#[derive(Debug, Serialize)]
struct ExportManifest {
    network: String,
    schema_version: u32,
    indexer_version: String,
    mode: String,
    tip: ExportTip,
    created_at: u64,
    sqlite_file: String,
    sqlite_zstd_file: String,
    sha256: String,
    sqlite_sha256: String,
    uncompressed_size: u64,
    compressed_size: u64,
}

#[derive(Debug, Serialize)]
struct ExportTip {
    slot: u64,
    height: u64,
    hash: String,
}

/// Export a consistent SQLite snapshot and a compressed copy into `output_dir`.
///
/// The online SQLite backup API is used, so readers do not need to quiesce the
/// indexer worker. Existing final output files are never overwritten.
pub fn export_snapshot(sqlite_path: &Path, output_dir: &Path) -> anyhow::Result<ExportReport> {
    if !sqlite_path.is_file() {
        anyhow::bail!("SQLite index does not exist: {}", sqlite_path.display());
    }

    fs::create_dir_all(output_dir).with_context(|| format!("create export directory {}", output_dir.display()))?;

    let source = Connection::open_with_flags(sqlite_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .with_context(|| format!("open SQLite index read-only at {}", sqlite_path.display()))?;
    let meta = schema::read_meta(&source).context("read indexer metadata for snapshot manifest")?;

    let created_at =
        SystemTime::now().duration_since(UNIX_EPOCH).context("system clock is before Unix epoch")?.as_secs();
    let base_name = format!(
        "amaru-indexer-{}-slot{}-height{}-{}",
        sanitize_name(&meta.network),
        meta.indexed_tip_slot,
        meta.indexed_tip_height,
        created_at
    );

    let sqlite_snapshot = output_dir.join(format!("{base_name}.sqlite"));
    let compressed_snapshot = output_dir.join(format!("{base_name}.sqlite.zst"));
    let manifest_path = output_dir.join(format!("{base_name}.manifest.json"));

    for path in [&sqlite_snapshot, &compressed_snapshot, &manifest_path] {
        if path.exists() {
            anyhow::bail!("refusing to overwrite existing export file {}", path.display());
        }
    }

    backup_database(&source, &sqlite_snapshot)?;
    let (sqlite_sha256, compressed_sha256, uncompressed_size, compressed_size) =
        compress_snapshot(&sqlite_snapshot, &compressed_snapshot)?;

    let manifest = ExportManifest {
        network: meta.network.clone(),
        schema_version: meta.schema_version,
        indexer_version: meta.indexer_version.clone(),
        mode: meta.mode.clone(),
        tip: manifest_tip(&meta),
        created_at,
        sqlite_file: file_name(&sqlite_snapshot)?,
        sqlite_zstd_file: file_name(&compressed_snapshot)?,
        sha256: compressed_sha256.clone(),
        sqlite_sha256: sqlite_sha256.clone(),
        uncompressed_size,
        compressed_size,
    };

    let manifest_json = serde_json::to_vec_pretty(&manifest).context("serialize snapshot manifest")?;
    fs::write(&manifest_path, manifest_json).with_context(|| format!("write manifest {}", manifest_path.display()))?;

    Ok(ExportReport {
        sqlite_path: sqlite_snapshot,
        compressed_path: compressed_snapshot,
        manifest_path,
        sha256: compressed_sha256,
        sqlite_sha256,
        uncompressed_size,
        compressed_size,
    })
}

fn backup_database(source: &Connection, output: &Path) -> anyhow::Result<()> {
    let temporary = temporary_path(output);
    if temporary.exists() {
        anyhow::bail!("temporary backup path already exists: {}", temporary.display());
    }

    {
        let mut target = Connection::open(&temporary)
            .with_context(|| format!("open temporary SQLite backup {}", temporary.display()))?;
        let backup = Backup::new(source, &mut target).context("initialize SQLite online backup")?;
        backup.run_to_completion(128, Duration::from_millis(25), None).context("run SQLite online backup")?;
    }

    fs::rename(&temporary, output)
        .with_context(|| format!("move temporary backup {} to {}", temporary.display(), output.display()))?;
    Ok(())
}

fn compress_snapshot(input_path: &Path, output_path: &Path) -> anyhow::Result<(String, String, u64, u64)> {
    let temporary = temporary_path(output_path);
    if temporary.exists() {
        anyhow::bail!("temporary compressed export path already exists: {}", temporary.display());
    }

    let input = File::open(input_path).with_context(|| format!("open SQLite snapshot {}", input_path.display()))?;
    let output =
        File::create(&temporary).with_context(|| format!("create compressed export {}", temporary.display()))?;

    let mut reader = BufReader::new(input);
    let writer = BufWriter::new(output);
    let mut encoder = zstd::stream::Encoder::new(writer, 3).context("initialize zstd compressor")?;

    let mut sqlite_hasher = Sha256::new();
    let mut buffer = [0_u8; 128 * 1024];
    loop {
        let read =
            reader.read(&mut buffer).with_context(|| format!("read SQLite snapshot {}", input_path.display()))?;
        if read == 0 {
            break;
        }
        sqlite_hasher.update(&buffer[..read]);
        encoder.write_all(&buffer[..read]).with_context(|| "write compressed SQLite snapshot")?;
    }
    let mut writer = encoder.finish().context("finish zstd stream")?;
    writer.flush().context("flush compressed SQLite snapshot")?;

    fs::rename(&temporary, output_path)
        .with_context(|| format!("move compressed export {} to {}", temporary.display(), output_path.display()))?;

    let uncompressed_size = fs::metadata(input_path).map(|m| m.len()).unwrap_or(0);
    let compressed_size = fs::metadata(output_path).map(|m| m.len()).unwrap_or(0);
    let compressed_sha256 = sha256_file(output_path)?;

    Ok((hex::encode(sqlite_hasher.finalize()), compressed_sha256, uncompressed_size, compressed_size))
}

fn sha256_file(path: &Path) -> anyhow::Result<String> {
    let file = File::open(path).with_context(|| format!("open {} for SHA-256", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 128 * 1024];
    loop {
        let read = reader.read(&mut buffer).with_context(|| format!("read {} for SHA-256", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn manifest_tip(meta: &IndexMeta) -> ExportTip {
    ExportTip {
        slot: meta.indexed_tip_slot,
        height: meta.indexed_tip_height,
        hash: hex::encode(&meta.indexed_tip_hash),
    }
}

fn file_name(path: &Path) -> anyhow::Result<String> {
    path.file_name()
        .and_then(|name| name.to_str())
        .map(str::to_owned)
        .ok_or_else(|| anyhow::anyhow!("export path {} has no valid UTF-8 file name", path.display()))
}

fn sanitize_name(raw: &str) -> String {
    raw.chars().map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') { c } else { '_' }).collect()
}

fn temporary_path(path: &Path) -> PathBuf {
    let mut temporary = path.as_os_str().to_os_string();
    temporary.push(format!(".tmp-{}", std::process::id()));
    PathBuf::from(temporary)
}
