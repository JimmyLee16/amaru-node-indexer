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

#![expect(clippy::print_stdout)]

use std::path::{Path, PathBuf};

use amaru_indexer::{
    DEFAULT_SEED_BATCH_SIZE, IndexerConfig, IndexerMode, OwnedLedgerEvent, ReconcileAction, account, backfill, export,
    follow, reconcile, schema, seed, validate_config, worker::WorkerHandle,
};
use amaru_kernel::NetworkName;
use amaru_ledger::store::ReadStore;
use amaru_node::{LogFormat, NodeBuilder, Telemetry};
use amaru_stores::rocksdb::{ReadOnlyRocksDB, RocksDbConfig, consensus::RocksDBStore};
use anyhow::Context;
use clap::{Args, Parser, Subcommand};
use rusqlite::Connection;

#[derive(Debug, Parser)]
#[command(name = "amaru-indexer", version, about = "SQLite payment and stake address indexer for Amaru")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Reconcile/seed the index, then run an embedded Amaru node and continuously index blocks.
    Run(RunArgs),
    /// Build or rebuild the SQLite index from the ledger stable UTxO snapshot.
    Seed(StoreArgs),
    /// Open the SQLite index and print migration metadata and basic table counts.
    Verify(VerifyArgs),
    /// Export a consistent SQLite snapshot, zstd-compressed copy, checksums and manifest.
    ExportSnapshot(ExportArgs),
    /// Query reward balance, deposit and delegation of a stake credential from the ledger state.
    Account(AccountArgs),
    /// Index continuously without embedding a node: poll the chain database read-only
    /// alongside an independently running Amaru node.
    Follow(FollowArgs),
}

#[derive(Debug, Clone, Args)]
struct FollowArgs {
    #[command(flatten)]
    store: StoreArgs,

    /// Poll interval in milliseconds between catch-up cycles.
    #[arg(long, default_value_t = 5000)]
    poll_interval_ms: u64,
}

#[derive(Debug, Clone, Args)]
struct AccountArgs {
    /// Stake address (stake1...), payment address (addr1...) or 28-byte credential hash in hex.
    #[arg(long)]
    input: String,

    /// Cardano network: mainnet, preprod, preview, or testnet_<magic>.
    #[arg(long, default_value = "preprod")]
    network: String,

    /// Ledger RocksDB directory. Defaults to Amaru's network-specific ledger directory.
    #[arg(long)]
    ledger_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
struct StoreArgs {
    /// Cardano network: mainnet, preprod, preview, or testnet_<magic>.
    #[arg(long, default_value = "preprod")]
    network: String,

    /// Ledger RocksDB directory. Defaults to Amaru's network-specific ledger directory.
    #[arg(long)]
    ledger_dir: Option<PathBuf>,

    /// Chain RocksDB directory. Defaults to Amaru's network-specific chain directory.
    #[arg(long)]
    chain_dir: Option<PathBuf>,

    /// SQLite index path.
    #[arg(long, default_value = "amaru-indexer.sqlite")]
    sqlite: PathBuf,

    /// Indexing mode. Only current-only is currently implemented.
    #[arg(long, default_value = "current-only")]
    mode: String,

    /// Number of UTxOs written per seed transaction.
    #[arg(long, default_value_t = DEFAULT_SEED_BATCH_SIZE)]
    seed_batch_size: usize,

    /// Discard the existing SQLite index and rebuild it from the ledger snapshot.
    #[arg(long)]
    rebuild: bool,
}

#[derive(Debug, Clone, Args)]
struct RunArgs {
    #[command(flatten)]
    store: StoreArgs,

    /// Static upstream peer, host:port. Repeat for several peers.
    #[arg(long = "peer")]
    peers: Vec<String>,

    /// Do not use Amaru's embedded peer snapshot for known networks.
    #[arg(long)]
    no_embedded_peer_snapshot: bool,

    /// Node-to-node listen address. Defaults to an ephemeral loopback port.
    #[arg(long)]
    listen_address: Option<String>,

    /// Write structured JSON logs to stdout for machine consumers such as the GUI.
    #[arg(long = "log-json", action)]
    log_json: bool,

    /// Accepted for compatibility with the stock node CLI. The indexer has no TUI.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    tui: bool,
}

#[derive(Debug, Clone, Args)]
struct VerifyArgs {
    /// SQLite index path.
    #[arg(long, default_value = "amaru-indexer.sqlite")]
    sqlite: PathBuf,
}

#[derive(Debug, Clone, Args)]
struct ExportArgs {
    /// SQLite index path.
    #[arg(long, default_value = "amaru-indexer.sqlite")]
    sqlite: PathBuf,

    /// Directory receiving the .sqlite, .sqlite.zst and .manifest.json files.
    #[arg(long, default_value = "indexer-snapshots")]
    output_dir: PathBuf,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Run(args) => run(args),
        Commands::Seed(args) => seed_command(&args),
        Commands::Verify(args) => verify(&args),
        Commands::ExportSnapshot(args) => export_command(&args),
        Commands::Account(args) => account_command(&args),
        Commands::Follow(args) => follow_command(&args),
    }
}

fn follow_command(args: &FollowArgs) -> anyhow::Result<()> {
    let config = args.store.config().context("invalid follow configuration")?;
    validate_config(&config)?;
    prepare_index(&config).context("reconcile SQLite index with ledger stable tip")?;

    println!(
        "following chain read-only: network={}, chain={}, sqlite={}, poll={}ms",
        config.network,
        config.chain_dir.display(),
        config.sqlite_path.display(),
        args.poll_interval_ms,
    );
    println!("no embedded node is started; point this at a chain database written by an independently running node");

    follow::follow_chain(&config, std::time::Duration::from_millis(args.poll_interval_ms), |stats| {
        println!(
            "follow progress: {} blocks applied, {} undone, tip slot {} height {}",
            stats.applied, stats.undone, stats.tip_slot, stats.tip_height
        );
    })
}

impl StoreArgs {
    fn config(&self) -> anyhow::Result<IndexerConfig> {
        let network = self.network.parse::<NetworkName>().map_err(|error: String| anyhow::anyhow!(error))?;
        let mode = parse_mode(&self.mode)?;
        Ok(IndexerConfig {
            network,
            ledger_dir: self
                .ledger_dir
                .clone()
                .unwrap_or_else(|| PathBuf::from(amaru_node::default_ledger_dir(network))),
            chain_dir: self.chain_dir.clone().unwrap_or_else(|| PathBuf::from(amaru_node::default_chain_dir(network))),
            sqlite_path: self.sqlite.clone(),
            mode,
            seed_batch_size: self.seed_batch_size,
            rebuild: self.rebuild,
        })
    }
}

fn parse_mode(raw: &str) -> anyhow::Result<IndexerMode> {
    match raw {
        "current-only" => Ok(IndexerMode::CurrentOnly),
        other => anyhow::bail!("unsupported indexer mode {other:?}; supported modes: current-only"),
    }
}

fn seed_command(args: &StoreArgs) -> anyhow::Result<()> {
    let config = args.config().context("invalid seed configuration")?;
    validate_config(&config)?;
    if config.rebuild {
        remove_sqlite_files(&config.sqlite_path).context("remove existing SQLite index for rebuild")?;
    }
    let report = seed::seed_from_ledger(&config, |progress| {
        println!(
            "seed progress: {} UTxOs processed, {} addresses seen",
            progress.utxos_processed, progress.addresses_seen
        );
    })
    .context("seed SQLite index from ledger")?;

    println!(
        "seed complete: {} UTxOs, {} addresses, stable tip slot {} height {} hash {}",
        report.utxos_written,
        report.addresses_written,
        report.stable_tip_slot,
        report.stable_tip_height,
        hex::encode(report.stable_tip_hash),
    );
    Ok(())
}

fn verify(args: &VerifyArgs) -> anyhow::Result<()> {
    if !args.sqlite.is_file() {
        anyhow::bail!("SQLite index does not exist: {}", args.sqlite.display());
    }

    let conn = schema::open_database(&args.sqlite)
        .with_context(|| format!("open and migrate SQLite index {}", args.sqlite.display()))?;
    let meta = schema::read_meta(&conn).context("read indexer metadata")?;
    let blocks = count(&conn, "blocks")?;
    let addresses = count(&conn, "addresses")?;
    let utxos = count(&conn, "utxos")?;
    let live_utxos: i64 = conn
        .query_row("SELECT COUNT(*) FROM utxos WHERE spent_slot IS NULL", [], |row| row.get(0))
        .context("count live UTxOs")?;

    let report = serde_json::json!({
        "sqlite": args.sqlite.display().to_string(),
        "schema_version": meta.schema_version,
        "indexer_version": meta.indexer_version,
        "network": meta.network,
        "mode": meta.mode,
        "indexed_tip": {
            "slot": meta.indexed_tip_slot,
            "height": meta.indexed_tip_height,
            "hash": hex::encode(&meta.indexed_tip_hash),
        },
        "ledger_stable_tip": {
            "slot": meta.ledger_stable_tip_slot,
            "hash": hex::encode(&meta.ledger_stable_tip_hash),
        },
        "counts": {
            "blocks": blocks,
            "addresses": addresses,
            "utxos": utxos,
            "live_utxos": live_utxos,
        }
    });
    println!("{}", serde_json::to_string_pretty(&report).context("render verify report")?);
    Ok(())
}

fn count(conn: &Connection, table: &'static str) -> anyhow::Result<i64> {
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row.get(0))
        .with_context(|| format!("count rows in {table}"))
}

fn export_command(args: &ExportArgs) -> anyhow::Result<()> {
    let report = export::export_snapshot(&args.sqlite, &args.output_dir).context("export indexer snapshot")?;
    println!("snapshot: {}", report.sqlite_path.display());
    println!("compressed: {}", report.compressed_path.display());
    println!("manifest: {}", report.manifest_path.display());
    println!("sha256: {}", report.sha256);
    Ok(())
}

fn account_command(args: &AccountArgs) -> anyhow::Result<()> {
    let network = args.network.parse::<NetworkName>().map_err(|error: String| anyhow::anyhow!(error))?;
    let ledger_dir = args.ledger_dir.clone().unwrap_or_else(|| PathBuf::from(amaru_node::default_ledger_dir(network)));
    let rocks_config = RocksDbConfig::new(ledger_dir.clone());
    let ledger = ReadOnlyRocksDB::new(&rocks_config)
        .with_context(|| format!("open ledger database read-only at {}", ledger_dir.display()))?;

    let report = account::query_account(&ledger, &args.input, amaru_kernel::Network::from(network))
        .context("query ledger account")?;

    let output = serde_json::json!({
        "input": args.input,
        "input_type": report.input_kind.as_str(),
        "stake_address": report.stake_address,
        "credential_hex": report.credential_hex,
        "credential_type": report.credential_type,
        "registered": report.registered,
        "rewards_lovelace": report.rewards_lovelace,
        "deposit_lovelace": report.deposit_lovelace,
        "delegated_pool": report.delegated_pool,
        "drep": report.drep,
    });
    println!("{}", serde_json::to_string_pretty(&output).context("render account report")?);
    Ok(())
}

fn run(args: RunArgs) -> anyhow::Result<()> {
    if args.tui {
        eprintln!("--tui was accepted for CLI compatibility, but amaru-indexer has no terminal UI");
    }
    let config = args.store.config().context("invalid run configuration")?;
    validate_config(&config)?;
    prepare_index(&config).context("reconcile SQLite index with ledger stable tip")?;

    let worker = WorkerHandle::spawn(&config).context("start indexer worker")?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("build Tokio runtime for embedded Amaru node")?;
    let telemetry = Telemetry::install_local(if args.log_json { LogFormat::Json } else { LogFormat::Plain })
        .context("install indexer telemetry")?;

    let mut builder = NodeBuilder::new(config.network)?
        .ledger_dir(config.ledger_dir.clone())
        .chain_dir(config.chain_dir.clone())
        .peers(args.peers.clone())
        .observers(worker.ledger_observers());
    builder = match &args.listen_address {
        Some(address) => builder.listen_address(address.clone()),
        None => builder.listen_ephemeral_localhost(),
    };
    if args.no_embedded_peer_snapshot {
        builder = builder.without_embedded_peer_snapshot();
    }

    println!(
        "starting embedded Amaru node: network={}, ledger={}, chain={}, sqlite={}",
        config.network,
        config.ledger_dir.display(),
        config.chain_dir.display(),
        config.sqlite_path.display()
    );

    let node = runtime
        .block_on(builder.start(runtime.handle()))
        .map_err(|error| anyhow::anyhow!("start embedded Amaru node: {error}"))?;
    println!("embedded node listening on {}", node.listen_address());

    let node_terminated = {
        let termination = node.termination();
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);

        let termination_task = runtime.spawn({
            let tx = tx.clone();
            async move {
                termination.await;
                let _ = tx.send(true).await;
            }
        });
        let signal_task = runtime.spawn(async move {
            match tokio::signal::ctrl_c().await {
                Ok(()) => println!("Ctrl-C received; stopping embedded Amaru node"),
                Err(error) => eprintln!("failed to listen for Ctrl-C; stopping embedded Amaru node: {error}"),
            }
            let _ = tx.send(false).await;
        });

        let outcome = runtime.block_on(rx.recv()).unwrap_or(true);
        termination_task.abort();
        signal_task.abort();
        outcome
    };

    if node_terminated {
        eprintln!("embedded Amaru node terminated; shutting down indexer worker");
    }
    node.request_abort();
    let shutdown = runtime.block_on(node.shutdown());
    match shutdown {
        Ok(report) if report.is_clean() => println!("embedded node shutdown complete"),
        Ok(report) => {
            eprintln!("embedded node shutdown completed with component failures: {:?}", report.unexpected_exits)
        }
        Err(error) => eprintln!("embedded node shutdown could not prove full cleanup: {error}"),
    }

    match worker.sink().send(OwnedLedgerEvent::Shutdown) {
        Ok(()) => {}
        Err(error) => eprintln!("failed to request indexer worker shutdown: {error:#}"),
    }
    let stats = worker.join().context("join indexer worker")?;
    println!(
        "indexer worker stopped: {} blocks applied, {} blocks undone, tip slot {} height {}",
        stats.blocks_applied, stats.blocks_undone, stats.indexed_tip_slot, stats.indexed_tip_height
    );

    if let Err(error) = runtime.block_on(telemetry.shutdown()) {
        eprintln!("indexer telemetry shutdown failed: {error}");
    }

    Ok(())
}

fn prepare_index(config: &IndexerConfig) -> anyhow::Result<()> {
    let (stable_tip_slot, stable_tip_hash) = ledger_stable_tip(&config.ledger_dir)?;
    let action = if config.rebuild {
        ReconcileAction::FreshSeed
    } else {
        reconcile::decide_reconcile(&config.sqlite_path, stable_tip_slot, &stable_tip_hash, config.network)
    };

    match action {
        ReconcileAction::FreshSeed => {
            if config.rebuild {
                remove_sqlite_files(&config.sqlite_path).context("remove existing SQLite index for rebuild")?;
            }
            let report = seed::seed_from_ledger(config, |progress| {
                println!(
                    "seed progress: {} UTxOs processed, {} addresses seen",
                    progress.utxos_processed, progress.addresses_seen
                );
            })
            .context("seed index during startup")?;
            println!(
                "seed complete: {} UTxOs, {} addresses, stable tip slot {}",
                report.utxos_written, report.addresses_written, report.stable_tip_slot
            );
        }
        ReconcileAction::Continue => {
            println!("SQLite index is compatible with ledger stable tip slot {stable_tip_slot}; continuing");
        }
        ReconcileAction::RollbackToStable { target_slot } => {
            let mut conn = schema::open_database(&config.sqlite_path)
                .with_context(|| format!("open SQLite index {} for rollback", config.sqlite_path.display()))?;
            reconcile::rollback_sqlite_to_slot(&mut conn, target_slot)
                .with_context(|| format!("rollback SQLite index to stable slot {target_slot}"))?;
            println!("rolled SQLite index back to stable slot {target_slot}");
        }
        ReconcileAction::BackfillToStable { target_slot } => {
            let mut conn = schema::open_database(&config.sqlite_path)
                .with_context(|| format!("open SQLite index {} for backfill", config.sqlite_path.display()))?;
            let chain = RocksDBStore::open_for_readonly(&RocksDbConfig::new(config.chain_dir.clone()))
                .map_err(|error| anyhow::anyhow!("open chain database read-only for backfill: {error}"))?;
            let applied = backfill::backfill_to_stable(
                &mut conn,
                &chain,
                config.network,
                target_slot,
                &stable_tip_hash,
                |blocks, slot| {
                    println!("backfill progress: {blocks} blocks applied, reached slot {slot}");
                },
            )
            .context("backfill SQLite index from chain store")?;
            println!("backfill complete: {applied} blocks applied up to stable slot {target_slot}");
        }
        ReconcileAction::RebuildRequired { reason } => {
            anyhow::bail!("SQLite index rebuild is required: {reason}. Re-run with --rebuild to discard and rebuild it")
        }
    }

    Ok(())
}

fn ledger_stable_tip(ledger_dir: &Path) -> anyhow::Result<(u64, [u8; 32])> {
    let rocks_config = RocksDbConfig::new(ledger_dir.to_path_buf());
    let ledger = ReadOnlyRocksDB::new(&rocks_config)
        .with_context(|| format!("open ledger database read-only at {}", ledger_dir.display()))?;
    let tip = ledger.tip().context("read ledger stable tip")?;
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(tip.hash().as_ref());
    Ok((tip.slot_or_default().as_u64(), hash))
}

fn remove_sqlite_files(path: &Path) -> anyhow::Result<()> {
    remove_if_exists(path)?;

    for suffix in ["-wal", "-shm"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        remove_if_exists(Path::new(&sidecar))?;
    }
    Ok(())
}

fn remove_if_exists(path: &Path) -> anyhow::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("remove {}", path.display())),
    }
}
