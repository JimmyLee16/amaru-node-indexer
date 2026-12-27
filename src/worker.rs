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
    collections::BTreeSet,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
        mpsc::{Receiver, SyncSender, sync_channel},
    },
    thread::JoinHandle,
};

use amaru_kernel::{Block, MemoizedTransactionOutput, Point, TransactionInput};
use amaru_ledger::observers::{AdoptedBlock, LedgerObservers, UndoneBlock};
use anyhow::Context;

use crate::{
    apply, schema,
    types::{
        ConsumedUtxo, IndexerConfig, OwnedAdoptedBlock, OwnedLedgerEvent, OwnedUndoneBlock, ProducedUtxo, WorkerStats,
    },
};

/// Default number of ledger events allowed to wait for the SQLite writer.
///
/// When this queue is full the ledger observer blocks. That is deliberate: the
/// indexer must not silently drop chain events, and memory use must remain bounded.
pub const DEFAULT_WORKER_QUEUE_CAPACITY: usize = 256;

/// Convert a borrowed adopt notification into an owned event.
///
/// Origin is not a valid block application point. It cannot occur for a real adopt
/// notification, but is rejected explicitly rather than being indexed as a block.
pub fn owned_adopted_block(block: AdoptedBlock<'_>) -> anyhow::Result<OwnedAdoptedBlock> {
    let (slot, block_hash) = point_parts(block.point)?;
    let tx_count = u32::try_from(block.transactions().count()).unwrap_or(u32::MAX);
    let transaction_ids = block.block.transaction_bodies.iter().map(|body| body.id()).collect::<BTreeSet<_>>();
    let (consumed, ephemeral_consumed) = split_consumed_utxos(block.utxo, &transaction_ids);
    let mut produced = produced_utxos(block.utxo);

    // DiffSet::consume removes a same-diff production, so ephemeral outputs are absent from
    // `utxo.produced`. The full block still carries their transaction outputs; recover those few
    // values here because undo validation needs the production/consumption pairing to be explicit.
    for ephemeral in &ephemeral_consumed {
        let output = transaction_output(block.block, &ephemeral.input).ok_or_else(|| {
            anyhow::anyhow!(
                "ephemeral input {}#{} has no matching output in the adopted block",
                ephemeral.input.transaction_id,
                ephemeral.input.index
            )
        })?;
        produced.push(ProducedUtxo { input: ephemeral.input, output: Arc::new(output) });
    }

    Ok(OwnedAdoptedBlock {
        slot,
        block_height: block.block_height,
        epoch: u64::from(block.epoch),
        block_hash,
        tx_count,
        produced,
        consumed,
        ephemeral_consumed,
    })
}

/// Convert a borrowed undo notification into an owned event.
///
/// The undo inverts the meaning of the diff: outputs produced by the discarded
/// block must be removed, while inputs consumed by it must become live again.
/// Only inputs are required for the latter because current-only rows are retained
/// with spent markers through the rollback window.
pub fn owned_undone_block(block: UndoneBlock<'_>) -> anyhow::Result<OwnedUndoneBlock> {
    let (slot, block_hash) = point_parts(block.point)?;

    Ok(OwnedUndoneBlock {
        slot,
        block_height: block.block_height,
        epoch: u64::from(block.epoch),
        block_hash,
        produced: produced_inputs(block.utxo),
        consumed: consumed_utxos(block.utxo),
    })
}

fn point_parts(point: Point) -> anyhow::Result<(u64, [u8; 32])> {
    match point {
        Point::Origin => anyhow::bail!("ledger observer emitted a block event at Point::Origin"),
        Point::Specific(slot, hash, _) => {
            let mut bytes = [0_u8; 32];
            bytes.copy_from_slice(hash.as_ref());
            Ok((slot.as_u64(), bytes))
        }
    }
}

fn produced_utxos(diff: &amaru_ledger::observers::UtxoDiff) -> Vec<ProducedUtxo> {
    diff.produced.iter().map(|(input, output)| ProducedUtxo { input: *input, output: Arc::clone(output) }).collect()
}

fn produced_inputs(diff: &amaru_ledger::observers::UtxoDiff) -> Vec<ConsumedUtxo> {
    diff.produced.keys().map(|input| ConsumedUtxo { input: *input }).collect()
}

fn consumed_utxos(diff: &amaru_ledger::observers::UtxoDiff) -> Vec<ConsumedUtxo> {
    diff.consumed.iter().map(|input| ConsumedUtxo { input: *input }).collect()
}

fn transaction_output(block: &Block, input: &TransactionInput) -> Option<MemoizedTransactionOutput> {
    let body = block.transaction_bodies.iter().find(|body| body.id() == input.transaction_id)?;
    if let Some(output) = body.outputs.get(usize::from(input.index)) {
        return Some(output.clone());
    }

    // Collateral-return outputs are not part of the regular output vector. The ledger assigns
    // them the first index after that vector, so they need the same ephemeral reconstruction.
    if usize::from(input.index) == body.outputs.len() { body.collateral_return.as_deref().cloned() } else { None }
}

fn split_consumed_utxos(
    diff: &amaru_ledger::observers::UtxoDiff,
    transaction_ids: &BTreeSet<amaru_kernel::Hash<32>>,
) -> (Vec<ConsumedUtxo>, Vec<ConsumedUtxo>) {
    let mut consumed = Vec::new();
    let mut ephemeral = Vec::new();
    for input in diff.consumed.iter() {
        let item = ConsumedUtxo { input: *input };
        if transaction_ids.contains(&input.transaction_id) {
            ephemeral.push(item);
        } else {
            consumed.push(item);
        }
    }
    (consumed, ephemeral)
}

/// Cloneable sender used by ledger observer callbacks.
#[derive(Clone)]
pub struct WorkerSink {
    sender: SyncSender<OwnedLedgerEvent>,
    queued: Arc<AtomicUsize>,
}

impl WorkerSink {
    /// Enqueue an event, blocking when the bounded queue is full.
    ///
    /// Blocking is intentional backpressure. An error means the writer thread is
    /// gone; callers should surface it rather than pretending the event was indexed.
    pub fn send(&self, event: OwnedLedgerEvent) -> anyhow::Result<()> {
        self.queued.fetch_add(1, Ordering::SeqCst);
        self.sender.send(event).map_err(|_| {
            self.queued.fetch_sub(1, Ordering::SeqCst);
            anyhow::anyhow!("indexer worker channel is closed")
        })
    }

    pub fn len(&self) -> usize {
        self.queued.load(Ordering::SeqCst)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Owner of the single SQLite writer thread.
pub struct WorkerHandle {
    sink: WorkerSink,
    stats: Arc<Mutex<WorkerStats>>,
    join: Mutex<Option<JoinHandle<anyhow::Result<WorkerStats>>>>,
}

impl WorkerHandle {
    /// Start a worker with [`DEFAULT_WORKER_QUEUE_CAPACITY`].
    pub fn spawn(config: &IndexerConfig) -> anyhow::Result<Self> {
        Self::spawn_with_queue_capacity(config, DEFAULT_WORKER_QUEUE_CAPACITY)
    }

    /// Start the single SQLite writer thread.
    ///
    /// SQLite is opened inside the worker thread so the `Connection` never crosses
    /// threads after use. Errors are returned by [`Self::join`], not raised by panic.
    pub fn spawn_with_queue_capacity(config: &IndexerConfig, queue_capacity: usize) -> anyhow::Result<Self> {
        if queue_capacity == 0 {
            anyhow::bail!("indexer worker queue capacity must be greater than zero");
        }

        let (sender, receiver) = sync_channel(queue_capacity);
        let queued = Arc::new(AtomicUsize::new(0));
        let stats = Arc::new(Mutex::new(WorkerStats::default()));
        let sqlite_path = config.sqlite_path.clone();

        let worker_queued = Arc::clone(&queued);
        let worker_stats = Arc::clone(&stats);
        let join = std::thread::Builder::new()
            .name("amaru-indexer-sqlite-writer".to_string())
            .spawn(move || run_worker(sqlite_path, receiver, worker_queued, worker_stats))
            .context("spawn indexer SQLite worker thread")?;

        Ok(Self { sink: WorkerSink { sender, queued }, stats, join: Mutex::new(Some(join)) })
    }

    /// Return a sender suitable for application-controlled shutdown or tests.
    pub fn sink(&self) -> WorkerSink {
        self.sink.clone()
    }

    /// Build ledger observers which convert and enqueue every block lifecycle event.
    ///
    /// Conversion/send failures are reported loudly on stderr because observer
    /// callbacks have no error channel. In normal operation neither conversion nor
    /// sending should fail; a send failure means the worker has already terminated.
    pub fn ledger_observers(&self) -> LedgerObservers {
        let sink = self.sink();
        LedgerObservers::new().on_block(move |event| match event {
            amaru_ledger::observers::LedgerBlockEvent::Adopted(block) => match owned_adopted_block(block) {
                Ok(event) => {
                    if let Err(error) = sink.send(OwnedLedgerEvent::Adopted(event)) {
                        eprintln!("amaru-indexer: failed to enqueue adopted block: {error:#}");
                    }
                }
                Err(error) => eprintln!("amaru-indexer: failed to convert adopted block at {}: {error:#}", block.point),
            },
            amaru_ledger::observers::LedgerBlockEvent::Undone(block) => match owned_undone_block(block) {
                Ok(event) => {
                    if let Err(error) = sink.send(OwnedLedgerEvent::Undone(event)) {
                        eprintln!("amaru-indexer: failed to enqueue undone block: {error:#}");
                    }
                }
                Err(error) => eprintln!("amaru-indexer: failed to convert undone block at {}: {error:#}", block.point),
            },
        })
    }

    /// Current cumulative worker counters.
    pub fn stats(&self) -> WorkerStats {
        *lock(&self.stats)
    }

    /// Ask the writer to finish already queued events and stop.
    pub fn request_shutdown(&self) -> anyhow::Result<()> {
        self.sink.send(OwnedLedgerEvent::Shutdown)
    }

    /// Join the writer thread. Send [`OwnedLedgerEvent::Shutdown`] first unless all
    /// senders have been dropped; otherwise the worker is legitimately waiting for input.
    pub fn join(self) -> anyhow::Result<WorkerStats> {
        let join = {
            let mut guard = lock(&self.join);
            guard.take().ok_or_else(|| anyhow::anyhow!("indexer worker was already joined"))?
        };
        join.join().map_err(|_| anyhow::anyhow!("indexer worker thread panicked"))?
    }

    /// Request graceful shutdown and wait for the SQLite writer result.
    pub fn shutdown_and_join(self) -> anyhow::Result<WorkerStats> {
        self.request_shutdown()?;
        self.join()
    }
}

fn run_worker(
    sqlite_path: std::path::PathBuf,
    receiver: Receiver<OwnedLedgerEvent>,
    queued: Arc<AtomicUsize>,
    stats: Arc<Mutex<WorkerStats>>,
) -> anyhow::Result<WorkerStats> {
    let mut conn = schema::open_database(&sqlite_path)
        .with_context(|| format!("open indexer SQLite database {}", sqlite_path.display()))?;
    schema::migrate(&conn).context("migrate indexer SQLite database")?;

    loop {
        let event = match receiver.recv() {
            Ok(event) => event,
            Err(_) => break,
        };
        queued.fetch_sub(1, Ordering::SeqCst);
        update_queue_len(&stats, queued.load(Ordering::SeqCst));

        match event {
            OwnedLedgerEvent::Adopted(block) => {
                let produced = block.produced.len() as u64;
                let consumed = block.consumed.len() as u64;
                let slot = block.slot;
                let height = block.block_height;
                apply::apply_adopted(&mut conn, &block)
                    .with_context(|| format!("apply adopted block at slot {slot}"))?;
                let (tip_slot, tip_height) = indexed_checkpoint(&conn)?;
                debug_assert_eq!(tip_slot, slot);
                debug_assert_eq!(tip_height, height);
                update_stats(&stats, |stats| {
                    stats.blocks_applied += 1;
                    stats.utxos_written += produced;
                    stats.utxos_spent += consumed;
                    stats.indexed_tip_slot = tip_slot;
                    stats.indexed_tip_height = tip_height;
                });
            }
            OwnedLedgerEvent::Undone(block) => {
                let removed = block.produced.len() as u64;
                let readmitted = block.consumed.len() as u64;
                let slot = block.slot;
                apply::apply_undone(&mut conn, &block).with_context(|| format!("apply undone block at slot {slot}"))?;
                let (tip_slot, tip_height) = indexed_checkpoint(&conn)?;
                update_stats(&stats, |stats| {
                    stats.blocks_undone += 1;
                    stats.utxos_written += readmitted;
                    stats.utxos_spent += removed;
                    stats.indexed_tip_slot = tip_slot;
                    stats.indexed_tip_height = tip_height;
                });
            }
            OwnedLedgerEvent::Shutdown => break,
        }

        update_queue_len(&stats, queued.load(Ordering::SeqCst));
    }

    Ok(*lock(&stats))
}

fn indexed_checkpoint(conn: &rusqlite::Connection) -> anyhow::Result<(u64, u64)> {
    let meta = schema::read_meta(conn).context("read indexed checkpoint after applying block event")?;
    Ok((meta.indexed_tip_slot, meta.indexed_tip_height))
}

fn update_stats(stats: &Arc<Mutex<WorkerStats>>, update: impl FnOnce(&mut WorkerStats)) {
    let mut guard = lock(stats);
    update(&mut guard);
}

fn update_queue_len(stats: &Arc<Mutex<WorkerStats>>, queue_len: usize) {
    update_stats(stats, |stats| stats.queue_len = queue_len as u64);
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Convenience free function matching the worker terminology used by embedders.
pub fn spawn_worker(config: &IndexerConfig) -> anyhow::Result<WorkerHandle> {
    WorkerHandle::spawn(config)
}
