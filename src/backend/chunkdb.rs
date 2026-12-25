// Copyright (c) 2026 Ant Group Corporation.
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

#[cfg(target_os = "linux")]
use super::cache_write_budget::CacheWritePermit;
use super::slow_write_txn;
use crate::utils::now_epoch_secs;
use bytemuck::{Pod, Zeroable};
use heed::{
    BoxedError, BytesDecode, BytesEncode, Database, Env, EnvOpenOptions, MdbError, RwTxn,
    WithoutTls,
};
use heed_types::Bytes;
use opentelemetry::global;
use opentelemetry::metrics::{Counter, Histogram, Meter};
use opentelemetry::KeyValue;
use serde_json::{json, Value};
use sha2::Digest;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt::{Display, Formatter};
use std::io::{self, ErrorKind, Write};
use std::ops::Bound::{Excluded, Unbounded};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

mod capacity;
mod maintenance;
pub use capacity::parse_chunk_db_size;

pub const CHUNK_DB_NAME: &str = "data";
const ACCESS_DB_NAME: &str = "chunk_access";
const ACCESS_INDEX_DB_NAME: &str = "chunk_access_index";
pub const MAX_DBS: u32 = 16;
pub const LMDB_MAX_READERS: u32 = 4096;
#[cfg(all(target_os = "linux", not(test)))]
pub const CHUNK_DB_SIZE: usize = 100 * 1024 * 1024 * 1024_usize;
// Keep test/non-Linux LMDB maps small enough for local development environments.
// This intentionally differs from production to avoid EPERM/oversized map issues.
#[cfg(any(test, not(target_os = "linux")))]
pub const CHUNK_DB_SIZE: usize = 512 * 1024 * 1024_usize;
const GC_BATCH: usize = 128;
// Bound the timestamp fallback while including cold keys outside the
// first hash-ordered eviction batch.
const LRU_SAMPLE: usize = GC_BATCH * 16;
const ACCESS_BATCH_SIZE: usize = 1024;
const ADD_CHUNKS_BATCH_SIZE: usize = 16;
pub(crate) const CHUNK_STORE_BATCH_SIZE: usize = 64;
const CHUNK_STORE_BATCH_BYTES: usize = 4 * 1024 * 1024;
const ACCESS_REFRESH_INTERVAL_SECS: u64 = 300;
const ACCESS_UPDATE_MIN_INTERVAL_SECS: u64 = 60;
const DEFAULT_GC_EXPIRE_SECS: u64 = 24 * 60 * 60;
const GC_HIGH_WATERMARK: f64 = 0.80;
const GC_LOW_WATERMARK: f64 = 0.70;
const MAX_RECLAIM_ATTEMPTS: usize = 4;

#[derive(Debug)]
struct ChunkDbMetrics {
    get_total: Counter<u64>,
    get_duration: Histogram<f64>,
    get_bytes: Counter<u64>,
    add_total: Counter<u64>,
    add_bytes: Counter<u64>,
    touch_total: Counter<u64>,
    gc_removed_total: Counter<u64>,
    gc_duration: Histogram<f64>,
}

impl ChunkDbMetrics {
    fn new(meter: &Meter) -> Self {
        Self {
            get_total: meter
                .u64_counter("distill_fs.chunkdb.get_total")
                .with_description("Total ChunkDB read attempts")
                .init(),
            get_duration: meter
                .f64_histogram("distill_fs.chunkdb.get_duration_ms")
                .with_description("ChunkDB read duration")
                .with_unit("ms")
                .init(),
            get_bytes: meter
                .u64_counter("distill_fs.chunkdb.get_bytes")
                .with_description("Bytes read from ChunkDB")
                .with_unit("By")
                .init(),
            add_total: meter
                .u64_counter("distill_fs.chunkdb.add_total")
                .with_description("Total ChunkDB add attempts")
                .init(),
            add_bytes: meter
                .u64_counter("distill_fs.chunkdb.add_bytes")
                .with_description("Bytes added to ChunkDB")
                .with_unit("By")
                .init(),
            touch_total: meter
                .u64_counter("distill_fs.chunkdb.touch_total")
                .with_description("Total ChunkDB touch attempts")
                .init(),
            gc_removed_total: meter
                .u64_counter("distill_fs.chunkdb.gc_removed_total")
                .with_description("Chunks removed by ChunkDB GC")
                .init(),
            gc_duration: meter
                .f64_histogram("distill_fs.chunkdb.gc_duration_ms")
                .with_description("ChunkDB GC duration")
                .with_unit("ms")
                .init(),
        }
    }

    fn record_get(&self, result: &'static str, elapsed_ms: f64, bytes: usize) {
        let attrs = [KeyValue::new("result", result)];
        self.get_total.add(1, &attrs);
        self.get_duration.record(elapsed_ms, &attrs);
        if bytes > 0 {
            self.get_bytes.add(bytes as u64, &attrs);
        }
    }

    fn record_add(&self, result: &'static str, count: u64, bytes: u64) {
        let attrs = [KeyValue::new("result", result)];
        self.add_total.add(count, &attrs);
        if bytes > 0 {
            self.add_bytes.add(bytes, &attrs);
        }
    }

    fn record_touch(&self, result: &'static str) {
        self.touch_total.add(1, &[KeyValue::new("result", result)]);
    }

    fn record_gc(&self, mode: &'static str, result: &'static str, elapsed_ms: f64, removed: usize) {
        let attrs = [KeyValue::new("mode", mode), KeyValue::new("result", result)];
        self.gc_duration.record(elapsed_ms, &attrs);
        if removed > 0 {
            self.gc_removed_total.add(removed as u64, &attrs);
        }
    }
}

pub trait ChunkIndexControl: Send + Sync {
    fn register_chunk(&self, checksum: &CheckSum) -> bool;
    fn register_chunks(&self, checksums: &[CheckSum]) -> bool {
        checksums
            .iter()
            .all(|checksum| self.register_chunk(checksum))
    }
    // Optional cache admissions may publish ownership asynchronously.
    fn register_cached_chunks(&self, checksums: Vec<CheckSum>) {
        let _ = self.register_chunks(&checksums);
    }
    fn unregister_chunk(&self, checksum: &CheckSum) -> bool;
    fn unregister_chunks(&self, checksums: &[CheckSum]) -> bool {
        checksums
            .iter()
            .all(|checksum| self.unregister_chunk(checksum))
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub enum CheckSumMethod {
    Sha256 = 0,
    Blake3 = 1,
    Unknown = 2,
}

impl From<u8> for CheckSumMethod {
    fn from(value: u8) -> Self {
        match value {
            0 => Self::Sha256,
            1 => Self::Blake3,
            _ => Self::Unknown,
        }
    }
}

impl From<CheckSumMethod> for u8 {
    fn from(value: CheckSumMethod) -> Self {
        value as u8
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct CheckSum {
    pub(crate) raw: [u8; 32],
    pub(crate) method: CheckSumMethod,
}

impl Display for CheckSum {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}:{}", self.method, hex::encode(self.raw))
    }
}

impl Ord for CheckSum {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.method != other.method {
            self.method.cmp(&other.method)
        } else {
            self.raw.cmp(&other.raw)
        }
    }
}

impl PartialOrd for CheckSum {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl CheckSum {
    pub fn empty() -> Self {
        Self {
            raw: [0_u8; 32],
            method: CheckSumMethod::Unknown,
        }
    }

    pub fn new(raw: &[u8], method: CheckSumMethod) -> io::Result<Self> {
        let mut cs = Self {
            raw: [0_u8; 32],
            method,
        };
        if cs.raw.len() != raw.len() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "Invalid checksum data len",
            ));
        }
        cs.raw.copy_from_slice(raw);
        Ok(cs)
    }

    pub fn from_data(data: &[u8], method: CheckSumMethod) -> Self {
        let raw: [u8; 32] = match method {
            CheckSumMethod::Sha256 => sha2::Sha256::new().chain_update(data).finalize().into(),
            CheckSumMethod::Blake3 => blake3::hash(data).into(),
            _ => blake3::hash(data).into(),
        };
        Self::new(&raw, method).unwrap()
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct CheckSumOnDisk {
    raw: [u8; 32],
    method: u8,
    reserved: [u8; 7],
}

impl CheckSumOnDisk {
    pub(crate) fn is_valid(&self) -> bool {
        self.method < 2
    }
}

impl From<CheckSum> for CheckSumOnDisk {
    fn from(value: CheckSum) -> Self {
        let method = value.method.into();
        Self {
            raw: value.raw,
            method,
            reserved: [0_u8; 7],
        }
    }
}

impl From<CheckSumOnDisk> for CheckSum {
    fn from(value: CheckSumOnDisk) -> Self {
        let method = value.method.into();
        Self {
            raw: value.raw,
            method,
        }
    }
}

impl<'a> BytesEncode<'a> for CheckSumOnDisk {
    type EItem = CheckSumOnDisk;

    fn bytes_encode(item: &'a Self::EItem) -> Result<Cow<'a, [u8]>, BoxedError> {
        Ok(Cow::Borrowed(bytemuck::bytes_of(item)))
    }
}

impl<'a> BytesDecode<'a> for CheckSumOnDisk {
    type DItem = &'a CheckSumOnDisk;

    fn bytes_decode(bytes: &'a [u8]) -> Result<Self::DItem, BoxedError> {
        Ok(bytemuck::from_bytes(bytes))
    }
}

impl Ord for CheckSumOnDisk {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.method != other.method {
            self.method.cmp(&other.method)
        } else {
            self.raw.cmp(&other.raw)
        }
    }
}

impl PartialOrd for CheckSumOnDisk {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
struct AccessTime {
    secs: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct GcDeleteResult {
    pub removed: usize,
    pub checksums: Vec<CheckSum>,
}

impl AccessTime {
    fn is_recent(self, now: u64) -> bool {
        now.saturating_sub(self.secs) < ACCESS_UPDATE_MIN_INTERVAL_SECS
    }
}

impl<'a> BytesEncode<'a> for AccessTime {
    type EItem = AccessTime;

    fn bytes_encode(item: &'a Self::EItem) -> Result<Cow<'a, [u8]>, BoxedError> {
        Ok(Cow::Owned(item.secs.to_be_bytes().to_vec()))
    }
}

impl<'a> BytesDecode<'a> for AccessTime {
    type DItem = AccessTime;

    fn bytes_decode(bytes: &'a [u8]) -> Result<Self::DItem, BoxedError> {
        if bytes.len() != 8 {
            return Err("Invalid access time length".into());
        }
        Ok(AccessTime {
            secs: u64::from_be_bytes(bytes.try_into()?),
        })
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
struct AccessKey {
    last_access: u64,
    cs: CheckSumOnDisk,
}

impl AccessKey {
    fn new(last_access: u64, cs: CheckSumOnDisk) -> Self {
        Self { last_access, cs }
    }
}

impl Ord for AccessKey {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.last_access.cmp(&other.last_access) {
            Ordering::Equal => self.cs.cmp(&other.cs),
            other => other,
        }
    }
}

impl PartialOrd for AccessKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<'a> BytesEncode<'a> for AccessKey {
    type EItem = AccessKey;

    fn bytes_encode(item: &'a Self::EItem) -> Result<Cow<'a, [u8]>, BoxedError> {
        let mut key = Vec::with_capacity(8 + std::mem::size_of::<CheckSumOnDisk>());
        key.extend_from_slice(&item.last_access.to_be_bytes());
        key.extend_from_slice(bytemuck::bytes_of(&item.cs));
        Ok(Cow::Owned(key))
    }
}

impl<'a> BytesDecode<'a> for AccessKey {
    type DItem = AccessKey;

    fn bytes_decode(bytes: &'a [u8]) -> Result<Self::DItem, BoxedError> {
        let expected = 8 + std::mem::size_of::<CheckSumOnDisk>();
        if bytes.len() != expected {
            return Err("Invalid access key length".into());
        }
        let last_access = u64::from_be_bytes(bytes[0..8].try_into()?);
        let cs = *bytemuck::from_bytes(&bytes[8..expected]);
        Ok(AccessKey { last_access, cs })
    }
}

type ChunkDataDb = Database<CheckSumOnDisk, Bytes>;
type ChunkAccessDb = Database<CheckSumOnDisk, AccessTime>;
type ChunkAccessIndexDb = Database<AccessKey, Bytes>;

pub struct ChunkDB {
    env: Env<WithoutTls>,
    data_db: ChunkDataDb,
    access_db: ChunkAccessDb,
    access_index: ChunkAccessIndexDb,
    #[allow(dead_code)] // cloned into WriterThread during construction
    index_ctl: Option<Arc<dyn ChunkIndexControl>>,
    metrics: ChunkDbMetrics,
    writer_channel: Arc<WriterChannel>,
    writer_handle: Option<thread::JoinHandle<()>>,
}

impl std::fmt::Debug for ChunkDB {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkDB").finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// Writer thread — serialises all write_txn calls with priority ordering.
// ---------------------------------------------------------------------------

use std::collections::VecDeque;
use std::sync::mpsc;

struct ChunkBatch {
    chunks: Vec<(CheckSum, Arc<Vec<u8>>)>,
    deadline: Option<Instant>,
    #[cfg(target_os = "linux")]
    // Drop the payloads before returning their reservations.
    _permits: Vec<CacheWritePermit>,
}

enum WriteRequest {
    AddChunksBatch {
        batch: ChunkBatch,
        reply: mpsc::SyncSender<anyhow::Result<()>>,
    },
    DeleteKeys {
        keys: Vec<AccessKey>,
        reply: mpsc::SyncSender<anyhow::Result<GcDeleteResult>>,
    },
}

#[derive(Default)]
struct WriteQueue {
    /// Priority 2: add_chunk / add_chunks (highest)
    high: VecDeque<WriteRequest>,
    /// Priority 1: delete_keys (GC)
    medium: VecDeque<WriteRequest>,
    /// Priority 0: access updates (lowest, coalesced via HashSet)
    access_pending: HashSet<CheckSumOnDisk>,
    stop: bool,
}

struct WriterChannel {
    inner: Mutex<WriteQueue>,
    cond: Condvar,
    #[cfg(test)]
    before_batch_write_txn: Mutex<Option<mpsc::Sender<()>>>,
}

impl Default for WriterChannel {
    fn default() -> Self {
        Self {
            inner: Mutex::new(WriteQueue::default()),
            cond: Condvar::new(),
            #[cfg(test)]
            before_batch_write_txn: Mutex::new(None),
        }
    }
}

impl WriterChannel {
    fn submit_high(&self, req: WriteRequest) {
        let mut q = self.inner.lock().unwrap();
        q.high.push_back(req);
        drop(q);
        self.cond.notify_one();
    }

    fn submit_medium(&self, req: WriteRequest) {
        let mut q = self.inner.lock().unwrap();
        q.medium.push_back(req);
        drop(q);
        self.cond.notify_one();
    }

    fn enqueue_access(&self, cs: CheckSumOnDisk) {
        let mut q = self.inner.lock().unwrap();
        let inserted = q.access_pending.insert(cs);
        drop(q);
        if inserted {
            self.cond.notify_one();
        }
    }

    fn enqueue_access_many<I: IntoIterator<Item = CheckSumOnDisk>>(&self, checksums: I) {
        let mut q = self.inner.lock().unwrap();
        let mut any = false;
        for cs in checksums {
            if q.access_pending.insert(cs) {
                any = true;
            }
        }
        drop(q);
        if any {
            self.cond.notify_one();
        }
    }
}

struct WriterThread {
    env: Env<WithoutTls>,
    data_db: ChunkDataDb,
    access_db: ChunkAccessDb,
    access_index: ChunkAccessIndexDb,
    index_ctl: Option<Arc<dyn ChunkIndexControl>>,
    channel: Arc<WriterChannel>,
}

impl WriterThread {
    fn run(self) {
        let refresh = Duration::from_secs(ACCESS_REFRESH_INTERVAL_SECS);
        loop {
            // --- drain by priority ---
            let (high, medium, access, should_stop) = {
                let mut q = self.channel.inner.lock().unwrap();
                if q.high.is_empty()
                    && q.medium.is_empty()
                    && q.access_pending.is_empty()
                    && !q.stop
                {
                    let (guard, _) = self.channel.cond.wait_timeout(q, refresh).unwrap();
                    q = guard;
                }
                let high: Vec<WriteRequest> = q.high.drain(..).collect();
                let medium: Vec<WriteRequest> = q.medium.drain(..).collect();
                let access: Vec<CheckSumOnDisk> = q.access_pending.drain().collect();
                let stop = q.stop;
                (high, medium, access, stop)
            };

            // --- process high priority: add_chunk / add_chunks ---
            self.process_high(high);

            // --- process medium priority: delete_keys ---
            self.process_medium(medium);

            // --- process low priority: access updates ---
            self.process_access_updates(&access);

            if should_stop {
                break;
            }
        }
    }

    fn process_high(&self, requests: Vec<WriteRequest>) {
        for req in requests {
            match req {
                WriteRequest::AddChunksBatch { batch, reply } => {
                    let result = self.do_add_chunks_batch(&batch);
                    drop(batch);
                    let _ = reply.send(result);
                }
                _ => unreachable!(),
            }
        }
    }

    fn process_medium(&self, requests: Vec<WriteRequest>) {
        for req in requests {
            match req {
                WriteRequest::DeleteKeys { keys, reply } => {
                    let result = self.do_delete_keys(keys);
                    let _ = reply.send(result);
                }
                _ => unreachable!(),
            }
        }
    }

    fn process_access_updates(&self, checksums: &[CheckSumOnDisk]) {
        if checksums.is_empty() {
            return;
        }
        let now = now_epoch_secs();
        // Always process the first batch unconditionally.
        let first_end = checksums.len().min(ACCESS_BATCH_SIZE);
        self.commit_access_batch(&checksums[..first_end], now);
        let mut offset = first_end;
        while offset < checksums.len() {
            // Between batches, check if higher-priority work has arrived.
            // If so, re-enqueue ALL remaining checksums and yield.
            {
                let q = self.channel.inner.lock().unwrap();
                if !q.high.is_empty() || !q.medium.is_empty() {
                    drop(q);
                    self.channel
                        .enqueue_access_many(checksums[offset..].iter().copied());
                    return;
                }
            }
            let batch_end = (offset + ACCESS_BATCH_SIZE).min(checksums.len());
            self.commit_access_batch(&checksums[offset..batch_end], now);
            offset = batch_end;
        }
    }

    fn commit_access_batch(&self, batch: &[CheckSumOnDisk], now: u64) {
        // A warm batch can drain without competing for LMDB's single writer.
        // Mixed batches still recheck timestamps under the write transaction.
        if let Ok(txn) = self.env.read_txn() {
            if batch.iter().all(
                |cs| matches!(self.access_db.get(&txn, cs), Ok(Some(old)) if old.is_recent(now)),
            ) {
                return;
            }
        }
        let update = || -> heed::Result<()> {
            let mut txn = slow_write_txn(&self.env, "WriterThread::access_update")?;
            if self.at_capacity(&txn)? {
                return Ok(());
            }
            for cs in batch {
                // A delayed hit must not resurrect an entry evicted by another process.
                if self.data_db.get(&txn, cs)?.is_some() {
                    ChunkDB::update_access(&self.access_db, &self.access_index, &mut txn, cs, now)?;
                }
            }
            txn.commit()
        };
        if let Err(e) = update() {
            warn!(err = debug(e), "Failed to update chunk access batch.");
        }
    }

    fn live_page_limit(&self) -> usize {
        let size = self.env.info().map_size;
        size - size / 10
    }

    // Check live pages inside LMDB's serialized write transaction. All mount and
    // peer writers see the same budget, including uncommitted pages of this batch.
    // Keep the last 10% for copy-on-write, the free list and index maintenance.
    fn at_capacity(&self, txn: &RwTxn<'_>) -> heed::Result<bool> {
        let mut used = 0;
        for stat in [
            self.data_db.stat(txn)?,
            self.access_db.stat(txn)?,
            self.access_index.stat(txn)?,
        ] {
            used += (stat.branch_pages + stat.leaf_pages + stat.overflow_pages)
                * stat.page_size as usize;
        }
        Ok(used >= self.live_page_limit())
    }

    fn do_add_chunks_batch(&self, batch: &ChunkBatch) -> anyhow::Result<()> {
        let mut pending = batch.chunks.as_slice();
        let mut skipped = None;
        while !pending.is_empty() {
            let count = if batch.deadline.is_some() {
                Self::backfill_batch_len(pending)
            } else {
                pending.len().min(ADD_CHUNKS_BATCH_SIZE)
            };
            let (chunks, rest) = pending.split_at(count);
            self.do_add_chunks_sub_batch(chunks, batch.deadline, &mut skipped)?;
            pending = rest;
        }
        skipped.map_or(Ok(()), Err)
    }

    fn backfill_batch_len(chunks: &[(CheckSum, Arc<Vec<u8>>)]) -> usize {
        let mut bytes = 0;
        let mut count = 0;
        for (_, data) in chunks.iter().take(CHUNK_STORE_BATCH_SIZE) {
            // A single oversized chunk must still make progress on its own.
            if count > 0 && bytes + data.len() > CHUNK_STORE_BATCH_BYTES {
                break;
            }
            bytes += data.len();
            count += 1;
        }
        count
    }

    // Own the transaction here so all error paths release the writer
    // before retrying a split batch or starting synchronous eviction.
    fn write_batch(
        &self,
        mut wtxn: RwTxn<'_>,
        batch: &[(CheckSum, Arc<Vec<u8>>)],
    ) -> heed::Result<bool> {
        let now = now_epoch_secs();
        if self.at_capacity(&wtxn)? {
            return Ok(false);
        }
        if self.data_db.is_empty(&wtxn)?
            && self.access_db.is_empty(&wtxn)?
            && self.access_index.is_empty(&wtxn)?
        {
            maintenance::initialize_empty(&self.env, &mut wtxn)?;
        }
        for (cs, data) in batch {
            let key = CheckSumOnDisk::from(*cs);
            self.data_db
                .get_or_put_reserved(&mut wtxn, &key, data.len(), |reserved| {
                    reserved.write_all(data)
                })?;
            // Newly cached bytes must be evictable even after a crash.
            ChunkDB::update_access(&self.access_db, &self.access_index, &mut wtxn, &key, now)?;
        }
        if self.at_capacity(&wtxn)? {
            return Ok(false);
        }
        wtxn.commit()?;
        Ok(true)
    }

    fn do_add_chunks_sub_batch(
        &self,
        batch: &[(CheckSum, Arc<Vec<u8>>)],
        deadline: Option<Instant>,
        skipped: &mut Option<anyhow::Error>,
    ) -> anyhow::Result<()> {
        let check_deadline = || {
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(io::Error::new(
                    ErrorKind::TimedOut,
                    "Cache backfill expired",
                ));
            }
            Ok(())
        };
        let mut attempts = 0;
        let mut retried_empty = false;
        loop {
            check_deadline()?;
            #[cfg(test)]
            if let Some(ready) = self.channel.before_batch_write_txn.lock().unwrap().take() {
                let _ = ready.send(());
            }
            let wtxn = slow_write_txn(&self.env, "WriterThread::add_chunks")?;
            check_deadline()?;
            let map_full = match self.write_batch(wtxn, batch) {
                Ok(true) => break,
                Ok(false) => false,
                Err(heed::Error::Mdb(MdbError::MapFull)) => true,
                Err(e) => return Err(e.into()),
            };
            // The failed transaction has released the writer. Only count
            // distinct overflow payloads and one leaf per tree. Small values
            // can share a leaf, and eviction can remove existing hits.
            let stat = {
                let txn = self.env.read_txn()?;
                self.data_db.stat(&txn)?
            };
            let page = stat.page_size as usize;
            let budget = self.live_page_limit().saturating_sub(3 * page);
            let footprint = |data: &[u8]| {
                if data.len() <= page / 2 {
                    return 0;
                }
                // The first overflow page includes LMDB's 16-byte header.
                (data.len() + 16).next_multiple_of(page)
            };
            let mut seen = HashSet::new();
            let bytes = batch
                .iter()
                .filter(|(cs, _)| seen.insert(CheckSumOnDisk::from(*cs)))
                .map(|(_, data)| footprint(data))
                .sum::<usize>();
            let failure = if map_full || deadline.is_none() {
                anyhow::Error::new(heed::Error::Mdb(MdbError::MapFull))
            } else {
                io::Error::new(ErrorKind::WouldBlock, "ChunkDB GC headroom reserved").into()
            };
            let oversized = |item: &(CheckSum, Arc<Vec<u8>>)| footprint(&item.1) >= budget;
            if deadline.is_some() && batch.iter().any(oversized) {
                // Cache the runs on both sides of an impossible value.
                for part in batch.split(oversized).filter(|part| !part.is_empty()) {
                    self.do_add_chunks_sub_batch(part, deadline, skipped)?;
                }
                // A byte boundary can isolate the impossible value. Still try
                // later sub-batches before reporting the skipped chunk.
                *skipped = Some(failure);
                return Ok(());
            }
            // Below the low watermark a forced GC may only evict one key.
            // Let large backfills commit a prefix instead of waiting for
            // the whole batch to fit. Limit pressure retries to 64 -> 32
            // -> 16, retaining the existing empty-map recovery below that.
            if deadline.is_some()
                && batch.len() > 1
                && (batch.len() > ADD_CHUNKS_BATCH_SIZE || bytes >= budget || stat.entries == 0)
            {
                let (first, rest) = batch.split_at(batch.len() / 2);
                self.do_add_chunks_sub_batch(first, deadline, skipped)?;
                return self.do_add_chunks_sub_batch(rest, deadline, skipped);
            }
            if bytes >= budget {
                return Err(failure);
            }
            if stat.entries == 0 {
                if !map_full {
                    return Err(failure);
                }
                // The last GC commit can still pin a page between two free
                // extents. Advance once and retry the actual allocation before
                // spending more pages on metadata. An empty trim cannot help.
                let diagnostic = || {
                    format!(
                        "MDB_MAP_FULL in empty ChunkDB ({} payload bytes, {} byte map). \
                         Check for readers pinning pages and retry. If contiguous space \
                         remains unavailable, drain all users before replacing the cache.",
                        batch.iter().map(|(_, data)| data.len()).sum::<usize>(),
                        self.env.info().map_size,
                    )
                };
                if retried_empty {
                    return Err(failure.context(diagnostic()));
                }
                check_deadline()?;
                match maintenance::finish_reclaim(&self.env) {
                    Ok(()) => {}
                    Err(heed::Error::Mdb(MdbError::MapFull)) => {
                        return Err(failure.context(diagnostic()))
                    }
                    Err(e) => return Err(e.into()),
                }
                retried_empty = true;
                continue;
            }
            if deadline.is_some() {
                maintenance::request_trim(&self.env)?;
                return Err(failure);
            }
            // Only explicit writes may evict synchronously.
            if attempts >= MAX_RECLAIM_ATTEMPTS || self.gc_lru_direct(GC_BATCH)? == 0 {
                return Err(failure);
            }
            attempts += 1;
        }

        // A later sub-batch may fail. Publish each committed sub-batch immediately.
        if let Some(ctl) = &self.index_ctl {
            let checksums: Vec<CheckSum> = batch.iter().map(|(cs, _)| *cs).collect();
            if deadline.is_some() {
                ctl.register_cached_chunks(checksums);
            } else {
                let _ = ctl.register_chunks(&checksums);
            }
        }
        Ok(())
    }

    fn do_delete_keys(&self, mut keys: Vec<AccessKey>) -> anyhow::Result<GcDeleteResult> {
        loop {
            match self.delete_batch(&keys) {
                // Even deletion needs copy-on-write pages. Abort the entire
                // transaction, then retry a smaller prefix in a fresh one.
                Err(heed::Error::Mdb(MdbError::MapFull)) if keys.len() > 1 => {
                    keys.truncate(keys.len() / 2);
                }
                result => return Ok(result?),
            }
        }
    }

    fn delete_batch(&self, keys: &[AccessKey]) -> heed::Result<GcDeleteResult> {
        let mut txn = slow_write_txn(&self.env, "WriterThread::delete_keys")?;
        let mut checksums = Vec::with_capacity(keys.len());
        for key in keys {
            // The read snapshot may predate a hit or a replacement.
            let current = self.access_db.get(&txn, &key.cs)?;
            self.access_index.delete(&mut txn, key)?;
            if current.is_some_and(|t| t.secs != key.last_access) {
                continue;
            }
            self.access_db.delete(&mut txn, &key.cs)?;
            if self.data_db.delete(&mut txn, &key.cs)? {
                checksums.push(CheckSum::from(key.cs));
            }
        }
        txn.commit()?;
        Ok(GcDeleteResult {
            removed: checksums.len(),
            checksums,
        })
    }

    /// Reclaim without sending work back to the same writer thread.
    fn gc_lru_direct(&self, max_delete: usize) -> anyhow::Result<usize> {
        let targets = eviction_candidates(
            &self.env,
            self.access_index,
            self.data_db,
            self.access_db,
            max_delete,
        )?;
        if targets.is_empty() {
            return Ok(0);
        }
        let GcDeleteResult { checksums, removed } = self.do_delete_keys(targets)?;
        // Unregister evicted chunks from the chunk index so peers stop
        // routing fetches to this node for data that no longer exists.
        if let Some(ctl) = &self.index_ctl {
            if !ctl.unregister_chunks(&checksums) {
                debug!(
                    count = checksums.len(),
                    "Failed to unregister chunks from index during MapFull GC."
                );
            }
        }
        if removed > 0 {
            maintenance::finish_reclaim(&self.env)?;
        }
        Ok(removed)
    }
}

fn eviction_candidates(
    env: &Env<WithoutTls>,
    index: ChunkAccessIndexDb,
    data: ChunkDataDb,
    access: ChunkAccessDb,
    limit: usize,
) -> heed::Result<Vec<AccessKey>> {
    let txn = env.read_txn()?;
    let mut targets = Vec::new();
    let (mut incomplete, _) = maintenance::index_status(env, &txn, data, access, index)?;
    for item in index.iter(&txn)?.take(limit) {
        let key = item?.0;
        if data.get(&txn, &key.cs)?.is_none()
            || access.get(&txn, &key.cs)?.map(|t| t.secs) != Some(key.last_access)
        {
            incomplete = true;
            continue;
        }
        targets.push(key);
    }
    if incomplete {
        // A partial index can contain only new writes, or start with
        // arbitrarily many orphans. Sample live keys and rank by the
        // preserved timestamps. Leave stale rows to bounded repair.
        for item in data.iter(&txn)?.take(limit.max(LRU_SAMPLE)) {
            let cs = *item?.0;
            let time = access.get(&txn, &cs)?.map_or(0, |t| t.secs);
            targets.push(AccessKey::new(time, cs));
        }
        targets.sort_unstable();
        targets.dedup();
        targets.truncate(limit);
    }
    txn.commit()?;
    Ok(targets)
}

impl ChunkDB {
    pub fn new<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        Self::new_with_index_ctl(path, None)
    }

    pub fn new_with_index_ctl<P: AsRef<Path>>(
        path: P,
        index_ctl: Option<Arc<dyn ChunkIndexControl>>,
    ) -> anyhow::Result<Self> {
        Self::new_with_size_and_index_ctl(path, None, index_ctl)
    }

    /// Open a shared cache with a configured map size. Every process using the
    /// directory must use the same size; resizing existing caches is unsupported.
    pub fn new_with_size_and_index_ctl<P: AsRef<Path>>(
        path: P,
        size: Option<usize>,
        index_ctl: Option<Arc<dyn ChunkIndexControl>>,
    ) -> anyhow::Result<Self> {
        let size = size.unwrap_or(CHUNK_DB_SIZE);
        capacity::validate_size(size)?;
        let meter = global::meter("distill_fs.chunkdb");
        let open_begin = Instant::now();
        let env = unsafe {
            // Release reader slots with their transactions, including on musl.
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .map_size(size)
                .max_readers(LMDB_MAX_READERS)
                .max_dbs(MAX_DBS)
                .open(path)?
        };
        let stale_readers = env.clear_stale_readers()?;
        let actual_max_readers = env.max_readers();
        info!(
            map_size_bytes = env.info().map_size,
            max_readers = actual_max_readers,
            stale_readers_cleared = stale_readers,
            elapsed = ?open_begin.elapsed(),
            "ChunkDB opened LMDB environment"
        );
        if actual_max_readers < LMDB_MAX_READERS {
            warn!(
                requested_max_readers = LMDB_MAX_READERS,
                actual_max_readers,
                "ChunkDB LMDB max_readers is lower than requested; restart all processes sharing this env to apply the new limit."
            );
        }
        let (data_db, access_db, access_index) = Self::open_or_create_databases(&env)?;
        let writer_channel = Arc::new(WriterChannel::default());
        let writer_handle = Self::spawn_writer_thread(
            env.clone(),
            data_db,
            access_db,
            access_index,
            index_ctl.clone(),
            Arc::clone(&writer_channel),
        );
        Ok(Self {
            env,
            data_db,
            access_db,
            access_index,
            index_ctl,
            metrics: ChunkDbMetrics::new(&meter),
            writer_channel,
            writer_handle: Some(writer_handle),
        })
    }

    fn open_or_create_databases(
        env: &Env<WithoutTls>,
    ) -> anyhow::Result<(ChunkDataDb, ChunkAccessDb, ChunkAccessIndexDb)> {
        // Try read transaction first to avoid blocking on the write mutex
        // when another process (e.g. GC) holds a write transaction.
        let t = std::time::Instant::now();
        let rtxn = env.read_txn()?;
        let data_db = env.open_database::<CheckSumOnDisk, Bytes>(&rtxn, Some(CHUNK_DB_NAME))?;
        let access_db =
            env.open_database::<CheckSumOnDisk, AccessTime>(&rtxn, Some(ACCESS_DB_NAME))?;
        let access_index =
            env.open_database::<AccessKey, Bytes>(&rtxn, Some(ACCESS_INDEX_DB_NAME))?;
        rtxn.commit()?;

        if let (Some(data_db), Some(access_db), Some(access_index)) =
            (data_db, access_db, access_index)
        {
            info!(
                "ChunkDB opened existing databases via read txn in {:?}",
                t.elapsed()
            );
            return Ok((data_db, access_db, access_index));
        }

        // Databases don't exist yet, create them with a write transaction.
        info!("ChunkDB databases not found, creating via write txn");
        let mut wtxn = slow_write_txn(env, "ChunkDB::open_or_create_databases")?;
        let data_db = env.create_database(&mut wtxn, Some(CHUNK_DB_NAME))?;
        let access_db = env.create_database(&mut wtxn, Some(ACCESS_DB_NAME))?;
        let access_index = env.create_database(&mut wtxn, Some(ACCESS_INDEX_DB_NAME))?;
        wtxn.commit()?;
        info!(
            "ChunkDB created databases via write txn in {:?}",
            t.elapsed()
        );
        Ok((data_db, access_db, access_index))
    }

    pub fn clear_stale_readers(&self) -> anyhow::Result<usize> {
        Ok(self.env.clear_stale_readers()?)
    }

    pub fn has_chunk(&self, cs: &CheckSum) -> anyhow::Result<bool> {
        let rtxn = self.env.read_txn()?;
        let cs_on_disk = CheckSumOnDisk::from(*cs);
        Ok(self.data_db.get(&rtxn, &cs_on_disk)?.is_some())
    }

    // Check a registration batch against one snapshot without touching the LRU.
    pub(crate) fn remove_missing_chunks(
        &self,
        checksums: &mut Vec<CheckSum>,
    ) -> anyhow::Result<Vec<CheckSum>> {
        let txn = self.env.read_txn()?;
        let mut missing = Vec::new();
        for i in (0..checksums.len()).rev() {
            if self.data_db.get(&txn, &checksums[i].into())?.is_none() {
                missing.push(checksums.swap_remove(i));
            }
        }
        Ok(missing)
    }

    pub fn add_chunk(&self, cs: &CheckSum, data: Vec<u8>) -> anyhow::Result<()> {
        self.add_chunks(vec![(*cs, data)])
    }

    pub fn add_chunks(&self, chunks: Vec<(CheckSum, Vec<u8>)>) -> anyhow::Result<()> {
        self.submit_chunks(ChunkBatch {
            chunks: chunks
                .into_iter()
                .map(|(cs, data)| (cs, Arc::new(data)))
                .collect(),
            deadline: None,
            #[cfg(target_os = "linux")]
            _permits: Vec::new(),
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn path(&self) -> &Path {
        self.env.path()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn add_cache_chunks(
        &self,
        chunks: Vec<(CheckSum, Arc<Vec<u8>>)>,
        permits: Vec<CacheWritePermit>,
        deadline: Instant,
    ) -> anyhow::Result<()> {
        self.submit_chunks(ChunkBatch {
            chunks,
            deadline: Some(deadline),
            _permits: permits,
        })
    }

    fn submit_chunks(&self, batch: ChunkBatch) -> anyhow::Result<()> {
        if batch.chunks.is_empty() {
            return Ok(());
        }
        let total_bytes: u64 = batch.chunks.iter().map(|(_, data)| data.len() as u64).sum();
        let chunk_count = batch.chunks.len() as u64;

        let (tx, rx) = mpsc::sync_channel(1);
        self.writer_channel
            .submit_high(WriteRequest::AddChunksBatch { batch, reply: tx });
        let result: anyhow::Result<()> = rx
            .recv()
            .map_err(|_| anyhow::anyhow!("Writer thread dropped"))?;
        // Registration is done inside the writer thread per sub-batch after commit.
        let status = match &result {
            Ok(()) => "ok",
            Err(e)
                if e.downcast_ref::<io::Error>()
                    .is_some_and(|e| e.kind() == ErrorKind::WouldBlock) =>
            {
                "throttled"
            }
            Err(_) => "error",
        };
        self.metrics.record_add(
            status,
            chunk_count,
            if result.is_ok() { total_bytes } else { 0 },
        );
        result
    }

    pub fn with_chunk<F, T>(&self, cs: &CheckSum, f: F) -> anyhow::Result<Option<T>>
    where
        F: FnOnce(&[u8]) -> io::Result<T>,
    {
        let begin = Instant::now();
        let rtxn = self.env.read_txn()?;
        let cs_on_disk = CheckSumOnDisk::from(*cs);
        let result = match self.data_db.get(&rtxn, &cs_on_disk)? {
            Some(chunk) => {
                let len = chunk.len();
                let res = f(chunk)?;
                drop(rtxn);
                self.enqueue_access_update(cs_on_disk);
                Ok(Some((res, len)))
            }
            None => Ok(None),
        };
        match result {
            Ok(Some((value, bytes))) => {
                self.metrics
                    .record_get("hit", begin.elapsed().as_secs_f64() * 1000.0, bytes);
                Ok(Some(value))
            }
            Ok(None) => {
                self.metrics
                    .record_get("miss", begin.elapsed().as_secs_f64() * 1000.0, 0);
                Ok(None)
            }
            Err(err) => {
                self.metrics
                    .record_get("error", begin.elapsed().as_secs_f64() * 1000.0, 0);
                Err(err)
            }
        }
    }

    pub fn with_chunk_range<F, T>(
        &self,
        cs: &CheckSum,
        start: usize,
        len: usize,
        f: F,
    ) -> anyhow::Result<Option<T>>
    where
        F: FnOnce(&[u8]) -> io::Result<T>,
    {
        self.with_checked_chunk_range(cs, start, len, None, f)
    }

    pub(crate) fn with_checked_chunk_range<F, T>(
        &self,
        cs: &CheckSum,
        start: usize,
        len: usize,
        expected_len: Option<usize>,
        f: F,
    ) -> anyhow::Result<Option<T>>
    where
        F: FnOnce(&[u8]) -> io::Result<T>,
    {
        let begin = Instant::now();
        let rtxn = self.env.read_txn()?;
        let cs_on_disk = CheckSumOnDisk::from(*cs);
        let result = match self.data_db.get(&rtxn, &cs_on_disk)? {
            Some(b) => {
                if expected_len.is_some_and(|whole| whole != b.len())
                    || start.checked_add(len).is_none_or(|end| end > b.len())
                {
                    let err =
                        Err(io::Error::new(ErrorKind::InvalidData, "Chunk range invalid").into());
                    drop(rtxn);
                    self.metrics
                        .record_get("error", begin.elapsed().as_secs_f64() * 1000.0, 0);
                    return err;
                }
                let res = f(&b[start..start + len])?;
                drop(rtxn);
                self.enqueue_access_update(cs_on_disk);
                Ok(Some((res, len)))
            }
            None => Ok(None),
        };
        match result {
            Ok(Some((value, bytes))) => {
                self.metrics
                    .record_get("hit", begin.elapsed().as_secs_f64() * 1000.0, bytes);
                Ok(Some(value))
            }
            Ok(None) => {
                self.metrics
                    .record_get("miss", begin.elapsed().as_secs_f64() * 1000.0, 0);
                Ok(None)
            }
            Err(err) => {
                self.metrics
                    .record_get("error", begin.elapsed().as_secs_f64() * 1000.0, 0);
                Err(err)
            }
        }
    }

    pub fn get_chunk(&self, cs: &CheckSum) -> anyhow::Result<Option<Vec<u8>>> {
        self.with_chunk(cs, |chunk| Ok(chunk.to_vec()))
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub fn list_all_chunks(&self) -> anyhow::Result<Vec<CheckSum>> {
        let mut checksums = Vec::new();
        let mut cursor = None;
        loop {
            let batch = self.next_chunk_batch(cursor, 1024)?;
            if batch.is_empty() {
                return Ok(checksums);
            }
            cursor = batch.last().copied();
            checksums.extend_from_slice(&batch);
        }
    }

    pub fn next_chunk_batch(
        &self,
        cursor: Option<CheckSum>,
        batch_size: usize,
    ) -> anyhow::Result<Vec<CheckSum>> {
        let batch_size = batch_size.max(1);
        let rtxn = self.env.read_txn()?;
        let mut batch = Vec::with_capacity(batch_size);
        match cursor.map(CheckSumOnDisk::from) {
            Some(last) => {
                let range = (Excluded(last), Unbounded);
                for item in self.data_db.range(&rtxn, &range)?.lazily_decode_data() {
                    let (cs, _) = item?;
                    if cs.is_valid() {
                        batch.push((*cs).into());
                        if batch.len() >= batch_size {
                            break;
                        }
                    }
                }
            }
            None => {
                for item in self.data_db.iter(&rtxn)?.lazily_decode_data() {
                    let (cs, _) = item?;
                    if cs.is_valid() {
                        batch.push((*cs).into());
                        if batch.len() >= batch_size {
                            break;
                        }
                    }
                }
            }
        }
        Ok(batch)
    }

    pub fn gc_expired(&self, timeout: Duration) -> anyhow::Result<GcDeleteResult> {
        let begin = Instant::now();
        let cutoff = now_epoch_secs().saturating_sub(timeout.as_secs());
        let mut total_removed = 0;
        let mut all_checksums = Vec::new();
        loop {
            // Release each read snapshot before waiting for the writer.
            let rtxn = self.env.read_txn()?;
            let mut expired = Vec::new();
            for item in self.access_index.iter(&rtxn)?.take(GC_BATCH) {
                let key = item?.0;
                if key.last_access >= cutoff {
                    break;
                }
                expired.push(key);
            }
            drop(rtxn);
            if expired.is_empty() {
                break;
            }
            let result = self.delete_keys(expired)?;
            total_removed += result.removed;
            all_checksums.extend(result.checksums);
        }

        let result = GcDeleteResult {
            removed: total_removed,
            checksums: all_checksums,
        };
        self.metrics.record_gc(
            "expired",
            "ok",
            begin.elapsed().as_secs_f64() * 1000.0,
            result.removed,
        );
        Ok(result)
    }

    pub fn gc_lru(&self, max_delete: usize) -> anyhow::Result<GcDeleteResult> {
        let begin = Instant::now();
        let targets = eviction_candidates(
            &self.env,
            self.access_index,
            self.data_db,
            self.access_db,
            max_delete,
        )?;
        let result = self.delete_keys(targets);
        let (status, removed) = match &result {
            Ok(out) => ("ok", out.removed),
            Err(_) => ("error", 0),
        };
        self.metrics.record_gc(
            "lru",
            status,
            begin.elapsed().as_secs_f64() * 1000.0,
            removed,
        );
        result
    }

    fn delete_keys(&self, keys: Vec<AccessKey>) -> anyhow::Result<GcDeleteResult> {
        if keys.is_empty() {
            return Ok(GcDeleteResult {
                removed: 0,
                checksums: Vec::new(),
            });
        }
        let (tx, rx) = mpsc::sync_channel(1);
        self.writer_channel
            .submit_medium(WriteRequest::DeleteKeys { keys, reply: tx });
        rx.recv()
            .map_err(|_| anyhow::anyhow!("Writer thread dropped"))?
    }

    fn update_access(
        access_db: &Database<CheckSumOnDisk, AccessTime>,
        access_index: &Database<AccessKey, Bytes>,
        wtxn: &mut RwTxn<'_>,
        cs: &CheckSumOnDisk,
        now: u64,
    ) -> heed::Result<()> {
        if let Some(old) = access_db.get(wtxn, cs)? {
            if old.is_recent(now) {
                return Ok(());
            }
            let old_key = AccessKey::new(old.secs, *cs);
            access_index.delete(wtxn, &old_key)?;
        }
        let access_time = AccessTime { secs: now };
        access_db.put(wtxn, cs, &access_time)?;
        let new_key = AccessKey::new(now, *cs);
        access_index.put(wtxn, &new_key, &[])?;
        Ok(())
    }

    pub fn touch_chunk(&self, cs: &CheckSum) -> anyhow::Result<()> {
        let cs_on_disk = CheckSumOnDisk::from(*cs);
        self.enqueue_access_update(cs_on_disk);
        self.metrics.record_touch("ok");
        Ok(())
    }

    fn enqueue_access_update(&self, cs: CheckSumOnDisk) {
        self.writer_channel.enqueue_access(cs);
    }

    /// Get lightweight statistics about the ChunkDB without full database traversal.
    /// Returns JSON-formatted statistics including storage usage and chunk count.
    pub fn get_stats(&self) -> anyhow::Result<Value> {
        // Storage statistics (must be collected before creating read transaction)
        let info = self.env.info();
        let map_size = info.map_size as u64;
        let used_size = self.env.non_free_pages_size()?;
        let free_size = map_size.saturating_sub(used_size);
        let usage_ratio = if map_size > 0 {
            (used_size as f64 / map_size as f64) * 100.0
        } else {
            0.0
        };

        let rtxn = self.env.read_txn()?;
        let (index_incomplete, cursor) = maintenance::index_status(
            &self.env,
            &rtxn,
            self.data_db,
            self.access_db,
            self.access_index,
        )?;
        // Expose progress without logging the checksum in the cursor.
        let progress = cursor.map(|key| blake3::hash(&key).to_hex()[..16].to_owned());

        // Get chunk count from database statistics (O(1) operation)
        let data_stat = self.data_db.stat(&rtxn)?;
        let total_chunks = data_stat.entries as u64;
        // High-water allocation includes free pages and pinned snapshots.
        // It does not measure live usage and must not drive admission.
        let allocated = (info.last_page_number as u64 + 1) * data_stat.page_size as u64;

        // Get access time range from sorted index (O(1) - first and last entry only)
        let mut oldest_access: Option<u64> = None;
        let mut newest_access: Option<u64> = None;

        if let Some(first) = self.access_index.first(&rtxn)? {
            oldest_access = Some(first.0.last_access);
        }
        if let Some(last) = self.access_index.last(&rtxn)? {
            newest_access = Some(last.0.last_access);
        }

        rtxn.commit()?;
        // Reader statistics
        let num_readers = info.number_of_readers;
        let max_readers = info.maximum_number_of_readers;
        let stale_readers = self.env.clear_stale_readers()?;

        Ok(json!({
            "storage": {
                "total_size_bytes": map_size,
                "used_size_bytes": used_size,
                "allocated_size_bytes": allocated,
                "free_size_bytes": free_size,
                "usage_percent": format!("{:.2}", usage_ratio),
            },
            "chunks": {
                "total_count": total_chunks,
                "index_incomplete": index_incomplete,
                "repair_progress": progress,
                "trim_pending": self.trim_pending()?,
            },
            "access_time": {
                "oldest_epoch_secs": oldest_access,
                "newest_epoch_secs": newest_access,
            },
            "readers": {
                "current": num_readers,
                "max": max_readers,
                "stale_cleared": stale_readers,
            },
        }))
    }

    fn spawn_writer_thread(
        env: Env<WithoutTls>,
        data_db: ChunkDataDb,
        access_db: ChunkAccessDb,
        access_index: ChunkAccessIndexDb,
        index_ctl: Option<Arc<dyn ChunkIndexControl>>,
        channel: Arc<WriterChannel>,
    ) -> thread::JoinHandle<()> {
        thread::spawn(move || {
            let writer = WriterThread {
                env,
                data_db,
                access_db,
                access_index,
                index_ctl,
                channel,
            };
            writer.run();
        })
    }
}

pub struct GcWorker {
    chunk_db: ChunkDB,
    local_chunk_client: Option<Arc<dyn ChunkIndexControl>>,
    expire_after: Duration,
    high_watermark: f64,
    low_watermark: f64,
}

fn map_full(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<heed::Error>(),
        Some(heed::Error::Mdb(MdbError::MapFull))
    )
}

impl GcWorker {
    pub fn new_with_local_client<P: AsRef<Path>>(
        chunk_db_dir: P,
        size: Option<usize>,
        local_chunk_client: Option<Arc<dyn ChunkIndexControl>>,
    ) -> anyhow::Result<Self> {
        Self::new_with_opts_and_client(
            chunk_db_dir,
            size,
            Duration::from_secs(DEFAULT_GC_EXPIRE_SECS),
            GC_HIGH_WATERMARK,
            GC_LOW_WATERMARK,
            local_chunk_client,
        )
    }

    pub fn new_with_opts_and_client<P: AsRef<Path>>(
        chunk_db_dir: P,
        size: Option<usize>,
        expire_after: Duration,
        high_watermark: f64,
        low_watermark: f64,
        local_chunk_client: Option<Arc<dyn ChunkIndexControl>>,
    ) -> anyhow::Result<Self> {
        if !(0.0..=1.0).contains(&high_watermark)
            || !(0.0..=1.0).contains(&low_watermark)
            || low_watermark > high_watermark
        {
            return Err(io::Error::new(ErrorKind::InvalidInput, "Invalid GC watermark").into());
        }
        let chunk_db = ChunkDB::new_with_size_and_index_ctl(chunk_db_dir, size, None)?;
        Ok(Self {
            chunk_db,
            local_chunk_client,
            expire_after,
            high_watermark,
            low_watermark,
        })
    }

    fn usage_ratio(&self) -> anyhow::Result<f64> {
        let info = self.chunk_db.env.info();
        let map_size = info.map_size as f64;
        if map_size <= 0.0 {
            return Ok(0.0);
        }
        let used = self.chunk_db.env.non_free_pages_size()? as f64;
        Ok((used / map_size).min(1.0))
    }

    pub fn run(&self, dry_run: bool) -> anyhow::Result<()> {
        if dry_run {
            info!("GcWorker dry run enabled; skipping deletions.");
            return Ok(());
        }
        // Under pressure prioritize reclaiming space over scanning expired entries.
        let db = &self.chunk_db;
        let mut pressure = db.trim_pending()? || self.usage_ratio()? >= self.high_watermark;
        if pressure {
            self.trim_with_recovery(db.begin_trim()?)?;
        }
        if db.index_incomplete()? {
            if let Err(err) = db.repair_index() {
                // Index growth can exhaust the map even below the high
                // watermark. Reclaim once after the smallest batch failed.
                if !map_full(&err) || self.usage_ratio()? <= self.low_watermark {
                    return Err(err.context("rebuild ChunkDB eviction index"));
                }
                pressure = true;
                self.trim_with_recovery(db.begin_trim()?)?;
                db.repair_index()?;
            }
            if db.only_orphans()? {
                // Continue from the committed repair cursor on the next pass.
                return Ok(());
            }
        }
        let expired = self.chunk_db.gc_expired(self.expire_after)?;
        self.unregister_chunks(&expired.checksums);
        info!(expired = expired.removed, "GC expired chunks completed.");
        if pressure || self.usage_ratio()? >= self.high_watermark {
            let requested = !pressure && db.begin_trim()?;
            self.trim(requested)?;
            db.finish_trim()?;
        } else if expired.removed > 0 {
            maintenance::finish_reclaim(&db.env)?;
        }
        Ok(())
    }

    fn trim_with_recovery(&self, requested: bool) -> anyhow::Result<()> {
        let db = &self.chunk_db;
        match self.trim(requested) {
            Err(err) if map_full(&err) => {}
            result => return result,
        }
        // Preserve payloads and timestamps. Only the derived index
        // can be released when a three-tree delete does not fit.
        if db.release_index()? {
            warn!("Released ChunkDB eviction index after MapFull, retrying GC.");
            match self.trim(requested && db.forced_pending()?) {
                Err(err) if map_full(&err) => {}
                result => return result,
            }
        }
        // The first writer after clear cannot reuse its pages. Only
        // spend a minimal commit if that writer stalls, even on restart.
        maintenance::finish_reclaim(&db.env)?;
        self.trim(requested && db.forced_pending()?)
    }

    fn trim(&self, mut requested: bool) -> anyhow::Result<()> {
        let mut usage = self.usage_ratio()?;
        // A small deletion can retire keys without freeing an entire page.
        // Bound the pass even when concurrent writers replace every eviction.
        let db = &self.chunk_db;
        let mut remaining = {
            let txn = db.env.read_txn()?;
            db.data_db.stat(&txn)?.entries
        };
        // A nearly full legacy map can run out of pages just recording
        // the free list for a large delete. Retire one payload first and
        // advance the transaction ID before rebuilding the index.
        let mut bootstrap = remaining > 0 && db.index_incomplete()?;
        let mut stalled = 0;
        while usage > self.low_watermark || (requested && remaining > 0) {
            if remaining == 0 && db.only_orphans()? {
                break;
            }
            anyhow::ensure!(
                remaining > 0,
                "ChunkDB GC exhausted the initial eviction budget"
            );
            let batch = if bootstrap || usage <= self.low_watermark {
                1
            } else {
                // Recheck pressure before a single batch drains a small cache.
                GC_BATCH.min((remaining / 2).max(1))
            };
            let removed = self.chunk_db.gc_lru(batch)?;
            self.unregister_chunks(&removed.checksums);
            if requested && removed.removed > 0 {
                db.finish_forced_eviction()?;
                requested = false;
            }
            if bootstrap && removed.removed > 0 {
                maintenance::finish_reclaim(&db.env)?;
                bootstrap = false;
            }
            let next = self.usage_ratio()?;
            remaining = remaining.saturating_sub(removed.removed);
            if removed.removed == 0 && next >= usage {
                stalled += 1;
                anyhow::ensure!(
                    stalled < 4,
                    "GC made no progress at {:.2}% usage",
                    next * 100.0
                );
            } else {
                stalled = 0;
            }
            usage = next;
        }
        if requested {
            let txn = db.env.read_txn()?;
            if db.data_db.is_empty(&txn)? {
                db.finish_forced_eviction()?;
            }
        }
        Ok(())
    }

    fn unregister_chunks(&self, checksums: &[CheckSum]) {
        let Some(client) = &self.local_chunk_client else {
            return;
        };
        if !client.unregister_chunks(checksums) {
            debug!(
                count = checksums.len(),
                "Failed to unregister chunks with local chunk server during GC."
            );
        }
    }
}

impl Drop for ChunkDB {
    fn drop(&mut self) {
        {
            let mut q = self.writer_channel.inner.lock().unwrap();
            q.stop = true;
        }
        self.writer_channel.cond.notify_one();
        if let Some(handle) = self.writer_handle.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
