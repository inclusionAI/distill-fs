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

use super::*;
use crate::backend::peer::{
    ChunkIndex, ChunkServer, LocalChunkClient, PeerClient, PeerRuntime, StaticPeers,
};
use crate::test_metrics::{histogram_points_f64, sum_points_u64, MetricsHarness};
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::thread;
use tempfile::TempDir;

fn wait_for_access_time(db: &ChunkDB, cs: &CheckSumOnDisk) -> Option<u64> {
    let deadline = now_epoch_secs() + 2;
    loop {
        let rtxn = db.env.read_txn().ok()?;
        if let Ok(Some(access)) = db.access_db.get(&rtxn, cs) {
            return Some(access.secs);
        }
        if now_epoch_secs() >= deadline {
            return None;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn expired_cache_backfill_releases_its_reservation() {
    use crate::backend::cache_write_budget::CacheWriteBudget;

    let dir = TempDir::new().unwrap();
    let db = ChunkDB::new(dir.path()).unwrap();
    let data = vec![1; 1024];
    let checksum = CheckSum::from_data(&data, CheckSumMethod::Blake3);
    let bytes = data.capacity();
    let budget = CacheWriteBudget::new(dir.path(), 1, bytes).unwrap();
    let other = CacheWriteBudget::new(dir.path(), 1, bytes).unwrap();
    let permit = budget.try_reserve(bytes).unwrap();
    assert!(other.try_reserve(1).is_none());

    let err = db
        .add_cache_chunks(
            vec![(checksum, Arc::new(data))],
            vec![permit],
            Instant::now(),
        )
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<io::Error>().unwrap().kind(),
        ErrorKind::TimedOut
    );
    assert!(!db.has_chunk(&checksum).unwrap());
    assert!(budget.try_reserve(bytes).is_some());
}

#[test]
fn cache_backfill_expires_while_waiting_for_writer_lock() {
    use crate::backend::cache_write_budget::CacheWriteBudget;

    let dir = TempDir::new().unwrap();
    let db = ChunkDB::new(dir.path()).unwrap();
    let data = vec![1; 1024];
    let checksum = CheckSum::from_data(&data, CheckSumMethod::Blake3);
    let bytes = data.capacity();
    let budget = CacheWriteBudget::new(dir.path(), 1, bytes).unwrap();
    let permit = budget.try_reserve(bytes).unwrap();

    let held_txn = db.env.write_txn().unwrap();
    let (ready, started) = mpsc::channel();
    *db.writer_channel.before_batch_write_txn.lock().unwrap() = Some(ready);
    let (reply, result) = mpsc::sync_channel(1);
    let deadline = Instant::now() + Duration::from_secs(1);
    db.writer_channel.submit_high(WriteRequest::AddChunksBatch {
        batch: ChunkBatch {
            chunks: vec![(checksum, Arc::new(data))],
            deadline: Some(deadline),
            _permits: vec![permit],
        },
        reply,
    });
    started
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .expect("writer did not reach the lock attempt before expiry");

    // The writer must remain blocked past the deadline with the permit charged.
    let wait = deadline.saturating_duration_since(Instant::now()) + Duration::from_millis(50);
    assert_eq!(
        result.recv_timeout(wait).unwrap_err(),
        mpsc::RecvTimeoutError::Timeout
    );
    assert!(budget.try_reserve(1).is_none());

    drop(held_txn);
    let err = result
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not finish after lock release")
        .expect_err("expired backfill succeeded after lock release");
    assert_eq!(
        err.downcast_ref::<io::Error>().unwrap().kind(),
        ErrorKind::TimedOut
    );
    assert!(!db.has_chunk(&checksum).unwrap());
    assert!(budget.try_reserve(bytes).is_some());
}

#[test]
fn queued_backfill_completes_when_writer_lock_is_released() {
    let dir = TempDir::new().unwrap();
    let db = ChunkDB::new(dir.path()).unwrap();
    let data = vec![1; 1024];
    let cs = CheckSum::from_data(&data, CheckSumMethod::Blake3);
    let held = db.env.write_txn().unwrap();
    let (ready, started) = mpsc::channel();
    *db.writer_channel.before_batch_write_txn.lock().unwrap() = Some(ready);
    let (reply, result) = mpsc::sync_channel(1);
    db.writer_channel.submit_high(WriteRequest::AddChunksBatch {
        batch: ChunkBatch {
            chunks: vec![(cs, Arc::new(data.clone()))],
            deadline: Some(Instant::now() + Duration::from_secs(60)),
            _permits: Vec::new(),
        },
        reply,
    });
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    drop(held);
    result
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();
    assert!(db.has_chunk(&cs).unwrap());
}

#[derive(Debug, Default)]
struct RecordingChunkIndex {
    registered: Arc<Mutex<Vec<CheckSum>>>,
    unregistered: Arc<Mutex<Vec<CheckSum>>>,
}

impl RecordingChunkIndex {
    fn registered(&self) -> Vec<CheckSum> {
        self.registered.lock().unwrap().clone()
    }

    fn unregistered(&self) -> Vec<CheckSum> {
        self.unregistered.lock().unwrap().clone()
    }
}

impl ChunkIndexControl for RecordingChunkIndex {
    fn register_chunk(&self, checksum: &CheckSum) -> bool {
        self.registered.lock().unwrap().push(*checksum);
        true
    }

    fn register_chunks(&self, checksums: &[CheckSum]) -> bool {
        self.registered.lock().unwrap().extend_from_slice(checksums);
        true
    }

    fn unregister_chunk(&self, checksum: &CheckSum) -> bool {
        self.unregistered.lock().unwrap().push(*checksum);
        true
    }

    fn unregister_chunks(&self, checksums: &[CheckSum]) -> bool {
        self.unregistered
            .lock()
            .unwrap()
            .extend_from_slice(checksums);
        true
    }
}

#[async_trait]
impl ChunkIndex for RecordingChunkIndex {
    async fn lookup_owners(&self, _cs: &CheckSum) -> anyhow::Result<Vec<SocketAddr>> {
        Ok(Vec::new())
    }

    async fn register(&self, _cs: &CheckSum) -> anyhow::Result<()> {
        Ok(())
    }

    async fn register_batch(&self, _checksums: &[CheckSum]) -> anyhow::Result<()> {
        Ok(())
    }

    async fn unregister(&self, cs: &CheckSum) -> anyhow::Result<()> {
        self.unregistered.lock().unwrap().push(*cs);
        Ok(())
    }
}

fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

#[test]
fn test_add_chunk_triggers_async_access_update() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let data = b"hello world";
    let cs = CheckSum::from_data(data, CheckSumMethod::Blake3);
    let cs_on_disk = CheckSumOnDisk::from(cs);

    db.add_chunk(&cs, data.to_vec()).unwrap();

    let access = wait_for_access_time(&db, &cs_on_disk);
    assert!(access.is_some());
}

#[test]
fn test_add_chunk_registers_chunk_index_control() {
    let temp = TempDir::new().unwrap();
    let control = Arc::new(RecordingChunkIndex::default());
    let db = ChunkDB::new_with_index_ctl(temp.path(), Some(control.clone())).unwrap();
    let cs = CheckSum::from_data(b"register-one", CheckSumMethod::Blake3);

    db.add_chunk(&cs, b"register-one".to_vec()).unwrap();

    assert_eq!(control.registered(), vec![cs]);
}

#[test]
fn test_add_chunks_registers_chunk_index_control() {
    let temp = TempDir::new().unwrap();
    let control = Arc::new(RecordingChunkIndex::default());
    let db = ChunkDB::new_with_index_ctl(temp.path(), Some(control.clone())).unwrap();
    let cs1 = CheckSum::from_data(b"register-batch-1", CheckSumMethod::Blake3);
    let cs2 = CheckSum::from_data(b"register-batch-2", CheckSumMethod::Sha256);

    db.add_chunks(vec![
        (cs1, b"register-batch-1".to_vec()),
        (cs2, b"register-batch-2".to_vec()),
    ])
    .unwrap();

    assert_eq!(control.registered(), vec![cs1, cs2]);
}

#[test]
fn test_next_chunk_batch_advances_cursor() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let cs1 = CheckSum::from_data(b"cursor-1", CheckSumMethod::Blake3);
    let cs2 = CheckSum::from_data(b"cursor-2", CheckSumMethod::Blake3);
    let cs3 = CheckSum::from_data(b"cursor-3", CheckSumMethod::Sha256);
    db.add_chunks(vec![
        (cs1, b"cursor-1".to_vec()),
        (cs2, b"cursor-2".to_vec()),
        (cs3, b"cursor-3".to_vec()),
    ])
    .unwrap();

    let first = db.next_chunk_batch(None, 2).unwrap();
    assert_eq!(first.len(), 2);

    let second = db.next_chunk_batch(first.last().copied(), 2).unwrap();
    assert_eq!(second.len(), 1);

    let mut all = first;
    all.extend(second);
    all.sort();
    let mut expected = vec![cs1, cs2, cs3];
    expected.sort();
    assert_eq!(all, expected);
}

#[test]
fn test_next_chunk_batch_zero_batch_size_reads_one() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let cs = CheckSum::from_data(b"cursor-zero", CheckSumMethod::Blake3);
    db.add_chunk(&cs, b"cursor-zero".to_vec()).unwrap();

    let batch = db.next_chunk_batch(None, 0).unwrap();
    assert_eq!(batch, vec![cs]);
}

#[test]
fn test_touch_chunk_updates_access_time() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let data = b"touch me";
    let cs = CheckSum::from_data(data, CheckSumMethod::Blake3);
    let cs_on_disk = CheckSumOnDisk::from(cs);

    db.add_chunk(&cs, data.to_vec()).unwrap();
    let first = wait_for_access_time(&db, &cs_on_disk).unwrap();

    thread::sleep(Duration::from_secs(1));
    db.touch_chunk(&cs).unwrap();

    thread::sleep(Duration::from_millis(200));
    let rtxn = db.env.read_txn().unwrap();
    let second = db.access_db.get(&rtxn, &cs_on_disk).unwrap().unwrap().secs;
    assert_eq!(second, first);
}

#[test]
fn test_update_access_respects_min_interval() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let cs = CheckSumOnDisk::from(CheckSum::from_data(b"interval", CheckSumMethod::Blake3));

    let mut wtxn = db.env.write_txn().unwrap();
    ChunkDB::update_access(&db.access_db, &db.access_index, &mut wtxn, &cs, 100).unwrap();
    wtxn.commit().unwrap();

    let mut wtxn = db.env.write_txn().unwrap();
    ChunkDB::update_access(&db.access_db, &db.access_index, &mut wtxn, &cs, 120).unwrap();
    wtxn.commit().unwrap();

    let rtxn = db.env.read_txn().unwrap();
    let access = db.access_db.get(&rtxn, &cs).unwrap().unwrap();
    assert_eq!(access.secs, 100);
    assert!(db
        .access_index
        .get(&rtxn, &AccessKey::new(100, cs))
        .unwrap()
        .is_some());
    assert!(db
        .access_index
        .get(&rtxn, &AccessKey::new(120, cs))
        .unwrap()
        .is_none());
    drop(rtxn);

    let mut wtxn = db.env.write_txn().unwrap();
    ChunkDB::update_access(&db.access_db, &db.access_index, &mut wtxn, &cs, 170).unwrap();
    wtxn.commit().unwrap();

    let rtxn = db.env.read_txn().unwrap();
    let access = db.access_db.get(&rtxn, &cs).unwrap().unwrap();
    assert_eq!(access.secs, 170);
    assert!(db
        .access_index
        .get(&rtxn, &AccessKey::new(170, cs))
        .unwrap()
        .is_some());
}

#[test]
fn test_gc_expired_removes_old_chunks() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let now = now_epoch_secs();

    let cs_old = CheckSum::from_data(b"old", CheckSumMethod::Blake3);
    let cs_new = CheckSum::from_data(b"new", CheckSumMethod::Blake3);
    let cs_old_disk = CheckSumOnDisk::from(cs_old);
    let cs_new_disk = CheckSumOnDisk::from(cs_new);

    let mut wtxn = db.env.write_txn().unwrap();
    db.data_db.put(&mut wtxn, &cs_old_disk, b"old").unwrap();
    db.data_db.put(&mut wtxn, &cs_new_disk, b"new").unwrap();
    ChunkDB::update_access(
        &db.access_db,
        &db.access_index,
        &mut wtxn,
        &cs_old_disk,
        now - 100,
    )
    .unwrap();
    ChunkDB::update_access(
        &db.access_db,
        &db.access_index,
        &mut wtxn,
        &cs_new_disk,
        now - 1,
    )
    .unwrap();
    wtxn.commit().unwrap();

    let removed = db.gc_expired(Duration::from_secs(10)).unwrap();
    assert_eq!(removed.removed, 1);
    assert_eq!(removed.checksums, vec![cs_old]);
    assert!(!db.has_chunk(&cs_old).unwrap());
    assert!(db.has_chunk(&cs_new).unwrap());
}

#[test]
fn test_with_chunk_borrows_full_chunk() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let data = b"with-chunk".to_vec();
    let cs = CheckSum::from_data(&data, CheckSumMethod::Blake3);

    db.add_chunk(&cs, data.clone()).unwrap();

    let got = db
        .with_chunk(&cs, |chunk| {
            Ok(chunk.iter().rev().copied().collect::<Vec<_>>())
        })
        .unwrap();
    let expected = data.iter().rev().copied().collect::<Vec<_>>();
    assert_eq!(got, Some(expected));
}

#[test]
fn test_chunkdb_sets_configured_max_readers() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();

    assert_eq!(db.env.max_readers(), LMDB_MAX_READERS);
}

#[test]
fn test_chunkdb_metrics_emit_get_add_touch_and_gc() {
    let harness = MetricsHarness::new();
    let temp = TempDir::new().unwrap();
    let mut db = ChunkDB::new(temp.path()).unwrap();
    db.metrics = ChunkDbMetrics::new(&harness.meter("distill_fs.chunkdb.test"));
    let data = b"chunkdb-metrics";
    let cs = CheckSum::from_data(data, CheckSumMethod::Blake3);

    db.add_chunk(&cs, data.to_vec()).unwrap();
    assert_eq!(db.get_chunk(&cs).unwrap(), Some(data.to_vec()));
    db.touch_chunk(&cs).unwrap();
    assert!(wait_for_access_time(&db, &CheckSumOnDisk::from(cs)).is_some());
    let removed = db.gc_lru(1).unwrap();
    assert_eq!(removed.removed, 1);

    let collected = harness.collect();
    assert!(sum_points_u64(&collected, "distill_fs.chunkdb.add_total")
        .contains(&(attrs(&[("result", "ok")]), 1)));
    assert!(sum_points_u64(&collected, "distill_fs.chunkdb.add_bytes")
        .contains(&(attrs(&[("result", "ok")]), data.len() as u64)));
    assert!(sum_points_u64(&collected, "distill_fs.chunkdb.get_total")
        .contains(&(attrs(&[("result", "hit")]), 1)));
    assert!(sum_points_u64(&collected, "distill_fs.chunkdb.get_bytes")
        .contains(&(attrs(&[("result", "hit")]), data.len() as u64)));
    assert!(sum_points_u64(&collected, "distill_fs.chunkdb.touch_total")
        .contains(&(attrs(&[("result", "ok")]), 1)));
    assert!(
        sum_points_u64(&collected, "distill_fs.chunkdb.gc_removed_total")
            .contains(&(attrs(&[("mode", "lru"), ("result", "ok")]), 1))
    );
    assert!(
        histogram_points_f64(&collected, "distill_fs.chunkdb.get_duration_ms")
            .iter()
            .any(
                |(point_attrs, count, _)| point_attrs == &attrs(&[("result", "hit")])
                    && *count == 1
            )
    );
    assert!(
        histogram_points_f64(&collected, "distill_fs.chunkdb.gc_duration_ms")
            .iter()
            .any(|(point_attrs, count, _)| {
                point_attrs == &attrs(&[("mode", "lru"), ("result", "ok")]) && *count == 1
            })
    );
}

#[test]
fn test_gc_lru_removes_oldest_chunks() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();

    let cs1 = CheckSum::from_data(b"chunk1", CheckSumMethod::Blake3);
    let cs2 = CheckSum::from_data(b"chunk2", CheckSumMethod::Blake3);
    let cs3 = CheckSum::from_data(b"chunk3", CheckSumMethod::Blake3);
    let cs1_disk = CheckSumOnDisk::from(cs1);
    let cs2_disk = CheckSumOnDisk::from(cs2);
    let cs3_disk = CheckSumOnDisk::from(cs3);

    let mut wtxn = db.env.write_txn().unwrap();
    db.data_db.put(&mut wtxn, &cs1_disk, b"chunk1").unwrap();
    db.data_db.put(&mut wtxn, &cs2_disk, b"chunk2").unwrap();
    db.data_db.put(&mut wtxn, &cs3_disk, b"chunk3").unwrap();
    ChunkDB::update_access(&db.access_db, &db.access_index, &mut wtxn, &cs1_disk, 1).unwrap();
    ChunkDB::update_access(&db.access_db, &db.access_index, &mut wtxn, &cs2_disk, 2).unwrap();
    ChunkDB::update_access(&db.access_db, &db.access_index, &mut wtxn, &cs3_disk, 3).unwrap();
    wtxn.commit().unwrap();

    let removed = db.gc_lru(2).unwrap();
    assert_eq!(removed.removed, 2);
    assert_eq!(removed.checksums, vec![cs1, cs2]);
    assert!(!db.has_chunk(&cs1).unwrap());
    assert!(!db.has_chunk(&cs2).unwrap());
    assert!(db.has_chunk(&cs3).unwrap());
}

#[test]
fn test_gc_worker_unregisters_deleted_checksums() {
    let temp = TempDir::new().unwrap();
    let server_dir = TempDir::new().unwrap();
    let checksum = CheckSum::from_data(b"gc-worker", CheckSumMethod::Blake3);
    let checksum_disk = CheckSumOnDisk::from(checksum);
    let now = now_epoch_secs();

    {
        let db = ChunkDB::new(temp.path()).unwrap();
        let mut wtxn = db.env.write_txn().unwrap();
        db.data_db
            .put(&mut wtxn, &checksum_disk, b"gc-worker")
            .unwrap();
        ChunkDB::update_access(
            &db.access_db,
            &db.access_index,
            &mut wtxn,
            &checksum_disk,
            now - 100,
        )
        .unwrap();
        wtxn.commit().unwrap();
    }

    let runtime = PeerRuntime::new().unwrap();
    let sock = server_dir.path().join("chunkserver.sock");
    let index = Arc::new(RecordingChunkIndex::default());
    let discovery = Arc::new(StaticPeers::new(Vec::new()));
    let peer_client =
        Arc::new(PeerClient::new(runtime.clone(), discovery).with_chunk_index(index.clone()));
    let server = ChunkServer::new(
        runtime.clone(),
        Arc::new(ChunkDB::new(server_dir.path()).unwrap()),
        "127.0.0.1:0".parse().unwrap(),
        &sock,
        Some(peer_client),
    )
    .unwrap();
    let shutdown = server.shutdown_handle();
    let handle = thread::spawn(move || server.run().unwrap());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while !sock.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "socket was not created in time"
        );
        thread::sleep(Duration::from_millis(20));
    }

    let local_client = LocalChunkClient::new(runtime, &sock, Duration::from_millis(300));
    let worker = GcWorker::new_with_opts_and_client(
        temp.path(),
        None,
        Duration::from_secs(10),
        1.0,
        1.0,
        Some(Arc::new(local_client)),
    )
    .unwrap();
    worker.run(false).unwrap();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while index.unregistered().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "unregister was not observed in time"
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(index.unregistered(), vec![checksum]);

    shutdown.shutdown();
    handle.join().unwrap();
}

#[test]
fn test_get_stats() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();

    let data_blake3_1 = b"blake3 chunk 1";
    let data_blake3_2 = b"blake3 chunk 2 with more data";
    let data_sha256 = b"sha256 chunk";

    let cs_blake3_1 = CheckSum::from_data(data_blake3_1, CheckSumMethod::Blake3);
    let cs_blake3_2 = CheckSum::from_data(data_blake3_2, CheckSumMethod::Blake3);
    let cs_sha256 = CheckSum::from_data(data_sha256, CheckSumMethod::Sha256);

    db.add_chunk(&cs_blake3_1, data_blake3_1.to_vec()).unwrap();
    db.add_chunk(&cs_blake3_2, data_blake3_2.to_vec()).unwrap();
    db.add_chunk(&cs_sha256, data_sha256.to_vec()).unwrap();

    let stats = db.get_stats().unwrap();

    assert!(stats["storage"]["total_size_bytes"].as_u64().unwrap() > 0);
    assert!(stats["storage"]["used_size_bytes"].as_u64().unwrap() > 0);
    assert!(stats["storage"]["free_size_bytes"].as_u64().is_some());

    let total_count = stats["chunks"]["total_count"].as_u64().unwrap();
    assert_eq!(total_count, 3);

    assert!(
        stats["access_time"]["oldest_epoch_secs"].is_null()
            || stats["access_time"]["oldest_epoch_secs"].as_u64().is_some()
    );
    assert!(
        stats["access_time"]["newest_epoch_secs"].is_null()
            || stats["access_time"]["newest_epoch_secs"].as_u64().is_some()
    );
}

#[test]
fn test_list_all_chunks() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();

    let cs1 = CheckSum::from_data(b"list-1", CheckSumMethod::Blake3);
    let cs2 = CheckSum::from_data(b"list-2", CheckSumMethod::Sha256);
    db.add_chunk(&cs1, b"list-1".to_vec()).unwrap();
    db.add_chunk(&cs2, b"list-2".to_vec()).unwrap();

    let mut checksums = db.list_all_chunks().unwrap();
    checksums.sort();

    let mut expected = vec![cs1, cs2];
    expected.sort();
    assert_eq!(checksums, expected);
}

#[test]
fn test_writer_thread_prioritizes_add_chunk_over_access_updates() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let cs = CheckSum::from_data(b"priority-test", CheckSumMethod::Blake3);

    db.add_chunk(&cs, b"priority-test".to_vec()).unwrap();

    // High-priority result: chunk is immediately readable after add_chunk returns
    assert_eq!(db.get_chunk(&cs).unwrap(), Some(b"priority-test".to_vec()));
    // Low-priority: access update arrives asynchronously
    assert!(wait_for_access_time(&db, &CheckSumOnDisk::from(cs)).is_some());
}

#[test]
fn test_add_chunks_large_batch_sub_batching() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();

    let chunks: Vec<(CheckSum, Vec<u8>)> = (0..100)
        .map(|i| {
            let data = format!("sub-batch-{i:04}").into_bytes();
            (CheckSum::from_data(&data, CheckSumMethod::Blake3), data)
        })
        .collect();
    let checksums: Vec<CheckSum> = chunks.iter().map(|(cs, _)| *cs).collect();

    db.add_chunks(chunks).unwrap();

    for cs in &checksums {
        assert!(
            db.has_chunk(cs).unwrap(),
            "missing chunk after large batch add"
        );
    }
}

#[test]
fn test_add_chunks_registers_per_sub_batch() {
    let temp = TempDir::new().unwrap();
    let control = Arc::new(RecordingChunkIndex::default());
    let db = ChunkDB::new_with_index_ctl(temp.path(), Some(control.clone())).unwrap();

    // 40 chunks = 3 sub-batches (16+16+8) with ADD_CHUNKS_BATCH_SIZE=16
    let chunks: Vec<(CheckSum, Vec<u8>)> = (0..40)
        .map(|i| {
            let data = format!("reg-sub-{i:04}").into_bytes();
            (CheckSum::from_data(&data, CheckSumMethod::Blake3), data)
        })
        .collect();
    let expected: Vec<CheckSum> = chunks.iter().map(|(cs, _)| *cs).collect();

    db.add_chunks(chunks).unwrap();

    let mut registered = control.registered();
    registered.sort();
    let mut expected_sorted = expected;
    expected_sorted.sort();
    assert_eq!(registered, expected_sorted);
}

fn backfill_chunk(data: Vec<u8>) -> (CheckSum, Arc<Vec<u8>>) {
    let cs = CheckSum::from_data(&data, CheckSumMethod::Blake3);
    (cs, Arc::new(data))
}

#[test]
fn backfill_commits_data_and_lru_once_per_64_chunks() {
    let dir = TempDir::new().unwrap();
    let db = ChunkDB::new(dir.path()).unwrap();
    let chunks: Vec<_> = (0..65u8).map(|i| backfill_chunk(vec![i])).collect();
    assert_eq!(WriterThread::backfill_batch_len(&chunks), 64);
    let before = db.env.info().last_txn_id;
    db.add_cache_chunks(
        chunks.clone(),
        vec![],
        Instant::now() + Duration::from_secs(10),
    )
    .unwrap();

    // Both indexes must already be visible, without an asynchronous touch.
    let txn = db.env.read_txn().unwrap();
    assert_eq!(db.env.info().last_txn_id - before, 2);
    assert_eq!(db.access_index.len(&txn).unwrap(), 65);
    for (cs, data) in chunks {
        let key = CheckSumOnDisk::from(cs);
        assert_eq!(db.data_db.get(&txn, &key).unwrap(), Some(data.as_slice()));
        let time = db.access_db.get(&txn, &key).unwrap().unwrap();
        assert!(db
            .access_index
            .get(&txn, &AccessKey::new(time.secs, key))
            .unwrap()
            .is_some());
    }
}

#[test]
fn backfill_splits_on_decoded_bytes_and_isolates_oversized_chunks() {
    let dir = TempDir::new().unwrap();
    let db = ChunkDB::new(dir.path()).unwrap();
    let chunks = [3 << 20, 1 << 20, 1, (4 << 20) + 1, 1]
        .into_iter()
        .enumerate()
        .map(|(i, size)| backfill_chunk(vec![i as u8; size]))
        .collect();
    let before = db.env.info().last_txn_id;
    db.add_cache_chunks(chunks, vec![], Instant::now() + Duration::from_secs(10))
        .unwrap();
    // Exactly 4 MiB, one byte, one oversized chunk, then one byte.
    assert_eq!(db.env.info().last_txn_id - before, 4);
    let txn = db.env.read_txn().unwrap();
    assert_eq!(db.data_db.len(&txn).unwrap(), 5);
    assert_eq!(db.access_index.len(&txn).unwrap(), 5);
}

#[test]
fn backfill_rolls_back_data_and_lru_together_on_map_full() {
    let temp = TempDir::new().unwrap();
    let control = Arc::new(RecordingChunkIndex::default());
    let db =
        ChunkDB::new_with_size_and_index_ctl(temp.path(), Some(8 << 20), Some(control.clone()))
            .unwrap();
    let cached = CheckSum::from_data(b"cached", CheckSumMethod::Blake3);
    db.add_chunk(&cached, b"cached".to_vec()).unwrap();
    assert!(wait_for_access_time(&db, &CheckSumOnDisk::from(cached)).is_some());

    // Two 4 MiB batches cannot both fit with LMDB overhead. The second
    // transaction must roll back the small chunk and its LRU entries too.
    let committed = vec![1; CHUNK_STORE_BATCH_BYTES];
    let committed_cs = CheckSum::from_data(&committed, CheckSumMethod::Blake3);
    let pending = b"uncommitted".to_vec();
    let pending_cs = CheckSum::from_data(&pending, CheckSumMethod::Blake3);
    let large = vec![42; CHUNK_STORE_BATCH_BYTES - pending.len()];
    let large_cs = CheckSum::from_data(&large, CheckSumMethod::Blake3);
    let chunks = vec![
        (committed_cs, committed),
        (pending_cs, pending),
        (large_cs, large),
    ];

    let bytes = chunks.iter().map(|(_, data)| data.capacity()).sum();
    let budget =
        crate::backend::cache_write_budget::CacheWriteBudget::new(temp.path(), 1, bytes).unwrap();
    let permit = budget.try_reserve(bytes).unwrap();
    let err = db
        .add_cache_chunks(
            chunks
                .into_iter()
                .map(|(cs, data)| (cs, Arc::new(data)))
                .collect(),
            vec![permit],
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<heed::Error>(),
        Some(heed::Error::Mdb(MdbError::MapFull))
    ));
    assert_eq!(control.registered(), vec![cached, committed_cs]);
    assert!(control.unregistered().is_empty());
    assert!(db.trim_pending().unwrap());
    assert!(db.has_chunk(&cached).unwrap());
    assert!(db.has_chunk(&committed_cs).unwrap());
    assert!(!db.has_chunk(&pending_cs).unwrap());
    assert!(!db.has_chunk(&large_cs).unwrap());
    let txn = db.env.read_txn().unwrap();
    assert_eq!(db.access_db.len(&txn).unwrap(), 2);
    assert_eq!(db.access_index.len(&txn).unwrap(), 2);
    assert!(db
        .access_db
        .get(&txn, &pending_cs.into())
        .unwrap()
        .is_none());
    assert!(budget.try_reserve(bytes).is_some());
}

#[test]
fn batch_map_full_skips_gc_and_preserves_committed_chunks() {
    let temp = TempDir::new().unwrap();
    let control = Arc::new(RecordingChunkIndex::default());
    let db =
        ChunkDB::new_with_size_and_index_ctl(temp.path(), Some(8 << 20), Some(control.clone()))
            .unwrap();
    let cached = CheckSum::from_data(b"cached", CheckSumMethod::Blake3);
    db.add_chunk(&cached, b"cached".to_vec()).unwrap();
    assert!(wait_for_access_time(&db, &CheckSumOnDisk::from(cached)).is_some());

    let mut chunks: Vec<_> = (0..ADD_CHUNKS_BATCH_SIZE)
        .map(|i| {
            let data = format!("committed-{i}").into_bytes();
            (CheckSum::from_data(&data, CheckSumMethod::Blake3), data)
        })
        .collect();
    let mut registered = vec![cached];
    registered.extend(chunks.iter().map(|(cs, _)| *cs));

    let pending = b"uncommitted".to_vec();
    let pending_cs = CheckSum::from_data(&pending, CheckSumMethod::Blake3);
    let oversized = vec![42; 9 << 20];
    let oversized_cs = CheckSum::from_data(&oversized, CheckSumMethod::Blake3);
    let tail = CheckSum::from_data(b"tail", CheckSumMethod::Blake3);
    chunks.extend([
        (pending_cs, pending),
        (oversized_cs, oversized),
        (tail, b"tail".to_vec()),
    ]);
    registered.extend([pending_cs, tail]);

    let bytes = chunks.iter().map(|(_, data)| data.capacity()).sum();
    let budget =
        crate::backend::cache_write_budget::CacheWriteBudget::new(temp.path(), 1, bytes).unwrap();
    let permit = budget.try_reserve(bytes).unwrap();
    let err = db
        .add_cache_chunks(
            chunks
                .into_iter()
                .map(|(cs, data)| (cs, Arc::new(data)))
                .collect(),
            vec![permit],
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<heed::Error>(),
        Some(heed::Error::Mdb(MdbError::MapFull))
    ));
    assert_eq!(control.registered(), registered);
    assert!(control.unregistered().is_empty());
    for cs in registered {
        assert!(db.has_chunk(&cs).unwrap());
    }
    assert!(!db.trim_pending().unwrap());
    assert!(!db.has_chunk(&oversized_cs).unwrap());
    assert!(budget.try_reserve(bytes).is_some());
}

#[test]
fn explicit_writes_only_evict_for_admissible_chunks() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let ctl = Arc::new(RecordingChunkIndex::default());
    let db = ChunkDB::new_with_size_and_index_ctl(dir.path(), Some(4352 << 10), Some(ctl.clone()))?;
    let original: Vec<_> = (0..3).map(|i| kib_chunk(i, 32)).collect();
    db.add_chunks(original.clone())?;
    let registered = ctl.registered();
    assert_eq!(registered.len(), 3);
    for kib in [4096, 8192] {
        let (cs, data) = kib_chunk(44, kib);
        assert!(map_full(&db.add_chunk(&cs, data).unwrap_err()));
        assert!(!db.has_chunk(&cs)?);
        for (key, bytes) in &original {
            assert!(db.get_chunk(key)?.as_ref() == Some(bytes));
        }
        assert_eq!(ctl.registered(), registered);
        assert!(ctl.unregistered().is_empty());
    }
    let impossible = vec![kib_chunk(3, 2048), kib_chunk(4, 2048)];
    assert!(map_full(&db.add_chunks(impossible).unwrap_err()));
    assert!(ctl.unregistered().is_empty());
    // Two copies of the same checksum need only one allocation.
    let (cs, data) = kib_chunk(45, 3840);
    db.add_chunks(vec![(cs, data.clone()), (cs, data)])?;
    assert!(db.has_chunk(&cs)? && !ctl.unregistered().is_empty());
    assert!(ctl.registered().contains(&cs));
    Ok(())
}

#[test]
fn mixed_size_backfill_recovers_after_gc_empties_the_map() -> anyhow::Result<()> {
    check_mixed_size_backfill(false)?;
    check_mixed_size_backfill(true)
}

fn check_mixed_size_backfill(pinned: bool) -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let size = Some(1536 << 10);
    let gc = GcWorker::new_with_local_client(dir.path(), size, None)?;
    let db = &gc.chunk_db;
    // On 4 KiB pages a page retired by GC separates the two extents.
    let txn = db.env.read_txn()?;
    if db.data_db.stat(&txn)?.page_size != 4096 {
        return Ok(());
    }
    drop(txn);
    let put = |db: &ChunkDB, (cs, data)| {
        db.add_cache_chunks(
            vec![(cs, Arc::new(data))],
            vec![],
            Instant::now() + Duration::from_secs(5),
        )
    };
    let mut small = [kib_chunk(0, 512), kib_chunk(1, 512)];
    // Evict the first allocation first, even when both timestamps match.
    small.sort_by_key(|v| v.0);
    for chunk in small {
        put(db, chunk)?;
    }
    let reader = pinned.then(|| db.env.read_txn()).transpose()?;
    let large = kib_chunk(2, 1024);
    for remaining in [1, 0] {
        assert!(map_full(&put(db, large.clone()).unwrap_err()));
        assert!(db.trim_pending()?);
        gc.run(false)?;
        assert_eq!(db.list_all_chunks()?.len(), remaining);
        assert!(!db.trim_pending()?);
    }
    if pinned {
        let before = db.env.info().last_txn_id;
        let err = put(db, large).unwrap_err();
        assert!(map_full(&err) && err.to_string().contains("drain"));
        assert_eq!(db.env.info().last_txn_id, before + 1);
        assert!(!db.trim_pending()?);
    } else {
        drop(reader);
        drop(gc);
        let db = ChunkDB::new_with_size_and_index_ctl(dir.path(), size, None)?;
        put(&db, large.clone())?;
        assert!(db.get_chunk(&large.0)? == Some(large.1));
    }
    Ok(())
}

#[test]
fn test_gc_expired_large_batch_batched_deletion() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let now = now_epoch_secs();

    let mut wtxn = db.env.write_txn().unwrap();
    let mut checksums = Vec::new();
    for i in 0..300u32 {
        let data = format!("gc-batch-{i:04}").into_bytes();
        let cs = CheckSum::from_data(&data, CheckSumMethod::Blake3);
        let csd = CheckSumOnDisk::from(cs);
        db.data_db.put(&mut wtxn, &csd, &data).unwrap();
        ChunkDB::update_access(&db.access_db, &db.access_index, &mut wtxn, &csd, now - 1000)
            .unwrap();
        checksums.push(cs);
    }
    wtxn.commit().unwrap();

    let result = db.gc_expired(Duration::from_secs(100)).unwrap();
    assert_eq!(result.removed, 300);
    for cs in &checksums {
        assert!(!db.has_chunk(cs).unwrap());
    }
}

#[test]
fn test_gc_lru_through_writer_channel() {
    let temp = TempDir::new().unwrap();
    let control = Arc::new(RecordingChunkIndex::default());
    let db = ChunkDB::new_with_index_ctl(temp.path(), Some(control.clone())).unwrap();

    let cs1 = CheckSum::from_data(b"gc-writer-1", CheckSumMethod::Blake3);
    let cs2 = CheckSum::from_data(b"gc-writer-2", CheckSumMethod::Blake3);
    db.add_chunk(&cs1, b"gc-writer-1".to_vec()).unwrap();
    db.add_chunk(&cs2, b"gc-writer-2".to_vec()).unwrap();

    // Wait for access updates so gc_lru can find them
    assert!(wait_for_access_time(&db, &CheckSumOnDisk::from(cs1)).is_some());
    assert!(wait_for_access_time(&db, &CheckSumOnDisk::from(cs2)).is_some());

    // gc_lru goes through delete_keys → medium priority in WriterThread
    let result = db.gc_lru(2).unwrap();
    assert_eq!(result.removed, 2);
    assert!(!db.has_chunk(&cs1).unwrap());
    assert!(!db.has_chunk(&cs2).unwrap());
}

#[test]
fn test_get_stats_includes_readers_field() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let stats = db.get_stats().unwrap();

    assert!(stats["readers"]["current"].as_u64().is_some());
    assert_eq!(
        stats["readers"]["max"].as_u64().unwrap(),
        LMDB_MAX_READERS as u64
    );
    assert!(stats["readers"]["stale_cleared"].as_u64().is_some());
}

#[test]
fn test_clear_stale_readers_returns_ok() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new(temp.path()).unwrap();
    let cleared = db.clear_stale_readers().unwrap();
    assert_eq!(cleared, 0);
}

#[test]
fn test_access_update_yields_to_high_priority_and_no_checksums_lost() {
    let temp = TempDir::new().unwrap();
    let db = Arc::new(ChunkDB::new(temp.path()).unwrap());

    // Pre-populate data_db with many chunks (bypassing the writer thread)
    // so that access updates have something to reference.
    // Use 3 * ACCESS_BATCH_SIZE to guarantee at least 3 batches.
    let count = ACCESS_BATCH_SIZE * 3;
    let checksums: Vec<CheckSumOnDisk> = (0..count)
        .map(|i| {
            let data = format!("yield-test-{i:05}").into_bytes();
            CheckSumOnDisk::from(CheckSum::from_data(&data, CheckSumMethod::Blake3))
        })
        .collect();
    {
        let mut wtxn = db.env.write_txn().unwrap();
        for (i, cs) in checksums.iter().enumerate() {
            let data = format!("yield-test-{i:05}").into_bytes();
            db.data_db.put(&mut wtxn, cs, &data).unwrap();
        }
        wtxn.commit().unwrap();
    }

    // Flood the access queue with all checksums.
    db.writer_channel
        .enqueue_access_many(checksums.iter().copied());

    // Immediately submit a high-priority add_chunk from another thread.
    // If the yield logic works, this should not have to wait for all
    // 3 access batches to finish — the writer will preempt after the
    // first batch.
    let new_cs = CheckSum::from_data(b"high-prio", CheckSumMethod::Blake3);
    let db2 = Arc::clone(&db);
    let add_handle = thread::spawn(move || {
        db2.add_chunk(&new_cs, b"high-prio".to_vec()).unwrap();
    });
    add_handle.join().unwrap();

    // The high-priority chunk must be readable.
    assert_eq!(db.get_chunk(&new_cs).unwrap(), Some(b"high-prio".to_vec()),);

    // All access updates must eventually complete — none should be lost
    // during the yield. This is the critical assertion: without the fix,
    // checksums in batches after the yield point would be silently dropped.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let rtxn = db.env.read_txn().unwrap();
        let done = checksums
            .iter()
            .all(|cs| db.access_db.get(&rtxn, cs).unwrap().is_some());
        drop(rtxn);
        if done {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Not all access updates completed within timeout — \
             checksums were likely lost during yield"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn test_concurrent_reader_shutdown() {
    for _ in 0..128 {
        let temp = tempfile::tempdir().unwrap();
        let db = ChunkDB::new(temp.path()).unwrap();
        crate::backend::check_concurrent_reader_shutdown(db, |db| {
            assert!(!db.has_chunk(&CheckSum::empty()).unwrap());
        });
    }
}

#[test]
fn small_capacity_gc_and_map_full_preserve_data_and_capacity() {
    let temp = TempDir::new().unwrap();
    let db = ChunkDB::new_with_size_and_index_ctl(temp.path(), Some(8 << 20), None).unwrap();
    for n in 0..16_u8 {
        let data = vec![n; 64 * 1024];
        let cs = CheckSum::from_data(&data, CheckSumMethod::Blake3);
        db.add_chunk(&cs, data.clone()).unwrap();
        assert_eq!(db.get_chunk(&cs).unwrap(), Some(data));
    }
    // Wait for asynchronous access indexing before asking LRU to remove entries.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let txn = db.env.read_txn().unwrap();
        let count = db.access_index.len(&txn).unwrap();
        drop(txn);
        if count == 16 {
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(db.gc_lru(16).unwrap().removed, 16);
    // A chunk larger than the map cannot be cached and must not trigger growth.
    let oversized = vec![42; 9 << 20];
    let cs = CheckSum::from_data(&oversized, CheckSumMethod::Blake3);
    let err = db.add_chunk(&cs, oversized).unwrap_err();
    assert!(err.to_string().contains("MDB_MAP_FULL"));
    let data = b"readable after full".to_vec();
    let cs = CheckSum::from_data(&data, CheckSumMethod::Blake3);
    db.add_chunk(&cs, data.clone()).unwrap();
    assert_eq!(db.get_chunk(&cs).unwrap(), Some(data));
    assert_eq!(db.env.info().map_size, 8 << 20);
}

fn kib_chunk(n: u32, kib: usize) -> (CheckSum, Vec<u8>) {
    let data = n.to_le_bytes().repeat(kib * 256);
    (CheckSum::from_data(&data, CheckSumMethod::Blake3), data)
}

#[test]
fn recently_indexed_hit_does_not_wait_for_the_writer_on_shutdown() {
    let dir = TempDir::new().unwrap();
    let db = ChunkDB::new(dir.path()).unwrap();
    let cs = CheckSum::from_data(b"hot", CheckSumMethod::Blake3);
    db.add_chunk(&cs, b"hot".to_vec()).unwrap();
    wait_for_access_time(&db, &cs.into()).unwrap();

    let env = db.env.clone();
    let lock = env.write_txn().unwrap();
    assert!(db.with_chunk(&cs, |_| Ok(())).unwrap().is_some());
    let (tx, rx) = mpsc::channel();
    let shutdown = thread::spawn(move || {
        drop(db);
        tx.send(()).unwrap();
    });
    let result = rx.recv_timeout(Duration::from_secs(2));
    drop(lock);
    shutdown.join().unwrap();
    result.expect("a recent hit should not need a write transaction");
}

#[test]
fn large_backfill_makes_progress_below_the_gc_low_watermark() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let gc = GcWorker::new_with_local_client(dir.path(), Some(8 << 20), None)?;
    let db = &gc.chunk_db;
    // On larger pages leave space for LMDB's overflow header so the
    // initial 80 chunks still fit below the low watermark.
    let page = {
        let txn = db.env.read_txn()?;
        db.data_db.stat(&txn)?.page_size
    };
    let kib = if page > 4096 { 63 } else { 64 };
    db.add_chunks((0..80).map(|i| kib_chunk(i, kib)).collect())?;
    assert!(gc.usage_ratio()? < GC_LOW_WATERMARK);
    let chunks: Vec<_> = (80..144)
        .map(|i| {
            let (cs, data) = kib_chunk(i, kib);
            (cs, Arc::new(data))
        })
        .collect();
    let mut passes = 0;
    while let Err(err) = db.add_cache_chunks(
        chunks.clone(),
        vec![],
        Instant::now() + Duration::from_secs(10),
    ) {
        assert!(
            map_full(&err)
                || err
                    .downcast_ref::<io::Error>()
                    .is_some_and(|e| e.kind() == ErrorKind::WouldBlock),
            "{err:?}"
        );
        assert!(db.trim_pending()?);
        assert!(db.has_chunk(&chunks[0].0)?, "no prefix committed");
        assert!(passes < 2, "backfill stalled after {passes} GC passes");
        gc.run(false)?;
        passes += 1;
    }
    assert!(passes > 0, "fixture did not trigger capacity pressure");
    let txn = db.env.read_txn()?;
    for (cs, bytes) in chunks {
        let key = CheckSumOnDisk::from(cs);
        assert_eq!(db.data_db.get(&txn, &key)?, Some(bytes.as_slice()));
        let time = db.access_db.get(&txn, &key)?.unwrap();
        assert!(db
            .access_index
            .get(&txn, &AccessKey::new(time.secs, key))?
            .is_some());
    }
    Ok(())
}

#[test]
fn gc_resumes_and_accepts_the_same_size_without_a_small_write() -> anyhow::Result<()> {
    // The final case rejects a batch below the low watermark, then
    // interrupts GC between claiming the forced request and evicting.
    for (kib, count, interrupted, width) in [
        (8192, 7, false, 1),
        (8192, 7, true, 1),
        (6656, 5, false, 1),
        (12288, 8, true, 3),
    ] {
        let dir = TempDir::new()?;
        let open = || GcWorker::new_with_local_client(dir.path(), Some(kib << 10), None);
        let gc = open()?;
        let db = &gc.chunk_db;
        let put = |db: &ChunkDB, start, len| {
            let chunks = (start..start + len)
                .map(|n| kib_chunk(n, 1024))
                .map(|(cs, data)| (cs, Arc::new(data)))
                .collect();
            db.add_cache_chunks(chunks, vec![], Instant::now() + Duration::from_secs(10))
        };
        for n in 0..count {
            put(db, n, 1)?;
        }
        if count == 5 || width > 1 {
            let err = put(db, count, width).unwrap_err();
            assert_eq!(err.downcast::<io::Error>()?.kind(), ErrorKind::WouldBlock);
        }
        if interrupted && !db.begin_trim()? {
            db.gc_lru(1)?;
        }
        drop(gc);
        let gc = open()?;
        let db = &gc.chunk_db;
        if interrupted || count == 5 {
            assert_eq!(db.get_stats()?["chunks"]["trim_pending"], true);
            let expected = if width > 1 { 0.0..0.70 } else { 0.70..0.80 };
            assert!(expected.contains(&gc.usage_ratio()?));
        }
        gc.run(false)?;
        assert!(gc.usage_ratio()? <= GC_LOW_WATERMARK && !db.trim_pending()?);
        put(db, count, width)?;
        let (cs, data) = kib_chunk(count, 1024);
        assert_eq!(db.get_chunk(&cs)?, Some(data));
    }
    Ok(())
}

#[test]
fn repair_legacy_membership_after_restart() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let open = || GcWorker::new_with_local_client(dir.path(), Some(5 << 20), None);
    let gc = open()?;
    let db = &gc.chunk_db;
    let mut txn = db.env.write_txn()?;
    let key = |data: &[u8]| CheckSumOnDisk::from(CheckSum::from_data(data, CheckSumMethod::Blake3));
    let (live, orphan, now) = (key(b"a"), key(b"b"), now_epoch_secs());
    db.data_db.put(&mut txn, &live, b"a")?;
    ChunkDB::update_access(&db.access_db, &db.access_index, &mut txn, &orphan, now)?;
    txn.commit()?;
    assert_eq!(db.get_stats()?["chunks"]["index_incomplete"], true);
    assert!(!db.repair_batch()?);
    drop(gc);
    let gc = open()?;
    gc.run(false)?;
    let db = &gc.chunk_db;
    let mut txn = db.env.write_txn()?;
    assert!(db.access_db.get(&txn, &live)?.is_some());
    assert!(db.access_db.get(&txn, &orphan)?.is_none());
    for i in 0..410u32 {
        let data = i.to_le_bytes().repeat(2048);
        db.data_db.put(&mut txn, &key(&data), &data)?;
    }
    txn.commit()?;
    assert!(gc.usage_ratio()? > 0.95 && db.index_incomplete()?);
    gc.run(false)?;
    assert!(!db.index_incomplete()? && gc.usage_ratio()? <= GC_LOW_WATERMARK);
    Ok(())
}

#[test]
fn legacy_gc_reuses_retired_pages() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let open = || GcWorker::new_with_local_client(dir.path(), Some(8 << 20), None);
    let gc = open()?;
    let db = &gc.chunk_db;
    let mut txn = db.env.write_txn()?;
    for n in 0..8 {
        let (cs, data) = kib_chunk(n, if n == 7 { 1016 } else { 1012 });
        db.data_db.put(&mut txn, &cs.into(), &data)?;
    }
    txn.commit()?;
    drop(gc);
    let gc = open()?;
    gc.run(false)?;
    let (cs, data) = kib_chunk(8, 1012);
    let deadline = Instant::now() + Duration::from_secs(5);
    gc.chunk_db
        .add_cache_chunks(vec![(cs, Arc::new(data.clone()))], vec![], deadline)?;
    assert_eq!(gc.chunk_db.get_chunk(&cs)?, Some(data));
    Ok(())
}

#[test]
fn orphan_pressure_resumes_repair() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let open = || GcWorker::new_with_local_client(dir.path(), Some(8 << 20), None);
    let gc = open()?;
    let db = &gc.chunk_db;
    let mut key = CheckSumOnDisk::from(kib_chunk(0, 1).0);
    let now = now_epoch_secs();
    let mut n = 0u32;
    while gc.usage_ratio()? < 0.74 {
        let mut txn = db.env.write_txn()?;
        for _ in 0..GC_BATCH {
            key.raw[..4].copy_from_slice(&n.to_be_bytes());
            ChunkDB::update_access(&db.access_db, &db.access_index, &mut txn, &key, now)?;
            n += 1;
        }
        txn.commit()?;
    }
    let (cs, data) = kib_chunk(1, 1024);
    let key = cs.into();
    let mut txn = db.env.write_txn()?;
    db.data_db.put(&mut txn, &key, &data)?;
    ChunkDB::update_access(&db.access_db, &db.access_index, &mut txn, &key, now - 60)?;
    txn.commit()?;
    drop(gc);
    for _ in 0..6 {
        let gc = open()?;
        gc.run(false)?;
        if !gc.chunk_db.index_incomplete()? {
            assert!(gc.usage_ratio()? <= GC_LOW_WATERMARK && !gc.chunk_db.trim_pending()?);
            return Ok(());
        }
        assert!(gc.chunk_db.trim_pending()?);
    }
    anyhow::bail!("orphan repair did not finish")
}

#[test]
fn full_index_needs_a_commit_before_retry() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let gc = GcWorker::new_with_local_client(dir.path(), Some(8 << 20), None)?;
    let db = &gc.chunk_db;
    let mut txn = db.env.write_txn()?;
    // This layout exhausts the three-tree delete on 4 KiB pages.
    if db.data_db.stat(&txn)?.page_size != 4096 {
        return Ok(());
    }
    let now = now_epoch_secs();
    for i in (1..=2000).chain([0]) {
        let (cs, data) = kib_chunk(i, if i == 0 { 3752 } else { 1 });
        let (key, time) = (cs.into(), if i == 0 { now - 120 } else { now });
        db.data_db.put(&mut txn, &key, &data)?;
        ChunkDB::update_access(&db.access_db, &db.access_index, &mut txn, &key, time)?;
    }
    txn.commit()?;
    assert!(map_full(&db.gc_lru(1).unwrap_err()));
    gc.run(false)?;
    assert!(!db.index_incomplete()? && !db.trim_pending()?);
    let (cs, data) = kib_chunk(2001, 1024);
    let deadline = Instant::now() + Duration::from_secs(5);
    db.add_cache_chunks(vec![(cs, Arc::new(data.clone()))], vec![], deadline)?;
    assert_eq!(db.get_chunk(&cs)?, Some(data));
    Ok(())
}

#[test]
fn leading_orphans_do_not_block_live_eviction() -> anyhow::Result<()> {
    for explicit in [false, true] {
        let dir = TempDir::new()?;
        let gc = GcWorker::new_with_local_client(dir.path(), Some(8 << 20), None)?;
        let db = &gc.chunk_db;
        db.add_chunks((0..7).map(|i| kib_chunk(i, 1024)).collect())?;
        let mut txn = db.env.write_txn()?;
        db.access_index.clear(&mut txn)?;
        let now = now_epoch_secs();
        for i in 0..GC_BATCH as u32 {
            let key = kib_chunk(i, 1).0.into();
            ChunkDB::update_access(&db.access_db, &db.access_index, &mut txn, &key, now - 300)?;
        }
        let hot = kib_chunk(0, 1024).0;
        let key = hot.into();
        ChunkDB::update_access(&db.access_db, &db.access_index, &mut txn, &key, now + 120)?;
        txn.commit()?;
        if explicit {
            db.add_chunks(vec![kib_chunk(7, 1024)])?;
        } else {
            gc.run(false)?;
            assert!(!db.index_incomplete()? && db.has_chunk(&hot)?);
        }
    }
    Ok(())
}
