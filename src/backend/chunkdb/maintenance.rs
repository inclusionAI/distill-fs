// Copyright (c) 2026 Ant Group Corporation.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::fs;

const STATE: &str = "chunk_maintenance";
const CURSOR: &[u8] = b"repair_v1";
const DONE: &[u8] = b"done";
const REPAIR_BATCHES_PER_PASS: usize = 256;
const REQUEST: &str = ".trim-requested";
const PENDING: &str = ".trim-pending";
const FORCED: &str = ".trim-forced";

// Keep pressure signals outside LMDB: even a completely full map must be
// able to request GC without waiting on the writer a second time.
fn mark(path: &Path, name: &str) -> io::Result<()> {
    match fs::File::create_new(path.join(name)) {
        Ok(_) => Ok(()),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e),
    }
}

fn clear(path: &Path, name: &str) -> io::Result<()> {
    match fs::remove_file(path.join(name)) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

pub(super) fn request_trim(env: &Env<WithoutTls>) -> io::Result<()> {
    mark(env.path(), REQUEST)
}

// An empty set is consistent by construction. Mark it in the first modern
// insertion, so existing non-empty maps still get their one-time check.
pub(super) fn initialize_empty(env: &Env<WithoutTls>, txn: &mut RwTxn<'_>) -> heed::Result<()> {
    let state = env.create_database::<Bytes, Bytes>(txn, Some(STATE))?;
    state.put(txn, CURSOR, DONE)
}

// LMDB cannot reuse pages retired by the latest commit. A real metadata
// mutation advances the transaction ID even if GC emptied all three trees.
pub(super) fn finish_reclaim(env: &Env<WithoutTls>) -> heed::Result<()> {
    let mut txn = slow_write_txn(env, "ChunkDB::finish_reclaim")?;
    // A legacy map may have room to create the database descriptor in
    // the main tree, but no spare page for the first record. Creating
    // the descriptor alone is a real commit in that case.
    match env.open_database::<Bytes, Bytes>(&txn, Some(STATE))? {
        None => {
            env.create_database::<Bytes, Bytes>(&mut txn, Some(STATE))?;
        }
        Some(state) => {
            let generation = txn.id().to_be_bytes();
            state.put(&mut txn, b"last_gc", &generation)?;
        }
    }
    txn.commit()
}

pub(super) fn index_status(
    env: &Env<WithoutTls>,
    txn: &heed::RoTxn<'_>,
    data: ChunkDataDb,
    access: ChunkAccessDb,
    index: ChunkAccessIndexDb,
) -> heed::Result<(bool, Option<Vec<u8>>)> {
    let count = data.len(txn)?;
    let state = env.open_database::<Bytes, Bytes>(txn, Some(STATE))?;
    let cursor = state.map(|db| db.get(txn, CURSOR)).transpose()?.flatten();
    let pending = cursor.map_or(count != 0, |key| key != DONE);
    let incomplete = pending || access.len(txn)? != count || index.len(txn)? != count;
    Ok((
        incomplete,
        cursor.filter(|v| *v != DONE).map(<[u8]>::to_vec),
    ))
}

impl ChunkDB {
    pub(super) fn release_index(&self) -> heed::Result<bool> {
        let mut txn = slow_write_txn(&self.env, "GcWorker::release_index")?;
        if self.access_index.is_empty(&txn)? {
            return Ok(false);
        }
        self.access_index.clear(&mut txn)?;
        // Invalidate an in-progress scan atomically with the index.
        if let Some(state) = self.env.open_database::<Bytes, Bytes>(&txn, Some(STATE))? {
            if state.get(&txn, CURSOR)?.is_some_and(|v| v != DONE) {
                state.put(&mut txn, CURSOR, &[0])?;
            }
        }
        txn.commit()?;
        Ok(true)
    }

    pub(super) fn trim_pending(&self) -> io::Result<bool> {
        let path = self.env.path();
        Ok(path.join(REQUEST).try_exists()?
            || path.join(PENDING).try_exists()?
            || self.forced_pending()?)
    }

    pub(super) fn begin_trim(&self) -> io::Result<bool> {
        // Claim existing requests before evicting. New requests during the
        // pass survive completion, as does PENDING if this process dies.
        let path = self.env.path();
        mark(path, PENDING)?;
        if self.forced_pending()? {
            return Ok(true);
        }
        match fs::rename(path.join(REQUEST), path.join(FORCED)) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == ErrorKind::NotFound => self.forced_pending(),
            Err(e) => Err(e),
        }
    }

    pub(super) fn forced_pending(&self) -> io::Result<bool> {
        self.env.path().join(FORCED).try_exists()
    }

    pub(super) fn finish_forced_eviction(&self) -> io::Result<()> {
        clear(self.env.path(), FORCED)
    }

    pub(super) fn only_orphans(&self) -> heed::Result<bool> {
        let txn = self.env.read_txn()?;
        Ok(self.data_db.is_empty(&txn)?
            && (!self.access_db.is_empty(&txn)? || !self.access_index.is_empty(&txn)?))
    }

    pub(super) fn finish_trim(&self) -> anyhow::Result<()> {
        finish_reclaim(&self.env)?;
        clear(self.env.path(), PENDING)?;
        Ok(())
    }

    pub(super) fn index_incomplete(&self) -> heed::Result<bool> {
        let txn = self.env.read_txn()?;
        let (pending, _) = index_status(
            &self.env,
            &txn,
            self.data_db,
            self.access_db,
            self.access_index,
        )?;
        txn.commit()?;
        Ok(pending)
    }

    pub(super) fn repair_index(&self) -> anyhow::Result<()> {
        for _ in 0..REPAIR_BATCHES_PER_PASS {
            if self.repair_batch()? {
                break;
            }
        }
        Ok(())
    }

    pub(super) fn repair_batch(&self) -> anyhow::Result<bool> {
        let mut limit = GC_BATCH;
        loop {
            match self.repair_stride(limit) {
                Err(err) if limit > 1 && map_full(&err) => limit /= 2,
                result => return result,
            }
        }
    }

    // Scan clean keys outside the writer lock. Checkpoint at most once
    // per stride and keep the actual write set small on damaged trees.
    fn repair_stride(&self, limit: usize) -> anyhow::Result<bool> {
        let read = self.env.read_txn()?;
        let (_, cursor) = index_status(
            &self.env,
            &read,
            self.data_db,
            self.access_db,
            self.access_index,
        )?;
        let start = cursor.as_deref().unwrap_or(&[0]);
        let Some((&phase, last)) = start.split_first() else {
            anyhow::bail!("Missing ChunkDB repair phase");
        };
        let tree = match phase {
            0 => self.data_db.remap_types::<Bytes, Bytes>(),
            1 => self.access_db.remap_types::<Bytes, Bytes>(),
            2 => self.access_index.remap_types::<Bytes, Bytes>(),
            _ => anyhow::bail!("Invalid ChunkDB repair phase"),
        };
        let start = if last.is_empty() {
            Unbounded
        } else {
            Excluded(last)
        };
        let mut dirty = Vec::new();
        let mut next = if phase < 2 {
            vec![phase + 1]
        } else {
            DONE.to_vec()
        };
        let scan = GC_BATCH * 32;
        for (i, row) in tree
            .range(&read, &(start, Unbounded))?
            .take(scan)
            .enumerate()
        {
            let key = row?.0;
            if self.needs_repair(&read, phase, key)? {
                dirty.push(key.to_vec());
            }
            if dirty.len() == limit || i + 1 == scan {
                next = [&[phase][..], key].concat();
                break;
            }
        }
        read.commit()?;
        let mut txn = slow_write_txn(&self.env, "ChunkDB::repair_index")?;
        let state = self
            .env
            .create_database::<Bytes, Bytes>(&mut txn, Some(STATE))?;
        if state.get(&txn, CURSOR)?.filter(|v| *v != DONE) != cursor.as_deref() {
            // Another GC advanced or reset the cursor during the scan.
            return Ok(false);
        }
        let now = now_epoch_secs();
        for key in dirty {
            if !self.needs_repair(&txn, phase, &key)? {
                continue;
            }
            if phase == 2 {
                let entry = AccessKey::bytes_decode(&key).map_err(heed::Error::Decoding)?;
                self.access_index.delete(&mut txn, &entry)?;
                continue;
            }
            let cs = CheckSumOnDisk::bytes_decode(&key).map_err(heed::Error::Decoding)?;
            if phase == 1 {
                self.access_db.delete(&mut txn, cs)?;
            } else if let Some(t) = self.access_db.get(&txn, cs)? {
                let entry = AccessKey::new(t.secs, *cs);
                self.access_index.put(&mut txn, &entry, &[])?;
            } else {
                Self::update_access(&self.access_db, &self.access_index, &mut txn, cs, now)?;
            }
        }
        state.put(&mut txn, CURSOR, &next)?;
        txn.commit()?;
        Ok(next == DONE)
    }

    fn needs_repair(&self, txn: &heed::RoTxn<'_>, phase: u8, key: &[u8]) -> anyhow::Result<bool> {
        if phase == 2 {
            let entry = AccessKey::bytes_decode(key).map_err(heed::Error::Decoding)?;
            return Ok(
                self.access_db.get(txn, &entry.cs)?.map(|t| t.secs) != Some(entry.last_access)
            );
        }
        let cs = bytemuck::try_from_bytes::<CheckSumOnDisk>(key)
            .map_err(|_| anyhow::anyhow!("Invalid ChunkDB key length"))?;
        let live = self.data_db.get(txn, cs)?.is_some();
        if phase == 1 {
            return Ok(!live);
        }
        if !live {
            return Ok(false);
        }
        let Some(t) = self.access_db.get(txn, cs)? else {
            return Ok(true);
        };
        Ok(self
            .access_index
            .get(txn, &AccessKey::new(t.secs, *cs))?
            .is_none())
    }
}
