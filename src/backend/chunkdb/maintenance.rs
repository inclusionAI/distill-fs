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

impl ChunkDB {
    pub(super) fn trim_pending(&self) -> io::Result<bool> {
        let path = self.env.path();
        Ok(path.join(REQUEST).try_exists()?
            || path.join(PENDING).try_exists()?
            || path.join(FORCED).try_exists()?)
    }

    pub(super) fn begin_trim(&self) -> io::Result<bool> {
        // Claim existing requests before evicting. New requests during the
        // pass survive completion, as does PENDING if this process dies.
        let path = self.env.path();
        mark(path, PENDING)?;
        if path.join(FORCED).try_exists()? {
            return Ok(true);
        }
        match fs::rename(path.join(REQUEST), path.join(FORCED)) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == ErrorKind::NotFound => path.join(FORCED).try_exists(),
            Err(e) => Err(e),
        }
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
        let count = self.data_db.len(&txn)?;
        if self.access_db.len(&txn)? != count || self.access_index.len(&txn)? != count {
            return Ok(true);
        }
        let state = self.env.open_database::<Bytes, Bytes>(&txn, Some(STATE))?;
        let progress = state.map(|db| db.get(&txn, CURSOR)).transpose()?.flatten();
        let pending = progress.map_or(count != 0, |value| value != DONE);
        txn.commit()?;
        Ok(pending)
    }

    // The first pass verifies legacy maps even when all three counts agree.
    // Commit the phase and last encoded LMDB key together with each batch.
    pub(super) fn repair_index(&self) -> anyhow::Result<()> {
        for _ in 0..REPAIR_BATCHES_PER_PASS {
            if self.repair_batch()? {
                break;
            }
        }
        Ok(())
    }

    pub(super) fn repair_batch(&self) -> anyhow::Result<bool> {
        let mut txn = slow_write_txn(&self.env, "ChunkDB::repair_index")?;
        let state = self
            .env
            .create_database::<Bytes, Bytes>(&mut txn, Some(STATE))?;
        let cursor = state
            .get(&txn, CURSOR)?
            .filter(|v| *v != DONE)
            .unwrap_or(&[0]);
        let Some((&phase, last)) = cursor.split_first() else {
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
        let range = (start, Unbounded);
        let keys = tree
            .range(&txn, &range)?
            .take(GC_BATCH)
            .map(|row| row.map(|(key, _)| key.to_vec()))
            .collect::<heed::Result<Vec<_>>>()?;
        let now = now_epoch_secs();
        for key in &keys {
            if phase == 2 {
                let entry = AccessKey::bytes_decode(key).map_err(heed::Error::Decoding)?;
                if self.access_db.get(&txn, &entry.cs)?.map(|t| t.secs) != Some(entry.last_access) {
                    self.access_index.delete(&mut txn, &entry)?;
                }
                continue;
            }
            let cs = bytemuck::try_from_bytes::<CheckSumOnDisk>(key)
                .map_err(|_| anyhow::anyhow!("Invalid ChunkDB key length"))?;
            if phase == 1 {
                if self.data_db.get(&txn, cs)?.is_none() {
                    self.access_db.delete(&mut txn, cs)?;
                }
            } else if let Some(t) = self.access_db.get(&txn, cs)? {
                let entry = AccessKey::new(t.secs, *cs);
                if self.access_index.get(&txn, &entry)?.is_none() {
                    self.access_index.put(&mut txn, &entry, &[])?;
                }
            } else {
                Self::update_access(&self.access_db, &self.access_index, &mut txn, cs, now)?;
            }
        }
        let next = if keys.len() == GC_BATCH {
            [&[phase][..], keys.last().unwrap()].concat()
        } else if phase < 2 {
            vec![phase + 1]
        } else {
            DONE.to_vec()
        };
        state.put(&mut txn, CURSOR, &next)?;
        txn.commit()?;
        Ok(next == DONE)
    }
}
