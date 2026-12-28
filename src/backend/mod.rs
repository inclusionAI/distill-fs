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

use crate::rate_limited_log;
use crate::utils::RateLimitedLog;
use fuse_backend_rs::api::filesystem::ZeroCopyWriter;
use heed::{Env, RwTxn, WithoutTls};
use std::fmt::Debug;
use std::sync::Arc;
use std::time::{Duration, Instant};
pub mod cache;
#[cfg(target_os = "linux")]
pub(crate) mod cache_write_budget;
pub mod chunkdb;
pub mod dedup;
pub mod general;
pub mod indexdb;
pub mod peer;
pub(crate) mod sources;

pub const CHUNK_SIZE: usize = 4 * 1024 * 1024_usize;
const WRITE_TXN_SLOW_THRESHOLD: Duration = Duration::from_secs(1);

static SLOW_WRITE_TXN_LOG: RateLimitedLog = RateLimitedLog::new(30);

pub(crate) fn slow_write_txn<'e>(
    env: &'e Env<WithoutTls>,
    caller: &str,
) -> heed::Result<RwTxn<'e>> {
    let t = Instant::now();
    let txn = env.write_txn()?;
    let elapsed = t.elapsed();
    if elapsed >= WRITE_TXN_SLOW_THRESHOLD {
        rate_limited_log!(
            SLOW_WRITE_TXN_LOG,
            tracing::warn!("{caller}: write_txn lock acquired in {elapsed:?}")
        );
    }
    Ok(txn)
}

pub trait Backend: Debug + Sync + Send {
    fn size(&self) -> u64;

    /// A cache hint for deciding whether to skip a remote lookup.
    fn is_cached(&self, _off: usize, _len: usize) -> bool {
        false
    }

    fn fetch(&self, off: usize, data: &mut [u8]) -> std::io::Result<usize>;

    #[allow(dead_code)]
    fn write_to_fuse_writer(
        &self,
        off: usize,
        size: u32,
        w: &mut dyn ZeroCopyWriter,
    ) -> std::io::Result<usize> {
        let mut buf = vec![0_u8; size as usize];
        let n = self.fetch(off, &mut buf)?;
        w.write(&buf[..n])
    }
}

pub trait BackendEx: Backend {
    fn invalidate_chunk(&self, chunk_id: usize) -> std::io::Result<()>;
}

impl<T: Backend> Backend for Arc<T> {
    fn size(&self) -> u64 {
        (**self).size()
    }

    fn is_cached(&self, off: usize, len: usize) -> bool {
        (**self).is_cached(off, len)
    }

    fn fetch(&self, off: usize, data: &mut [u8]) -> std::io::Result<usize> {
        (**self).fetch(off, data)
    }
}

impl<T: BackendEx> BackendEx for Arc<T> {
    fn invalidate_chunk(&self, chunk_id: usize) -> std::io::Result<()> {
        (**self).invalidate_chunk(chunk_id)
    }
}

#[cfg(test)]
pub(crate) fn check_concurrent_reader_shutdown<T: Send + Sync + 'static>(db: T, read: fn(&T)) {
    let db = Arc::new(db);
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let readers: Vec<_> = (0..8)
        .map(|_| {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                read(&db);
                // All transactions finish before the last reader drops the
                // database, concurrently with the other threads' TLS cleanup.
                barrier.wait();
            })
        })
        .collect();
    drop(db);
    for reader in readers {
        reader.join().unwrap();
    }
}
