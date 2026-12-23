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

use super::{readahead::ReadAhead, BlobChunkInfo, CheckSum, NydusImage, ZeroCopyWriter};
use once_cell::sync::OnceCell;
use std::collections::VecDeque;
use std::io;
use std::ops::Range;
use std::sync::{Arc, Mutex};

impl NydusImage {
    pub(super) fn read_logical_chunk<const LIMIT: u64>(
        &self,
        checksum: CheckSum,
        info: &dyn BlobChunkInfo,
        range: Range<usize>,
        writer: &mut dyn ZeroCopyWriter,
        ranges: Option<&ReadAhead<LIMIT>>,
        load: impl FnOnce() -> io::Result<Vec<u8>>,
    ) -> io::Result<usize> {
        if self.chunk_db.is_none() || checksum.raw == [0; 32] {
            let data = load()?;
            return writer.write(&data[range]);
        }
        let whole = info.uncompressed_size() as usize;
        let chunk = self.recent.entry(checksum, whole);
        if let Some(data) = chunk.data.get() {
            return writer.write(&data[range]);
        }
        if let Some(n) = self.read_from_chunkdb(&checksum, whole, range.clone(), writer)? {
            return Ok(n);
        }
        // Coalesce peer and origin reads without holding the cache lock during I/O.
        let data = chunk.data.get_or_try_init(|| -> io::Result<_> {
            // Batch members may have a zero compressed size but still
            // depend on the window containing the batch start.
            let physical = || {
                let start = info.compressed_offset();
                start..info.compressed_end().max(start + 1)
            };
            let cached = || ranges.is_some_and(|r| r.contains(info.blob_index(), physical()));
            let peer = match &self.peer {
                Some(client) if !cached() => client.read_chunk_blocking(&checksum, whole),
                _ => None,
            };
            let origin = || {
                let data = load()?;
                if self.verify_origin && CheckSum::from_data(&data, checksum.method) != checksum {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "RAFS chunk digest mismatch",
                    ));
                }
                Ok(data)
            };
            let data = match peer {
                Some(data) => data,
                None => origin().inspect_err(|_| {
                    // Let the next read fetch fresh bytes after a decode or digest failure.
                    if let Some(ranges) = ranges {
                        ranges.invalidate(info.blob_index(), physical());
                    }
                })?,
            };
            let data = Arc::new(data);
            self.store_chunk_bg(checksum, data.clone());
            Ok(data)
        })?;
        writer.write(&data[range])
    }
}

// A single logical chunk often spans several concurrent FUSE requests.
// Keep a small window of backend reads while asynchronous backfill runs.
#[derive(Default)]
pub(super) struct RecentChunks(Mutex<VecDeque<Arc<Chunk>>>);

struct Chunk {
    checksum: CheckSum,
    len: usize,
    data: OnceCell<Arc<Vec<u8>>>,
}

impl RecentChunks {
    fn entry(&self, checksum: CheckSum, len: usize) -> Arc<Chunk> {
        const MAX_ENTRIES: usize = 16;
        const MAX_BYTES: usize = 8 << 20;
        let mut entries = self.0.lock().unwrap();
        if let Some(i) = entries
            .iter()
            .position(|c| c.checksum == checksum && c.len == len)
        {
            let hit = entries.remove(i).unwrap();
            entries.push_front(hit.clone());
            return hit;
        }
        let chunk = Arc::new(Chunk {
            checksum,
            len,
            data: OnceCell::new(),
        });
        if len <= MAX_BYTES {
            let mut total = len + entries.iter().map(|c| c.len).sum::<usize>();
            while entries.len() >= MAX_ENTRIES || total > MAX_BYTES {
                total -= entries.pop_back().unwrap().len;
            }
            entries.push_front(chunk.clone());
        }
        chunk
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::chunkdb::CheckSumMethod;

    fn checksum(data: &[u8]) -> CheckSum {
        CheckSum::from_data(data, CheckSumMethod::Blake3)
    }

    #[test]
    fn recent_chunks_share_loads_and_bound_retained_bytes() {
        let recent = RecentChunks::default();
        let key = checksum(b"first");
        let len = 5 << 20;
        let first = recent.entry(key, len);
        assert!(Arc::ptr_eq(&first, &recent.entry(key, len)));
        assert!(!Arc::ptr_eq(&first, &recent.entry(key, 1)));
        recent.entry(checksum(b"second"), len);
        assert!(!Arc::ptr_eq(&first, &recent.entry(key, len)));
    }
}
