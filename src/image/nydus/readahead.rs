// Copyright (c) 2026 Ant Group Corporation.
// SPDX-License-Identifier: Apache-2.0

use crate::backend::CHUNK_SIZE;
use once_cell::sync::OnceCell;
use std::collections::VecDeque;
use std::io;
use std::ops::Range;
use std::sync::{Arc, Mutex};

const BLOCK: u64 = CHUNK_SIZE as u64;
const MAX_BLOCKS: usize = 12;

#[derive(Default)]
pub(super) struct ReadAhead(Mutex<VecDeque<Arc<Block>>>);

struct Block {
    blob: u32,
    index: u64,
    data: OnceCell<Vec<u8>>,
}

impl ReadAhead {
    pub fn contains(&self, blob: u32, range: Range<u64>) -> bool {
        let queue = self.0.lock().unwrap();
        !range.is_empty()
            && (range.start / BLOCK..range.end.div_ceil(BLOCK)).all(|index| {
                queue
                    .iter()
                    .any(|b| b.blob == blob && b.index == index && b.data.get().is_some())
            })
    }

    pub fn invalidate(&self, blob: u32, range: Range<u64>) {
        let blocks = range.start / BLOCK..range.end.div_ceil(BLOCK);
        // A concurrent reader may already be retrying a failed GET.
        self.0
            .lock()
            .unwrap()
            .retain(|b| b.blob != blob || !blocks.contains(&b.index) || b.data.get().is_none());
    }

    // Publish the block before doing I/O so different chunks share the fill.
    fn block(&self, blob: u32, index: u64) -> Arc<Block> {
        let mut queue = self.0.lock().unwrap();
        let block = match queue
            .iter()
            .position(|b| b.blob == blob && b.index == index)
        {
            Some(i) => queue.remove(i).unwrap(),
            None => Arc::new(Block {
                blob,
                index,
                data: OnceCell::new(),
            }),
        };
        queue.push_front(block.clone());
        block
    }

    // Charge only completed blocks against the cache limit. A slow GET
    // must stay discoverable even as other downloads finish.
    fn finish(&self, block: &Arc<Block>) {
        let mut queue = self.0.lock().unwrap();
        let Some(i) = queue.iter().position(|b| Arc::ptr_eq(b, block)) else {
            return; // Invalidated while reading.
        };
        if block.data.get().is_none() {
            if Arc::strong_count(block) == 2 {
                // No other reader is waiting to retry this failed fill.
                queue.remove(i);
            }
            return;
        }
        queue.remove(i);
        queue.push_front(block.clone());
        let mut ready = 0;
        queue.retain(|b| {
            if b.data.get().is_none() {
                return true;
            }
            ready += 1;
            ready <= MAX_BLOCKS
        });
    }

    pub fn read(
        &self,
        blob: u32,
        size: u64,
        wanted: Range<u64>,
        mut fetch: impl FnMut(u64, &mut [u8]) -> io::Result<()>,
    ) -> io::Result<Vec<u8>> {
        if wanted.is_empty() || wanted.end > size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid RAFS range",
            ));
        }
        let mut out = Vec::with_capacity((wanted.end - wanted.start) as usize);
        for index in wanted.start / BLOCK..wanted.end.div_ceil(BLOCK) {
            let start = index * BLOCK;
            let block = self.block(blob, index);
            let data = if let Some(data) = block.data.get() {
                data
            } else {
                let result = block.data.get_or_try_init(|| {
                    let mut buf = vec![0; (size - start).min(BLOCK) as usize];
                    fetch(start, &mut buf)?;
                    Ok::<_, io::Error>(buf)
                });
                self.finish(&block);
                result?
            };
            let from = wanted.start.saturating_sub(start) as usize;
            let to = (wanted.end - start).min(BLOCK) as usize;
            out.extend_from_slice(&data[from..to]);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Barrier;

    #[test]
    fn aligned_blocks_span_boundaries_and_clip_only_at_eof() {
        let cache = ReadAhead::default();
        let size = 2 * BLOCK + 7;
        let mut reads = Vec::new();
        let mut fetch = |off: u64, buf: &mut [u8]| {
            reads.push((off, buf.len()));
            buf.fill((off / BLOCK) as u8);
            Ok(())
        };
        let range = BLOCK - 2..BLOCK + 2;
        cache
            .read(0, size, BLOCK + 13..BLOCK + 14, &mut fetch)
            .unwrap();
        assert!(!cache.contains(0, range.clone()));
        assert_eq!(
            cache.read(0, size, range.clone(), &mut fetch).unwrap(),
            [0, 0, 1, 1]
        );
        assert!(cache.contains(0, range.clone()));
        assert_eq!(
            cache.read(0, size, 2 * BLOCK - 1..size, fetch).unwrap(),
            [1, 2, 2, 2, 2, 2, 2, 2]
        );
        assert_eq!(
            reads,
            [(BLOCK, CHUNK_SIZE), (0, CHUNK_SIZE), (2 * BLOCK, 7)]
        );
        cache.read(1, 1, 0..1, |_, _| Ok(())).unwrap();
        cache.invalidate(0, range);
        assert!(!cache.contains(0, 0..1));
        assert!(!cache.contains(0, BLOCK..BLOCK + 1));
        assert!(cache.contains(0, 2 * BLOCK..size));
        assert!(cache.contains(1, 0..1));
    }

    #[test]
    fn concurrent_chunks_share_a_pending_block_despite_eviction() {
        let cache = ReadAhead::default();
        let barrier = Barrier::new(8);
        let calls = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for i in 0..8 {
                let read = &cache;
                let start = &barrier;
                let count = &calls;
                scope.spawn(move || {
                    start.wait();
                    let offset = i * (BLOCK / 8);
                    let data = read
                        .read(0, BLOCK, offset..offset + 1, |_, buf| {
                            count.fetch_add(1, Ordering::Relaxed);
                            // Force eviction while this GET is still pending.
                            for blob in 1..=MAX_BLOCKS as u32 + 1 {
                                read.read(blob, 1, 0..1, |_, _| Ok(()))?;
                            }
                            assert!(read.0.lock().unwrap().iter().any(|b| b.blob == 0));
                            buf.fill(42);
                            Ok(())
                        })
                        .unwrap();
                    assert_eq!(data, [42]);
                });
            }
        });
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(!cache.contains(1, 0..1));
        assert!(cache.0.lock().unwrap().len() <= MAX_BLOCKS);
    }

    #[test]
    fn invalid_range_never_fetches_and_failed_fill_can_retry() {
        let cache = ReadAhead::default();
        for range in [0..0, 3..5] {
            let err = cache.read(0, 4, range, |_, _| unreachable!()).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        }
        let failure = cache.read(0, 4, 0..4, |_, _| Err(io::ErrorKind::UnexpectedEof.into()));
        assert!(failure.is_err());
        assert!(!cache.contains(0, 0..4));
        let bytes = cache
            .read(0, 4, 0..4, |_, b| {
                b.fill(7);
                Ok(())
            })
            .unwrap();
        assert_eq!(bytes, [7; 4]);
    }
}
