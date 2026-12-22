// Copyright (c) 2026 Ant Group Corporation.
// SPDX-License-Identifier: Apache-2.0

use once_cell::sync::OnceCell;
use std::collections::VecDeque;
use std::io;
use std::ops::Range;
use std::sync::{Arc, Mutex};

// Keep the read-ahead portion of merged GETs in memory only. A mount
// shares the retained byte budget across all blobs. Readers can finish
// using an evicted window while a new one is being filled.
#[derive(Default)]
pub(super) struct ReadAhead<const LIMIT: u64>(Mutex<VecDeque<Arc<Window>>>);

struct Window {
    blob: u32,
    range: Range<u64>,
    data: OnceCell<Vec<u8>>,
}

impl Window {
    fn covers(&self, blob: u32, r: &Range<u64>) -> bool {
        self.blob == blob && self.range.start <= r.start && r.end <= self.range.end
    }
}

impl<const LIMIT: u64> ReadAhead<LIMIT> {
    pub fn contains(&self, blob: u32, r: Range<u64>) -> bool {
        self.0
            .lock()
            .unwrap()
            .iter()
            .any(|w| w.covers(blob, &r) && w.data.get().is_some())
    }

    pub fn invalidate(&self, blob: u32, r: Range<u64>) {
        // A v5 chunk can straddle two windows. A v6 batch can share one.
        self.0
            .lock()
            .unwrap()
            .retain(|w| w.blob != blob || w.range.end <= r.start || w.range.start >= r.end);
    }

    pub fn read(
        &self,
        blob: u32,
        wanted: Range<u64>,
        plan: impl FnOnce() -> io::Result<Range<u64>>,
        fetch: impl FnOnce(u64, &mut [u8]) -> io::Result<()>,
    ) -> io::Result<Vec<u8>> {
        let mut queue = self.0.lock().unwrap();
        let window = if let Some(i) = queue.iter().position(|w| w.covers(blob, &wanted)) {
            queue.remove(i).unwrap()
        } else {
            // Planning uses only local chunk metadata. Stop at a previously
            // requested range so out-of-order reads do not fetch it twice.
            let mut range = plan()?;
            for w in queue
                .iter()
                .filter(|w| w.blob == blob && w.range.start >= wanted.end)
            {
                range.end = range.end.min(w.range.start);
            }
            if range.start > wanted.start || range.end < wanted.end {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid blob range",
                ));
            }
            Arc::new(Window {
                blob,
                range,
                data: OnceCell::new(),
            })
        };
        queue.push_front(window.clone());
        let mut bytes = 0;
        let count = queue
            .iter()
            .take(64)
            .take_while(|w| {
                bytes += w.range.end - w.range.start;
                bytes <= LIMIT
            })
            .count();
        queue.truncate(count);
        drop(queue);

        let start = window.range.start;
        let data = window.data.get_or_try_init(|| {
            let mut buf = vec![0; (window.range.end - start) as usize];
            fetch(start, &mut buf)?;
            Ok::<_, io::Error>(buf)
        })?;
        Ok(data[(wanted.start - start) as usize..(wanted.end - start) as usize].to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuse_trim_and_evict_across_blobs() {
        let ranges = ReadAhead::<8>::default();
        let fetch = |off: u64, buf: &mut [u8]| {
            assert_eq!(buf.len(), 4);
            buf.fill(off as u8);
            Ok(())
        };
        ranges.read(0, 4..6, || Ok(4..8), fetch).unwrap();
        ranges.read(0, 0..1, || Ok(0..8), fetch).unwrap();
        let hit = ranges
            .read(0, 6..8, || unreachable!(), |_, _| unreachable!())
            .unwrap();
        assert_eq!(hit, [4, 4]);
        ranges.read(1, 4..5, || Ok(4..8), fetch).unwrap();
        assert!(!ranges.contains(0, 0..1));
        assert!(ranges.contains(0, 4..8));
        assert!(ranges.contains(1, 4..8));
    }

    #[test]
    fn invalidate_only_overlapping_windows_of_the_same_blob() {
        let ranges = ReadAhead::<16>::default();
        for (blob, start) in [(0, 0), (0, 4), (0, 8), (1, 4)] {
            ranges
                .read(
                    blob,
                    start..start + 1,
                    || Ok(start..start + 4),
                    |_, _| Ok(()),
                )
                .unwrap();
        }
        ranges.invalidate(0, 3..8);
        assert!(!ranges.contains(0, 0..1));
        assert!(!ranges.contains(0, 4..5));
        assert!(ranges.contains(0, 8..9));
        assert!(ranges.contains(1, 4..5));
    }

    #[test]
    fn failed_fill_can_be_retried() {
        let ranges = ReadAhead::<8>::default();
        let failure = ranges.read(
            0,
            0..4,
            || Ok(0..4),
            |_, _| Err(io::ErrorKind::UnexpectedEof.into()),
        );
        assert!(failure.is_err());
        assert!(!ranges.contains(0, 0..4));
        let bytes = ranges
            .read(
                0,
                0..4,
                || Ok(0..4),
                |_, b| {
                    b.fill(7);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(bytes, [7; 4]);
    }
}
