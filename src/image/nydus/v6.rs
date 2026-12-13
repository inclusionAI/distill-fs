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

use super::NydusImage;
use crate::backend::chunkdb::CheckSum;
use fuse_backend_rs::api::filesystem::ZeroCopyWriter;
use fuse_backend_rs::file_buf::FileVolatileSlice;
use fuse_backend_rs::file_traits::FileReadWriteVolatile;
use nydus_api::{CacheConfigV2, ConfigV2, FileCacheConfig};
use nydus_rafs::metadata::{RafsInode, RafsSuper, RafsSuperFlags, RAFS_MAX_CHUNK_SIZE};
use nydus_storage::cache::BlobCache;
use nydus_storage::device::{
    BlobChunkInfo, BlobDevice, BlobFeatures, BlobInfo, BlobIoDesc, BlobIoVec,
};
use nydus_storage::factory::BLOB_FACTORY;
use once_cell::sync::OnceCell;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs;
use std::io::{self, ErrorKind, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tracing::{info, warn};

pub(super) struct V6Reader {
    device: BlobDevice,
    authenticated_blobs: HashMap<u32, Arc<dyn BlobCache>>,
    // Fields drop in order. Release the device before collecting its filecache.
    _cache: CacheLifetime,
    recent: RecentChunks,
    verified: VerifiedChunks,
}

// An LMDB read transaction identifies an immutable snapshot. A later
// commit may delete and replace any key, so never reuse verification
// across snapshots or keep a transaction open between requests.
#[derive(Default)]
struct VerifiedChunks(Mutex<Verified>);

#[derive(Default)]
struct Verified {
    snapshot: usize,
    chunks: BTreeSet<CheckSum>,
}

impl VerifiedChunks {
    fn check(&self, snapshot: usize, checksum: CheckSum, data: &[u8]) -> bool {
        {
            let state = self.0.lock().unwrap();
            if state.snapshot == snapshot && state.chunks.contains(&checksum) {
                return true;
            }
        }
        if CheckSum::from_data(data, checksum.method) != checksum {
            return false;
        }
        let mut state = self.0.lock().unwrap();
        if state.snapshot != snapshot || state.chunks.len() >= 4096 {
            state.chunks.clear();
            state.snapshot = snapshot;
        }
        state.chunks.insert(checksum);
        true
    }
}

// A single logical chunk often spans several concurrent FUSE requests.
// Keep a small window of backend reads while asynchronous backfill runs.
#[derive(Default)]
struct RecentChunks(Mutex<VecDeque<Arc<Chunk>>>);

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

struct CacheLifetime {
    _temporary: Option<TempDir>,
}

impl Drop for CacheLifetime {
    fn drop(&mut self) {
        // The factory holds references to inactive caches, including after a
        // partially failed BlobDevice::new. Collect only unreferenced entries.
        BLOB_FACTORY.gc(None);
    }
}

fn trusted_chunk_digests(blob: &BlobInfo) -> bool {
    blob.has_feature(BlobFeatures::INLINED_CHUNK_DIGEST)
        && blob.blob_toc_size() != 0
        && blob.blob_toc_digest() != &[0; 32]
}

impl V6Reader {
    pub(super) fn new(sb: &RafsSuper, mut config: ConfigV2, cache_dir: &str) -> io::Result<Self> {
        let blobs = sb.superblock.get_blob_infos();
        let unsupported =
            sb.meta.flags & (RafsSuperFlags::TARTFS_MODE | RafsSuperFlags::ENCRYPTION_ASE_128_XTS);
        if !unsupported.is_empty() {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                format!("unsupported RAFS v6 filesystem features {unsupported:?}"),
            ));
        }
        for blob in &blobs {
            let id = blob.blob_id();
            if id.len() != 64 || !id.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "native RAFS v6 filecache requires a hex blob digest",
                ));
            }
            let unsupported = blob.features()
                & (BlobFeatures::ENCRYPTED
                    | BlobFeatures::ZRAN
                    | BlobFeatures::TARFS
                    | BlobFeatures::SEPARATE
                    | BlobFeatures::EXTERNAL);
            if !unsupported.is_empty() {
                return Err(io::Error::new(
                    ErrorKind::Unsupported,
                    format!(
                        "RAFS v6 blob {} has unsupported features {unsupported:?}",
                        blob.blob_id()
                    ),
                ));
            }
        }
        let temporary = if cache_dir.is_empty() {
            Some(
                tempfile::Builder::new()
                    .prefix("distill-rafs-v6-")
                    .tempdir()?,
            )
        } else {
            None
        };
        let dir = match &temporary {
            Some(temp) => temp.path().to_owned(),
            None => Path::new(cache_dir).join("rafs-v6"),
        };
        fs::create_dir_all(&dir)?;
        let lifetime = CacheLifetime {
            _temporary: temporary,
        };
        config.cache = Some(CacheConfigV2 {
            cache_type: "filecache".to_owned(),
            // Nydus 2.4 loads the authenticated digest table only when
            // validation is enabled. Other images use its filecache defaults.
            cache_validate: blobs.iter().any(|b| trusted_chunk_digests(b)),
            file_cache: Some(FileCacheConfig {
                work_dir: dir
                    .to_str()
                    .ok_or_else(|| {
                        io::Error::new(ErrorKind::InvalidInput, "RAFS filecache path must be UTF-8")
                    })?
                    .to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        });
        let config = Arc::new(config);
        let device = BlobDevice::new(&config, &blobs)?;
        // Reuse the device's cache entries for direct reads on shared misses.
        let mut authenticated_blobs = HashMap::new();
        for blob in blobs.iter().filter(|b| trusted_chunk_digests(b)) {
            let cache = BLOB_FACTORY.new_blob_cache(&config, blob)?;
            authenticated_blobs.insert(blob.blob_index(), cache);
        }
        if sb.meta.has_inlined_chunk_digest() {
            sb.superblock.set_blob_device(device.clone());
        }
        info!(
            rafs_version = 6,
            blobs = blobs.len(),
            blobs_with_authenticated_chunk_digests = authenticated_blobs.len(),
            "Mounted native RAFS reader with blob-scoped filecache"
        );
        Ok(Self {
            device,
            _cache: lifetime,
            authenticated_blobs,
            recent: RecentChunks::default(),
            verified: VerifiedChunks::default(),
        })
    }

    pub(super) fn supports_chunk_db(&self) -> bool {
        !self.authenticated_blobs.is_empty()
    }

    pub(super) fn read(
        &self,
        image: &NydusImage,
        inode: &dyn RafsInode,
        writer: &mut dyn ZeroCopyWriter,
        offset: u64,
        len: usize,
    ) -> io::Result<usize> {
        let len = len.min(writer.available_bytes());
        if len == 0 {
            return Ok(0);
        }
        let mut total = 0;
        for mut vec in inode.alloc_bio_vecs(&self.device, offset, len, true)? {
            let expected = vec.size() as usize;
            let count = if let Some(cache) = self.authenticated_blobs.get(&vec.blob_index()) {
                let mut bytes = 0;
                for i in 0..vec.len() {
                    let desc = vec.blob_io_desc(i).unwrap();
                    let n = self.read_chunk(image, cache.as_ref(), desc, writer)?;
                    bytes += n;
                    if n < desc.size as usize {
                        break;
                    }
                }
                bytes
            } else {
                self.device.read_to(writer, &mut vec)?
            };
            total += count;
            if count < expected {
                break;
            }
        }
        Ok(total)
    }

    fn read_chunk(
        &self,
        image: &NydusImage,
        cache: &dyn BlobCache,
        desc: &BlobIoDesc,
        writer: &mut dyn ZeroCopyWriter,
    ) -> io::Result<usize> {
        let whole = desc.chunkinfo.uncompressed_size();
        let start = desc.offset as usize;
        let end = u64::from(desc.offset) + u64::from(desc.size);
        if whole == 0 || u64::from(whole) > RAFS_MAX_CHUNK_SIZE || end > u64::from(whole) {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid RAFS v6 logical chunk range",
            ));
        }
        let end = end as usize;
        let checksum = super::chunk_checksum(&desc.chunkinfo, &desc.blob)?;
        if checksum.raw == [0; 32] {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "RAFS v6 blob advertised a missing chunk digest",
            ));
        }
        let chunk = self.recent.entry(checksum, whole as usize);
        if let Some(data) = chunk.data.get() {
            return writer.write(&data[start..end]);
        }
        if let Some(db) = &image.chunk_db {
            match db.with_chunk_snapshot(&checksum, |snapshot, data| {
                if data.len() != whole as usize || !self.verified.check(snapshot, checksum, data) {
                    return Ok(None);
                }
                Ok(Some(writer.write(&data[start..end])))
            }) {
                Ok(Some(Some(written))) => return written,
                Ok(_) => {}
                Err(e) => warn!(err = debug(e), "Failed to read shared RAFS chunk"),
            }
        }
        // Never hold the cache lock during I/O. Concurrent readers of this
        // chunk share one load, and a failed load remains retryable.
        let data = chunk
            .data
            .get_or_try_init(|| self.load_chunk(image, cache, desc, checksum, whole))?;
        writer.write(&data[start..end])
    }

    fn load_chunk(
        &self,
        image: &NydusImage,
        cache: &dyn BlobCache,
        desc: &BlobIoDesc,
        checksum: CheckSum,
        whole: u32,
    ) -> io::Result<Arc<Vec<u8>>> {
        let mut data = vec![0; whole as usize];
        // Bypass the blob filecache only if we have room for backfill.
        // Under pressure, let Nydus cache the read and try the queue again
        // after I/O. Keep existing filecache hits and batches on the device.
        let reserved = match &image.store_budget {
            Some(budget)
                if !cache.is_batch() && !cache.get_chunk_map().is_ready(&desc.chunkinfo)? =>
            {
                budget.try_reserve(data.capacity())
            }
            _ => None,
        };
        if reserved.is_some() {
            cache.read_chunk_from_backend(&desc.chunkinfo, &mut data)?;
        } else {
            let mut full = desc.clone();
            full.offset = 0;
            full.size = whole;
            let mut io = BlobIoVec::new(desc.blob.clone());
            io.push(full);
            if self.device.read_to(&mut ChunkBuffer(&mut data), &mut io)? != data.len() {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "short RAFS v6 chunk",
                ));
            }
        }
        // Nydus validates ordinary chunks on both read paths.
        // Batch decoding can skip that check, and CRC can replace the digest.
        let verify = !cache.need_validation()
            || desc.chunkinfo.is_batch()
            || desc.chunkinfo.has_crc32()
            || desc.blob.is_legacy_stargz();
        if verify && CheckSum::from_data(&data, checksum.method) != checksum {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "RAFS v6 logical chunk digest mismatch",
            ));
        }
        let data = Arc::new(data);
        image.store_chunk_bg(checksum, data.clone(), reserved);
        Ok(data)
    }
}

// BlobDevice supplies a FileReadWriteVolatile to the FUSE writer. Capture
// one logical chunk only when verifying and backfilling shared plaintext.
struct ChunkBuffer<'a>(&'a mut [u8]);

impl Write for ChunkBuffer<'_> {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        self.0.write(input)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl ZeroCopyWriter for ChunkBuffer<'_> {
    fn available_bytes(&self) -> usize {
        self.0.len()
    }

    fn write_from(
        &mut self,
        source: &mut dyn FileReadWriteVolatile,
        count: usize,
        offset: u64,
    ) -> io::Result<usize> {
        let len = count.min(self.0.len());
        // SAFETY: this exclusive slice remains live for the synchronous read.
        let slice = unsafe { FileVolatileSlice::from_raw_ptr(self.0.as_mut_ptr(), len) };
        let n = source.read_at_volatile(slice, offset)?;
        if n > len {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "blob read exceeded its buffer",
            ));
        }
        self.0 = &mut std::mem::take(&mut self.0)[n..];
        Ok(n)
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
    fn recheck_replaced_chunks_after_a_commit() {
        let verified = VerifiedChunks::default();
        let key = checksum(b"good");
        assert!(verified.check(1, key, b"good"));
        assert!(!verified.check(2, key, b"evil"));
        assert!(verified.check(2, key, b"good"));
        assert!(!verified.check(3, key, b"evil"));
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
