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
use crate::backend::chunkdb::{CheckSum, ChunkDB};
use fuse_backend_rs::api::filesystem::ZeroCopyWriter;
use fuse_backend_rs::file_buf::FileVolatileSlice;
use fuse_backend_rs::file_traits::FileReadWriteVolatile;
use nydus_api::{CacheConfigV2, ConfigV2, FileCacheConfig};
use nydus_rafs::metadata::{RafsInode, RafsSuper, RafsSuperFlags, RAFS_MAX_CHUNK_SIZE};
use nydus_storage::device::{
    BlobChunkInfo, BlobDevice, BlobFeatures, BlobInfo, BlobIoDesc, BlobIoVec,
};
use nydus_storage::factory::BLOB_FACTORY;
use std::collections::HashSet;
use std::fs;
use std::io::{self, ErrorKind, Write};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use tracing::{debug, info, warn};

pub(super) struct V6Reader {
    device: BlobDevice,
    // Fields drop in order. Release the device before collecting its filecache.
    _cache: CacheLifetime,
    authenticated_blobs: HashSet<u32>,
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
            cache_validate: true,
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
        let device = BlobDevice::new(&Arc::new(config), &blobs)?;
        if sb.meta.has_inlined_chunk_digest() {
            sb.superblock.set_blob_device(device.clone());
        }
        let authenticated_blobs: HashSet<_> = blobs
            .iter()
            .filter(|blob| trusted_chunk_digests(blob))
            .map(|blob| blob.blob_index())
            .collect();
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
            let count = match &image.chunk_db {
                Some(db) if self.authenticated_blobs.contains(&vec.blob_index()) => {
                    let mut bytes = 0;
                    for i in 0..vec.len() {
                        let desc = vec.blob_io_desc(i).unwrap();
                        let n = self.read_shared(image, db, desc, writer)?;
                        bytes += n;
                        if n < desc.size as usize {
                            break;
                        }
                    }
                    bytes
                }
                _ => self.device.read_to(writer, &mut vec)?,
            };
            total += count;
            if count < expected {
                break;
            }
        }
        Ok(total)
    }

    fn read_shared(
        &self,
        image: &NydusImage,
        db: &ChunkDB,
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
        // A database may also contain entries produced by older writers. Check
        // the complete logical chunk before returning any range from shared data.
        let valid = |data: &[u8]| {
            data.len() == whole as usize && CheckSum::from_data(data, checksum.method) == checksum
        };
        match db.with_chunk(&checksum, |data| {
            Ok(valid(data).then(|| writer.write(&data[start..end])))
        }) {
            Ok(Some(Some(written))) => {
                debug!(
                    blob_index = desc.blob.blob_index(),
                    bytes = desc.size,
                    "Verified RAFS v6 ChunkDB hit"
                );
                return written;
            }
            Ok(Some(None)) => debug!(
                blob_index = desc.blob.blob_index(),
                "Invalid shared chunk, retrying from blob"
            ),
            Err(e) => warn!(err = debug(e), "Failed to read shared RAFS chunk"),
            Ok(None) => {}
        }

        let mut full = desc.clone();
        full.offset = 0;
        full.size = whole;
        let mut io = BlobIoVec::new(desc.blob.clone());
        io.push(full);
        let mut data = vec![0; whole as usize];
        let n = self.device.read_to(&mut ChunkBuffer(&mut data), &mut io)?;
        if n != data.len() || !valid(&data) {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "RAFS v6 logical chunk digest or size mismatch",
            ));
        }
        let n = writer.write(&data[start..end])?;
        image.store_chunk_bg(checksum, Arc::new(data));
        Ok(n)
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
