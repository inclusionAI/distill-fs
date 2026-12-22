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
use nydus_api::{CacheConfigV2, ConfigV2, FileCacheConfig};
use nydus_rafs::metadata::{RafsInode, RafsSuper, RafsSuperFlags, RAFS_MAX_CHUNK_SIZE};
use nydus_storage::cache::BlobCache;
use nydus_storage::device::{BlobChunkInfo, BlobDevice, BlobFeatures, BlobInfo, BlobIoDesc};
use nydus_storage::factory::BLOB_FACTORY;
use nydus_storage::meta::toc::{TocEntryList, TocLocation, TOC_ENTRY_BLOB_DIGEST};
use nydus_utils::digest::DigestData;
use once_cell::sync::OnceCell;
use std::collections::HashMap;
use std::fs;
use std::io::{self, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;
use tracing::info;

pub(super) struct V6Reader {
    device: BlobDevice,
    ranges: super::readahead::ReadAhead<{ 16 << 20 }>,
    shared_blobs: HashMap<u32, SharedBlob>,
    // Fields drop in order. Release the device before collecting its filecache.
    _cache: CacheLifetime,
}

// Nydus 2.4 couples loading the digest table to filecache validation.
// Load the authenticated metadata on demand for dedup keys only.
struct SharedBlob {
    cache: Arc<dyn BlobCache>,
    digests: OnceCell<Vec<u8>>,
    dir: PathBuf,
}

impl SharedBlob {
    fn checksum(&self, desc: &BlobIoDesc) -> io::Result<CheckSum> {
        let digests = self
            .digests
            .get_or_try_init(|| self.load_digests(&desc.blob))?;
        let start = desc.chunkinfo.id() as usize * size_of::<DigestData>();
        let digest = digests
            .get(start..start + size_of::<DigestData>())
            .filter(|d| *d != [0; 32])
            .ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, "missing RAFS v6 chunk digest")
            })?;
        super::chunk_checksum(digest, &desc.blob)
    }

    fn load_digests(&self, blob: &BlobInfo) -> io::Result<Vec<u8>> {
        let reader = self.cache.reader();
        let size = u64::from(blob.blob_toc_size());
        let offset = blob
            .compressed_size()
            .checked_sub(size)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "invalid RAFS blob ToC size"))?;
        let location = TocLocation::with_digest(offset, size, (*blob.blob_toc_digest()).into());
        let base = self.dir.join(blob.blob_id());
        let toc =
            TocEntryList::read_from_cache_file(base.with_extension("toc"), reader, &location)?;
        let entry = toc
            .get_entry(TOC_ENTRY_BLOB_DIGEST)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing RAFS digest table"))?;
        let len = blob.chunk_count() as usize * size_of::<DigestData>();
        if entry.uncompressed_size() != len as u64
            || entry.compressed_size() > offset.saturating_sub(entry.compressed_offset())
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid RAFS digest table size",
            ));
        }
        let mut raw = vec![0; entry.compressed_size() as usize];
        let mut digests = vec![0; len];
        let path = base.with_extension("digests");
        // Authenticate cached metadata as well as freshly downloaded bytes.
        if fs::File::open(&path)
            .and_then(|mut f| f.read_exact(&mut raw))
            .is_ok()
            && entry
                .extract_from_buf(&raw, &mut digests.as_mut_slice())
                .is_ok()
        {
            return Ok(digests);
        }
        if reader
            .read_all(&mut raw, entry.compressed_offset())
            .map_err(|e| io::Error::other(e.to_string()))?
            != raw.len()
        {
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "short RAFS digest table",
            ));
        }
        entry.extract_from_buf(&raw, &mut digests.as_mut_slice())?;
        // Publish only complete tables. A cache write failure need not fail the read.
        if let Ok(mut file) = tempfile::NamedTempFile::new_in(&self.dir) {
            if file.write_all(&raw).is_ok() {
                let _ = file.persist(path);
            }
        }
        Ok(digests)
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
    pub(super) fn new(
        sb: &RafsSuper,
        mut config: ConfigV2,
        cache_dir: &str,
        dedup: bool,
    ) -> io::Result<Self> {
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
            // Native reads use Nydus validation. Shared reads authenticate
            // their own digest table and never write filecache payloads.
            cache_validate: !dedup || blobs.iter().any(|b| !trusted_chunk_digests(b)),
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
        let mut shared_blobs = HashMap::new();
        if dedup {
            for blob in blobs.iter().filter(|b| trusted_chunk_digests(b)) {
                shared_blobs.insert(
                    blob.blob_index(),
                    SharedBlob {
                        cache: BLOB_FACTORY.new_blob_cache(&config, blob)?,
                        digests: OnceCell::new(),
                        dir: dir.clone(),
                    },
                );
            }
        }
        if sb.meta.has_inlined_chunk_digest() {
            sb.superblock.set_blob_device(device.clone());
        }
        info!(
            rafs_version = 6,
            blobs = blobs.len(),
            shared_blobs = shared_blobs.len(),
            "Mounted native RAFS reader with blob-scoped filecache"
        );
        Ok(Self {
            device,
            ranges: Default::default(),
            _cache: lifetime,
            shared_blobs,
        })
    }

    pub(super) fn supports_chunk_db(&self) -> bool {
        !self.shared_blobs.is_empty()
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
            let count = if let Some(blob) = self.shared_blobs.get(&vec.blob_index()) {
                let mut bytes = 0;
                for i in 0..vec.len() {
                    let desc = vec.blob_io_desc(i).unwrap();
                    let n = self.read_chunk(image, blob, desc, writer)?;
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
        blob: &SharedBlob,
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
        let checksum = blob.checksum(desc)?;
        image.read_logical_chunk(
            checksum,
            whole as usize,
            start..end as usize,
            writer,
            || {
                Ok(self.ranges.contains(
                    desc.blob.blob_index(),
                    desc.chunkinfo.compressed_offset()..desc.chunkinfo.compressed_end(),
                ))
            },
            || self.load_chunk(blob, desc),
        )
    }

    // Use the Nydus range planner and codec without writing payloads to
    // BlobDevice's filecache. Batch members share one compressed range.
    fn load_chunk(&self, blob: &SharedBlob, desc: &BlobIoDesc) -> io::Result<Vec<u8>> {
        let meta = blob
            .cache
            .get_blob_meta_info()?
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing RAFS chunk metadata"))?;
        let chunk = &desc.chunkinfo;
        let start = chunk.compressed_offset();
        let id = chunk.id();
        let (size, decoded, compressed) = if chunk.is_batch() {
            let batch = meta.get_batch_context(meta.get_batch_index(id)?)?;
            let size = batch.compressed_size();
            let decoded = batch.uncompressed_batch_size();
            (size, decoded, size != decoded)
        } else {
            (
                chunk.compressed_size(),
                chunk.uncompressed_size(),
                chunk.is_compressed(),
            )
        };
        if size == 0 || u64::from(decoded) > RAFS_MAX_CHUNK_SIZE || (!compressed && size != decoded)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid RAFS chunk size",
            ));
        }
        let end = start + u64::from(size);
        let raw = self.ranges.read(
            desc.blob.blob_index(),
            start..end,
            || {
                let chunks =
                    meta.add_more_chunks(&[meta.get_chunk_info(id as usize)], 512 << 10)?;
                let last = chunks
                    .last()
                    .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "empty RAFS range"))?;
                let last =
                    last.compressed_offset() + u64::from(meta.get_compressed_size(last.id())?);
                Ok(start..end.max(last))
            },
            |offset, buf| {
                let n = blob
                    .cache
                    .reader()
                    .read_all(buf, offset)
                    .map_err(|e| io::Error::other(e.to_string()))?;
                if n != buf.len() {
                    return Err(io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "short RAFS v6 range",
                    ));
                }
                Ok(())
            },
        )?;
        let mut data = vec![0; decoded as usize];
        blob.cache
            .decompress_chunk_data(&raw, &mut data, compressed)?;
        if chunk.is_batch() {
            let off = meta.get_uncompressed_offset_in_batch_buf(id)? as usize;
            return data
                .get(off..off + chunk.uncompressed_size() as usize)
                .map(|v| v.to_vec())
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "invalid batch range"));
        }
        Ok(data)
    }
}
