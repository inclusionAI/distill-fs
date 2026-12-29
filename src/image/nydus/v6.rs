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

use super::{NydusImage, V5Reader};
use crate::backend::chunkdb::CheckSum;
use crate::backend::general::{BackendReader, GeneralBackend};
use fuse_backend_rs::api::filesystem::ZeroCopyWriter;
use nydus_api::{CacheConfigV2, ConfigV2, FileCacheConfig};
use nydus_rafs::metadata::layout::v6::{
    RafsV6InodeChunkAddr, RafsV6InodeCompact, RafsV6InodeExtended, RafsV6XattrEntry,
    RafsV6XattrIbodyHeader, EROFS_BLOCK_SIZE_4096, EROFS_INODE_CHUNK_BASED, EROFS_INODE_SLOT_SIZE,
    EROFS_I_VERSION_BIT, EROFS_I_VERSION_BITS,
};
use nydus_rafs::metadata::{RafsInode, RafsSuper, RafsSuperFlags, RAFS_MAX_CHUNK_SIZE};
use nydus_storage::backend::BlobReader;
use nydus_storage::cache::BlobCache;
use nydus_storage::device::{BlobChunkInfo, BlobDevice, BlobFeatures, BlobInfo, BlobIoDesc};
use nydus_storage::factory::BLOB_FACTORY;
use nydus_storage::meta::toc::{TocEntryList, TocLocation, TOC_ENTRY_BLOB_DIGEST};
use nydus_storage::meta::BlobCompressionContextInfo;
use nydus_storage::utils::check_crc;
use nydus_utils::compress;
use nydus_utils::digest::DigestData;
use once_cell::sync::OnceCell;
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;
use tracing::info;

pub(super) enum V6Reader {
    Native(NativeV6Reader),
    General(Box<GeneralV6Reader>),
}

impl V6Reader {
    pub(super) fn new(
        sb: &RafsSuper,
        config: ConfigV2,
        cache_dir: &str,
        dedup: bool,
    ) -> io::Result<Self> {
        Ok(Self::Native(NativeV6Reader::new(
            sb, config, cache_dir, dedup,
        )?))
    }

    pub(super) fn new_general(
        sb: &RafsSuper,
        bootstrap: &Path,
        backend: GeneralBackend,
        cache_dir: &str,
        dedup: bool,
    ) -> io::Result<Self> {
        Ok(Self::General(Box::new(GeneralV6Reader::new(
            sb, bootstrap, backend, cache_dir, dedup,
        )?)))
    }

    pub(super) fn supports_chunk_db(&self) -> bool {
        match self {
            Self::Native(reader) => reader.supports_chunk_db(),
            Self::General(reader) => reader.supports_chunk_db(),
        }
    }

    pub(super) fn read(
        &self,
        image: &NydusImage,
        inode: &dyn RafsInode,
        writer: &mut dyn ZeroCopyWriter,
        offset: u64,
        len: usize,
    ) -> io::Result<usize> {
        match self {
            Self::Native(reader) => reader.read(image, inode, writer, offset, len),
            Self::General(reader) => reader.read(image, inode, writer, offset, len),
        }
    }
}

pub(super) struct NativeV6Reader {
    device: BlobDevice,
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
            .get_or_try_init(|| load_blob_digests(&self.dir, &desc.blob, self.cache.reader()))?;
        checksum_from_table(digests, desc.chunkinfo.id(), &desc.blob)
    }
}

fn load_blob_digests(dir: &Path, blob: &BlobInfo, reader: &dyn BlobReader) -> io::Result<Vec<u8>> {
    let size = u64::from(blob.blob_toc_size());
    let offset = blob
        .compressed_size()
        .checked_sub(size)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "invalid RAFS blob ToC size"))?;
    let location = TocLocation::with_digest(offset, size, (*blob.blob_toc_digest()).into());
    let base = dir.join(blob.blob_id());
    let toc = TocEntryList::read_from_cache_file(base.with_extension("toc"), reader, &location)?;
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
    if let Ok(mut file) = tempfile::NamedTempFile::new_in(dir) {
        if file.write_all(&raw).is_ok() {
            let _ = file.persist(path);
        }
    }
    Ok(digests)
}

fn checksum_from_table(digests: &[u8], chunk_id: u32, blob: &BlobInfo) -> io::Result<CheckSum> {
    let start = chunk_id as usize * size_of::<DigestData>();
    let digest = digests
        .get(start..start + size_of::<DigestData>())
        .filter(|d| *d != [0; 32])
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing RAFS v6 chunk digest"))?;
    super::chunk_checksum(digest, blob)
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

fn validate_v6_super(sb: &RafsSuper) -> io::Result<Vec<Arc<BlobInfo>>> {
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
    Ok(blobs)
}

fn prepare_v6_cache_dir(cache_dir: &str) -> io::Result<(PathBuf, Option<TempDir>)> {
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
    Ok((dir, temporary))
}

impl NativeV6Reader {
    fn new(sb: &RafsSuper, mut config: ConfigV2, cache_dir: &str, dedup: bool) -> io::Result<Self> {
        let blobs = validate_v6_super(sb)?;
        let (dir, temporary) = prepare_v6_cache_dir(cache_dir)?;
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
            _cache: lifetime,
            shared_blobs,
        })
    }

    fn supports_chunk_db(&self) -> bool {
        !self.shared_blobs.is_empty()
    }

    fn read(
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
        let chunk = &desc.chunkinfo;
        // Every member depends on the entire compressed batch, including
        // members with zero compressed size and batches crossing a block.
        let (size, decoded, compressed, offset) = if chunk.is_batch() {
            let meta = blob.cache.get_blob_meta_info()?.ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, "missing RAFS chunk metadata")
            })?;
            let id = chunk.id();
            let batch = meta.get_batch_context(meta.get_batch_index(id)?)?;
            let size = batch.compressed_size();
            let decoded = batch.uncompressed_batch_size();
            let offset = meta.get_uncompressed_offset_in_batch_buf(id)? as usize;
            (size, decoded, size != decoded, offset)
        } else {
            (chunk.compressed_size(), whole, chunk.is_compressed(), 0)
        };
        if size == 0
            || u64::from(decoded) > RAFS_MAX_CHUNK_SIZE
            || (chunk.is_batch() && size > decoded)
            || (!compressed && size != decoded)
            || offset as u64 + u64::from(whole) > u64::from(decoded)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid RAFS chunk size",
            ));
        }
        let pos = chunk.compressed_offset();
        // Only the aligned GET may extend into the trailing metadata and ToC.
        let payload_end = pos
            .checked_add(u64::from(size))
            .filter(|&end| end <= desc.blob.compressed_data_size())
            .ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, "invalid RAFS v6 payload range")
            })?;
        let physical = pos..payload_end;
        let checksum = blob.checksum(desc)?;
        image.read_logical_chunk(
            checksum,
            chunk,
            start..end as usize,
            writer,
            physical.clone(),
            || {
                let raw = image.ranges.read(
                    desc.blob.blob_index(),
                    desc.blob.compressed_size(),
                    physical,
                    |offset, buf| {
                        let n = blob
                            .cache
                            .reader()
                            .read_all(buf, offset)
                            .map_err(|e| io::Error::other(e.to_string()))?;
                        if n != buf.len() {
                            return Err(io::ErrorKind::UnexpectedEof.into());
                        }
                        Ok(())
                    },
                )?;
                let mut data = vec![0; decoded as usize];
                blob.cache
                    .decompress_chunk_data(&raw, &mut data, compressed)?;
                if chunk.is_batch() {
                    return Ok(data[offset..offset + whole as usize].to_vec());
                }
                Ok(data)
            },
        )
    }
}

struct V6Bootstrap {
    file: File,
    len: u64,
    meta_offset: u64,
    chunk_size: u32,
}

impl V6Bootstrap {
    fn open(path: &Path, sb: &RafsSuper) -> io::Result<Self> {
        if sb.meta.chunk_size == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid zero RAFS v6 chunk size",
            ));
        }
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        let meta_offset = u64::from(sb.meta.meta_blkaddr)
            .checked_mul(EROFS_BLOCK_SIZE_4096)
            .ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, "RAFS v6 meta offset overflow")
            })?;
        Ok(Self {
            file,
            len,
            meta_offset,
            chunk_size: sb.meta.chunk_size,
        })
    }

    fn chunk_addresses(
        &self,
        inode: &dyn RafsInode,
        head_chunk: u64,
        count: usize,
    ) -> io::Result<Vec<(u32, u32)>> {
        let total_chunks = inode.size().div_ceil(u64::from(self.chunk_size));
        if total_chunks > u64::from(u32::MAX)
            || head_chunk
                .checked_add(count as u64)
                .is_none_or(|end| end > total_chunks)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "RAFS v6 chunk index out of range",
            ));
        }

        let nid = inode.ino();
        let inode_offset = nid
            .checked_mul(EROFS_INODE_SLOT_SIZE as u64)
            .and_then(|off| self.meta_offset.checked_add(off))
            .ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, "RAFS v6 inode offset overflow")
            })?;
        let compact_size = size_of::<RafsV6InodeCompact>();
        if inode_offset
            .checked_add(compact_size as u64)
            .is_none_or(|end| end > self.len)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "RAFS v6 inode header out of bounds",
            ));
        }

        let mut hdr = [0u8; size_of::<RafsV6InodeCompact>()];
        self.file.read_exact_at(&mut hdr, inode_offset)?;
        let format = u16::from_le_bytes([hdr[0], hdr[1]]);
        let xattr_icount = u16::from_le_bytes([hdr[2], hdr[3]]);

        if (format >> EROFS_I_VERSION_BITS) != EROFS_INODE_CHUNK_BASED {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("unsupported RAFS v6 inode layout 0x{format:x}"),
            ));
        }

        let inode_size = if (format & (1 << EROFS_I_VERSION_BIT)) != 0 {
            size_of::<RafsV6InodeExtended>()
        } else {
            compact_size
        };
        let xattr_size = if xattr_icount > 0 {
            (usize::from(xattr_icount) - 1) * size_of::<RafsV6XattrEntry>()
                + size_of::<RafsV6XattrIbodyHeader>()
        } else {
            0
        };
        let addr_size = size_of::<RafsV6InodeChunkAddr>();
        let inode_xattr_size = (inode_size + xattr_size).div_ceil(addr_size) * addr_size;

        let table_offset = inode_offset
            .checked_add(inode_xattr_size as u64)
            .and_then(|off| off.checked_add(head_chunk.checked_mul(addr_size as u64)?))
            .ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    "RAFS v6 chunk table offset overflow",
                )
            })?;
        let bytes_len = count.checked_mul(addr_size).ok_or_else(|| {
            io::Error::new(ErrorKind::InvalidData, "RAFS v6 chunk table size overflow")
        })?;
        if table_offset
            .checked_add(bytes_len as u64)
            .is_none_or(|end| end > self.len)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "RAFS v6 chunk address table out of bounds",
            ));
        }

        let mut raw = vec![0u8; bytes_len];
        self.file.read_exact_at(&mut raw, table_offset)?;
        let mut out = Vec::with_capacity(count);
        for entry in raw.chunks_exact(addr_size) {
            let lo = u16::from_le_bytes([entry[0], entry[1]]);
            let hi = u16::from_le_bytes([entry[2], entry[3]]);
            let raw_blob = u32::from(hi & 0x00ff);
            if raw_blob == 0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "invalid zero blob index in RAFS v6 chunk address",
                ));
            }
            let blob_index = raw_blob - 1;
            let ci_index = ((u32::from(hi) >> 8) << 16) | u32::from(lo);
            out.push((blob_index, ci_index));
        }
        Ok(out)
    }
}

struct GeneralV6Blob {
    info: Arc<BlobInfo>,
    dir: PathBuf,
    reader: OnceCell<Arc<BackendReader>>,
    meta: OnceCell<BlobCompressionContextInfo>,
    digests: OnceCell<Vec<u8>>,
    trusted_digests: bool,
}

impl GeneralV6Blob {
    fn reader(&self, backend: &GeneralBackend) -> io::Result<&Arc<BackendReader>> {
        self.reader.get_or_try_init(|| {
            backend
                .get_reader_with_size(&self.info.blob_id(), self.info.compressed_size())
                .map(Arc::new)
        })
    }

    fn meta_info(&self, backend: &GeneralBackend) -> io::Result<&BlobCompressionContextInfo> {
        self.meta.get_or_try_init(|| {
            let blob_reader = Arc::clone(self.reader(backend)?).into_blob_reader();
            let base = self.dir.join(self.info.blob_id());
            let base_str = base.to_str().ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidInput, "RAFS metadata path must be UTF-8")
            })?;
            BlobCompressionContextInfo::new(base_str, &self.info, Some(&blob_reader), false)
        })
    }

    fn checksum(&self, backend: &GeneralBackend, chunk_id: u32) -> io::Result<CheckSum> {
        let digests = self.digests.get_or_try_init(|| {
            let blob_reader = Arc::clone(self.reader(backend)?).into_blob_reader();
            load_blob_digests(&self.dir, &self.info, blob_reader.as_ref())
        })?;
        checksum_from_table(digests, chunk_id, &self.info)
    }
}

pub(super) struct GeneralV6Reader {
    bootstrap: V6Bootstrap,
    backend: GeneralBackend,
    blobs: HashMap<u32, GeneralV6Blob>,
    dedup: bool,
    _temporary: Option<TempDir>,
}

impl GeneralV6Reader {
    fn new(
        sb: &RafsSuper,
        bootstrap_path: &Path,
        backend: GeneralBackend,
        cache_dir: &str,
        dedup: bool,
    ) -> io::Result<Self> {
        let blob_infos = validate_v6_super(sb)?;
        for blob in &blob_infos {
            if blob.compressed_size() == 0 || !blob.meta_ci_is_valid() {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!(
                        "RAFS v6 blob {} lacks valid compression metadata",
                        blob.blob_id()
                    ),
                ));
            }
        }
        let bootstrap = V6Bootstrap::open(bootstrap_path, sb)?;
        let (dir, temporary) = prepare_v6_cache_dir(cache_dir)?;
        let mut blobs = HashMap::with_capacity(blob_infos.len());
        let mut shared_blobs = 0usize;
        for info in blob_infos {
            let trusted_digests = trusted_chunk_digests(&info);
            if dedup && trusted_digests {
                shared_blobs += 1;
            }
            blobs.insert(
                info.blob_index(),
                GeneralV6Blob {
                    info,
                    dir: dir.clone(),
                    reader: OnceCell::new(),
                    meta: OnceCell::new(),
                    digests: OnceCell::new(),
                    trusted_digests,
                },
            );
        }
        info!(
            rafs_version = 6,
            blobs = blobs.len(),
            shared_blobs,
            backend = ?backend,
            "Mounted RAFS v6 reader backed by GeneralBackend"
        );
        Ok(Self {
            bootstrap,
            backend,
            blobs,
            dedup,
            _temporary: temporary,
        })
    }

    fn supports_chunk_db(&self) -> bool {
        self.dedup && self.blobs.values().any(|blob| blob.trusted_digests)
    }

    fn read(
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
        let chunk_size = u64::from(self.bootstrap.chunk_size);
        let head_chunk = offset / chunk_size;
        let tail_chunk = (offset + len as u64 - 1) / chunk_size;
        let count = (tail_chunk - head_chunk + 1) as usize;
        let addrs = self.bootstrap.chunk_addresses(inode, head_chunk, count)?;

        let mut total = 0;
        let mut remaining = len;
        for (i, (blob_index, ci_index)) in addrs.into_iter().enumerate() {
            let start = if i == 0 {
                (offset % chunk_size) as usize
            } else {
                0
            };
            let wanted = remaining.min(chunk_size as usize - start);
            let blob = self.blobs.get(&blob_index).ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("RAFS v6 blob index {blob_index} not found"),
                )
            })?;
            let n = self.read_chunk(image, blob, ci_index, start, wanted, writer)?;
            total += n;
            remaining -= n;
            if n < wanted || remaining == 0 {
                break;
            }
        }
        Ok(total)
    }

    fn read_chunk(
        &self,
        image: &NydusImage,
        blob: &GeneralV6Blob,
        ci_index: u32,
        start: usize,
        wanted: usize,
        writer: &mut dyn ZeroCopyWriter,
    ) -> io::Result<usize> {
        let meta = blob.meta_info(&self.backend)?;
        if (ci_index as usize) >= meta.get_chunk_count() {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "RAFS v6 chunk index {ci_index} exceeds blob chunk count {}",
                    meta.get_chunk_count()
                ),
            ));
        }
        let chunk = meta.get_chunk_info(ci_index as usize);
        let whole = chunk.uncompressed_size();
        let end = start.checked_add(wanted).ok_or_else(|| {
            io::Error::new(
                ErrorKind::InvalidData,
                "RAFS v6 logical chunk range overflow",
            )
        })?;
        if whole == 0 || u64::from(whole) > RAFS_MAX_CHUNK_SIZE || (end as u64) > u64::from(whole) {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid RAFS v6 logical chunk range",
            ));
        }

        // Every member depends on the entire compressed batch, including
        // members with zero compressed size and batches crossing a block.
        let (size, decoded, compressed, batch_offset) = if chunk.is_batch() {
            let batch = meta.get_batch_context(meta.get_batch_index(ci_index)?)?;
            let size = batch.compressed_size();
            let decoded = batch.uncompressed_batch_size();
            let batch_offset = meta.get_uncompressed_offset_in_batch_buf(ci_index)? as usize;
            (size, decoded, size != decoded, batch_offset)
        } else {
            (chunk.compressed_size(), whole, chunk.is_compressed(), 0)
        };
        if size == 0
            || u64::from(decoded) > RAFS_MAX_CHUNK_SIZE
            || (chunk.is_batch() && size > decoded)
            || (!compressed && size != decoded)
            || batch_offset as u64 + u64::from(whole) > u64::from(decoded)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid RAFS chunk size",
            ));
        }

        let pos = chunk.compressed_offset();
        // Only the aligned GET may extend into the trailing metadata and ToC.
        let payload_end = pos
            .checked_add(u64::from(size))
            .filter(|&end| end <= blob.info.compressed_data_size())
            .ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, "invalid RAFS v6 payload range")
            })?;
        let physical = pos..payload_end;

        let load_chunk = || -> io::Result<Vec<u8>> {
            let reader = blob.reader(&self.backend)?;
            let raw = image.ranges.read(
                blob.info.blob_index(),
                blob.info.compressed_size(),
                physical.clone(),
                |off, buf| V5Reader::read_blob_range(reader.as_ref(), off, buf),
            )?;
            let mut data = vec![0; decoded as usize];
            if compressed {
                let sz =
                    compress::decompress(&raw, &mut data, blob.info.compressor()).map_err(|e| {
                        io::Error::new(ErrorKind::InvalidData, format!("decompress failed: {e}"))
                    })?;
                if sz != data.len() {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "decompressed RAFS v6 chunk length mismatch",
                    ));
                }
            } else {
                data.copy_from_slice(&raw);
            }
            if chunk.is_batch() {
                return Ok(data[batch_offset..batch_offset + whole as usize].to_vec());
            }
            Ok(data)
        };

        if self.dedup && blob.trusted_digests {
            let checksum = blob.checksum(&self.backend, ci_index)?;
            return image.read_logical_chunk(
                checksum,
                chunk.as_ref(),
                start..end,
                writer,
                physical.clone(),
                load_chunk,
            );
        }

        let expected_checksum = if blob.trusted_digests {
            Some(blob.checksum(&self.backend, ci_index)?)
        } else {
            None
        };
        let data = load_chunk().inspect_err(|_| {
            image
                .ranges
                .invalidate(blob.info.blob_index(), physical.clone());
        })?;
        if let Some(expected) = expected_checksum {
            if CheckSum::from_data(&data, expected.method) != expected {
                image.ranges.invalidate(blob.info.blob_index(), physical);
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "RAFS v6 chunk digest mismatch",
                ));
            }
        } else if chunk.has_crc32() && !check_crc(&data, chunk.crc32()) {
            image.ranges.invalidate(blob.info.blob_index(), physical);
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "RAFS v6 chunk crc32 mismatch",
            ));
        }
        writer.write(&data[start..end])
    }
}
