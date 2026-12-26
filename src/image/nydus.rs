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

#[cfg(target_os = "linux")]
mod chunk;
#[cfg(target_os = "linux")]
mod readahead;
#[cfg(target_os = "linux")]
mod v6;

use crate::backend::cache::Cache;
#[cfg(target_os = "linux")]
use crate::backend::cache_write_budget::{CacheWriteBudget, CacheWritePermit};
use crate::backend::chunkdb::{CheckSum, ChunkDB};
#[cfg(target_os = "linux")]
use crate::backend::chunkdb::{CheckSumMethod, CHUNK_STORE_BATCH_SIZE};
use crate::backend::general::GeneralBackend;
use crate::backend::indexdb::IndexDB;
use crate::backend::peer::LocalChunkClient;
use crate::backend::Backend;
use crate::image::FsReadMetrics;
#[cfg(target_os = "linux")]
use crate::rate_limited_log;
#[cfg(target_os = "linux")]
use crate::utils::new_std_io_error;
#[cfg(target_os = "linux")]
use crate::utils::RateLimitedLog;
#[cfg(target_os = "linux")]
use fuse_backend_rs::abi::fuse_abi::statvfs64;
#[cfg(target_os = "linux")]
use fuse_backend_rs::abi::fuse_abi::{stat64, Attr, FsOptions, ROOT_ID};
#[cfg(target_os = "linux")]
use fuse_backend_rs::api::filesystem::{
    Context, DirEntry, Entry, GetxattrReply, ListxattrReply, OpenOptions, ZeroCopyWriter,
};
use nydus_api::ConfigV2;
use nydus_rafs::metadata::RafsSuper;
#[cfg(target_os = "linux")]
use nydus_rafs::metadata::{RafsInode, RafsInodeExt};
#[cfg(target_os = "linux")]
use nydus_rafs::metadata::{RafsInodeWalkAction, DOT, DOTDOT};
#[cfg(target_os = "linux")]
use nydus_storage::device::BlobChunkInfo;
use nydus_storage::device::BlobInfo;
#[cfg(target_os = "linux")]
use nydus_utils::compress;
#[cfg(target_os = "linux")]
use nydus_utils::digest::Algorithm as DigestAlgorithm;
use std::collections::HashMap;
#[cfg(target_os = "linux")]
use std::ffi::{CStr, OsStr, OsString};
use std::io::{self, ErrorKind};
#[cfg(target_os = "linux")]
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::atomic::Ordering::Relaxed;
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(target_os = "linux")]
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
#[cfg(target_os = "linux")]
use std::thread;
#[cfg(target_os = "linux")]
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::time::Instant;
use std::time::{SystemTime, UNIX_EPOCH};
#[cfg(target_os = "linux")]
use tracing::error;
use tracing::info;
#[cfg(target_os = "linux")]
use tracing::warn;

#[cfg(target_os = "linux")]
const CHUNK_STORE_REQ_BUF_SIZE: usize = 4096;
#[cfg(target_os = "linux")]
const CACHE_WRITE_SLOTS: usize = 64;
#[cfg(target_os = "linux")]
const CACHE_WRITE_SLOT_BYTES: usize = 16 * 1024 * 1024;
#[cfg(target_os = "linux")]
const CACHE_WRITE_MAX_AGE: Duration = Duration::from_secs(2);
#[cfg(target_os = "linux")]
const MAP_FULL_RETRY_DELAY: Duration = Duration::from_secs(5);

#[cfg(target_os = "linux")]
static READDIR_INODE_WARN: RateLimitedLog = RateLimitedLog::new(30);

#[cfg(target_os = "linux")]
struct ChunkStoreRequest {
    checksum: CheckSum,
    data: Arc<Vec<u8>>,
    deadline: Instant,
    permit: CacheWritePermit,
}

#[cfg(target_os = "linux")]
struct ChunkStoreWorker {
    chunk_db: Arc<ChunkDB>,
    rx: Receiver<ChunkStoreRequest>,
}

#[cfg(target_os = "linux")]
impl ChunkStoreWorker {
    fn new(chunk_db: Arc<ChunkDB>, rx: Receiver<ChunkStoreRequest>) -> Self {
        Self { chunk_db, rx }
    }

    fn run(self) {
        let mut batch = Vec::with_capacity(CHUNK_STORE_BATCH_SIZE);
        let warn_limiter = RateLimitedLog::new(5);
        let mut retry_after = None;

        while let Ok(req) = self.rx.recv() {
            if retry_after.is_some_and(|deadline| Instant::now() < deadline) {
                continue;
            }
            batch.push(req);
            batch.extend(self.rx.try_iter().take(CHUNK_STORE_BATCH_SIZE - 1));
            let now = Instant::now();
            batch.retain(|req| req.deadline > now);
            let Some(deadline) = batch.iter().map(|req| req.deadline).min() else {
                continue;
            };
            let (chunks, permits) = batch
                .drain(..)
                .map(|req| ((req.checksum, req.data), req.permit))
                .unzip();
            if let Err(e) = self.chunk_db.add_cache_chunks(chunks, permits, deadline) {
                if e.downcast_ref::<io::Error>()
                    .is_some_and(|e| e.kind() == ErrorKind::WouldBlock)
                {
                    retry_after = Some(Instant::now() + MAP_FULL_RETRY_DELAY);
                    continue;
                }
                if matches!(
                    e.downcast_ref::<heed::Error>(),
                    Some(heed::Error::Mdb(heed::MdbError::MapFull))
                ) {
                    retry_after = Some(Instant::now() + MAP_FULL_RETRY_DELAY);
                }
                rate_limited_log!(warn_limiter, {
                    warn!(err = debug(e), "Failed to store chunk batch into chunkdb.");
                });
            }
        }
    }
}

enum NydusReader {
    V5(V5Reader),
    #[cfg(target_os = "linux")]
    V6(v6::V6Reader),
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
struct V5Reader {
    blobs: HashMap<u32, Arc<BlobInfo>>,
    readers: Mutex<HashMap<String, Arc<dyn Backend>>>,
    backend: GeneralBackend,
    cache_dir: Option<String>,
}

pub struct NydusImage {
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    sb: Arc<RafsSuper>,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    reader: NydusReader,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    chunk_db: Option<Arc<ChunkDB>>,
    #[cfg(target_os = "linux")]
    recent: chunk::RecentChunks,
    #[cfg(target_os = "linux")]
    ranges: readahead::ReadAhead,
    #[cfg(target_os = "linux")]
    peer: Option<Arc<LocalChunkClient>>,
    #[cfg(target_os = "linux")]
    verify_origin: bool,
    #[cfg(target_os = "linux")]
    store_budget: Option<CacheWriteBudget>,
    #[cfg(target_os = "linux")]
    store_tx: Option<SyncSender<ChunkStoreRequest>>,
    #[cfg(target_os = "linux")]
    store_worker: Option<thread::JoinHandle<()>>,
    #[cfg(target_os = "linux")]
    no_open: AtomicBool,
    #[cfg(target_os = "linux")]
    no_opendir: AtomicBool,
    #[cfg(target_os = "linux")]
    store_dropped_count: AtomicU64,
    #[cfg(target_os = "linux")]
    store_warn_limiter: RateLimitedLog,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    i_uid: u32,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    i_gid: u32,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    i_time: u64,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    metrics: FsReadMetrics,
}

impl NydusImage {
    pub fn new<P: AsRef<Path>>(
        bootstrap: P,
        backend_cfg: P,
        cache_dir: &str,
        dedup_db: Option<(Arc<ChunkDB>, Arc<IndexDB>)>,
        local_chunk_client: Option<Arc<LocalChunkClient>>,
    ) -> anyhow::Result<Self> {
        if !backend_cfg.as_ref().is_file() {
            return Err(io::Error::new(ErrorKind::InvalidInput, "invalid backend cfg").into());
        }
        let backend = GeneralBackend::load_config(backend_cfg)?;
        let mut config = ConfigV2::default();
        config.internal.blob_accessible.store(true, Relaxed);
        config.backend = Some(backend.clone());
        let t = std::time::Instant::now();
        let (sb, _reader) = RafsSuper::load_from_file(bootstrap, Arc::new(config.clone()), false)?;
        info!("RafsSuper::load_from_file took {:?}", t.elapsed());
        let chunk_db = dedup_db.as_ref().map(|(db, _)| db.clone());
        let reader = if sb.meta.is_v6() {
            #[cfg(target_os = "linux")]
            {
                NydusReader::V6(v6::V6Reader::new(
                    &sb,
                    config,
                    cache_dir,
                    chunk_db.is_some(),
                )?)
            }
            #[cfg(not(target_os = "linux"))]
            return Err(io::Error::new(ErrorKind::Unsupported, "RAFS v6 requires Linux").into());
        } else {
            let blobs = sb
                .superblock
                .get_blob_infos()
                .into_iter()
                .map(|blob| (blob.blob_index(), blob))
                .collect();
            NydusReader::V5(V5Reader {
                blobs,
                readers: Mutex::new(HashMap::new()),
                backend: GeneralBackend::from_config(backend)?,
                cache_dir: (chunk_db.is_none() && !cache_dir.is_empty())
                    .then(|| cache_dir.to_owned()),
            })
        };
        #[cfg(target_os = "linux")]
        let chunk_db = chunk_db.filter(|_| match &reader {
            NydusReader::V5(_) => true,
            NydusReader::V6(v6) => v6.supports_chunk_db(),
        });
        let i_time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let i_uid = unsafe { libc::geteuid() } as u32;
        let i_gid = unsafe { libc::getegid() } as u32;

        #[cfg(target_os = "linux")]
        let store_budget = chunk_db.as_ref().and_then(|chunk_db| {
            match CacheWriteBudget::new(chunk_db.path(), CACHE_WRITE_SLOTS, CACHE_WRITE_SLOT_BYTES)
            {
                Ok(budget) => Some(budget),
                Err(e) => {
                    warn!(err = debug(e), "Chunk backfill budget unavailable.");
                    None
                }
            }
        });
        #[cfg(target_os = "linux")]
        let (store_tx, store_worker) = if let (Some(chunk_db), Some(_)) = (&chunk_db, &store_budget)
        {
            let (tx, rx) = mpsc::sync_channel(CHUNK_STORE_REQ_BUF_SIZE);
            let worker = ChunkStoreWorker::new(chunk_db.clone(), rx);
            let handle = thread::spawn(move || worker.run());
            (Some(tx), Some(handle))
        } else {
            (None, None)
        };

        Ok(Self {
            sb: Arc::new(sb),
            reader,
            chunk_db,
            #[cfg(target_os = "linux")]
            recent: chunk::RecentChunks::default(),
            #[cfg(target_os = "linux")]
            ranges: readahead::ReadAhead::default(),
            #[cfg(target_os = "linux")]
            peer: local_chunk_client,
            #[cfg(target_os = "linux")]
            verify_origin: false,
            #[cfg(target_os = "linux")]
            store_budget,
            #[cfg(target_os = "linux")]
            store_tx,
            #[cfg(target_os = "linux")]
            store_worker,
            #[cfg(target_os = "linux")]
            no_open: AtomicBool::new(false),
            #[cfg(target_os = "linux")]
            no_opendir: AtomicBool::new(false),
            #[cfg(target_os = "linux")]
            store_dropped_count: AtomicU64::new(0),
            #[cfg(target_os = "linux")]
            store_warn_limiter: RateLimitedLog::new(5),
            i_uid,
            i_gid,
            i_time,
            metrics: FsReadMetrics::new("nydus"),
        })
    }

    #[cfg(target_os = "linux")]
    pub fn with_origin_verification(mut self, enabled: bool) -> Self {
        self.verify_origin = enabled;
        self
    }

    #[cfg(target_os = "linux")]
    pub fn with_peer_timeout(mut self, timeout: Duration) -> Self {
        self.peer = self
            .peer
            .as_ref()
            .filter(|_| !timeout.is_zero())
            .map(|client| Arc::new(client.read_client(timeout)));
        self
    }

    #[cfg(target_os = "linux")]
    fn root_ino(&self) -> u64 {
        self.sb.superblock.root_ino()
    }

    #[cfg(target_os = "linux")]
    fn to_rafs_ino(&self, ino: u64) -> u64 {
        if ino == ROOT_ID {
            self.root_ino()
        } else {
            ino
        }
    }

    #[cfg(target_os = "linux")]
    fn to_fuse_ino(&self, ino: u64) -> u64 {
        if ino == self.root_ino() {
            ROOT_ID
        } else {
            ino
        }
    }
}

#[cfg(target_os = "linux")]
fn mode_to_d_type(mode: u32) -> u32 {
    match mode & libc::S_IFMT {
        libc::S_IFREG => libc::DT_REG as u32,
        libc::S_IFDIR => libc::DT_DIR as u32,
        libc::S_IFLNK => libc::DT_LNK as u32,
        libc::S_IFCHR => libc::DT_CHR as u32,
        libc::S_IFBLK => libc::DT_BLK as u32,
        libc::S_IFIFO => libc::DT_FIFO as u32,
        libc::S_IFSOCK => libc::DT_SOCK as u32,
        _ => libc::DT_UNKNOWN as u32,
    }
}

#[cfg(target_os = "linux")]
fn chunk_checksum(digest: &[u8], blob: &BlobInfo) -> io::Result<CheckSum> {
    let method = match blob.digester() {
        DigestAlgorithm::Blake3 => CheckSumMethod::Blake3,
        DigestAlgorithm::Sha256 => CheckSumMethod::Sha256,
    };
    CheckSum::new(digest, method)
}

impl V5Reader {
    #[cfg(target_os = "linux")]
    fn get_blob(&self, index: u32) -> io::Result<Arc<BlobInfo>> {
        self.blobs
            .get(&index)
            .cloned()
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "blob index not found"))
    }

    #[cfg(target_os = "linux")]
    fn get_blob_reader(&self, blob: &BlobInfo) -> io::Result<Arc<dyn Backend>> {
        let blob_id = blob.blob_id();
        let mut readers = self.readers.lock().unwrap();
        if let Some(reader) = readers.get(&blob_id) {
            return Ok(reader.clone());
        }

        let reader = self.backend.get_reader(&blob_id).inspect_err(|e| {
            error!(
                blob_id = blob_id,
                err = debug(e),
                "Failed to get blob reader."
            );
        })?;
        let reader: Arc<dyn Backend> = if let Some(dir) = &self.cache_dir {
            let cache_file = format!("{dir}/{blob_id}");
            Arc::new(Cache::new(reader, &cache_file).map_err(new_std_io_error)?)
        } else {
            Arc::new(reader)
        };
        readers.insert(blob_id, reader.clone());
        Ok(reader)
    }

    #[cfg(target_os = "linux")]
    fn read_blob_range(reader: &dyn Backend, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let mut read = 0;
        while read < buf.len() {
            let n = reader.fetch((offset as usize) + read, &mut buf[read..])?;
            if n == 0 {
                return Err(io::Error::new(ErrorKind::UnexpectedEof, "short read"));
            }
            read += n;
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn read_chunk_data(
        &self,
        chunk: &dyn BlobChunkInfo,
        blob: &BlobInfo,
        ranges: Option<&readahead::ReadAhead>,
    ) -> io::Result<Vec<u8>> {
        if chunk.is_encrypted() {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                "encrypted chunk is not supported",
            ));
        }
        if chunk.is_batch() {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                "batch chunk is not supported",
            ));
        }
        let compressed_size = chunk.compressed_size() as usize;
        let uncompressed_size = chunk.uncompressed_size() as usize;
        if uncompressed_size == 0 {
            return Ok(Vec::new());
        }
        if compressed_size == 0 {
            return Ok(vec![0_u8; uncompressed_size]);
        }

        let reader = self.get_blob_reader(blob)?;
        let offset = chunk.compressed_offset();
        let mut compressed = if let Some(ranges) = ranges {
            ranges.read(
                blob.blob_index(),
                reader.size(),
                offset..chunk.compressed_end(),
                |off, buf| Self::read_blob_range(reader.as_ref(), off, buf),
            )?
        } else {
            let mut compressed = vec![0; compressed_size];
            Self::read_blob_range(reader.as_ref(), offset, &mut compressed)?;
            compressed
        };

        if !chunk.is_compressed() {
            if compressed.len() < uncompressed_size {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "compressed data is shorter than expected",
                ));
            }
            compressed.truncate(uncompressed_size);
            return Ok(compressed);
        }

        let mut data = vec![0_u8; uncompressed_size];
        let sz = compress::decompress(&compressed, &mut data, blob.compressor()).map_err(|e| {
            io::Error::new(ErrorKind::InvalidData, format!("decompress failed: {}", e))
        })?;
        if sz != uncompressed_size {
            data.truncate(sz);
        }
        Ok(data)
    }
}

impl NydusImage {
    #[cfg(target_os = "linux")]
    fn store_chunk_bg(&self, cs: CheckSum, data: Arc<Vec<u8>>) {
        let (Some(tx), Some(budget)) = (&self.store_tx, &self.store_budget) else {
            return;
        };
        let message = if let Some(permit) = budget.try_reserve(data.capacity()) {
            let req = ChunkStoreRequest {
                checksum: cs,
                data,
                deadline: Instant::now() + CACHE_WRITE_MAX_AGE,
                permit,
            };
            if tx.try_send(req).is_ok() {
                return;
            }
            "Chunk store queue full, dropping requests."
        } else {
            drop(data);
            "Chunk store byte budget unavailable, dropping requests."
        };
        self.store_dropped_count.fetch_add(1, Ordering::Relaxed);
        rate_limited_log!(self.store_warn_limiter, {
            let dropped = self.store_dropped_count.swap(0, Ordering::Relaxed);
            warn!(
                dropped_count = dropped,
                queue_size = CHUNK_STORE_REQ_BUF_SIZE,
                "{message}"
            );
        });
    }

    #[cfg(target_os = "linux")]
    fn read_from_chunkdb(
        &self,
        cs: &CheckSum,
        whole: usize,
        range: std::ops::Range<usize>,
        w: &mut dyn ZeroCopyWriter,
    ) -> io::Result<Option<usize>> {
        if let Some(chunk_db) = &self.chunk_db {
            // A writer failure must never trigger an origin read and a second write.
            match chunk_db.with_checked_chunk_range(
                cs,
                range.start,
                range.len(),
                Some(whole),
                |slice| Ok(w.write(slice)),
            ) {
                Ok(result) => result.transpose(),
                Err(e) => {
                    warn!(err = debug(e), "Failed to read chunk from chunkdb.");
                    Ok(None)
                }
            }
        } else {
            Ok(None)
        }
    }

    #[cfg(target_os = "linux")]
    fn get_inode_entry(&self, inode: &dyn RafsInode) -> Entry {
        let mut entry = inode.get_entry();
        entry.inode = self.to_fuse_ino(inode.ino());
        entry.attr.st_ino = entry.inode;
        if !self.sb.meta.explicit_uidgid() {
            entry.attr.st_uid = self.i_uid;
            entry.attr.st_gid = self.i_gid;
        }
        if entry.attr.st_mtime == 0 {
            entry.attr.st_atime = self.i_time as i64;
            entry.attr.st_ctime = self.i_time as i64;
            entry.attr.st_mtime = self.i_time as i64;
        }
        entry.attr_timeout = self.sb.meta.attr_timeout;
        entry.entry_timeout = self.sb.meta.entry_timeout;
        entry
    }

    #[cfg(target_os = "linux")]
    fn get_inode_attr(&self, ino: u64) -> io::Result<Attr> {
        let rafs_ino = self.to_rafs_ino(ino);
        let inode = self.sb.get_inode(rafs_ino, false)?;
        let mut attr = inode.get_attr();
        attr.ino = self.to_fuse_ino(rafs_ino);
        if !self.sb.meta.explicit_uidgid() {
            attr.uid = self.i_uid;
            attr.gid = self.i_gid;
        }
        if attr.mtime == 0 {
            attr.atime = self.i_time;
            attr.ctime = self.i_time;
            attr.mtime = self.i_time;
        }
        Ok(attr)
    }

    #[cfg(target_os = "linux")]
    fn do_readdir(
        &self,
        ino: u64,
        size: u32,
        offset: u64,
        need_inode: bool,
        mut add_entry: impl FnMut(DirEntry, Option<Arc<dyn RafsInode>>) -> io::Result<usize>,
    ) -> io::Result<()> {
        if size == 0 {
            return Ok(());
        }
        let parent = self.sb.get_inode(self.to_rafs_ino(ino), false)?;
        if !parent.is_dir() {
            return Err(io::Error::from_raw_os_error(libc::ENOTDIR));
        }

        let mut handler = |inode: Option<Arc<dyn RafsInode>>, name: OsString, ino, offset| {
            // A zero inode number is never valid, and RAFS v6 asserts on it in `ino()`.
            if ino == 0 {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            let is_dot = name == DOT || name == DOTDOT;
            let inode = match inode {
                Some(inode) => Some(inode),
                None if is_dot => None,
                // Only readdirplus needs the inode itself. Plain readdir reports
                // DT_UNKNOWN so one unreadable child does not fail the whole page.
                None => match self.sb.get_inode(ino, false) {
                    Ok(inode) => Some(inode),
                    Err(e) if !need_inode => {
                        rate_limited_log!(READDIR_INODE_WARN, {
                            warn!(ino, err = debug(e), "Directory entry inode unreadable.");
                        });
                        None
                    }
                    Err(e) => return Err(e),
                },
            };
            let type_ = match &inode {
                _ if is_dot => libc::DT_DIR as u32,
                Some(inode) => mode_to_d_type(inode.get_attr().mode),
                None => libc::DT_UNKNOWN as u32,
            };
            match add_entry(
                DirEntry {
                    ino: self.to_fuse_ino(ino),
                    offset,
                    type_,
                    name: name.as_os_str().as_bytes(),
                },
                inode,
            ) {
                Ok(0) => Ok(RafsInodeWalkAction::Break),
                Ok(_) => Ok(RafsInodeWalkAction::Continue),
                Err(e) => Err(e),
            }
        };

        parent.walk_children_inodes(offset, &mut handler)?;
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn xattr_supported(&self) -> bool {
        self.sb.meta.has_xattr()
    }

    #[cfg(target_os = "linux")]
    fn check_read_range(&self, inode: &dyn RafsInode, size: u32, offset: u64) -> io::Result<u64> {
        if offset.checked_add(size as u64).is_none() {
            return Err(io::Error::new(ErrorKind::InvalidInput, "invalid range"));
        }
        if !inode.is_reg() {
            return Err(io::Error::from_raw_os_error(libc::EISDIR));
        }
        let inode_size = inode.size();
        if size == 0 || offset >= inode_size {
            return Ok(0);
        }
        Ok(std::cmp::min(size as u64, inode_size - offset))
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg(target_os = "linux")]
    fn read_chunk_into_writer(
        &self,
        reader: &V5Reader,
        inode: &dyn RafsInodeExt,
        chunk_idx: u64,
        offset: u64,
        chunk_size: u64,
        remaining: &mut usize,
        total: &mut usize,
        w: &mut dyn ZeroCopyWriter,
    ) -> io::Result<()> {
        let chunk_info = inode.get_chunk_info(chunk_idx as u32)?;
        let blob = reader.get_blob(chunk_info.blob_index())?;
        let chunk_base = chunk_idx * chunk_size;
        let chunk_offset = if offset > chunk_base {
            (offset - chunk_base) as usize
        } else {
            0
        };
        let chunk_uncompressed = chunk_info.uncompressed_size() as usize;
        if chunk_offset >= chunk_uncompressed {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid chunk offset",
            ));
        }
        let wanted = (*remaining).min(chunk_uncompressed - chunk_offset);
        let cs = chunk_checksum(chunk_info.chunk_id().as_ref(), &blob)?;

        let n = self.read_logical_chunk(
            cs,
            chunk_info.as_ref(),
            chunk_offset..chunk_offset + wanted,
            w,
            chunk_info.compressed_offset()..chunk_info.compressed_end(),
            || {
                let data = reader.read_chunk_data(
                    chunk_info.as_ref(),
                    &blob,
                    self.chunk_db.as_ref().map(|_| &self.ranges),
                )?;
                if data.len() != chunk_uncompressed {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "invalid RAFS v5 chunk length",
                    ));
                }
                Ok(data)
            },
        )?;
        *total += n;
        *remaining -= n;
        Ok(())
    }
}

#[cfg(target_os = "linux")]
impl fuse_backend_rs::api::filesystem::FileSystem for NydusImage {
    type Inode = u64;
    type Handle = u64;

    fn init(&self, capable: FsOptions) -> io::Result<FsOptions> {
        let mut opts = FsOptions::empty();
        opts.insert(FsOptions::ASYNC_READ);
        opts.insert(FsOptions::ASYNC_DIO);
        opts.insert(FsOptions::BIG_WRITES);
        opts.insert(FsOptions::MAX_PAGES);
        let no_open = capable.contains(FsOptions::ZERO_MESSAGE_OPEN);
        let no_opendir = capable.contains(FsOptions::ZERO_MESSAGE_OPENDIR);
        self.no_open.store(no_open, Ordering::Release);
        self.no_opendir.store(no_opendir, Ordering::Release);
        if no_open {
            opts.insert(FsOptions::ZERO_MESSAGE_OPEN);
        }
        if no_opendir {
            opts.insert(FsOptions::ZERO_MESSAGE_OPENDIR);
        }
        Ok(opts)
    }

    fn lookup(&self, _ctx: &Context, parent: Self::Inode, name: &CStr) -> io::Result<Entry> {
        let target = OsStr::from_bytes(name.to_bytes());
        let rafs_parent = self.to_rafs_ino(parent);
        let parent_inode = self.sb.get_inode(rafs_parent, false)?;
        if !parent_inode.is_dir() {
            return Err(io::Error::from_raw_os_error(libc::ENOTDIR));
        }

        if target == DOT || (rafs_parent == self.root_ino() && target == DOTDOT) {
            return Ok(self.get_inode_entry(parent_inode.as_ref()));
        }
        if target == DOTDOT {
            let parent = self.sb.get_extended_inode(parent_inode.ino(), false)?;
            let ino = parent.parent();
            let inode = self.sb.get_inode(ino, false)?;
            return Ok(self.get_inode_entry(inode.as_ref()));
        }

        match parent_inode.get_child_by_name(target) {
            Ok(inode) => Ok(self.get_inode_entry(inode.as_inode())),
            Err(_) => Err(io::Error::from_raw_os_error(libc::ENOENT)),
        }
    }

    fn getattr(
        &self,
        _ctx: &Context,
        inode: Self::Inode,
        _handle: Option<Self::Handle>,
    ) -> io::Result<(stat64, Duration)> {
        let attr = self.get_inode_attr(inode)?;
        Ok((attr.into(), self.sb.meta.attr_timeout))
    }

    fn readlink(&self, _ctx: &Context, ino: u64) -> io::Result<Vec<u8>> {
        let inode = self.sb.get_inode(self.to_rafs_ino(ino), false)?;
        let target = inode.get_symlink()?;
        Ok(target.as_bytes().to_vec())
    }

    fn open(
        &self,
        _ctx: &Context,
        _inode: Self::Inode,
        _flags: u32,
        _fuse_flags: u32,
    ) -> io::Result<(Option<Self::Handle>, OpenOptions, Option<u32>)> {
        if self.no_open.load(Ordering::Acquire) {
            return Err(io::Error::from_raw_os_error(libc::ENOSYS));
        }
        Ok((None, OpenOptions::KEEP_CACHE, None))
    }

    fn opendir(
        &self,
        _ctx: &Context,
        _inode: Self::Inode,
        _flags: u32,
    ) -> io::Result<(Option<Self::Handle>, OpenOptions)> {
        if self.no_opendir.load(Ordering::Acquire) {
            return Err(io::Error::from_raw_os_error(libc::ENOSYS));
        }
        Ok((None, OpenOptions::empty()))
    }

    fn read(
        &self,
        _ctx: &Context,
        ino: Self::Inode,
        _handle: Self::Handle,
        w: &mut dyn ZeroCopyWriter,
        size: u32,
        offset: u64,
        _lock_owner: Option<u64>,
        _flags: u32,
    ) -> io::Result<usize> {
        let begin = Instant::now();
        let result = (|| -> io::Result<usize> {
            let ino = self.to_rafs_ino(ino);
            let reader = match &self.reader {
                NydusReader::V6(v6) => {
                    let inode = self.sb.get_inode(ino, false)?;
                    let len = self.check_read_range(inode.as_ref(), size, offset)?;
                    return v6.read(self, inode.as_ref(), w, offset, len as usize);
                }
                NydusReader::V5(v5) => v5,
            };
            let inode = self.sb.get_extended_inode(ino, false)?;
            let read_size = self.check_read_range(inode.as_inode(), size, offset)?;
            if read_size == 0 {
                return Ok(0);
            }
            let chunk_size = self.sb.meta.chunk_size as u64;
            let start_chunk = offset / chunk_size;
            let end_chunk = (offset + read_size - 1) / chunk_size;
            let mut total = 0_usize;
            let mut remaining = read_size as usize;
            for chunk_idx in start_chunk..=end_chunk {
                self.read_chunk_into_writer(
                    reader,
                    inode.as_ref(),
                    chunk_idx,
                    offset,
                    chunk_size,
                    &mut remaining,
                    &mut total,
                    w,
                )?;
                if remaining == 0 {
                    break;
                }
            }
            Ok(total)
        })();
        let (status, bytes) = match &result {
            Ok(n) => ("ok", *n),
            Err(_) => ("error", 0),
        };
        self.metrics
            .record_read(status, begin.elapsed().as_secs_f64() * 1000.0, bytes);
        result
    }

    fn release(
        &self,
        _ctx: &Context,
        _inode: Self::Inode,
        _flags: u32,
        _handle: Self::Handle,
        _flush: bool,
        _flock_release: bool,
        _lock_owner: Option<u64>,
    ) -> io::Result<()> {
        Ok(())
    }

    fn statfs(&self, _ctx: &Context, _inode: Self::Inode) -> io::Result<statvfs64> {
        let mut st: statvfs64 = unsafe { std::mem::zeroed() };
        st.f_namemax = 255;
        st.f_bsize = 512;
        st.f_fsid = self.sb.meta.magic as u64;
        #[cfg(target_os = "macos")]
        {
            st.f_files = self.sb.meta.inodes_count as u32;
        }
        #[cfg(target_os = "linux")]
        {
            st.f_files = self.sb.meta.inodes_count;
        }
        Ok(st)
    }

    fn getxattr(
        &self,
        _ctx: &Context,
        inode: Self::Inode,
        name: &CStr,
        size: u32,
    ) -> io::Result<GetxattrReply> {
        if !self.xattr_supported() {
            return Err(io::Error::from_raw_os_error(libc::ENOSYS));
        }
        let name = OsStr::from_bytes(name.to_bytes());
        let inode = self.sb.get_inode(self.to_rafs_ino(inode), false)?;
        let value = inode.get_xattr(name)?;
        match value {
            Some(value) => match size {
                0 => Ok(GetxattrReply::Count((value.len() + 1) as u32)),
                x if x < value.len() as u32 => Err(io::Error::from_raw_os_error(libc::ERANGE)),
                _ => Ok(GetxattrReply::Value(value)),
            },
            None => Err(io::Error::from_raw_os_error(libc::ENODATA)),
        }
    }

    fn listxattr(
        &self,
        _ctx: &Context,
        inode: Self::Inode,
        size: u32,
    ) -> io::Result<ListxattrReply> {
        if !self.xattr_supported() {
            return Err(io::Error::from_raw_os_error(libc::ENOSYS));
        }
        let inode = self.sb.get_inode(self.to_rafs_ino(inode), false)?;
        let mut count = 0;
        let mut buf = Vec::new();
        for mut name in inode.get_xattrs()? {
            count += name.len() + 1;
            if size != 0 {
                buf.append(&mut name);
                buf.push(0);
            }
        }
        match size {
            0 => Ok(ListxattrReply::Count(count as u32)),
            x if x < count as u32 => Err(io::Error::from_raw_os_error(libc::ERANGE)),
            _ => Ok(ListxattrReply::Names(buf)),
        }
    }

    fn readdir(
        &self,
        _ctx: &Context,
        inode: Self::Inode,
        _handle: Self::Handle,
        size: u32,
        offset: u64,
        add_entry: &mut dyn FnMut(DirEntry) -> io::Result<usize>,
    ) -> io::Result<()> {
        self.do_readdir(inode, size, offset, false, |dir_entry, _| {
            add_entry(dir_entry)
        })
    }

    fn readdirplus(
        &self,
        _ctx: &Context,
        inode: Self::Inode,
        _handle: Self::Handle,
        size: u32,
        offset: u64,
        add_entry: &mut dyn FnMut(DirEntry, Entry) -> io::Result<usize>,
    ) -> io::Result<()> {
        self.do_readdir(inode, size, offset, true, |dir_entry, inode| {
            let inode = match inode {
                Some(inode) => inode,
                None => self.sb.get_inode(self.to_rafs_ino(dir_entry.ino), false)?,
            };
            add_entry(dir_entry, self.get_inode_entry(inode.as_ref()))
        })
    }
}

#[cfg(target_os = "linux")]
impl Drop for NydusImage {
    fn drop(&mut self) {
        // Close the producer before joining so the last batch reaches ChunkDB.
        drop(self.store_tx.take());
        if let Some(handle) = self.store_worker.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    fn request(budget: &CacheWriteBudget, data: Vec<u8>) -> ChunkStoreRequest {
        ChunkStoreRequest {
            checksum: CheckSum::from_data(&data, CheckSumMethod::Blake3),
            permit: budget.try_reserve(data.capacity()).unwrap(),
            deadline: Instant::now() + Duration::from_secs(30),
            data: Arc::new(data),
        }
    }

    #[test]
    fn oversized_backfill_admits_a_prefix() -> anyhow::Result<()> {
        use crate::backend::chunkdb::GcWorker;
        let dir = tempfile::tempdir()?;
        let size = Some(8 << 20);
        let budget = CacheWriteBudget::new(dir.path(), CACHE_WRITE_SLOTS, CACHE_WRITE_SLOT_BYTES)?;
        let open = || ChunkDB::new_with_size_and_index_ctl(dir.path(), size, None);
        let chunk = |n| request(&budget, vec![n; 1 << 20]);
        let warm = (0..3)
            .map(chunk)
            .map(|req| (req.checksum, Arc::unwrap_or_clone(req.data)));
        open()?.add_chunks(warm.collect())?;
        for _ in 0..4 {
            let db = Arc::new(open()?);
            let (tx, rx) = mpsc::sync_channel(CHUNK_STORE_BATCH_SIZE);
            for n in 3..11 {
                tx.send(chunk(n)).unwrap();
            }
            drop(tx);
            ChunkStoreWorker::new(db.clone(), rx).run();
            assert!(db.has_chunk(&chunk(3).checksum)?);
            drop(db);
            GcWorker::new_with_local_client(dir.path(), size, None)?.run(false)?;
            assert!(!open()?.list_all_chunks()?.is_empty());
        }
        Ok(())
    }

    #[test]
    fn mode_to_d_type_maps_posix_file_types() {
        assert_eq!(mode_to_d_type(libc::S_IFREG | 0o644), libc::DT_REG as u32);
        assert_eq!(mode_to_d_type(libc::S_IFDIR | 0o755), libc::DT_DIR as u32);
        assert_eq!(mode_to_d_type(libc::S_IFLNK | 0o777), libc::DT_LNK as u32);
        // Overlayfs whiteout is a 0/0 character device (S_IFCHR).
        assert_eq!(mode_to_d_type(libc::S_IFCHR), libc::DT_CHR as u32);
        assert_eq!(mode_to_d_type(libc::S_IFBLK | 0o660), libc::DT_BLK as u32);
        assert_eq!(mode_to_d_type(libc::S_IFIFO | 0o644), libc::DT_FIFO as u32);
        assert_eq!(mode_to_d_type(libc::S_IFSOCK | 0o755), libc::DT_SOCK as u32);
        assert_eq!(mode_to_d_type(0), libc::DT_UNKNOWN as u32);
        assert_eq!(mode_to_d_type(libc::S_IFMT), libc::DT_UNKNOWN as u32);
    }

    #[test]
    fn map_full_pauses_later_backfill_batches() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            ChunkDB::new_with_size_and_index_ctl(dir.path(), Some(8 << 20), None).unwrap(),
        );
        let slot_bytes = 16 << 20;
        let budget = CacheWriteBudget::new(dir.path(), 1, slot_bytes).unwrap();
        let (tx, rx) = mpsc::sync_channel(CHUNK_STORE_BATCH_SIZE + 1);
        let enqueue = |data| {
            let req = request(&budget, data);
            let checksum = req.checksum;
            tx.send(req).unwrap();
            checksum
        };

        enqueue(vec![0; 9 << 20]);
        for _ in 1..CHUNK_STORE_BATCH_SIZE {
            enqueue(vec![1]);
        }
        // This chunk would fit if the next batch immediately retried LMDB.
        let next = enqueue(vec![2]);
        drop(tx);
        ChunkStoreWorker::new(db.clone(), rx).run();
        assert!(!db.has_chunk(&next).unwrap());
        assert!(budget.try_reserve(slot_bytes).is_some());
    }
}
