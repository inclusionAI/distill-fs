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

#![cfg(target_os = "linux")]

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use distill_fs::backend::chunkdb::{CheckSum, CheckSumMethod, ChunkDB};
use distill_fs::backend::indexdb::IndexDB;
use distill_fs::image::nydus::NydusImage;
use fuse_backend_rs::abi::fuse_abi::FsOptions;
use fuse_backend_rs::api::filesystem::{
    Context, DirEntry, Entry, FileSystem, OpenOptions, ZeroCopyWriter,
};

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();
}

#[derive(Default)]
struct VecWriter {
    calls: usize,
    fail_first: bool,
    data: Vec<u8>,
    limit: usize,
}

impl Write for VecWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.calls += 1;
        if self.fail_first && self.calls == 1 {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        let n = buf.len().min(self.available_bytes());
        self.data.extend_from_slice(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl ZeroCopyWriter for VecWriter {
    fn available_bytes(&self) -> usize {
        self.limit - self.data.len()
    }

    fn write_from(
        &mut self,
        source: &mut dyn fuse_backend_rs::common::file_traits::FileReadWriteVolatile,
        count: usize,
        offset: u64,
    ) -> io::Result<usize> {
        let len = count.min(self.available_bytes());
        let mut buf = vec![0u8; len];
        // SAFETY: buf is exclusively borrowed for the synchronous read.
        let slice = unsafe {
            fuse_backend_rs::file_buf::FileVolatileSlice::from_raw_ptr(buf.as_mut_ptr(), len)
        };
        let n = source.read_at_volatile(slice, offset)?;
        self.write(&buf[..n])
    }
}

struct MountGuard {
    child: Child,
    mountpoint: PathBuf,
}

impl MountGuard {
    fn spawn(args: &[&str], mountpoint: &Path) -> Self {
        let child = Command::new(env!("CARGO_BIN_EXE_distill_fs"))
            .env("TMPDIR", mountpoint.parent().unwrap())
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        Self {
            child,
            mountpoint: mountpoint.to_path_buf(),
        }
    }

    fn wait_for_file(&mut self, path: &Path, expected: &[u8]) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(data) = fs::read(path) {
                assert_eq!(data, expected);
                return;
            }
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("distill_fs mount exited early with {status}");
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for mounted file {}",
                path.display()
            );
            thread::sleep(Duration::from_millis(50));
        }
    }
    fn unmount(&self) -> bool {
        let mountpoint = self.mountpoint.to_str().unwrap();
        [
            ("fusermount3", vec!["-u", mountpoint]),
            ("fusermount", vec!["-u", mountpoint]),
            ("umount", vec![mountpoint]),
        ]
        .into_iter()
        .any(|(program, args)| {
            Command::new(program)
                .args(args)
                .status()
                .is_ok_and(|status| status.success())
        })
    }

    fn wait_for_exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "mount did not exit");
            thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for MountGuard {
    fn drop(&mut self) {
        if self
            .child
            .try_wait()
            .ok()
            .flatten()
            .is_some_and(|status| status.success())
        {
            return;
        }
        if !self.unmount() {
            eprintln!("warning: failed to unmount {}", self.mountpoint.display());
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
#[ignore = "requires Linux FUSE mount privileges"]
fn raw_mount_reads_file() {
    init_tracing();
    raw_mount_check(0).unwrap();
    raw_mount_check(13).unwrap(); // Third write forces synchronous eviction.
    raw_mount_check(14).unwrap(); // All three writes fit until explicit GC.
}

fn raw_mount_check(mib: usize) -> anyhow::Result<()> {
    use distill_fs::backend::{chunkdb::GcWorker, CHUNK_SIZE};
    let temp = tempfile::TempDir::new().unwrap();
    let image = temp.path().join("source.raw");
    let mountpoint = temp.path().join("mnt");
    let (db, meta) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let expected = b"ABC".map(|v| vec![v; CHUNK_SIZE]).concat();
    fs::write(&image, &expected)?;
    fs::create_dir(&mountpoint)?;
    let size = format!("{mib}MiB");
    let mut args = vec!["mount", "--src=local", "--name=rootfs.raw"];
    args.extend(["--cache-file", image.to_str().unwrap()]);
    args.extend(["--mountpoint", mountpoint.to_str().unwrap()]);
    if mib != 0 {
        args.extend(["--chunk-db-size", &size]);
        args.extend(["--chunk-db-dir", db.path().to_str().unwrap()]);
        args.extend(["--image-meta-dir", meta.path().to_str().unwrap()]);
    }
    let path = mountpoint.join("rootfs.raw");
    let mut mount = MountGuard::spawn(&args, &mountpoint);
    mount.wait_for_file(&path, &expected);
    if mib != 0 {
        let capacity = Some(mib << 20);
        let chunks = ChunkDB::new_with_size_and_index_ctl(db.path(), capacity, None)?;
        let last = CheckSum::from_data(&expected[2 * CHUNK_SIZE..], CheckSumMethod::Blake3);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !chunks.has_chunk(&last)? {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
        assert!(mount.unmount() && mount.wait_for_exit().success());
        let count = chunks.next_chunk_batch(None, 3)?.len();
        assert_eq!(count, if mib == 13 { 1 } else { 3 });
        drop(chunks);
        if mib == 14 {
            GcWorker::new_with_local_client(db.path(), capacity, None)?.run(false)?;
        }
        assert!(fs::read(&image)? == expected);
        mount = MountGuard::spawn(&args, &mountpoint);
        mount.wait_for_file(&path, &expected);
    }
    assert!(mount.unmount(), "external unmount failed");
    fs::remove_dir(&mountpoint).unwrap();
    assert!(mount.wait_for_exit().success());
    Ok(())
}

fn build_nydus_fixture(
    nydus_image: &str,
    temp: &tempfile::TempDir,
    expected: &[u8],
    options: &[&str],
) -> (PathBuf, PathBuf) {
    let source = temp.path().join("source");
    let artifacts = temp.path().join("artifacts");
    let bootstrap = artifacts.join("bootstrap");
    let output_json = temp.path().join("build.json");
    let config = temp.path().join("backend.json");
    fs::create_dir_all(&source).unwrap();
    fs::create_dir(&artifacts).unwrap();
    fs::write(source.join("hello.txt"), expected).unwrap();

    let status = Command::new(nydus_image)
        .arg("create")
        .args(options)
        .args([
            "--bootstrap",
            bootstrap.to_str().unwrap(),
            "--blob-dir",
            artifacts.to_str().unwrap(),
            "--output-json",
            output_json.to_str().unwrap(),
            source.to_str().unwrap(),
        ])
        .status()
        .unwrap();
    assert!(status.success(), "nydus-image create failed");

    fs::write(
        &config,
        format!(
            r#"{{"type":"localfs","localfs":{{"dir":{}}}}}"#,
            serde_json::to_string(artifacts.to_str().unwrap()).unwrap()
        ),
    )
    .unwrap();

    (bootstrap, config)
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn nydus_direct_reads_file() {
    init_tracing();
    let nydus_image = std::env::var("DISTILL_FS_NYDUS_IMAGE").expect("set DISTILL_FS_NYDUS_IMAGE");
    let temp = tempfile::TempDir::new().unwrap();
    let expected = b"distill-fs nydus mount\n";
    let (bootstrap, config) =
        build_nydus_fixture(&nydus_image, &temp, expected, &["--fs-version", "5"]);
    let chunk_dir = tempfile::TempDir::new_in(temp.path()).unwrap();
    let index_dir = tempfile::TempDir::new_in(temp.path()).unwrap();
    let chunk_db = Arc::new(ChunkDB::new(chunk_dir.path()).unwrap());
    let index_db = Arc::new(IndexDB::open(index_dir.path()).unwrap());
    let cache = tempfile::tempdir_in(&temp).unwrap();
    let image = distill_fs::image::nydus::NydusImage::new(
        &bootstrap,
        &config,
        cache.path().to_str().unwrap(),
        Some((chunk_db.clone(), index_db)),
        None,
    )
    .unwrap();

    let ctx = Context::new();
    let name = std::ffi::CString::new("hello.txt").unwrap();
    let entry = image
        .lookup(&ctx, fuse_backend_rs::abi::fuse_abi::ROOT_ID, &name)
        .unwrap();
    let mut writer = VecWriter {
        data: Vec::new(),
        limit: usize::MAX,
        ..Default::default()
    };
    let n = image
        .read(
            &ctx,
            entry.inode,
            0,
            &mut writer,
            expected.len() as u32,
            0,
            None,
            0,
        )
        .unwrap();
    assert_eq!(n, expected.len());
    assert_eq!(writer.data, expected);
    drop(image);
    assert_eq!(fs::read_dir(cache.path()).unwrap().count(), 0);
    let checksum = CheckSum::from_data(expected, CheckSumMethod::Blake3);
    assert!(chunk_db.has_chunk(&checksum).unwrap());
}

#[test]
#[ignore = "requires Linux FUSE privileges and nydus-image v2.4.0"]
fn nydus_mount_reads_file() {
    init_tracing();
    let nydus_image = std::env::var("DISTILL_FS_NYDUS_IMAGE").expect("set DISTILL_FS_NYDUS_IMAGE");
    let temp = tempfile::TempDir::new().unwrap();
    let mountpoint = temp.path().join("mnt");
    let expected = b"distill-fs nydus mount\n";
    fs::create_dir(&mountpoint).unwrap();
    let (bootstrap, config) =
        build_nydus_fixture(&nydus_image, &temp, expected, &["--fs-version", "5"]);

    let mut mount = MountGuard::spawn(
        &[
            "mount",
            "--src",
            "nydus",
            "--name",
            "test-image",
            "--bootstrap",
            bootstrap.to_str().unwrap(),
            "--cfg",
            config.to_str().unwrap(),
            "--mountpoint",
            mountpoint.to_str().unwrap(),
        ],
        &mountpoint,
    );
    mount.wait_for_file(&mountpoint.join("hello.txt"), expected);
}

#[test]
#[ignore = "requires Linux FUSE privileges and nydus-image v2.4.0"]
fn nydus_sigterm_with_blocked_backfill() {
    nydus_sigterm_with_busy_writer(CacheScenario::Miss);
}

#[test]
#[ignore = "requires Linux FUSE privileges and nydus-image v2.4.0"]
fn nydus_sigterm_with_blocked_access_update() {
    nydus_sigterm_with_busy_writer(CacheScenario::Hit);
}

#[test]
#[ignore = "requires Linux FUSE privileges and nydus-image v2.4.0"]
fn nydus_sigterm_with_blocked_access_update_without_write_budget() {
    nydus_sigterm_with_busy_writer(CacheScenario::HitWithoutWriteBudget);
}

enum CacheScenario {
    Miss,
    Hit,
    HitWithoutWriteBudget,
}

fn nydus_sigterm_with_busy_writer(scenario: CacheScenario) {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let temp = tempfile::tempdir().unwrap();
    let mnt = tempfile::tempdir_in(&temp).unwrap();
    let chunks = tempfile::tempdir_in(&temp).unwrap();
    let index = tempfile::tempdir_in(&temp).unwrap();
    let expected = b"shared cache contention";
    let (boot, cfg) = build_nydus_fixture(&tool, &temp, expected, &["--fs-version", "5"]);
    let checksum = CheckSum::from_data(expected, CheckSumMethod::Blake3);
    let open =
        || ChunkDB::new_with_size_and_index_ctl(chunks.path(), Some(64 << 20), None).unwrap();
    let db = open();
    let cache_hit = !matches!(scenario, CacheScenario::Miss);
    if cache_hit {
        db.add_chunk(&checksum, expected.to_vec()).unwrap();
    }
    drop(db);
    if matches!(scenario, CacheScenario::HitWithoutWriteBudget) {
        // A directory here prevents the backfill worker from starting.
        // A cache hit still queues an access update on the ChunkDB writer.
        fs::create_dir(chunks.path().join(".cache-write-budget")).unwrap();
    }

    // Keep another process's writer busy from before the read until after
    // SIGTERM. The mount can open the existing databases with a read txn.
    let env = unsafe {
        heed::EnvOpenOptions::new()
            .read_txn_without_tls()
            .map_size(64 << 20)
            .max_dbs(16)
            .open(chunks.path())
            .unwrap()
    };
    // On failure, release the writer before MountGuard attempts unmount.
    let mut mount;
    let held = env.write_txn().unwrap();
    mount = MountGuard::spawn(
        &[
            "mount",
            "--src",
            "nydus",
            "--name",
            "test",
            "--bootstrap",
            boot.to_str().unwrap(),
            "--cfg",
            cfg.to_str().unwrap(),
            "--mountpoint",
            mnt.path().to_str().unwrap(),
            "--chunk-db-dir",
            chunks.path().to_str().unwrap(),
            "--chunk-db-size",
            "64MiB",
            "--image-meta-dir",
            index.path().to_str().unwrap(),
        ],
        mnt.path(),
    );
    mount.wait_for_file(&mnt.path().join("hello.txt"), expected);
    assert!(Command::new("kill")
        .args(["-TERM", &mount.child.id().to_string()])
        .status()
        .unwrap()
        .success());
    // Release the competing writer before waiting for the mount to drain.
    drop(held);
    drop(env);
    assert!(mount.wait_for_exit().success());
    assert!(!mnt.path().join("hello.txt").exists());
    assert!(open().has_chunk(&checksum).unwrap());
}

fn fixture_blobs(temp: &tempfile::TempDir) -> Vec<String> {
    let output: serde_json::Value =
        serde_json::from_slice(&fs::read(temp.path().join("build.json")).unwrap()).unwrap();
    serde_json::from_value(output["blobs"].clone()).unwrap()
}

fn read_range(image: &NydusImage, offset: u64, len: u32, limit: usize) -> io::Result<Vec<u8>> {
    let ctx = Context::new();
    let entry = image.lookup(&ctx, fuse_backend_rs::abi::fuse_abi::ROOT_ID, c"hello.txt")?;
    let (attr, _) = image.getattr(&ctx, entry.inode, None)?;
    assert_eq!(attr.st_ino, entry.inode);
    let mut writer = VecWriter {
        data: Vec::new(),
        limit,
        ..Default::default()
    };
    let n = image.read(&ctx, entry.inode, 0, &mut writer, len, offset, None, 0)?;
    assert_eq!(n, writer.data.len());
    Ok(writer.data)
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn rafs_db_hit_preserves_writer_error() {
    check_db_read(None);
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn rafs_db_hit_rejects_short_and_long_values() {
    for len in [512 << 10, (1 << 20) + 1] {
        check_db_read(Some(len));
    }
}

fn check_db_read(bad_len: Option<usize>) {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let expected = vec![42; 1 << 20];
    let key = CheckSum::from_data(&expected, CheckSumMethod::Blake3);
    for version in ["5", "6"] {
        let root = tempfile::tempdir().unwrap();
        let chunks = tempfile::tempdir_in(&root).unwrap();
        let index = tempfile::tempdir_in(&root).unwrap();
        let db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
        let index = Arc::new(IndexDB::open(index.path()).unwrap());
        let mut options = vec![
            "--fs-version",
            version,
            "--digester",
            "blake3",
            "--chunk-size",
            "0x100000",
        ];
        if version == "6" {
            options.extend(["--features", "blob-toc"]);
        }
        let (boot, cfg) = build_nydus_fixture(&tool, &root, &expected, &options);
        let image = NydusImage::new(&boot, &cfg, "", Some((db.clone(), index)), None).unwrap();
        if let Some(len) = bad_len {
            // The requested prefix fits in both malformed values.
            db.add_chunk(&key, vec![17; len]).unwrap();
            assert_eq!(
                read_range(&image, 0, 4096, 4096).unwrap(),
                &expected[..4096]
            );
        } else {
            db.add_chunk(&key, expected.clone()).unwrap();
            let ctx = Context::new();
            let entry = image
                .lookup(&ctx, fuse_backend_rs::abi::fuse_abi::ROOT_ID, c"hello.txt")
                .unwrap();
            let mut writer = VecWriter {
                limit: 4096,
                fail_first: true,
                ..Default::default()
            };
            let result = image.read(&ctx, entry.inode, 0, &mut writer, 4096, 0, None, 0);
            assert_eq!(writer.calls, 1);
            assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EIO));
        }
    }
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn rafs_reads_verified_peer_bytes_and_falls_back_on_bad_data() {
    use distill_fs::backend::peer::{
        ChunkServer, LocalChunkClient, PeerClient, PeerRuntime, StaticPeers,
    };

    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let runtime = PeerRuntime::new().unwrap();
    let remote = tempfile::tempdir().unwrap();
    let db = Arc::new(ChunkDB::new(remote.path()).unwrap());
    let expected = b"shared logical bytes";
    let key = CheckSum::from_data(expected, CheckSumMethod::Blake3);
    db.add_chunk(&key, expected.to_vec()).unwrap();
    let bad = b"bad peer";
    db.add_chunk(
        &CheckSum::from_data(bad, CheckSumMethod::Blake3),
        vec![0; bad.len()],
    )
    .unwrap();
    let addr = "127.0.0.1:0".parse().unwrap();
    let server = ChunkServer::new(
        runtime.clone(),
        db,
        addr,
        remote.path().join("peer.sock"),
        None,
    )
    .unwrap();
    let peers = Arc::new(StaticPeers::new(vec![server.local_addr().unwrap()]));
    let stop = server.shutdown_handle();
    let handle = thread::spawn(move || server.run().unwrap());

    for version in ["5", "6"] {
        let root = tempfile::tempdir().unwrap();
        let chunks = tempfile::tempdir_in(&root).unwrap();
        let index = tempfile::tempdir_in(&root).unwrap();
        let db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
        let index = Arc::new(IndexDB::open(index.path()).unwrap());
        let sock = root.path().join("local.sock");
        let peer = Arc::new(PeerClient::new(runtime.clone(), peers.clone()));
        let local = ChunkServer::new(runtime.clone(), db.clone(), addr, &sock, Some(peer)).unwrap();
        let local_addr = local.local_addr().unwrap();
        let shutdown = local.shutdown_handle();
        let task = thread::spawn(move || local.run().unwrap());
        // TCP GetChunk must not forward a miss, even if this server has peers.
        let tcp = PeerClient::new(
            runtime.clone(),
            Arc::new(StaticPeers::new(vec![local_addr])),
        );
        assert!(runtime.block_on(tcp.fetch_chunk(&key)).is_none());
        let client = Arc::new(LocalChunkClient::new(
            runtime.clone(),
            &sock,
            Duration::from_secs(2),
        ));
        let mut options = vec![
            "--fs-version",
            version,
            "--compressor",
            "none",
            "--digester",
            "blake3",
        ];
        if version == "6" {
            options.extend(["--features", "blob-toc"]);
        }
        for bytes in [expected.as_slice(), bad.as_slice()] {
            let fixture = tempfile::tempdir_in(&root).unwrap();
            let (boot, cfg) = build_nydus_fixture(&tool, &fixture, bytes, &options);
            if bytes == expected {
                // Keep the metadata intact. Only the peer has the correct payload.
                let blob = boot.parent().unwrap().join(&fixture_blobs(&fixture)[0]);
                let mut data = fs::read(&blob).unwrap();
                assert!(data.starts_with(bytes));
                data[..bytes.len()].fill(0);
                fs::write(blob, data).unwrap();
            }
            let image = NydusImage::new(
                &boot,
                &cfg,
                "",
                Some((db.clone(), index.clone())),
                Some(client.clone()),
            )
            .unwrap();
            assert_eq!(read_range(&image, 1, 3, 3).unwrap(), &bytes[1..4]);
            drop(image);
            let checksum = CheckSum::from_data(bytes, CheckSumMethod::Blake3);
            assert_eq!(db.get_chunk(&checksum).unwrap().unwrap(), bytes);
        }
        shutdown.shutdown();
        task.join().unwrap();
    }
    stop.shutdown();
    handle.join().unwrap();
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn nydus_directory_entries_match_lookup_and_getattr() -> io::Result<()> {
    use fuse_backend_rs::abi::fuse_abi::ROOT_ID;
    use std::collections::BTreeMap;
    use std::ffi::CString;

    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    for version in ["5", "6"] {
        let temp = tempfile::tempdir()?;
        fs::create_dir_all(temp.path().join("source/subdir"))?;
        let (boot, cfg) = build_nydus_fixture(&tool, &temp, b"hello", &["--fs-version", version]);
        let image = NydusImage::new(boot, cfg, "", None, None).unwrap();
        let ctx = Context::new();
        let child = image.lookup(&ctx, ROOT_ID, c"subdir")?.inode;
        assert_ne!(child, ROOT_ID);
        for dir in [ROOT_ID, child] {
            let mut entries = BTreeMap::new();
            image.readdir(&ctx, dir, 0, 4096, 0, &mut |entry| {
                let name = CString::new(entry.name).unwrap();
                let lookup = image.lookup(&ctx, dir, &name)?;
                let (attr, _) = image.getattr(&ctx, lookup.inode, None)?;
                assert_eq!(entry.ino, lookup.inode, "v{version} lookup {name:?}");
                assert_eq!(entry.ino, attr.st_ino, "v{version} getattr {name:?}");
                entries.insert(entry.name.to_vec(), entry.ino);
                Ok(1)
            })?;
            assert_eq!(entries.get(b".".as_slice()), Some(&dir));
            assert_eq!(entries.get(b"..".as_slice()), Some(&ROOT_ID));

            let mut plus = BTreeMap::new();
            image.readdirplus(&ctx, dir, 0, 4096, 0, &mut |dirent, entry| {
                assert_eq!(dirent.ino, entry.inode);
                assert_eq!(dirent.ino, entry.attr.st_ino);
                plus.insert(dirent.name.to_vec(), dirent.ino);
                Ok(1)
            })?;
            assert_eq!(plus, entries);
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_uses_authenticated_keys_and_trusts_local_data() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("chunks")).unwrap();
    fs::create_dir(root.path().join("index")).unwrap();
    let db = Arc::new(ChunkDB::new(root.path().join("chunks")).unwrap());
    let index = Arc::new(IndexDB::open(root.path().join("index")).unwrap());
    let expected = b"native RAFS authenticated logical chunk";
    let checksum = CheckSum::from_data(expected, CheckSumMethod::Blake3);
    let options = [
        "--fs-version",
        "6",
        "--features",
        "blob-toc",
        "--compressor",
        "none",
    ];
    let open = |boot: &Path, cfg: &Path| {
        NydusImage::new(boot, cfg, "", Some((db.clone(), index.clone())), None).unwrap()
    };
    let first = tempfile::tempdir_in(&root).unwrap();
    let (boot, cfg) = build_nydus_fixture(&tool, &first, expected, &options);
    let image = open(&boot, &cfg);
    assert_eq!(read_range(&image, 7, 10, 3).unwrap(), &expected[7..10]);
    drop(image);
    assert!(
        db.has_chunk(&checksum).unwrap(),
        "a partial read backfills the whole chunk"
    );

    // A different blob contains the same chunk. Damage just its uncompressed
    // payload, preserving the authenticated metadata and a cold filecache.
    let second = tempfile::tempdir_in(&root).unwrap();
    fs::create_dir(second.path().join("source")).unwrap();
    fs::write(second.path().join("source/other"), b"a different image").unwrap();
    let (boot, cfg) = build_nydus_fixture(&tool, &second, expected, &options);
    let artifact = boot.parent().unwrap().join(&fixture_blobs(&second)[0]);
    let mut bytes = fs::read(&artifact).unwrap();
    let pos = bytes
        .windows(expected.len())
        .position(|w| w == expected)
        .unwrap();
    bytes[pos] ^= 1;
    fs::write(&artifact, bytes).unwrap();
    let image = open(&boot, &cfg);
    assert_eq!(read_range(&image, 0, 1000, usize::MAX).unwrap(), expected);
    drop(image);

    // Reject damaged bytes before either the recent cache or ChunkDB sees them.
    let checked = tempfile::tempdir_in(&root).unwrap();
    let checked_db = Arc::new(ChunkDB::new(checked.path()).unwrap());
    let image = NydusImage::new(
        &boot,
        &cfg,
        "",
        Some((checked_db.clone(), index.clone())),
        None,
    )
    .unwrap()
    .with_origin_verification(true);
    for _ in 0..2 {
        assert_eq!(
            read_range(&image, 0, 10, usize::MAX).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
    drop(image);
    assert!(!checked_db.has_chunk(&checksum).unwrap());

    // As in v5, a local miss uses the backend bytes under the metadata key.
    let mut changed = expected.to_vec();
    changed[0] ^= 1;
    let chunks = tempfile::tempdir_in(&root).unwrap();
    let other_db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
    let image = NydusImage::new(
        &boot,
        &cfg,
        "",
        Some((other_db.clone(), index.clone())),
        None,
    )
    .unwrap();
    assert_eq!(
        read_range(&image, 0, 10, usize::MAX).unwrap(),
        &changed[..10]
    );
    drop(image);
    assert_eq!(other_db.get_chunk(&checksum).unwrap().unwrap(), changed);

    // Read the first (unchanged) image through the same DB. A local hit
    // returns the mapped range even if its contents differ from the origin.
    let image = NydusImage::new(
        first.path().join("artifacts/bootstrap"),
        first.path().join("backend.json"),
        "",
        Some((other_db, index)),
        None,
    )
    .unwrap();
    assert_eq!(read_range(&image, 0, 9, usize::MAX).unwrap(), &changed[..9]);
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_reuses_and_repairs_cached_metadata() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    let data = b"cached RAFS v6 metadata";
    let (boot, cfg) = build_nydus_fixture(
        &tool,
        &root,
        data,
        &["--fs-version", "6", "--features", "blob-toc"],
    );
    let cache = tempfile::tempdir_in(&root).unwrap();
    let chunks = tempfile::tempdir_in(&root).unwrap();
    let read = || {
        let index = tempfile::tempdir_in(&root).unwrap();
        let db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
        let index = Arc::new(IndexDB::open(index.path()).unwrap());
        let image = NydusImage::new(
            &boot,
            &cfg,
            cache.path().to_str().unwrap(),
            Some((db, index)),
            None,
        )
        .unwrap();
        assert_eq!(read_range(&image, 0, 100, usize::MAX).unwrap(), data);
    };
    read();
    let id = &fixture_blobs(&root)[0];
    let path = cache.path().join("rafs-v6").join(id);
    // The Nydus device creates a sparse file even in metadata-only use.
    use std::os::unix::fs::MetadataExt;
    assert_eq!(
        fs::metadata(path.with_extension("blob.data"))
            .unwrap()
            .blocks(),
        0
    );
    let table = path.with_extension("digests");
    let toc = path.with_extension("toc");
    let digest = fs::read(&table).unwrap();
    let header = fs::read(&toc).unwrap();
    fs::write(&table, vec![0; digest.len()]).unwrap();
    fs::write(&toc, vec![0; header.len()]).unwrap();
    read();
    assert_eq!(fs::read(table).unwrap(), digest);
    assert_eq!(fs::read(toc).unwrap(), header);

    // A same-size but unreadable origin must not be needed after remount.
    let blob = boot.parent().unwrap().join(id);
    let size = fs::metadata(&blob).unwrap().len();
    fs::File::create(blob).unwrap().set_len(size).unwrap();
    read();
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_rejects_chunk_in_trailing_metadata_before_backfill() {
    check_invalid_v6_range(false);
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_rejects_oversized_batch_before_payload_read() {
    check_invalid_v6_range(true);
}

fn check_invalid_v6_range(batch: bool) {
    use nydus_storage::meta::BlobChunkInfoV2Ondisk;
    use std::os::unix::fs::FileExt;

    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    let data = b"short uncompressed chunk";
    let mut options = vec![
        "--fs-version",
        "6",
        "--features",
        "blob-toc",
        "--compressor",
        "none",
    ];
    if batch {
        options.extend(["--batch-size", "0x4000"]);
        // A second, non-batched file leaves room for a larger compressed
        // length inside the payload, independent of the trailing metadata.
        fs::create_dir(root.path().join("source")).unwrap();
        fs::write(root.path().join("source/z"), vec![42; 65536]).unwrap();
    }
    let (boot, cfg) = build_nydus_fixture(&tool, &root, data, &options);
    let cache = tempfile::tempdir_in(&root).unwrap();
    let index = tempfile::tempdir_in(&root).unwrap();
    let open = |db| {
        let index = Arc::new(IndexDB::open(index.path()).unwrap());
        NydusImage::new(
            &boot,
            &cfg,
            cache.path().to_str().unwrap(),
            Some((db, index)),
            None,
        )
        .unwrap()
    };
    // Reuse only the metadata cache on the second mount.
    {
        let warm = tempfile::tempdir_in(&root).unwrap();
        let image = open(Arc::new(ChunkDB::new(warm.path()).unwrap()));
        assert_eq!(read_range(&image, 0, 100, usize::MAX).unwrap(), data);
    }
    let id = &fixture_blobs(&root)[0];
    let blob = boot.parent().unwrap().join(id);
    let payload = fs::read(&blob).unwrap();
    assert!(payload.starts_with(data));
    let path = cache
        .path()
        .join("rafs-v6")
        .join(id)
        .with_extension("blob.meta");
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    if batch {
        // The first batch context follows two v2 entries. Its first two
        // fields are the compressed and decoded lengths, in that order.
        let offset = (2 * size_of::<BlobChunkInfoV2Ondisk>()) as u64;
        let mut lengths = [0; 8];
        file.read_exact_at(&mut lengths, offset).unwrap();
        let len = data.len() as u32;
        assert_eq!(lengths[..4], len.to_le_bytes());
        assert_eq!(lengths[4..], len.to_le_bytes());
        assert_eq!(payload[data.len()], 42);
        file.write_all_at(&(len + 1).to_le_bytes(), offset).unwrap();
    } else {
        // Both chunk formats store the compressed offset in the low 40
        // bits of the second word. Leave the length and flags untouched.
        assert!(payload.len() > 1024 + data.len());
        file.write_all_at(&1024u64.to_le_bytes()[..5], 8).unwrap();
    }
    let chunks = tempfile::tempdir_in(&root).unwrap();
    let db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
    let image = open(db.clone());
    if batch {
        // With metadata already cached, a payload GET would hit EOF.
        fs::File::create(blob).unwrap();
    }
    let err = read_range(&image, 0, 1, usize::MAX).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
    drop(image);
    assert!(!db
        .has_chunk(&CheckSum::from_data(data, CheckSumMethod::Blake3))
        .unwrap());
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_rejects_a_damaged_digest_table_before_backfill() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    let data = b"v6 metadata test";
    let key = CheckSum::from_data(data, CheckSumMethod::Blake3);
    let (boot, cfg) = build_nydus_fixture(
        &tool,
        &root,
        data,
        &["--fs-version", "6", "--features", "blob-toc"],
    );
    let blob = boot.parent().unwrap().join(&fixture_blobs(&root)[0]);
    let mut bytes = fs::read(&blob).unwrap();
    let digest = blake3::hash(data);
    let pos = bytes
        .windows(32)
        .position(|v| v == digest.as_bytes())
        .unwrap();
    bytes[pos] ^= 1;
    fs::write(blob, bytes).unwrap();

    let chunks = tempfile::tempdir_in(&root).unwrap();
    let index = tempfile::tempdir_in(&root).unwrap();
    let db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
    let index = Arc::new(IndexDB::open(index.path()).unwrap());
    let image = NydusImage::new(&boot, &cfg, "", Some((db.clone(), index)), None).unwrap();
    assert!(read_range(&image, 0, 4, usize::MAX).is_err());
    drop(image);
    assert!(!db.has_chunk(&key).unwrap());
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_concurrent_ranges_survive_eviction_and_reopen() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    let chunk = 65536;
    let data: Vec<_> = (0..(20 * chunk + 357))
        .map(|i| (i / chunk + i % 251) as u8)
        .collect();
    let (boot, cfg) = build_nydus_fixture(
        &tool,
        &root,
        &data,
        &[
            "--fs-version",
            "6",
            "--features",
            "blob-toc",
            "--compressor",
            "zstd",
            "--chunk-size",
            "0x10000",
        ],
    );
    fs::create_dir(root.path().join("chunks")).unwrap();
    fs::create_dir(root.path().join("index")).unwrap();
    let db = Arc::new(ChunkDB::new(root.path().join("chunks")).unwrap());
    let index = Arc::new(IndexDB::open(root.path().join("index")).unwrap());
    for _ in 0..2 {
        let image =
            NydusImage::new(&boot, &cfg, "", Some((db.clone(), index.clone())), None).unwrap();
        thread::scope(|scope| {
            for i in 0..4 {
                let image = &image;
                let data = &data;
                scope.spawn(move || {
                    for n in (1..=20).chain([1]) {
                        let offset = n * chunk - 257 + i;
                        let end = (offset + 1024).min(data.len());
                        assert_eq!(
                            read_range(image, offset as u64, 1024, usize::MAX).unwrap(),
                            &data[offset..end]
                        );
                    }
                });
            }
        });
    }
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_without_chunk_digests_reads_ranges_without_backfilling() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("chunks")).unwrap();
    fs::create_dir(root.path().join("index")).unwrap();
    let db = Arc::new(ChunkDB::new(root.path().join("chunks")).unwrap());
    let index = Arc::new(IndexDB::open(root.path().join("index")).unwrap());
    // Distinct content per chunk, including a partial last chunk.
    let expected: Vec<_> = (0..135_173)
        .map(|i| ((i / 65536 + i % 251) % 256) as u8)
        .collect();
    let (boot, cfg) = build_nydus_fixture(
        &tool,
        &root,
        &expected,
        &[
            "--fs-version",
            "6",
            "--chunk-size",
            "0x10000",
            "--compressor",
            "zstd",
        ],
    );
    let cache = root.path().join("persistent");
    let open = || {
        NydusImage::new(
            &boot,
            &cfg,
            cache.to_str().unwrap(),
            Some((db.clone(), index.clone())),
            None,
        )
        .unwrap()
    };
    for _ in 0..2 {
        let image = open();
        let sibling = open();
        assert_eq!(
            read_range(&sibling, 65530, 22, 7).unwrap(),
            expected[65530..65537]
        );
        drop(sibling);
        for (offset, len) in [(65530, 22), (131069, 12000), (expected.len(), 4), (5, 0)] {
            assert_eq!(
                read_range(&image, offset as u64, len, usize::MAX).unwrap(),
                expected[offset..(offset + len as usize).min(expected.len())]
            );
        }
    }
    assert!(cache.join("rafs-v6").is_dir());
    for chunk in expected.chunks(65536) {
        assert!(!db
            .has_chunk(&CheckSum::from_data(chunk, CheckSumMethod::Blake3))
            .unwrap());
    }
}

#[test]
#[ignore = "requires Linux FUSE privileges and nydus-image v2.4.0"]
fn v6_mount_releases_temporary_filecache() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let temp = tempfile::tempdir().unwrap();
    let mnt = temp.path().join("mnt");
    fs::create_dir(&mnt).unwrap();
    let expected = b"batched v6 file\n";
    let (boot, cfg) = build_nydus_fixture(
        &tool,
        &temp,
        expected,
        &[
            "--fs-version",
            "6",
            "--compressor",
            "zstd",
            "--batch-size",
            "0x4000",
        ],
    );
    let mut mount = MountGuard::spawn(
        &[
            "mount",
            "--src",
            "nydus",
            "--name",
            "test",
            "--bootstrap",
            boot.to_str().unwrap(),
            "--cfg",
            cfg.to_str().unwrap(),
            "--mountpoint",
            mnt.to_str().unwrap(),
        ],
        &mnt,
    );
    mount.wait_for_file(&mnt.join("hello.txt"), expected);
    let temporary_caches = || {
        fs::read_dir(temp.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("distill-rafs-v6-")
            })
            .count()
    };
    assert_eq!(temporary_caches(), 1);
    assert!(Command::new("kill")
        .args(["-TERM", &mount.child.id().to_string()])
        .status()
        .unwrap()
        .success());
    assert!(mount.wait_for_exit().success());
    assert_eq!(temporary_caches(), 0);
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_reads_across_parent_and_child_blobs() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir_in(&root).unwrap();
    let child = tempfile::tempdir_in(&root).unwrap();
    let a = vec![b'a'; 65536];
    let b = vec![b'b'; 65536];
    let expected = [&a[..], &b, &a].concat();
    let mut options = vec!["--fs-version", "6", "--chunk-size", "0x10000"];
    let (base, _) = build_nydus_fixture(&tool, &parent, &a, &options);
    options.extend(["--parent-bootstrap", base.to_str().unwrap()]);
    let (boot, cfg) = build_nydus_fixture(&tool, &child, &expected, &options);
    let parent_blobs = fixture_blobs(&parent);
    let child_blobs = fixture_blobs(&child);
    assert_eq!(parent_blobs.len(), 1);
    assert_eq!(child_blobs.len(), 2);
    let id = &parent_blobs[0];
    fs::copy(
        base.parent().unwrap().join(id),
        boot.parent().unwrap().join(id),
    )
    .unwrap();
    let image = NydusImage::new(&boot, &cfg, "", None, None).unwrap();
    assert_eq!(
        read_range(&image, 65530, 65550, usize::MAX).unwrap(),
        &expected[65530..131080]
    );
}

fn linux_iftodt(mode: u32) -> u32 {
    (mode & libc::S_IFMT) >> 12
}

fn is_overlayfs(path: &Path) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let Ok(cpath) = CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    let ok = unsafe { libc::statfs(cpath.as_ptr(), &mut stat) } == 0;
    ok && stat.f_type as libc::c_long == libc::OVERLAYFS_SUPER_MAGIC
}

fn tempdir_for_whiteout_fixture() -> io::Result<tempfile::TempDir> {
    let default = tempfile::tempdir()?;
    if !is_overlayfs(default.path()) {
        return Ok(default);
    }
    // Linux ovl_mknod rejects 0/0 character device whiteouts with EPERM even
    // for root on OverlayFS (for example, Docker container TMPDIR).
    for candidate in [Path::new("/dev/shm"), Path::new("/tmp"), Path::new("/run")] {
        if candidate.is_dir() && !is_overlayfs(candidate) {
            if let Ok(dir) = tempfile::tempdir_in(candidate) {
                return Ok(dir);
            }
        }
    }
    Ok(default)
}

/// Creates an overlayfs-style 0/0 character device whiteout. Returns false when
/// the environment forbids device nodes (for example rootless containers),
/// unless `DISTILL_FS_REQUIRE_WHITEOUT` is set.
fn make_whiteout_fixture(path: &Path) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let cpath = CString::new(path.as_os_str().as_bytes()).unwrap();
    if unsafe { libc::mknod(cpath.as_ptr(), libc::S_IFCHR, libc::makedev(0, 0)) } == 0 {
        return true;
    }
    let err = io::Error::last_os_error();
    assert!(
        matches!(
            err.raw_os_error(),
            Some(libc::EPERM | libc::EACCES | libc::EROFS)
        ),
        "unexpected mknod whiteout failure: {err}"
    );
    assert!(
        std::env::var_os("DISTILL_FS_REQUIRE_WHITEOUT").is_none(),
        "DISTILL_FS_REQUIRE_WHITEOUT is set but mknod 0/0 failed: {err}"
    );
    eprintln!("skipping whiteout DT_CHR assertions, mknod 0/0 failed: {err}");
    false
}

fn assert_plus_matches_lookup(
    image: &NydusImage,
    ctx: &Context,
    dir: u64,
    dirent: &DirEntry,
    entry: &Entry,
) -> io::Result<()> {
    let name = std::ffi::CString::new(dirent.name).unwrap();
    let lookup = image.lookup(ctx, dir, &name)?;
    let (plus, attr) = (&entry.attr, &lookup.attr);
    assert_eq!(dirent.ino, entry.inode, "{name:?}");
    assert_eq!(entry.inode, lookup.inode, "{name:?}");
    assert_eq!(dirent.ino, plus.st_ino, "{name:?}");
    assert_eq!(dirent.type_, linux_iftodt(plus.st_mode), "{name:?}");
    assert_eq!(
        (plus.st_mode, plus.st_uid, plus.st_gid),
        (attr.st_mode, attr.st_uid, attr.st_gid),
        "{name:?}"
    );
    assert_eq!(
        (plus.st_atime, plus.st_mtime, plus.st_ctime),
        (attr.st_atime, attr.st_mtime, attr.st_ctime),
        "{name:?}"
    );
    assert_eq!(
        (entry.attr_timeout, entry.entry_timeout),
        (lookup.attr_timeout, lookup.entry_timeout),
        "{name:?}"
    );
    Ok(())
}

type Listing = Vec<(Vec<u8>, u64, u32)>;

/// Lists `dir` from `start` in batches of at most `batch` entries, resuming
/// from the last returned offset like the kernel. Every entry is checked
/// against lookup/getattr (readdir) or `assert_plus_matches_lookup` (readdirplus).
fn paginate(
    image: &NydusImage,
    dir: u64,
    start: u64,
    batch: usize,
    plus: bool,
) -> io::Result<Listing> {
    let ctx = Context::new();
    let mut out = Vec::new();
    let mut offset = start;
    loop {
        let before = out.len();
        let mut next = offset;
        {
            let record: &mut dyn FnMut(DirEntry, Option<Entry>) -> io::Result<usize> =
                &mut |dirent, entry| {
                    if out.len() - before >= batch {
                        return Ok(0);
                    }
                    assert_ne!(dirent.type_, libc::DT_UNKNOWN as u32);
                    if let Some(entry) = &entry {
                        assert_plus_matches_lookup(image, &ctx, dir, &dirent, entry)?;
                    } else {
                        let name = std::ffi::CString::new(dirent.name).unwrap();
                        let lookup = image.lookup(&ctx, dir, &name)?;
                        let (attr, _) = image.getattr(&ctx, lookup.inode, None)?;
                        assert_eq!(dirent.ino, lookup.inode, "{name:?}");
                        assert_eq!(dirent.ino, attr.st_ino, "{name:?}");
                        assert_eq!(dirent.type_, linux_iftodt(attr.st_mode), "{name:?}");
                    }
                    out.push((dirent.name.to_vec(), dirent.ino, dirent.type_));
                    next = dirent.offset;
                    Ok(1)
                };
            if plus {
                image.readdirplus(&ctx, dir, 0, 4096, offset, &mut |d, e| record(d, Some(e)))?;
            } else {
                image.readdir(&ctx, dir, 0, 4096, offset, &mut |d| record(d, None))?;
            }
        }
        if out.len() == before {
            return Ok(out);
        }
        assert!(next > offset);
        offset = next;
    }
}

fn listing_map(listing: &Listing) -> std::collections::BTreeMap<Vec<u8>, (u64, u32)> {
    let mut map = std::collections::BTreeMap::new();
    for (name, ino, d_type) in listing {
        let prev = map.insert(name.clone(), (*ino, *d_type));
        assert!(
            prev.is_none(),
            "duplicate {:?}",
            String::from_utf8_lossy(name)
        );
    }
    map
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn nydus_zero_message_open_and_opendir_follow_init_negotiation() -> io::Result<()> {
    use fuse_backend_rs::abi::fuse_abi::ROOT_ID;

    let (open, opendir) = (
        FsOptions::ZERO_MESSAGE_OPEN,
        FsOptions::ZERO_MESSAGE_OPENDIR,
    );
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let expected = b"zero message open payload";
    let ctx = Context::new();
    for version in ["5", "6"] {
        let temp = tempfile::tempdir()?;
        let (boot, cfg) = build_nydus_fixture(&tool, &temp, expected, &["--fs-version", version]);
        let image = NydusImage::new(boot, cfg, "", None, None).unwrap();
        let file = image.lookup(&ctx, ROOT_ID, c"hello.txt")?.inode;

        // Negotiation does not depend on the RAFS version, so walk the states
        // once. `None` checks the state before init; the trailing empty set
        // checks that re-init clears both latches.
        if version == "5" {
            let states = [
                None,
                Some(FsOptions::empty()),
                Some(open),
                Some(opendir),
                Some(open | opendir),
                Some(FsOptions::empty()),
            ];
            for caps in states {
                if let Some(caps) = caps {
                    assert_eq!(image.init(caps)? & (open | opendir), caps);
                }
                let latched = caps.unwrap_or_else(FsOptions::empty);
                let res = image.open(&ctx, file, 0, 0);
                if latched.contains(open) {
                    assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::ENOSYS));
                } else {
                    assert_eq!(res?, (None, OpenOptions::KEEP_CACHE, None), "{caps:?}");
                }
                let res = image.opendir(&ctx, ROOT_ID, 0);
                if latched.contains(opendir) {
                    assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::ENOSYS));
                } else {
                    assert_eq!(res?, (None, OpenOptions::empty()), "{caps:?}");
                }
            }
        }

        // With both latched the kernel sends fh=0, which reads must ignore.
        image.init(open | opendir)?;
        assert_eq!(
            image.open(&ctx, file, 0, 0).unwrap_err().raw_os_error(),
            Some(libc::ENOSYS)
        );
        assert_eq!(
            read_range(&image, 0, expected.len() as u32, usize::MAX)?,
            expected
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn nydus_readdir_reports_accurate_d_type_and_paginates() -> io::Result<()> {
    use fuse_backend_rs::abi::fuse_abi::ROOT_ID;
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::symlink;

    const DIR: u32 = libc::DT_DIR as u32;
    const REG: u32 = libc::DT_REG as u32;

    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    for version in ["5", "6"] {
        let temp = tempdir_for_whiteout_fixture()?;
        let source = temp.path().join("source");
        let subdir = source.join("subdir");
        fs::create_dir_all(&subdir)?;
        symlink("hello.txt", source.join("link.txt"))?;
        let fifo = CString::new(source.join("pipe.fifo").as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o644) }, 0);
        let has_whiteout = make_whiteout_fixture(&source.join("whiteout_chr"));

        // A hardlink pair plus enough entries to span multiple 4 KiB RAFS v6
        // directory blocks in a non-root directory.
        fs::write(subdir.join("orig.txt"), b"hardlink target")?;
        fs::hard_link(subdir.join("orig.txt"), subdir.join("hardlink.txt"))?;
        for i in 0..220 {
            fs::write(subdir.join(format!("entry_{i:03}.txt")), b"x")?;
        }

        let (boot, cfg) = build_nydus_fixture(
            &tool,
            &temp,
            b"dtype payload",
            &["--fs-version", version, "--whiteout-spec", "none"],
        );
        let image = NydusImage::new(boot, cfg, "", None, None).unwrap();
        let ctx = Context::new();
        let subdir_ino = image.lookup(&ctx, ROOT_ID, c"subdir")?.inode;

        let mut root_types = vec![
            (".", DIR),
            ("..", DIR),
            ("hello.txt", REG),
            ("link.txt", libc::DT_LNK as u32),
            ("pipe.fifo", libc::DT_FIFO as u32),
            ("subdir", DIR),
        ];
        if has_whiteout {
            root_types.push(("whiteout_chr", libc::DT_CHR as u32));
            let wh = image.lookup(&ctx, ROOT_ID, c"whiteout_chr")?;
            assert_eq!(wh.attr.st_mode & libc::S_IFMT, libc::S_IFCHR);
            assert_eq!(wh.attr.st_rdev, 0);
        }

        for (dir, batch) in [(ROOT_ID, 2), (subdir_ino, 17)] {
            let seq = paginate(&image, dir, 0, batch, false)?;
            assert_eq!(
                paginate(&image, dir, 0, batch, true)?,
                seq,
                "v{version} {dir}"
            );
            // Resuming from offset 1 skips exactly the first entry.
            for plus in [false, true] {
                let resumed = paginate(&image, dir, 1, batch, plus)?;
                assert_eq!(resumed, seq[1..], "v{version} {dir} plus={plus}");
            }

            let map = listing_map(&seq);
            assert_eq!(map[&b"."[..]], (dir, DIR), "v{version} {dir}");
            assert_eq!(map[&b".."[..]], (ROOT_ID, DIR), "v{version} {dir}");
            if dir == ROOT_ID {
                let types: Vec<_> = map
                    .iter()
                    .map(|(name, v)| (std::str::from_utf8(name).unwrap(), v.1))
                    .collect();
                root_types.sort();
                assert_eq!(types, root_types, "v{version}");
            } else {
                assert_eq!(seq.len(), 224, "v{version} subdir entry count");
                let orig = map[&b"orig.txt"[..]];
                assert_eq!(orig.1, REG);
                assert_eq!(map[&b"hardlink.txt"[..]], orig, "v{version} hardlink");
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_corrupted_zero_nid_dirent_returns_eio_without_panicking() -> io::Result<()> {
    use fuse_backend_rs::abi::fuse_abi::ROOT_ID;

    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    let broken_dir = source.join("broken_dir");
    fs::create_dir_all(&broken_dir)?;
    let target_name = "corrupt_target_entry.txt";
    fs::write(broken_dir.join(target_name), b"corrupt target")?;

    let expected = b"healthy root file";
    let (boot, cfg) = build_nydus_fixture(&tool, &temp, expected, &["--fs-version", "6"]);
    let ctx = Context::new();

    // Locate the intact directory and target child's on-disk RAFS v6 NID.
    let (broken_ino, target_nid) = {
        let image = NydusImage::new(&boot, &cfg, "", None, None).unwrap();
        let dir_ino = image.lookup(&ctx, ROOT_ID, c"broken_dir")?.inode;
        let child_ino = image
            .lookup(&ctx, dir_ino, c"corrupt_target_entry.txt")?
            .inode;
        assert_ne!(child_ino, 0);
        (dir_ino, child_ino)
    };

    // Corrupt only target_name's 12-byte RafsV6Dirent { e_nid: u64, e_nameoff: u16,
    // e_file_type: u8 (EROFS_FT_REG_FILE = 1), e_reserved: u8 (0) } by zeroing e_nid.
    // Small RAFS v6 directories can be inlined after their inode rather than 4 KiB
    // block-aligned, so locate the dirent relative to the directory data start.
    let mut bytes = fs::read(&boot)?;
    let name_bytes = target_name.as_bytes();
    let mut patched = 0usize;
    let mut search_from = 0usize;
    while let Some(rel) = bytes[search_from..]
        .windows(name_bytes.len())
        .position(|w| w == name_bytes)
    {
        let name_pos = search_from + rel;
        search_from = name_pos + 1;
        let scan_start = name_pos.saturating_sub(4096);
        for pos in scan_start..name_pos.saturating_sub(11) {
            if bytes[pos..pos + 8] != target_nid.to_le_bytes()
                || bytes[pos + 10] != 1
                || bytes[pos + 11] != 0
            {
                continue;
            }
            let name_off = u16::from_le_bytes([bytes[pos + 8], bytes[pos + 9]]) as usize;
            let Some(dir_start) = name_pos.checked_sub(name_off) else {
                continue;
            };
            if pos < dir_start || (pos - dir_start) % 12 != 0 || dir_start + 12 > name_pos {
                continue;
            }
            let first_name_off =
                u16::from_le_bytes([bytes[dir_start + 8], bytes[dir_start + 9]]) as usize;
            if first_name_off >= 12 && first_name_off % 12 == 0 && pos < dir_start + first_name_off
            {
                bytes[pos..pos + 8].fill(0);
                patched += 1;
            }
        }
    }
    assert_eq!(
        patched, 1,
        "expected exactly one v6 dirent match to corrupt"
    );
    fs::write(&boot, bytes)?;

    let image = NydusImage::new(&boot, &cfg, "", None, None).unwrap();
    let err = image
        .readdir(&ctx, broken_ino, 0, 4096, 0, &mut |_| Ok(1))
        .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EIO));

    let err = image
        .readdirplus(&ctx, broken_ino, 0, 4096, 0, &mut |_, _| Ok(1))
        .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EIO));

    // Subsequent healthy requests on the same mounted image must still succeed.
    let mut root_names = Vec::new();
    image.readdir(&ctx, ROOT_ID, 0, 4096, 0, &mut |entry| {
        root_names.push(entry.name.to_vec());
        Ok(1)
    })?;
    assert!(root_names.contains(&b"hello.txt".to_vec()));
    assert!(root_names.contains(&b"broken_dir".to_vec()));
    assert_eq!(
        read_range(&image, 0, expected.len() as u32, usize::MAX)?,
        expected
    );
    Ok(())
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v5_unreadable_dirent_inode_degrades_readdir_to_dt_unknown() -> io::Result<()> {
    use fuse_backend_rs::abi::fuse_abi::ROOT_ID;
    use std::collections::BTreeMap;

    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    for dir in ["a", "b"] {
        fs::create_dir_all(source.join(dir))?;
        fs::write(source.join(dir).join("peer.txt"), b"peer")?;
    }
    fs::write(source.join("a/shared.txt"), b"shared")?;
    fs::hard_link(source.join("a/shared.txt"), source.join("b/shared.txt"))?;
    let (boot, cfg) = build_nydus_fixture(&tool, &temp, b"hello", &["--fs-version", "5"]);
    let ctx = Context::new();
    let shared_ino = {
        let image = NydusImage::new(&boot, &cfg, "", None, None).unwrap();
        let a = image.lookup(&ctx, ROOT_ID, c"a")?.inode;
        image.lookup(&ctx, a, c"shared.txt")?.inode
    };

    // Clear the inode table slot of the shared inode number. Directory walks
    // reach children through their own slots, so the hardlink whose slot is not
    // `shared_ino` stays listable while its inode number no longer resolves.
    // RafsV5SuperBlock::s_inode_table_offset is at byte 32; slot i is at (i - 1) * 4.
    let mut bytes = fs::read(&boot)?;
    let table = u64::from_le_bytes(bytes[32..40].try_into().unwrap()) as usize;
    let slot = table + (shared_ino as usize - 1) * 4;
    assert_ne!(bytes[slot..slot + 4], [0u8; 4]);
    bytes[slot..slot + 4].fill(0);
    fs::write(&boot, bytes)?;

    let image = NydusImage::new(&boot, &cfg, "", None, None).unwrap();
    let mut listable = 0;
    for name in [c"a", c"b"] {
        let dir = image.lookup(&ctx, ROOT_ID, name)?.inode;
        let mut types = BTreeMap::new();
        let res = image.readdir(&ctx, dir, 0, 4096, 0, &mut |entry| {
            types.insert(entry.name.to_vec(), entry.type_);
            Ok(1)
        });
        if res.is_err() {
            // This directory holds the hardlink whose own slot was cleared.
            continue;
        }
        listable += 1;
        let types: Vec<_> = types.into_iter().collect();
        assert_eq!(
            types,
            [
                (b".".to_vec(), libc::DT_DIR as u32),
                (b"..".to_vec(), libc::DT_DIR as u32),
                (b"peer.txt".to_vec(), libc::DT_REG as u32),
                (b"shared.txt".to_vec(), libc::DT_UNKNOWN as u32),
            ],
            "{name:?}"
        );
        // readdirplus must return an Entry for every name, so it still fails.
        assert!(image
            .readdirplus(&ctx, dir, 0, 4096, 0, &mut |_, _| Ok(1))
            .is_err());
    }
    assert_eq!(listable, 1);
    Ok(())
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_batched_sha256_backfills_individual_files() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    let chunks = tempfile::tempdir_in(&root).unwrap();
    let index = tempfile::tempdir_in(&root).unwrap();
    let db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
    let expected = b"second file in the compressed batch";
    fs::create_dir(root.path().join("source")).unwrap();
    fs::write(root.path().join("source/first"), b"another batched file").unwrap();
    let (boot, cfg) = build_nydus_fixture(
        &tool,
        &root,
        expected,
        &[
            "--fs-version",
            "6",
            "--features",
            "blob-toc",
            "--digester",
            "sha256",
            "--compressor",
            "zstd",
            "--batch-size",
            "0x4000",
        ],
    );
    let image = NydusImage::new(
        &boot,
        &cfg,
        "",
        Some((db.clone(), Arc::new(IndexDB::open(index.path()).unwrap()))),
        None,
    )
    .unwrap();
    assert_eq!(
        read_range(&image, 4, 8, usize::MAX).unwrap(),
        &expected[4..12]
    );
    drop(image);
    assert!(db
        .has_chunk(&CheckSum::from_data(expected, CheckSumMethod::Sha256))
        .unwrap());
}

#[test]
#[ignore = "requires tar and nydus-image v2.4.0"]
fn v6_rejects_tarfs_at_mount() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::write(dir.join("hello.txt"), b"tarfs").unwrap();
    assert!(Command::new("tar")
        .current_dir(dir)
        .args(["-cf", "layer.tar", "hello.txt"])
        .status()
        .unwrap()
        .success());
    assert!(Command::new(tool)
        .current_dir(dir)
        .args([
            "create",
            "--type",
            "tar-tarfs",
            "--fs-version",
            "6",
            "--bootstrap",
            "boot",
            "--blob-dir",
            ".",
            "layer.tar"
        ])
        .status()
        .unwrap()
        .success());
    fs::write(
        dir.join("cfg"),
        serde_json::json!({"type":"localfs","localfs":{"dir":dir}}).to_string(),
    )
    .unwrap();
    let error = NydusImage::new(dir.join("boot"), dir.join("cfg"), "", None, None)
        .err()
        .expect("tarfs is outside the native v6 profile");
    assert_eq!(
        error.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::Unsupported
    );
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn rafs_shared_reads_reuse_only_the_aligned_block() {
    use std::os::unix::fs::FileExt;

    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let chunk = 1 << 20;
    let data: Vec<u8> = (1..=5)
        .flat_map(|n| std::iter::repeat_n(n, chunk))
        .collect();
    for version in ["5", "6"] {
        let root = tempfile::tempdir().unwrap();
        let mut options = vec![
            "--fs-version",
            version,
            "--compressor",
            "none",
            "--digester",
            "sha256",
            "--chunk-size",
            "0x100000",
        ];
        if version == "6" {
            options.extend(["--features", "blob-toc"]);
        }
        let (boot, cfg) = build_nydus_fixture(&tool, &root, &data, &options);
        let blob = boot.parent().unwrap().join(&fixture_blobs(&root)[0]);
        assert!(fs::read(&blob).unwrap().starts_with(&data));
        let chunks = tempfile::tempdir_in(&root).unwrap();
        let index = tempfile::tempdir_in(&root).unwrap();
        let db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
        let index = Arc::new(IndexDB::open(index.path()).unwrap());
        let image = NydusImage::new(&boot, &cfg, "", Some((db.clone(), index)), None)
            .unwrap()
            .with_origin_verification(true);
        let read = |n: usize| read_range(&image, (n * chunk) as u64, 1, usize::MAX);
        assert_eq!(read(2).unwrap(), [3]);

        // Only the first 4 MiB should have been fetched. Damage the origin
        // on both sides of that boundary after the initial interior read.
        let file = fs::OpenOptions::new().write(true).open(blob).unwrap();
        for n in [0, 3, 4] {
            file.write_all_at(&[0], (n * chunk) as u64).unwrap();
        }
        assert_eq!(read(0).unwrap(), [1]);
        assert_eq!(read(3).unwrap(), [4]);
        assert_eq!(read(4).unwrap_err().kind(), io::ErrorKind::InvalidData);
        drop(image);
        for (i, bytes) in data.chunks(chunk).enumerate() {
            let key = CheckSum::from_data(bytes, CheckSumMethod::Sha256);
            assert_eq!(db.has_chunk(&key).unwrap(), matches!(i, 0 | 2 | 3));
        }
    }
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn verified_read_recovers_after_origin_repair() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    for (version, offset) in [("5", 0), ("6", 0), ("6", 128 << 10)] {
        let root = tempfile::tempdir().unwrap();
        let mut data = vec![42; if offset == 0 { 1 << 20 } else { 2 * offset }];
        data[..offset].fill(13);
        let mut options = vec![
            "--fs-version",
            version,
            "--compressor",
            "none",
            "--digester",
            "sha256",
        ];
        if version == "6" {
            options.extend(["--features", "blob-toc"]);
        }
        if offset != 0 {
            options.extend(["--chunk-size", "0x20000"]);
        }
        let (boot, cfg) = build_nydus_fixture(&tool, &root, &data, &options);
        let blob = boot.parent().unwrap().join(&fixture_blobs(&root)[0]);
        let mut bytes = fs::read(&blob).unwrap();
        assert!(bytes.starts_with(&data));
        bytes[offset] ^= 1;
        fs::write(&blob, &bytes).unwrap();

        let cache = tempfile::tempdir_in(&root).unwrap();
        let chunks = tempfile::tempdir_in(&root).unwrap();
        let index = tempfile::tempdir_in(&root).unwrap();
        let db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
        let index = Arc::new(IndexDB::open(index.path()).unwrap());
        let open = |db| {
            NydusImage::new(
                &boot,
                &cfg,
                cache.path().to_str().unwrap(),
                Some((db, index.clone())),
                None,
            )
            .unwrap()
        };
        let expected = &data[offset..];
        let key = CheckSum::from_data(expected, CheckSumMethod::Sha256);
        let image = open(db.clone()).with_origin_verification(true);
        if offset != 0 {
            // The first read also fetches its damaged neighbor.
            assert_eq!(read_range(&image, 0, 1, usize::MAX).unwrap(), [13]);
        }
        let read = |image: &NydusImage| read_range(image, offset as u64, 4096, usize::MAX);
        assert_eq!(read(&image).unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert!(!db.has_chunk(&key).unwrap());
        bytes[offset] ^= 1;
        fs::write(&blob, bytes).unwrap();
        assert_eq!(read(&image).unwrap(), &expected[..4096]);
        drop(image);
        assert_eq!(db.get_chunk(&key).unwrap().unwrap(), expected);

        // A default reader with a fresh DB must not inherit rejected bytes.
        let fresh = tempfile::tempdir_in(&root).unwrap();
        let fresh = Arc::new(ChunkDB::new(fresh.path()).unwrap());
        let image = open(fresh.clone());
        assert_eq!(read(&image).unwrap(), &expected[..4096]);
        drop(image);
        assert_eq!(fresh.get_chunk(&key).unwrap().unwrap(), expected);
    }
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_native_reader_recovers_from_damaged_filecache() {
    use std::os::unix::fs::FileExt;
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    let data = b"native v6 filecache data";
    let (boot, cfg) = build_nydus_fixture(
        &tool,
        &root,
        data,
        &[
            "--fs-version",
            "6",
            "--features",
            "blob-toc",
            "--compressor",
            "none",
        ],
    );
    let cache = tempfile::tempdir_in(&root).unwrap();
    let path = cache
        .path()
        .join("rafs-v6")
        .join(&fixture_blobs(&root)[0])
        .with_extension("blob.data");
    let read = || {
        let image =
            NydusImage::new(&boot, &cfg, cache.path().to_str().unwrap(), None, None).unwrap();
        assert_eq!(read_range(&image, 0, 100, usize::MAX).unwrap(), data);
        // Native filecache writes run asynchronously.
        let start = Instant::now();
        while !fs::read(&path).unwrap().starts_with(data) {
            assert!(start.elapsed() < Duration::from_secs(3));
            thread::sleep(Duration::from_millis(10));
        }
    };
    read();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all_at(b"X", 0)
        .unwrap();
    read();
}
