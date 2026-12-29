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

use std::collections::HashMap;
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
use fuse_backend_rs::api::filesystem::{Context, FileSystem, ZeroCopyWriter};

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

struct MockRegistry {
    addr: std::net::SocketAddr,
    requests: Arc<std::sync::Mutex<Vec<(String, u64, u64)>>>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockRegistry {
    fn start(blobs: HashMap<String, Arc<std::sync::Mutex<Vec<u8>>>>) -> Self {
        use std::io::{BufRead, BufReader};
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicBool, Ordering};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();

        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let req_log = Arc::clone(&requests);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_flag.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        let mut req_line = String::new();
                        if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
                            continue;
                        }
                        let path = req_line.split_whitespace().nth(1).unwrap_or("").to_string();
                        let mut range_hdr = None;
                        loop {
                            let mut line = String::new();
                            if reader.read_line(&mut line).unwrap_or(0) == 0
                                || line == "\r\n"
                                || line == "\n"
                            {
                                break;
                            }
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("range") {
                                    range_hdr = Some(v.trim().to_string());
                                }
                            }
                        }
                        let Some(blob_hex) = path.strip_prefix("/v2/test/v6/blobs/sha256:") else {
                            let _ = stream.write_all(
                                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            );
                            continue;
                        };
                        let Some(blob) = blobs.get(blob_hex) else {
                            let _ = stream.write_all(
                                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            );
                            continue;
                        };
                        let payload = blob.lock().unwrap().clone();
                        let (start, end) = range_hdr
                            .as_deref()
                            .and_then(|v| v.strip_prefix("bytes="))
                            .and_then(|v| v.split_once('-'))
                            .map(|(s, e)| (s.parse::<u64>().unwrap(), e.parse::<u64>().unwrap()))
                            .unwrap();
                        req_log
                            .lock()
                            .unwrap()
                            .push((blob_hex.to_string(), start, end));
                        let slice = &payload[start as usize..=end as usize];
                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            payload.len(),
                            slice.len()
                        );
                        let _ = stream.write_all(header.as_bytes());
                        let _ = stream.write_all(slice);
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            addr,
            requests,
            stop,
            handle: Some(handle),
        }
    }

    fn take_requests(&self) -> Vec<(String, u64, u64)> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

impl Drop for MockRegistry {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn read_named_file(
    image: &NydusImage,
    name: &std::ffi::CStr,
    offset: u64,
    len: u32,
) -> io::Result<Vec<u8>> {
    let ctx = Context::new();
    let entry = image.lookup(&ctx, fuse_backend_rs::abi::fuse_abi::ROOT_ID, name)?;
    let mut writer = VecWriter {
        data: Vec::new(),
        limit: usize::MAX,
        ..Default::default()
    };
    let n = image.read(&ctx, entry.inode, 0, &mut writer, len, offset, None, 0)?;
    assert_eq!(n, writer.data.len());
    Ok(writer.data)
}

fn write_dragonfly_registry_cfg(
    path: &Path,
    registry_addr: std::net::SocketAddr,
    runtime_dir: &Path,
) {
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let scheduler_addr = closed.local_addr().unwrap();
    drop(closed);
    fs::write(
        path,
        serde_json::json!({
            "type": "registry",
            "registry": {
                "scheme": "http",
                "host": registry_addr.to_string(),
                "repo": "test/v6",
                "runtime_dir": runtime_dir,
                "dragonfly": {
                    "scheduler_endpoint": format!("http://{scheduler_addr}"),
                    "request_timeout": "2s",
                    "request_read_timeout": "200ms",
                    "max_retries": 0
                },
                "fallback": {
                    "request_timeout": "5s",
                    "request_read_timeout": "2s",
                    "max_retries": 0,
                    "rate_limit": 200
                }
            }
        })
        .to_string(),
    )
    .unwrap();
}

fn pseudo_random_bytes(len: usize, mut seed: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        out.push((seed >> 33) as u8);
    }
    out
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_general_matches_native_across_4mib_batch_and_traces_requests() {
    use distill_fs::backend::CHUNK_SIZE;

    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let artifacts = root.path().join("artifacts");
    fs::create_dir_all(&source).unwrap();
    fs::create_dir_all(&artifacts).unwrap();

    // Place ~4 MiB minus 16 KiB of incompressible data ahead of two batched
    // files so the compressed batch straddles the 4 MiB ReadAhead boundary.
    let pad_len = CHUNK_SIZE - (16 << 10);
    let pad = pseudo_random_bytes(pad_len, 1);
    let batch_a = pseudo_random_bytes(24 << 10, 2);
    let batch_b = pseudo_random_bytes(24 << 10, 3);
    fs::write(source.join("00_pad.bin"), &pad).unwrap();
    fs::write(source.join("zz_batch_a.bin"), &batch_a).unwrap();
    fs::write(source.join("zz_batch_b.bin"), &batch_b).unwrap();

    let boot = artifacts.join("bootstrap");
    let output_json = root.path().join("build.json");
    let status = Command::new(&tool)
        .args([
            "create",
            "--fs-version",
            "6",
            "--features",
            "blob-toc",
            "--compressor",
            "zstd",
            "--digester",
            "blake3",
            "--chunk-size",
            "0x100000",
            "--batch-size",
            "0x10000",
            "--bootstrap",
            boot.to_str().unwrap(),
            "--blob-dir",
            artifacts.to_str().unwrap(),
            "--output-json",
            output_json.to_str().unwrap(),
            source.to_str().unwrap(),
        ])
        .status()
        .unwrap();
    assert!(status.success(), "nydus-image create failed");

    let blob_id = fixture_blobs(&root)[0].clone();
    let blob_bytes = fs::read(artifacts.join(&blob_id)).unwrap();
    let blob_size = blob_bytes.len() as u64;
    assert!(
        blob_size > CHUNK_SIZE as u64,
        "blob size {blob_size} must exceed 4 MiB"
    );

    let local_cfg = root.path().join("localfs.json");
    fs::write(
        &local_cfg,
        serde_json::json!({"type": "localfs", "localfs": {"dir": artifacts}}).to_string(),
    )
    .unwrap();

    let shared_blob = Arc::new(std::sync::Mutex::new(blob_bytes.clone()));
    let mut blob_map = HashMap::new();
    blob_map.insert(blob_id.clone(), Arc::clone(&shared_blob));
    let registry = MockRegistry::start(blob_map);
    let runtime_dir = tempfile::tempdir_in(&root).unwrap();
    let df_cfg = root.path().join("dragonfly.json");
    write_dragonfly_registry_cfg(&df_cfg, registry.addr, runtime_dir.path());

    // Reference native v6 reader.
    let native = NydusImage::new(&boot, &local_cfg, "", None, None).unwrap();
    assert_eq!(
        read_named_file(&native, c"zz_batch_b.bin", 0, batch_b.len() as u32).unwrap(),
        batch_b
    );
    assert_eq!(
        read_named_file(&native, c"zz_batch_a.bin", 0, batch_a.len() as u32).unwrap(),
        batch_a
    );
    assert_eq!(
        read_named_file(&native, c"00_pad.bin", 0, 4096).unwrap(),
        &pad[..4096]
    );

    // Cold-cache GeneralV6Reader via Dragonfly SDK backend + ChunkDB enabled.
    let chunks = tempfile::tempdir_in(&root).unwrap();
    let index = tempfile::tempdir_in(&root).unwrap();
    let db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
    let idx = Arc::new(IndexDB::open(index.path()).unwrap());
    let general = NydusImage::new(&boot, &df_cfg, "", Some((db.clone(), idx)), None).unwrap();
    assert_eq!(
        read_named_file(&general, c"zz_batch_b.bin", 0, batch_b.len() as u32).unwrap(),
        batch_b
    );

    let reqs = registry.take_requests();
    assert!(
        reqs.iter().all(|(id, _, _)| id == &blob_id),
        "unexpected blob requests: {reqs:?}"
    );
    // Exact-range metadata fetches (blob.meta, ToC, digest table) are smaller
    // than 4 MiB and do not start at offset 0.
    let meta_reqs: Vec<_> = reqs
        .iter()
        .filter(|(_, start, end)| {
            let len = end - start + 1;
            len < CHUNK_SIZE as u64 && *end < blob_size && (*start % CHUNK_SIZE as u64 != 0)
        })
        .collect();
    assert!(
        meta_reqs.len() >= 3,
        "expected blob.meta, toc, and digest metadata fetches via GeneralBackend, got {reqs:?}"
    );
    // The batch straddles 4 MiB, so ReadAhead must issue aligned 4 MiB reads
    // covering both block 0 and block 1 through GeneralBackend.
    let block_size = CHUNK_SIZE as u64;
    assert!(
        reqs.iter().any(|(_, s, e)| *s == 0 && *e == block_size - 1),
        "expected 4 MiB block-0 payload fetch via GeneralBackend, got {reqs:?}"
    );
    assert!(
        reqs.iter()
            .any(|(_, s, e)| *s == block_size && *e == (blob_size - 1).min(2 * block_size - 1)),
        "expected 4 MiB block-1 payload fetch via GeneralBackend, got {reqs:?}"
    );

    // Reading the sibling chunk in the same batch reuses the cached ReadAhead
    // blocks without issuing another backend request.
    assert_eq!(
        read_named_file(&general, c"zz_batch_a.bin", 128, 4096).unwrap(),
        &batch_a[128..128 + 4096]
    );
    assert!(
        registry.take_requests().is_empty(),
        "sibling batched chunk should hit in-memory ReadAhead blocks"
    );
    assert_eq!(
        read_named_file(&general, c"00_pad.bin", 0, 4096).unwrap(),
        &pad[..4096]
    );
    assert!(
        registry.take_requests().is_empty(),
        "pad prefix in block 0 should hit in-memory ReadAhead block"
    );
    drop(general);

    // Only requested logical chunks enter ChunkDB; untouched chunks fetched
    // into ReadAhead (e.g. second 1 MiB chunk of 00_pad.bin) stay out of ChunkDB.
    assert!(db
        .has_chunk(&CheckSum::from_data(&batch_b, CheckSumMethod::Blake3))
        .unwrap());
    assert!(db
        .has_chunk(&CheckSum::from_data(&batch_a, CheckSumMethod::Blake3))
        .unwrap());
    assert!(!db
        .has_chunk(&CheckSum::from_data(
            &pad[1 << 20..2 << 20],
            CheckSumMethod::Blake3
        ))
        .unwrap());

    // Cold-cache GeneralV6Reader with ChunkDB disabled validates against the
    // authenticated digest table and detects origin corruption.
    let no_db = NydusImage::new(&boot, &df_cfg, "", None, None).unwrap();
    assert_eq!(
        read_named_file(&no_db, c"zz_batch_b.bin", 0, batch_b.len() as u32).unwrap(),
        batch_b
    );
    assert!(!registry.take_requests().is_empty());
    drop(no_db);

    // Flip a payload byte in the first uncompressed/compressed block; a cold
    // ChunkDB-disabled mount must reject the damaged chunk on digest mismatch.
    shared_blob.lock().unwrap()[0] ^= 0xff;
    let damaged = NydusImage::new(&boot, &df_cfg, "", None, None).unwrap();
    let err = read_named_file(&damaged, c"00_pad.bin", 0, 4096).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
    // Restore blob for clean teardown.
    *shared_blob.lock().unwrap() = blob_bytes;
}

#[test]
#[ignore = "requires nydus-image v2.4.0"]
fn v6_general_reads_unauthenticated_and_multi_blob_without_backfill() {
    let tool = std::env::var("DISTILL_FS_NYDUS_IMAGE").unwrap();
    let root = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir_in(&root).unwrap();
    let child = tempfile::tempdir_in(&root).unwrap();
    let a = vec![b'a'; 65536];
    let b = vec![b'b'; 65536];
    let expected = [&a[..], &b, &a].concat();
    let mut options = vec![
        "--fs-version",
        "6",
        "--chunk-size",
        "0x10000",
        "--compressor",
        "zstd",
    ];
    let (base, _) = build_nydus_fixture(&tool, &parent, &a, &options);
    options.extend(["--parent-bootstrap", base.to_str().unwrap()]);
    let (boot, local_cfg) = build_nydus_fixture(&tool, &child, &expected, &options);

    let parent_id = fixture_blobs(&parent)[0].clone();
    let child_blobs = fixture_blobs(&child);
    assert_eq!(child_blobs.len(), 2);
    fs::copy(
        base.parent().unwrap().join(&parent_id),
        boot.parent().unwrap().join(&parent_id),
    )
    .unwrap();

    let mut blob_map = HashMap::new();
    for id in &child_blobs {
        let bytes = fs::read(boot.parent().unwrap().join(id)).unwrap();
        blob_map.insert(id.clone(), Arc::new(std::sync::Mutex::new(bytes)));
    }
    let registry = MockRegistry::start(blob_map);
    let runtime_dir = tempfile::tempdir_in(&root).unwrap();
    let df_cfg = root.path().join("dragonfly.json");
    write_dragonfly_registry_cfg(&df_cfg, registry.addr, runtime_dir.path());

    // Compare native vs GeneralV6Reader (both localfs and Dragonfly registry)
    // with ChunkDB enabled and disabled on blobs lacking chunk digests.
    let native = NydusImage::new(&boot, &local_cfg, "", None, None).unwrap();
    let general_local = NydusImage::new_with_general_v6(&boot, &local_cfg, "", None, None).unwrap();
    let chunks = tempfile::tempdir_in(&root).unwrap();
    let index = tempfile::tempdir_in(&root).unwrap();
    let db = Arc::new(ChunkDB::new(chunks.path()).unwrap());
    let idx = Arc::new(IndexDB::open(index.path()).unwrap());
    let general_df = NydusImage::new(&boot, &df_cfg, "", Some((db.clone(), idx)), None).unwrap();

    for (offset, len) in [(0u64, 65536u32), (65530, 65550), (131070, 65540)] {
        let want = read_range(&native, offset, len, usize::MAX).unwrap();
        assert_eq!(
            read_range(&general_local, offset, len, usize::MAX).unwrap(),
            want
        );
        assert_eq!(
            read_range(&general_df, offset, len, usize::MAX).unwrap(),
            want
        );
    }
    // Both parent and child blobs must have been fetched through GeneralBackend.
    let reqs = registry.take_requests();
    for id in &child_blobs {
        assert!(
            reqs.iter().any(|(req_id, _, _)| req_id == id),
            "expected requests for blob {id}, got {reqs:?}"
        );
    }
    drop(general_df);
    // Unauthenticated blobs must never backfill into ChunkDB.
    for chunk in expected.chunks(65536) {
        assert!(!db
            .has_chunk(&CheckSum::from_data(chunk, CheckSumMethod::Blake3))
            .unwrap());
    }
}
