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
mod imp {
    use anyhow::{ensure, Context};
    use fuse_backend_rs::api::server::Server as FuseServer;
    use fuse_backend_rs::transport::{
        Error as TransportError, FuseChannel, FuseSession, FuseSessionExt, Writer,
    };
    use rustix::event::{poll, PollFd, PollFlags, Timespec};
    use rustix::fs::{open, Mode, OFlags};
    use signal::trap::Trap;
    use signal::Signal;
    use std::fs;
    use std::io;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;
    use std::sync::Arc;
    use std::thread::{self, JoinHandle};
    use std::time::{Duration, Instant};
    use tracing::info;

    type WorkerHandle = JoinHandle<Result<(), TransportError>>;

    pub struct Worker<T: fuse_backend_rs::api::filesystem::FileSystem + Send + Sync + 'static> {
        server: Arc<FuseServer<T>>,
        ch: FuseChannel,
    }

    impl<T: fuse_backend_rs::api::filesystem::FileSystem + Send + Sync + 'static> Worker<T> {
        pub fn new(session: &FuseSession, server: Arc<FuseServer<T>>) -> anyhow::Result<Self> {
            Ok(Self {
                server,
                ch: session.new_channel()?,
            })
        }

        pub fn run(mut self) -> Result<(), TransportError> {
            let ebadf = io::Error::from_raw_os_error(libc::EBADF);
            while let Some((reader, writer)) = self.ch.get_request()? {
                if let Err(e) =
                    self.server
                        .handle_message(reader, Writer::FuseDev(writer), None, None)
                {
                    match e {
                        fuse_backend_rs::Error::EncodeMessage(err)
                            if err.raw_os_error() == ebadf.raw_os_error() =>
                        {
                            break;
                        }
                        _ => continue,
                    }
                }
            }
            Ok(())
        }
    }

    pub(crate) fn mount_signals() -> Trap {
        Trap::trap(&[Signal::SIGTERM, Signal::SIGINT])
    }

    fn mount_id(path: &Path) -> Option<u64> {
        // O_PATH does not issue requests to the new FUSE server. Close this fd
        // immediately after reading the ID so it cannot keep the mount busy.
        let dir = open(path, OFlags::PATH | OFlags::CLOEXEC, Mode::empty()).ok()?;
        let info = fs::read_to_string(format!("/proc/self/fdinfo/{}", dir.as_raw_fd())).ok()?;
        info.lines()
            .find_map(|line| line.strip_prefix("mnt_id:")?.trim().parse().ok())
    }

    fn externally_unmounted(session: &FuseSession, id: Option<u64>, covered_dev: u64) -> bool {
        if let Some(id) = id {
            if let Some(mounts) = fs::read("/proc/self/mountinfo")
                .ok()
                .filter(|mounts| !mounts.is_empty())
            {
                let prefix = format!("{id} ");
                return !mounts
                    .split(|&c| c == b'\n')
                    .any(|line| line.starts_with(prefix.as_bytes()));
            }
        }
        // Without procfs, check whether the disconnected mount exposes its
        // underlying filesystem again. A still-mounted, aborted connection fails stat.
        let Some(file) = session.file() else {
            return false;
        };
        let mut fds = [PollFd::new(file, PollFlags::empty())];
        // Linux reports POLLERR on both unmount and connection abort. Only stat the
        // path after disconnection, so this thread never waits on its own workers.
        if poll(&mut fds, Some(&Timespec::default())) != Ok(1)
            || !fds[0].revents().contains(PollFlags::ERR)
        {
            return false;
        }
        match fs::metadata(session.mountpoint()) {
            Ok(dir) => dir.dev() == covered_dev,
            Err(e) => e.kind() == io::ErrorKind::NotFound,
        }
    }

    fn wait_for_shutdown(handles: &[WorkerHandle], trap: &Trap) -> Option<Signal> {
        while !handles.iter().any(JoinHandle::is_finished) {
            if let Some(signal) = trap.wait(Instant::now() + Duration::from_secs(1)) {
                return Some(signal);
            }
        }
        None
    }

    fn join_workers(handles: Vec<WorkerHandle>) -> anyhow::Result<()> {
        let mut result = Ok(());
        for handle in handles {
            result = match handle.join() {
                Ok(worker) => result.and(worker.map_err(anyhow::Error::from)),
                Err(_) => Err(anyhow::anyhow!("FUSE worker panicked")),
            };
        }
        result
    }

    pub fn mount_fs<T>(fs: T, mountpoint: &str, worker_num: u32) -> anyhow::Result<()>
    where
        T: fuse_backend_rs::api::filesystem::FileSystem + Send + Sync + 'static,
    {
        ensure!(worker_num > 0, "at least one FUSE worker is required");
        let mut session =
            FuseSession::new(Path::new(mountpoint), "distill_fs", "distill_fs", true)?;
        let covered_dev = fs::metadata(session.mountpoint())?.dev();
        session.set_allow_other(true);
        session.mount()?;
        let id = mount_id(session.mountpoint());
        let trap = mount_signals();
        let server = Arc::new(FuseServer::new(fs));
        let workers = (0..worker_num)
            .map(|_| Worker::new(&session, server.clone()))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let mut handles = Vec::with_capacity(workers.len());
        let started = workers.into_iter().try_for_each(|worker| {
            thread::Builder::new()
                .spawn(move || worker.run())
                .map(|handle| handles.push(handle))
        });
        let signal = if started.is_ok() {
            wait_for_shutdown(&handles, &trap)
        } else {
            None
        };
        if let Some(signal) = signal {
            info!(mnt = display(mountpoint), ?signal, "Unmounting filesystem");
        }
        let wake = session.wake();
        if let Err(e) = &wake {
            // Disconnect channels that could not be woken before joining them.
            session
                .umount()
                .with_context(|| format!("unmount after failing to wake FUSE workers: {e}"))?;
        }
        let joined = join_workers(handles);
        started.context("start FUSE worker")?;
        wake?;
        let unmounted = externally_unmounted(&session, id, covered_dev);
        if let Err(e) = joined {
            if !unmounted || !e.is::<TransportError>() {
                return Err(e);
            }
        }
        ensure!(
            signal.is_some() || unmounted,
            "FUSE worker exited while filesystem was still mounted"
        );
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::sync::mpsc;

        #[test]
        fn one_worker_failure_triggers_shutdown_and_survives_join() {
            let (wake, stop) = mpsc::channel();
            let failed =
                thread::spawn(|| Err(TransportError::SessionFailure("test failure".into())));
            let peer = thread::spawn(move || {
                stop.recv_timeout(Duration::from_secs(5))
                    .expect("supervisor did not stop the peer");
                Ok(())
            });
            let workers = vec![failed, peer];
            assert!(wait_for_shutdown(&workers, &Trap::trap(&[])).is_none());
            wake.send(()).expect("peer should still be serving");
            let err = join_workers(workers).unwrap_err();
            assert!(matches!(
                err.downcast_ref::<TransportError>(),
                Some(TransportError::SessionFailure(reason)) if reason == "test failure"
            ));
        }

        #[test]
        fn a_worker_panic_is_preserved_alongside_channel_errors() {
            let failed = thread::spawn(|| Err(TransportError::SessionFailure("closed".into())));
            let panic = thread::spawn(|| panic!("test worker panic"));
            assert!(join_workers(vec![failed, panic])
                .unwrap_err()
                .to_string()
                .contains("FUSE worker panicked"));
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod imp {
    pub fn mount_fs<T>(_fs: T, _mountpoint: &str, _worker_num: u32) -> anyhow::Result<()> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "mount is only supported on Linux",
        )
        .into())
    }
}

pub use imp::mount_fs;

#[cfg(target_os = "linux")]
pub(crate) use imp::mount_signals;
