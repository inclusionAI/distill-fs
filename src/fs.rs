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
    use fuse_backend_rs::api::server::Server as FuseServer;
    use fuse_backend_rs::transport::{FuseChannel, FuseSession, Writer};
    use signal::trap::Trap;
    use signal::Signal;
    use std::io;
    use std::path::PathBuf;
    use std::sync::Arc;
    use tracing::{error, info};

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

        fn svc_loop(&mut self) -> anyhow::Result<()> {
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

        pub fn run(mut self) -> anyhow::Result<()> {
            self.svc_loop()
        }
    }

    pub(crate) fn mount_signals() -> Trap {
        Trap::trap(&[Signal::SIGTERM, Signal::SIGINT])
    }

    pub fn mount_fs<T>(fs: T, mountpoint: &str, worker_num: u32) -> anyhow::Result<()>
    where
        T: fuse_backend_rs::api::filesystem::FileSystem + Send + Sync + 'static,
    {
        let path_buf = PathBuf::from(mountpoint.to_string());
        let mut session = FuseSession::new(path_buf.as_path(), "distill_fs", "distill_fs", true)?;
        session.set_allow_other(true);
        session.mount()?;
        let trap = mount_signals();
        let server = Arc::new(FuseServer::new(fs));
        let workers = (0..worker_num)
            .map(|_| Worker::new(&session, server.clone()))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let handles: Vec<_> = workers
            .into_iter()
            .map(|worker| std::thread::spawn(move || worker.run()))
            .collect();
        while !handles.iter().all(|h| h.is_finished()) {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
            if trap.wait(deadline).is_some() {
                info!(mnt = display(mountpoint), "Unmounting filesystem");
                session.wake()?;
                break;
            }
        }
        for handle in handles {
            if let Err(e) = handle
                .join()
                .map_err(|_| anyhow::anyhow!("FUSE worker panicked"))?
            {
                error!(err = debug(e), "FUSE worker exited");
            }
        }
        Ok(())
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
