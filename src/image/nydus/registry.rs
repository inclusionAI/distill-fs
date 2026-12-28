// SPDX-License-Identifier: Apache-2.0
//! RAFS v6's BlobDevice constructs its own backend from ConfigV2. The pinned
//! library has no reader injection API. Keep its filecache and authenticated
//! ToC path by feeding its http-proxy backend from a mount-local listener.
//! The Unix variant discards the blob ID, so it cannot serve layered images.

use crate::backend::sources::Sources;
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{header, Method, Request, Response, StatusCode};
use hyper_util::client::proxy::matcher::Matcher;
use hyper_util::rt::TokioIo;
use nydus_api::{BackendConfigV2, HttpProxyConfig};
use nydus_storage::backend::{BlobBackend, BlobReader};
use nydus_storage::device::BlobInfo;
use nydus_storage::factory::BlobFactory;
use std::collections::HashMap;
use std::convert::Infallible;
use std::io;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::runtime::{Builder, Runtime};

// Stop the listener and drain blocking work before dropping the readers.
// This also keeps blocking client destructors off Tokio's async workers.
pub(super) struct RegistryReads {
    _runtime: Runtime,
    _readers: Arc<Readers>,
    _origin: Arc<dyn BlobBackend>,
}

type Readers = HashMap<String, Arc<dyn BlobReader>>;
type Reply = Response<Full<Bytes>>;

impl RegistryReads {
    pub(super) fn install(config: &mut BackendConfigV2, blobs: &[Arc<BlobInfo>]) -> Option<Self> {
        let sources = Sources::from_config(config)?;
        match Self::start(config, blobs, &sources) {
            Ok((guard, http)) => {
                *config = BackendConfigV2 {
                    backend_type: "http-proxy".into(),
                    http_proxy: Some(http),
                    ..Default::default()
                };
                Some(guard)
            }
            Err(err) => {
                tracing::warn!(%err, "Optional registry sources unavailable, retaining origin");
                None
            }
        }
    }

    fn start(
        config: &BackendConfigV2,
        blobs: &[Arc<BlobInfo>],
        sources: &Arc<Sources>,
    ) -> io::Result<(Self, HttpProxyConfig)> {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let addr = format!("http://{}", listener.local_addr()?);
        // The upstream HTTP client inherits environment proxy settings.
        if Matcher::from_system()
            .intercept(&addr.parse().map_err(io::Error::other)?)
            .is_some()
        {
            return Err(io::Error::other("exclude 127.0.0.1 from the HTTP proxy"));
        }
        let path = format!("/{:032x}/", rand::random::<u128>());
        let origin = BlobFactory::new_backend(config, "distill_fs")?;
        let mut readers = Readers::new();
        for blob in blobs {
            let id = blob.blob_id();
            let original = origin
                .get_reader(&id)
                .map_err(crate::utils::new_std_io_error)?;
            readers.insert(format!("{path}{id}"), sources.reader(&id, original));
        }
        let readers = Arc::new(readers);
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(8)
            .thread_name("rafs-sources")
            .enable_all()
            .build()?;
        let listener = {
            let _enter = runtime.enter();
            TcpListener::from_std(listener)?
        };
        let keepalive = readers.clone();
        runtime.spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    continue;
                };
                let readers = readers.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req| serve(req, readers.clone()));
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        // The original reader owns its connection and retry budgets.
        let http = HttpProxyConfig {
            addr,
            path,
            connect_timeout: 1,
            ..Default::default()
        };
        Ok((
            Self {
                _runtime: runtime,
                _readers: keepalive,
                _origin: origin,
            },
            http,
        ))
    }
}

async fn serve(req: Request<Incoming>, readers: Arc<Readers>) -> Result<Reply, Infallible> {
    let Some(reader) = readers.get(req.uri().path()).cloned() else {
        return Ok(error(StatusCode::NOT_FOUND));
    };
    let range = match *req.method() {
        Method::HEAD => None,
        Method::GET => match req
            .headers()
            .get(header::RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(range)
        {
            Some(span) => Some(span),
            None => return Ok(error(StatusCode::RANGE_NOT_SATISFIABLE)),
        },
        _ => return Ok(error(StatusCode::METHOD_NOT_ALLOWED)),
    };
    let reply = tokio::task::spawn_blocking(move || -> Option<Reply> {
        let mut reply = Response::builder();
        let body = if let Some((offset, len)) = range {
            let mut data = vec![0; len];
            let n = reader.read(&mut data, offset).ok()?;
            if n == 0 || n > len {
                return None;
            }
            data.truncate(n);
            reply = reply.status(StatusCode::PARTIAL_CONTENT).header(
                header::CONTENT_RANGE,
                format!("bytes {offset}-{}/*", offset + (n - 1) as u64),
            );
            Bytes::from(data)
        } else {
            reply = reply.header(header::CONTENT_LENGTH, reader.blob_size().ok()?);
            Bytes::new()
        };
        reply.body(Full::new(body)).ok()
    })
    .await
    .ok()
    .flatten();
    Ok(reply.unwrap_or_else(|| error(StatusCode::BAD_GATEWAY)))
}

fn error(status: StatusCode) -> Reply {
    let mut reply = Response::new(Full::new(Bytes::new()));
    *reply.status_mut() = status;
    reply
}

fn range(header: &str) -> Option<(u64, usize)> {
    let (a, b) = header.strip_prefix("bytes=")?.split_once('-')?;
    let start = a.parse::<u64>().ok()?;
    let len = b.parse::<u64>().ok()?.checked_sub(start)?.checked_add(1)?;
    // Bound allocations even for malformed callers. BlobReader permits short
    // reads, so split larger native metadata reads into consecutive requests.
    Some((start, len.min(nydus_storage::RAFS_MAX_CHUNK_SIZE) as usize))
}

#[test]
fn bounded_ranges() {
    assert_eq!(range("bytes=8-11"), Some((8, 4)));
    assert_eq!(range("bytes=1-18446744073709551615"), Some((1, 16 << 20)));
    for invalid in [
        "bytes=6-2",
        "bytes=-1",
        "bytes=9-",
        "bytes=1-2,3-4",
        "bytes=0-18446744073709551615",
    ] {
        assert_eq!(range(invalid), None);
    }
}
