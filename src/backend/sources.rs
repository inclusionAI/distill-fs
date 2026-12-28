// SPDX-License-Identifier: Apache-2.0
//! Optional read-through for committed blobs. Never share registry credentials
//! or redirect signed URLs with the mirror.
use nydus_api::BackendConfigV2;
use nydus_storage::backend::{BackendResult, BlobReader};
use nydus_utils::metrics::BackendMetrics;
use reqwest::{
    blocking::{Client, RequestBuilder},
    Certificate, Identity, Method, StatusCode, Url,
};
use std::{
    env, fs,
    io::Read,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Default)]
struct Circuit {
    errors: u32,
    until: Option<Instant>,
    probing: bool,
}
impl Circuit {
    fn allow(&mut self) -> bool {
        if let Some(t) = self.until {
            if self.probing || Instant::now() < t {
                return false;
            }
            self.probing = true;
        }
        true
    }
    fn finish(&mut self, ok: bool, mirror: bool) {
        if self.until.is_some() && !self.probing {
            return;
        }
        if ok {
            *self = Self::default();
            return;
        }
        self.probing = false;
        self.errors = self.errors.saturating_add(1);
        // A stalled mirror must not consume a full timeout for each of
        // HEAD and several consecutive ranges of the same blob.
        if mirror || self.errors >= 3 {
            self.until = Some(Instant::now() + Duration::from_secs(5));
        }
    }
}
pub(crate) struct Sources(Vec<Source>);

// Try the same ordered sources for size and every range. Retain the original
// registry reader for token refresh, redirects, proxy policy and final errors.
struct OrderedReader {
    sources: Arc<Sources>,
    id: String,
    origin: Arc<dyn BlobReader>,
}

impl BlobReader for OrderedReader {
    fn blob_size(&self) -> BackendResult<u64> {
        if let Some(size) = self.sources.probe(|s, miss| s.size(&self.id, miss)) {
            return Ok(size);
        }
        self.origin.blob_size()
    }

    fn try_read(&self, buf: &mut [u8], offset: u64) -> BackendResult<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if let Some(n) = self
            .sources
            .probe(|s, miss| s.read(&self.id, offset, buf, miss))
        {
            return Ok(n);
        }
        self.origin.try_read(buf, offset)
    }

    fn metrics(&self) -> &BackendMetrics {
        self.origin.metrics()
    }
    fn retry_limit(&self) -> u8 {
        self.origin.retry_limit()
    }
}

struct Source {
    mirror: bool,
    circuit: Mutex<Circuit>,
    client: Client,
    base: String,
    host: String,
}

// Match sandboxd's single mirror followed by the current and optional prior
// shard. Invalid topology falls back to the original reader as a whole.
fn ordered_urls<'a>(cfg: &'a serde_json::Value, host: &str, repo: &str) -> Option<Vec<&'a str>> {
    let key = format!("{host}/{repo}");
    if !cfg["repositories"]
        .as_array()?
        .iter()
        .any(|entry| entry.as_str() == Some(&key))
    {
        return None;
    }
    let cache = cfg["mirrors"][host].as_str()?;
    let owners = cfg["routes"][&key].as_array()?;
    if owners.is_empty() || owners.len() > 2 {
        return None;
    }
    let mut routes = vec![cache];
    for owner in owners {
        let url = owner.as_str()?;
        if !routes.contains(&url) {
            routes.push(url);
        }
    }
    if routes.len() < 2 {
        return None;
    }
    Some(routes)
}

impl Sources {
    pub(crate) fn reader(
        self: &Arc<Self>,
        id: &str,
        origin: Arc<dyn BlobReader>,
    ) -> Arc<dyn BlobReader> {
        Arc::new(OrderedReader {
            sources: self.clone(),
            id: id.to_owned(),
            origin,
        })
    }

    pub(crate) fn from_config(backend: &BackendConfigV2) -> Option<Arc<Self>> {
        if backend.backend_type != "registry" {
            return None;
        }
        let registry = backend.registry.as_ref()?;
        let (host, repo) = (registry.host.as_str(), registry.repo.as_str());
        let path = env::var_os("SANDBOXD_PULL_CONFIG")?;
        let cfg: serde_json::Value = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
        let routes = ordered_urls(&cfg, host, repo)?;
        let read = |key: &str| fs::read(cfg[key].as_str()?).ok();
        let identity = Identity::from_pkcs8_pem(&read("cert")?, &read("key")?).ok()?;
        // During a topology change either owner can have its own trust root.
        let roots = Certificate::from_pem_bundle(&read("ca")?).ok()?;
        if roots.is_empty() {
            return None;
        }
        let mut builder = Client::builder()
            .use_native_tls()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .tls_built_in_root_certs(false);
        for root in roots {
            builder = builder.add_root_certificate(root);
        }
        let client = builder
            .identity(identity)
            .connect_timeout(Duration::from_millis(300))
            .build()
            .ok()?;
        let mut sources = Vec::with_capacity(routes.len());
        for (index, entry) in routes.into_iter().enumerate() {
            let url = Url::parse(entry).ok()?;
            if entry
                .strip_prefix("https://")?
                .contains(['/', '@', '?', '#', '\\'])
                || url.scheme() != "https"
                || url.path() != "/"
                || url.host_str().is_none()
            {
                return None;
            }

            sources.push(Source {
                mirror: index == 0,
                client: client.clone(),
                circuit: Mutex::default(),
                host: host.into(),
                base: format!("{url}v2/{repo}/blobs/sha256:"),
            });
        }
        Some(Arc::new(Self(sources)))
    }
    fn probe<T>(&self, mut f: impl FnMut(&Source, &mut bool) -> Option<T>) -> Option<T> {
        for src in &self.0 {
            if !src.circuit.lock().ok()?.allow() {
                continue;
            }
            let mut miss = false;
            let value = f(src, &mut miss);
            src.circuit
                .lock()
                .ok()?
                .finish(value.is_some() || miss, src.mirror);
            if value.is_some() {
                return value;
            }
        }
        None
    }
}
impl Source {
    fn request(&self, method: Method, id: &str) -> Option<RequestBuilder> {
        if id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let timeout = if !self.mirror {
            Duration::from_secs(3)
        } else if method == Method::HEAD {
            Duration::from_millis(500)
        } else {
            Duration::from_millis(1500)
        };
        Some(
            self.client
                .request(method, format!("{}{id}", self.base))
                .timeout(timeout)
                .header("Host", &self.host),
        )
    }
    fn size(&self, id: &str, miss: &mut bool) -> Option<u64> {
        let r = self.request(Method::HEAD, id)?.send().ok()?;
        *miss = r.status() == StatusCode::NOT_FOUND;
        if r.status() != StatusCode::OK
            || r.headers().get("docker-content-digest")? != format!("sha256:{id}").as_str()
        {
            return None;
        }
        r.headers()
            .get("content-length")?
            .to_str()
            .ok()?
            .parse()
            .ok()
    }
    fn read(&self, id: &str, offset: u64, buf: &mut [u8], miss: &mut bool) -> Option<usize> {
        let end = offset.checked_add(buf.len().checked_sub(1)? as u64)?;
        let mut r = self
            .request(Method::GET, id)?
            .header("Range", format!("bytes={offset}-{end}"))
            .send()
            .ok()?;
        *miss = r.status() == StatusCode::NOT_FOUND;
        if r.status() != StatusCode::PARTIAL_CONTENT
            || r.headers().get("docker-content-digest")? != format!("sha256:{id}").as_str()
        {
            return None;
        }
        let n = valid_range(
            r.headers().get("content-range")?.to_str().ok()?,
            offset,
            end,
            r.content_length()?,
        )?;
        r.read_exact(&mut buf[..n]).ok()?;
        Some(n)
    }
}

fn valid_range(value: &str, start: u64, end: u64, len: u64) -> Option<usize> {
    let (span, total) = value.strip_prefix("bytes ")?.split_once('/')?;
    let last = end.min(total.parse::<u64>().ok()?.checked_sub(1)?);
    if span != format!("{start}-{last}") || last.checked_sub(start)?.checked_add(1)? != len {
        return None;
    }
    len.try_into().ok()
}

#[test]
fn bounds() {
    assert_eq!(valid_range("bytes 3-5/6", 3, 7, 3), Some(3));
    for bad in ["bytes 0-2/8", "bytes 3-5/9", "bytes 3-5/0", "bytes 3-7/6"] {
        assert_eq!(valid_range(bad, 3, 7, 3), None);
    }
}

#[test]
fn stalled_mirror_skips_following_ranges_and_recovers() {
    let mut mirror = Circuit::default();
    let mut owner = Circuit::default();
    mirror.finish(false, true);
    assert!(!mirror.allow());
    owner.finish(false, false);
    assert!(owner.allow());
    mirror.until = Some(Instant::now());
    assert!(mirror.allow());
    assert!(!mirror.allow());
    mirror.finish(true, true);
    assert!(mirror.allow());
    for _ in 0..2 {
        owner.finish(false, false);
    }
    assert!(!owner.allow());
}

#[test]
fn route_order_matches_sandboxd() {
    let mut cfg = serde_json::json!({
        "repositories": ["origin/team/image"],
        "mirrors": {"origin": "https://mirror"},
        "routes": {"origin/team/image": ["https://new", "https://old"]},
    });
    let urls = |c: &serde_json::Value| {
        ordered_urls(c, "origin", "team/image").map(|routes| routes.join(","))
    };
    assert_eq!(
        urls(&cfg).as_deref(),
        Some("https://mirror,https://new,https://old")
    );
    assert!(ordered_urls(&cfg, "origin", "team/other").is_none());
    let key = "origin/team/image";
    cfg["routes"][key] = serde_json::json!(["https://new", "https://new"]);
    assert_eq!(urls(&cfg).as_deref(), Some("https://mirror,https://new"));
    for owners in [vec![], vec!["https://mirror"], vec!["a", "b", "c"]] {
        cfg["routes"][key] = serde_json::json!(owners);
        assert!(urls(&cfg).is_none());
    }
}
