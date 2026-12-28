// SPDX-License-Identifier: Apache-2.0
//! Optional read-through for committed blobs. Never share registry credentials
//! or redirect signed URLs with the mirror.
use nydus_api::BackendConfigV2;
use reqwest::{
    blocking::{Client, Response},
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
pub(crate) struct Sources {
    client: Client,
    host: String,
    endpoints: Vec<Source>,
}

struct Source {
    base: String,
    circuit: Mutex<Circuit>,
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
        for entry in routes {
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
                circuit: Mutex::default(),
                base: format!("{url}v2/{repo}/blobs/sha256:"),
            });
        }
        Some(Arc::new(Self {
            client,
            host: host.into(),
            endpoints: sources,
        }))
    }

    // Keep the original BlobReader responsible for origin auth, redirects,
    // retries and final errors. A partial response is never a successful read.
    fn fetch<T>(
        &self,
        id: &str,
        range: Option<String>,
        mut accept: impl FnMut(Response) -> Option<T>,
    ) -> Option<T> {
        if id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let (method, expected, timeout) = if range.is_some() {
            (Method::GET, StatusCode::PARTIAL_CONTENT, 1500)
        } else {
            (Method::HEAD, StatusCode::OK, 500)
        };
        let digest = format!("sha256:{id}");
        for (i, src) in self.endpoints.iter().enumerate() {
            if !src.circuit.lock().ok()?.allow() {
                continue;
            }
            let mirror = i == 0;
            let mut req = self
                .client
                .request(method.clone(), format!("{}{id}", src.base))
                .timeout(Duration::from_millis(if mirror { timeout } else { 3000 }))
                .header("Host", &self.host);
            if let Some(span) = &range {
                req = req.header("Range", span);
            }
            let response = req.send().ok();
            let miss = response
                .as_ref()
                .is_some_and(|r| r.status() == StatusCode::NOT_FOUND);
            let value = response
                .filter(|r| {
                    r.status() == expected
                        && r.headers()
                            .get("docker-content-digest")
                            .is_some_and(|h| h == digest.as_str())
                })
                .and_then(&mut accept);
            src.circuit
                .lock()
                .ok()?
                .finish(value.is_some() || miss, mirror);
            if value.is_some() {
                return value;
            }
        }
        None
    }

    pub(super) fn size(&self, id: &str) -> Option<u64> {
        self.fetch(id, None, |r| {
            r.headers()
                .get("content-length")?
                .to_str()
                .ok()?
                .parse()
                .ok()
        })
    }

    pub(super) fn read(&self, id: &str, offset: u64, buf: &mut [u8]) -> Option<usize> {
        let end = offset.checked_add(buf.len().checked_sub(1)? as u64)?;
        self.fetch(id, Some(format!("bytes={offset}-{end}")), |mut r| {
            let n = valid_range(
                r.headers().get("content-range")?.to_str().ok()?,
                offset,
                end,
                r.content_length()?,
            )?;
            r.read_exact(&mut buf[..n]).ok()?;
            Some(n)
        })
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
