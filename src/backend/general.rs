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

use crate::backend::{Backend, BackendEx};
use crate::utils::new_std_io_error;
use nydus_api::BackendConfigV2;
use nydus_config::{
    default_runtime_dir, BackendConfig as V3BackendConfig, Config as V3Config, DragonflyConfig,
    FallbackConfig, HttpConfig as V3HttpConfig, RedactedString, RegistryConfig as V3RegistryConfig,
};
#[cfg(target_os = "linux")]
use nydus_storage::backend::localfs::LocalFsError;
#[cfg(target_os = "linux")]
use nydus_storage::backend::{BackendError, BackendResult};
use nydus_storage::backend::{BlobBackend, BlobReader};
use nydus_storage::factory::BlobFactory;
#[cfg(target_os = "linux")]
use nydus_telemetry::metrics::Metrics as V3Metrics;
#[cfg(target_os = "linux")]
use nydus_utils::metrics::BackendMetrics;
use serde_json::Value;
use std::fmt::{Debug, Formatter};
use std::fs::File;
#[cfg(target_os = "linux")]
use std::io::Read;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
#[cfg(target_os = "linux")]
use tokio::runtime::{Builder as TokioRuntimeBuilder, Runtime as TokioRuntime};
#[cfg(target_os = "linux")]
use tracing::info;
use tracing::warn;
use url::Url;
use validator::Validate;

const SHA256_DIGEST_LEN: usize = 32;
#[cfg(target_os = "linux")]
const MAX_DRAGONFLY_RUNTIME_WORKERS: usize = 4;

#[cfg(target_os = "linux")]
struct V3DragonflyBackend {
    // Drop the backend before the runtime so background resolver tasks exit first.
    backend: Arc<dyn nydus_backend::Backend>,
    _runtime: TokioRuntime,
}

enum ReaderImpl {
    Legacy(Arc<dyn BlobReader>),
    #[cfg(target_os = "linux")]
    V3Dragonfly {
        blob_id: [u8; SHA256_DIGEST_LEN],
        backend: Arc<V3DragonflyBackend>,
    },
}

pub struct BackendReader {
    name: String,
    size: u64,
    inner: ReaderImpl,
}

impl BackendReader {
    fn new_legacy(name: &str, reader: Arc<dyn BlobReader>) -> io::Result<Self> {
        let size = reader.blob_size().map_err(new_std_io_error)?;
        Ok(Self {
            name: name.to_string(),
            size,
            inner: ReaderImpl::Legacy(reader),
        })
    }

    #[cfg(target_os = "linux")]
    fn new_v3_dragonfly(
        name: &str,
        size: u64,
        backend: Arc<V3DragonflyBackend>,
    ) -> io::Result<Self> {
        if size == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("registry dragonfly backend requires a non-zero blob size for {name:?}"),
            ));
        }
        let blob_id = parse_sha256_blob_id(name)?;
        Ok(Self {
            name: name.to_string(),
            size,
            inner: ReaderImpl::V3Dragonfly { blob_id, backend },
        })
    }
    #[cfg(target_os = "linux")]
    pub(crate) fn into_blob_reader(self: Arc<Self>) -> Arc<dyn BlobReader> {
        Arc::new(GeneralBlobReader {
            reader: self,
            metrics: BackendMetrics::default(),
        })
    }
}

#[cfg(target_os = "linux")]
struct GeneralBlobReader {
    reader: Arc<BackendReader>,
    metrics: BackendMetrics,
}

#[cfg(target_os = "linux")]
impl BlobReader for GeneralBlobReader {
    fn blob_size(&self) -> BackendResult<u64> {
        Ok(self.reader.size())
    }

    fn try_read(&self, buf: &mut [u8], offset: u64) -> BackendResult<usize> {
        let off = usize::try_from(offset).map_err(|_| {
            BackendError::LocalFs(LocalFsError::ReadBlob(format!(
                "blob read offset {offset} exceeds usize"
            )))
        })?;
        self.reader
            .fetch(off, buf)
            .map_err(|e| BackendError::LocalFs(LocalFsError::ReadBlob(e.to_string())))
    }

    fn metrics(&self) -> &BackendMetrics {
        &self.metrics
    }
}
impl Debug for BackendReader {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "backend_reader:{}({})", self.name, self.size)
    }
}

impl Backend for BackendReader {
    fn size(&self) -> u64 {
        self.size
    }

    fn fetch(&self, off: usize, data: &mut [u8]) -> io::Result<usize> {
        match &self.inner {
            ReaderImpl::Legacy(reader) => reader.read(data, off as u64).map_err(new_std_io_error),
            #[cfg(target_os = "linux")]
            ReaderImpl::V3Dragonfly { blob_id, backend } => {
                let off = off as u64;
                if data.is_empty() || off >= self.size {
                    return Ok(0);
                }
                let to_read = (self.size - off).min(data.len() as u64) as usize;
                let mut stream = backend.backend.get(blob_id, off, to_read)?;
                stream.read_exact(&mut data[..to_read])?;
                Ok(to_read)
            }
        }
    }
}

impl BackendEx for BackendReader {
    fn invalidate_chunk(&self, _chunk_id: usize) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct LoadedBackendConfig {
    v2: BackendConfigV2,
    v3_dragonfly: Option<V3Config>,
}

impl LoadedBackendConfig {
    pub(crate) fn v2(&self) -> &BackendConfigV2 {
        &self.v2
    }

    pub(crate) fn uses_dragonfly(&self) -> bool {
        self.v3_dragonfly.is_some()
    }
}

enum BackendImpl {
    Legacy(Arc<dyn BlobBackend + Send + Sync>),
    #[cfg(target_os = "linux")]
    V3Dragonfly(Arc<V3DragonflyBackend>),
}

pub struct GeneralBackend {
    backend_cfg: BackendConfigV2,
    backend: BackendImpl,
}

impl GeneralBackend {
    pub fn new<P: AsRef<Path>>(cfg_path: P) -> io::Result<Self> {
        Self::from_config(Self::load_config(cfg_path)?)
    }

    pub(crate) fn load_config(cfg_path: impl AsRef<Path>) -> io::Result<LoadedBackendConfig> {
        let file = File::open(cfg_path)?;
        let raw: Value = serde_json::from_reader(file).map_err(new_std_io_error)?;
        Self::parse_config_value(raw)
    }

    fn parse_config_value(raw: Value) -> io::Result<LoadedBackendConfig> {
        let v2: BackendConfigV2 = serde_json::from_value(raw.clone()).map_err(new_std_io_error)?;
        if !v2.validate() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "Invalid backend config",
            ));
        }

        let v3_dragonfly = build_v3_dragonfly_config(&raw, &v2)?;
        Ok(LoadedBackendConfig { v2, v3_dragonfly })
    }

    pub(crate) fn from_config(cfg: LoadedBackendConfig) -> io::Result<Self> {
        if let Some(v3_cfg) = cfg.v3_dragonfly {
            #[cfg(target_os = "linux")]
            {
                let workers = std::thread::available_parallelism()
                    .map(|n| n.get().min(MAX_DRAGONFLY_RUNTIME_WORKERS))
                    .unwrap_or(2)
                    .max(1);
                let runtime = TokioRuntimeBuilder::new_multi_thread()
                    .worker_threads(workers)
                    .thread_name("distill-df")
                    .enable_all()
                    .build()?;
                let backend = <dyn nydus_backend::Backend>::new(
                    &v3_cfg,
                    Arc::new(V3Metrics::new()),
                    Some(runtime.handle().clone()),
                )?;
                info!(
                    runtime_dir = %v3_cfg.runtime_dir.display(),
                    "Initialized Nydus v3 registry backend with Dragonfly SDK"
                );
                return Ok(Self {
                    backend_cfg: cfg.v2,
                    backend: BackendImpl::V3Dragonfly(Arc::new(V3DragonflyBackend {
                        backend,
                        _runtime: runtime,
                    })),
                });
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = v3_cfg;
                return Err(io::Error::new(
                    ErrorKind::Unsupported,
                    "registry dragonfly backend requires Linux",
                ));
            }
        }

        let backend = BlobFactory::new_backend(&cfg.v2, "distill_fs").map_err(new_std_io_error)?;
        Ok(Self {
            backend_cfg: cfg.v2,
            backend: BackendImpl::Legacy(backend),
        })
    }

    pub fn get_reader(&self, object: &str) -> io::Result<BackendReader> {
        match &self.backend {
            BackendImpl::Legacy(backend) => {
                let reader = backend.get_reader(object).map_err(new_std_io_error)?;
                BackendReader::new_legacy(object, reader)
            }
            #[cfg(target_os = "linux")]
            BackendImpl::V3Dragonfly(_) => Err(io::Error::new(
                ErrorKind::Unsupported,
                "registry dragonfly backend requires a known blob size",
            )),
        }
    }

    pub fn get_reader_with_size(&self, object: &str, size: u64) -> io::Result<BackendReader> {
        match &self.backend {
            BackendImpl::Legacy(backend) => {
                let _ = size;
                let reader = backend.get_reader(object).map_err(new_std_io_error)?;
                BackendReader::new_legacy(object, reader)
            }
            #[cfg(target_os = "linux")]
            BackendImpl::V3Dragonfly(v3) => {
                BackendReader::new_v3_dragonfly(object, size, Arc::clone(v3))
            }
        }
    }

    pub fn backend_config(&self) -> &BackendConfigV2 {
        &self.backend_cfg
    }
}

impl Debug for GeneralBackend {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match &self.backend {
            BackendImpl::Legacy(_) => {
                write!(f, "general_backend:{}", self.backend_cfg.backend_type)
            }
            #[cfg(target_os = "linux")]
            BackendImpl::V3Dragonfly(_) => write!(f, "general_backend:registry(dragonfly)"),
        }
    }
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_sha256_blob_id(object: &str) -> io::Result<[u8; SHA256_DIGEST_LEN]> {
    let hex_id = object.strip_prefix("sha256:").unwrap_or(object);
    let mut digest = [0u8; SHA256_DIGEST_LEN];
    hex::decode_to_slice(hex_id, &mut digest).map_err(|e| {
        io::Error::new(
            ErrorKind::InvalidInput,
            format!("invalid sha256 blob id {object:?}: {e}"),
        )
    })?;
    Ok(digest)
}

fn build_v3_dragonfly_config(raw: &Value, v2: &BackendConfigV2) -> io::Result<Option<V3Config>> {
    if v2.backend_type != "registry" {
        return Ok(None);
    }

    let Some(reg_obj) = raw.get("registry").and_then(Value::as_object) else {
        return Ok(None);
    };
    let Some(df_val) = reg_obj.get("dragonfly").filter(|v| !v.is_null()) else {
        return Ok(None);
    };

    let v2_reg = v2.registry.as_ref().ok_or_else(|| {
        io::Error::new(
            ErrorKind::InvalidInput,
            "missing registry section in backend config",
        )
    })?;

    if !v2_reg.blob_url_scheme.is_empty() || !v2_reg.blob_redirected_host.is_empty() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "registry.blob_url_scheme and registry.blob_redirected_host are not supported with registry.dragonfly",
        ));
    }

    let dragonfly: DragonflyConfig = serde_json::from_value(df_val.clone()).map_err(|e| {
        io::Error::new(
            ErrorKind::InvalidInput,
            format!("invalid registry.dragonfly config: {e}"),
        )
    })?;
    if !matches!(dragonfly.scheduler_endpoint.scheme(), "http" | "https")
        || dragonfly.scheduler_endpoint.host().is_none()
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "invalid registry.dragonfly.scheduler_endpoint: {}",
                dragonfly.scheduler_endpoint
            ),
        ));
    }

    let fallback = match reg_obj.get("fallback").filter(|v| !v.is_null()) {
        Some(fb_val) => serde_json::from_value(fb_val.clone()).map_err(|e| {
            io::Error::new(
                ErrorKind::InvalidInput,
                format!("invalid registry.fallback config: {e}"),
            )
        })?,
        None => FallbackConfig::default(),
    };

    let runtime_dir = match reg_obj.get("runtime_dir").filter(|v| !v.is_null()) {
        Some(dir_val) => {
            let dir: PathBuf = serde_json::from_value(dir_val.clone()).map_err(|e| {
                io::Error::new(
                    ErrorKind::InvalidInput,
                    format!("invalid registry.runtime_dir: {e}"),
                )
            })?;
            if dir.as_os_str().is_empty() || !dir.is_absolute() {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    format!(
                        "registry.runtime_dir must be an absolute path: {}",
                        dir.display()
                    ),
                ));
            }
            dir
        }
        None => default_runtime_dir(),
    };

    let scheme = if v2_reg.scheme.is_empty() {
        "https"
    } else {
        v2_reg.scheme.as_str()
    };
    if !matches!(scheme, "http" | "https") {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("unsupported registry scheme {scheme:?}"),
        ));
    }
    let addr = Url::parse(&format!("{scheme}://{}", v2_reg.host)).map_err(|e| {
        io::Error::new(
            ErrorKind::InvalidInput,
            format!("invalid registry host {:?}: {e}", v2_reg.host),
        )
    })?;
    if addr.host().is_none()
        || !addr.username().is_empty()
        || addr.password().is_some()
        || addr.query().is_some()
        || addr.fragment().is_some()
        || (!addr.path().is_empty() && addr.path() != "/")
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "registry.host must be host[:port] without path or credentials: {:?}",
                v2_reg.host
            ),
        ));
    }

    if !v2_reg.proxy.url.is_empty() {
        warn!(
            proxy = %v2_reg.proxy.url,
            "Ignoring legacy registry.proxy because registry.dragonfly is configured"
        );
    }

    if reg_obj.get("connect_timeout").is_some_and(|v| !v.is_null()) && v2_reg.connect_timeout > 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "registry.connect_timeout is not supported with registry.dragonfly; configure dragonfly.request_read_timeout and fallback.request_read_timeout instead",
        ));
    }

    let mut http = V3HttpConfig::default();
    if reg_obj.get("timeout").is_some_and(|v| !v.is_null()) && v2_reg.timeout > 0 {
        http.request_timeout = Duration::from_secs(u64::from(v2_reg.timeout));
    }
    if reg_obj.get("retry_limit").is_some_and(|v| !v.is_null()) {
        http.max_retries = u32::from(v2_reg.retry_limit);
    }
    http.tls.skip_verify = v2_reg.skip_verify;

    let v3_cfg = V3Config {
        runtime_dir,
        backend: V3BackendConfig::Registry(Box::new(V3RegistryConfig {
            addr,
            repository: v2_reg.repo.clone(),
            auth: v2_reg
                .auth
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(RedactedString::from),
            registry_token: v2_reg
                .registry_token
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(RedactedString::from),
            http,
            dragonfly: Some(dragonfly),
            fallback,
        })),
        storage: Default::default(),
        prefetch: Default::default(),
    };
    v3_cfg.validate().map_err(|e| {
        io::Error::new(
            ErrorKind::InvalidInput,
            format!("invalid dragonfly backend config: {e}"),
        )
    })?;
    Ok(Some(v3_cfg))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn legacy_registry_config_preserves_v2_path() {
        let loaded = GeneralBackend::parse_config_value(json!({
            "type": "registry",
            "registry": {
                "scheme": "https",
                "host": "registry.example.com",
                "repo": "org/app",
                "proxy": {
                    "url": "http://127.0.0.1:4001",
                    "fallback": true
                }
            }
        }))
        .unwrap();
        assert!(!loaded.uses_dragonfly());
        assert_eq!(loaded.v2().backend_type, "registry");

        // Setting dragonfly to null allows clean rollback without stripping helper fields.
        let rolled_back = GeneralBackend::parse_config_value(json!({
            "type": "registry",
            "registry": {
                "scheme": "https",
                "host": "registry.example.com",
                "repo": "org/app",
                "runtime_dir": "/run/akernel/nydus",
                "dragonfly": null,
                "fallback": {
                    "rate_limit": 2
                }
            }
        }))
        .unwrap();
        assert!(!rolled_back.uses_dragonfly());
    }

    #[test]
    fn dragonfly_config_maps_fields_and_applies_defaults() {
        let minimal = GeneralBackend::parse_config_value(json!({
            "type": "registry",
            "registry": {
                "host": "registry.example.com:5000",
                "repo": "akernel/sandbox",
                "dragonfly": {
                    "scheduler_endpoint": "http://dragonfly-scheduler.dragonfly-system.svc.cluster.local:8002"
                }
            }
        }))
        .unwrap();
        assert!(minimal.uses_dragonfly());
        let v3 = minimal.v3_dragonfly.as_ref().unwrap();
        assert_eq!(v3.runtime_dir, PathBuf::from("/run/nydus/"));
        let V3BackendConfig::Registry(reg) = &v3.backend else {
            panic!("expected registry backend");
        };
        assert_eq!(reg.addr.as_str(), "https://registry.example.com:5000/");
        assert_eq!(reg.repository, "akernel/sandbox");
        assert!(reg.auth.is_none());
        assert!(reg.registry_token.is_none());
        assert_eq!(reg.http.request_timeout, Duration::from_secs(60));
        assert_eq!(reg.http.request_read_timeout, Duration::from_secs(5));
        assert_eq!(reg.http.max_retries, 3);
        assert!(!reg.http.tls.skip_verify);
        let df = reg.dragonfly.as_ref().unwrap();
        assert_eq!(
            df.scheduler_endpoint.as_str(),
            "http://dragonfly-scheduler.dragonfly-system.svc.cluster.local:8002/"
        );
        assert_eq!(df.request_timeout, Duration::from_secs(60));
        assert_eq!(df.request_read_timeout, Duration::from_secs(5));
        assert_eq!(df.max_retries, 1);
        assert_eq!(reg.fallback.request_timeout, Duration::from_secs(60));
        assert_eq!(reg.fallback.request_read_timeout, Duration::from_secs(5));
        assert_eq!(reg.fallback.max_retries, 0);
        assert_eq!(reg.fallback.rate_limit, 1);

        let custom = GeneralBackend::parse_config_value(json!({
            "type": "registry",
            "registry": {
                "scheme": "http",
                "host": "127.0.0.1:5000",
                "repo": "org/app",
                "auth": "dXNlcjpwYXNz",
                "registry_token": "",
                "skip_verify": true,
                "timeout": 45,
                "connect_timeout": 0,
                "retry_limit": 2,
                "runtime_dir": "/run/akernel/nydus",
                "dragonfly": {
                    "scheduler_endpoint": "http://127.0.0.1:8002",
                    "request_timeout": "30s",
                    "request_read_timeout": "3s",
                    "max_retries": 2
                },
                "fallback": {
                    "request_timeout": "20s",
                    "request_read_timeout": "4s",
                    "max_retries": 1,
                    "rate_limit": 4
                }
            }
        }))
        .unwrap();
        let v3 = custom.v3_dragonfly.as_ref().unwrap();
        assert_eq!(v3.runtime_dir, PathBuf::from("/run/akernel/nydus"));
        let V3BackendConfig::Registry(reg) = &v3.backend else {
            panic!("expected registry backend");
        };
        assert_eq!(reg.addr.as_str(), "http://127.0.0.1:5000/");
        assert_eq!(
            reg.auth.as_ref().map(RedactedString::expose),
            Some("dXNlcjpwYXNz")
        );
        assert!(reg.registry_token.is_none());
        assert!(reg.http.tls.skip_verify);
        assert_eq!(reg.http.request_timeout, Duration::from_secs(45));
        assert_eq!(reg.http.request_read_timeout, Duration::from_secs(5));
        assert_eq!(reg.http.max_retries, 2);
        let df = reg.dragonfly.as_ref().unwrap();
        assert_eq!(df.request_timeout, Duration::from_secs(30));
        assert_eq!(df.request_read_timeout, Duration::from_secs(3));
        assert_eq!(df.max_retries, 2);
        assert_eq!(reg.fallback.request_timeout, Duration::from_secs(20));
        assert_eq!(reg.fallback.request_read_timeout, Duration::from_secs(4));
        assert_eq!(reg.fallback.max_retries, 1);
        assert_eq!(reg.fallback.rate_limit, 4);
    }

    #[test]
    fn dragonfly_config_rejects_invalid_inputs() {
        let cases = [
            // Unknown field inside dragonfly block
            json!({
                "type": "registry",
                "registry": {
                    "host": "registry.example.com",
                    "repo": "org/app",
                    "dragonfly": {
                        "scheduler_endpoint": "http://127.0.0.1:8002",
                        "unknown_field": true
                    }
                }
            }),
            // max_retries exceeds nydus-config upper bound (3)
            json!({
                "type": "registry",
                "registry": {
                    "host": "registry.example.com",
                    "repo": "org/app",
                    "dragonfly": {
                        "scheduler_endpoint": "http://127.0.0.1:8002",
                        "max_retries": 4
                    }
                }
            }),
            // fallback rate_limit must be >= 1
            json!({
                "type": "registry",
                "registry": {
                    "host": "registry.example.com",
                    "repo": "org/app",
                    "dragonfly": {
                        "scheduler_endpoint": "http://127.0.0.1:8002"
                    },
                    "fallback": {
                        "rate_limit": 0
                    }
                }
            }),
            // zero timeout is invalid
            json!({
                "type": "registry",
                "registry": {
                    "host": "registry.example.com",
                    "repo": "org/app",
                    "dragonfly": {
                        "scheduler_endpoint": "http://127.0.0.1:8002",
                        "request_read_timeout": "0s"
                    }
                }
            }),
            // relative runtime_dir is rejected
            json!({
                "type": "registry",
                "registry": {
                    "host": "registry.example.com",
                    "repo": "org/app",
                    "runtime_dir": "relative/nydus",
                    "dragonfly": {
                        "scheduler_endpoint": "http://127.0.0.1:8002"
                    }
                }
            }),
            // unsupported scheduler_endpoint scheme
            json!({
                "type": "registry",
                "registry": {
                    "host": "registry.example.com",
                    "repo": "org/app",
                    "dragonfly": {
                        "scheduler_endpoint": "unix:///run/scheduler.sock"
                    }
                }
            }),
            // unsupported registry host path
            json!({
                "type": "registry",
                "registry": {
                    "host": "registry.example.com/v2",
                    "repo": "org/app",
                    "dragonfly": {
                        "scheduler_endpoint": "http://127.0.0.1:8002"
                    }
                }
            }),
            // unsupported legacy blob redirect override
            json!({
                "type": "registry",
                "registry": {
                    "host": "registry.example.com",
                    "repo": "org/app",
                    "blob_redirected_host": "cdn.example.com",
                    "dragonfly": {
                        "scheduler_endpoint": "http://127.0.0.1:8002"
                    }
                }
            }),
            // legacy connect_timeout is rejected instead of remapped to request_read_timeout
            json!({
                "type": "registry",
                "registry": {
                    "host": "registry.example.com",
                    "repo": "org/app",
                    "connect_timeout": 8,
                    "dragonfly": {
                        "scheduler_endpoint": "http://127.0.0.1:8002"
                    }
                }
            }),
        ];

        for case in cases {
            let err = GeneralBackend::parse_config_value(case)
                .err()
                .expect("expected invalid config error");
            assert_eq!(err.kind(), ErrorKind::InvalidInput);
        }
    }

    #[test]
    fn parse_sha256_blob_id_accepts_hex_and_prefixed_digests() {
        let hex_digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let expected = hex::decode(hex_digest).unwrap();
        assert_eq!(
            parse_sha256_blob_id(hex_digest).unwrap(),
            expected.as_slice()
        );
        assert_eq!(
            parse_sha256_blob_id(&format!("sha256:{hex_digest}")).unwrap(),
            expected.as_slice()
        );
        assert_eq!(
            parse_sha256_blob_id(&hex_digest.to_uppercase()).unwrap(),
            expected.as_slice()
        );
        for bad in ["", "short", "sha256:short", &"z".repeat(64)] {
            assert_eq!(
                parse_sha256_blob_id(bad).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn dragonfly_backend_creates_runtime_dir_and_validates_reader_args() {
        let runtime_dir = tempfile::tempdir().unwrap();
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_addr = closed.local_addr().unwrap();
        drop(closed);

        let loaded = GeneralBackend::parse_config_value(json!({
            "type": "registry",
            "registry": {
                "scheme": "http",
                "host": "127.0.0.1:5000",
                "repo": "org/app",
                "runtime_dir": runtime_dir.path(),
                "dragonfly": {
                    "scheduler_endpoint": format!("http://{closed_addr}"),
                    "request_read_timeout": "200ms",
                    "max_retries": 0
                }
            }
        }))
        .unwrap();

        let backend = GeneralBackend::from_config(loaded).unwrap();
        assert!(runtime_dir.path().join("dragonfly").is_dir());
        assert_eq!(
            format!("{backend:?}"),
            "general_backend:registry(dragonfly)"
        );

        let digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        assert_eq!(
            backend.get_reader(digest).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            backend.get_reader_with_size(digest, 0).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(
            backend
                .get_reader_with_size("not-a-digest", 16)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
        let reader = backend.get_reader_with_size(digest, 64).unwrap();
        assert_eq!(reader.size(), 64);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn dragonfly_backend_reads_blob_ranges_via_origin_fallback() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::thread;

        let payload: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
        let blob_hex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let expected_path = format!("/v2/test/repo/blobs/sha256:{blob_hex}");

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let registry_addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_server = Arc::clone(&stop);
        let server_payload = payload.clone();
        let server = thread::spawn(move || {
            while !stop_server.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        let mut request_line = String::new();
                        if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
                            continue;
                        }
                        let path = request_line.split_whitespace().nth(1).unwrap_or("");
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
                        if path != expected_path {
                            let _ = stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                            continue;
                        }
                        let (start, end) = range_hdr
                            .as_deref()
                            .and_then(|v| v.strip_prefix("bytes="))
                            .and_then(|v| v.split_once('-'))
                            .map(|(s, e)| {
                                (s.parse::<usize>().unwrap(), e.parse::<usize>().unwrap())
                            })
                            .unwrap();
                        let slice = &server_payload[start..=end];
                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            server_payload.len(),
                            slice.len()
                        );
                        stream.write_all(header.as_bytes()).unwrap();
                        stream.write_all(slice).unwrap();
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let closed_scheduler = TcpListener::bind("127.0.0.1:0").unwrap();
        let scheduler_addr = closed_scheduler.local_addr().unwrap();
        drop(closed_scheduler);

        let runtime_dir = tempfile::tempdir().unwrap();
        let loaded = GeneralBackend::parse_config_value(json!({
            "type": "registry",
            "registry": {
                "scheme": "http",
                "host": registry_addr.to_string(),
                "repo": "test/repo",
                "runtime_dir": runtime_dir.path(),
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
                    "rate_limit": 100
                }
            }
        }))
        .unwrap();

        let backend = GeneralBackend::from_config(loaded).unwrap();
        let reader = backend
            .get_reader_with_size(blob_hex, payload.len() as u64)
            .unwrap();

        let mut head = vec![0u8; 128];
        assert_eq!(reader.fetch(0, &mut head).unwrap(), 128);
        assert_eq!(head, payload[..128]);

        let mut mid = vec![0u8; 200];
        assert_eq!(reader.fetch(300, &mut mid).unwrap(), 200);
        assert_eq!(mid, payload[300..500]);

        // Cross-EOF reads clamp to blob size instead of requesting past EOF.
        let mut tail = vec![0u8; 32];
        assert_eq!(reader.fetch(payload.len() - 10, &mut tail).unwrap(), 10);
        assert_eq!(&tail[..10], &payload[payload.len() - 10..]);

        // At-EOF and empty reads return 0 without hitting the registry.
        assert_eq!(reader.fetch(payload.len(), &mut tail).unwrap(), 0);
        assert_eq!(reader.fetch(0, &mut []).unwrap(), 0);

        // Verify the BlobReader adapter shares exact-range reads.
        let blob_reader = Arc::new(reader).into_blob_reader();
        assert_eq!(blob_reader.blob_size().unwrap(), payload.len() as u64);
        let mut exact = vec![0u8; 64];
        assert_eq!(blob_reader.read_all(&mut exact, 512).unwrap(), 64);
        assert_eq!(exact, payload[512..576]);

        stop.store(true, Ordering::Relaxed);
        server.join().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn dragonfly_backend_rejects_premature_eof() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;
        use std::thread;

        let blob_hex = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let registry_addr = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" || line == "\n" {
                    break;
                }
            }
            // Send a matching Content-Range without Content-Length and close
            // after 40 bytes so the HTTP body terminates with a clean short EOF.
            let body = [0xABu8; 40];
            let header = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-127/1024\r\nConnection: close\r\n\r\n";
            stream.write_all(header.as_bytes()).unwrap();
            stream.write_all(&body).unwrap();
        });

        let closed_scheduler = TcpListener::bind("127.0.0.1:0").unwrap();
        let scheduler_addr = closed_scheduler.local_addr().unwrap();
        drop(closed_scheduler);

        let runtime_dir = tempfile::tempdir().unwrap();
        let loaded = GeneralBackend::parse_config_value(json!({
            "type": "registry",
            "registry": {
                "scheme": "http",
                "host": registry_addr.to_string(),
                "repo": "test/repo",
                "runtime_dir": runtime_dir.path(),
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
                    "rate_limit": 100
                }
            }
        }))
        .unwrap();

        let backend = GeneralBackend::from_config(loaded).unwrap();
        let reader = backend.get_reader_with_size(blob_hex, 1024).unwrap();
        let mut buf = vec![0u8; 128];
        let err = reader.fetch(0, &mut buf).unwrap_err();
        assert_eq!(
            err.kind(),
            ErrorKind::UnexpectedEof,
            "unexpected error: {err}"
        );

        server.join().unwrap();
    }
}
