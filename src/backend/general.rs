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
use nydus_api::{BackendConfigV2, RegistryConfig};
use nydus_storage::backend::{BlobBackend, BlobReader};
use nydus_storage::factory::BlobFactory;
use std::fmt::{Debug, Formatter};
use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::Arc;

pub struct BackendReader {
    name: String,
    size: u64,
    reader: Arc<dyn BlobReader>,
    sources: Vec<Arc<dyn BlobReader>>,
}

impl BackendReader {
    fn new(
        name: &str,
        reader: Arc<dyn BlobReader>,
        sources: Vec<Arc<dyn BlobReader>>,
    ) -> io::Result<Self> {
        let size = match sources
            .iter()
            .find_map(|r| r.blob_size().ok().filter(|&n| n > 0))
        {
            Some(size) => size,
            None => reader.blob_size().map_err(new_std_io_error)?,
        };
        Ok(Self {
            name: name.to_string(),
            size,
            reader,
            sources,
        })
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
        // Retry each range independently, including reads after a cache outage.
        for source in &self.sources {
            let len = data
                .len()
                .min(self.size.saturating_sub(off as u64) as usize);
            if len == 0 {
                return Ok(0);
            }
            if matches!(source.try_read(&mut data[..len], off as u64), Ok(n) if n==len) {
                return Ok(len);
            }
        }
        self.reader.read(data, off as u64).map_err(new_std_io_error)
    }
}

impl BackendEx for BackendReader {
    fn invalidate_chunk(&self, _chunk_id: usize) -> io::Result<()> {
        Ok(())
    }
}

type BackendHandle = Arc<dyn BlobBackend + Send + Sync>;

pub struct GeneralBackend {
    sources: Vec<BackendHandle>,
    backend_cfg: BackendConfigV2,
    backend: BackendHandle,
}

impl GeneralBackend {
    pub fn new<P: AsRef<Path>>(cfg_path: P) -> io::Result<Self> {
        Self::from_config(Self::load_config(cfg_path)?)
    }

    pub(crate) fn load_config(cfg_path: impl AsRef<Path>) -> io::Result<BackendConfigV2> {
        let file = File::open(cfg_path)?;
        let cfg: BackendConfigV2 = serde_json::from_reader(file).map_err(new_std_io_error)?;
        if !cfg.validate() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "Invalid backend config",
            ));
        }
        Ok(cfg)
    }

    pub(crate) fn from_config(cfg: BackendConfigV2) -> io::Result<Self> {
        let backend = BlobFactory::new_backend(&cfg, "distill_fs").map_err(new_std_io_error)?;
        Ok(Self {
            sources: Vec::new(),
            backend_cfg: cfg,
            backend,
        })
    }

    pub(crate) fn for_v5(mut cfg: BackendConfigV2) -> io::Result<Self> {
        let Some(reg) = cfg
            .registry
            .as_mut()
            .filter(|_| cfg.backend_type == "registry")
        else {
            return Self::from_config(cfg);
        };
        let Some(local) = local_backend(reg) else {
            return Self::from_config(cfg);
        };
        let mut sources = Vec::new();
        if !reg.proxy.url.is_empty() {
            // Keep Dragonfly on the original repository. Defer its automatic
            // origin fallback until the additional registry has been tried.
            let mut proxy = reg.clone();
            proxy.proxy.fallback = false;
            proxy.proxy.ping_url.clear();
            proxy.disable_token_refresh = true;
            proxy.connect_timeout = 1;
            proxy.timeout = 3;
            let Some(proxy) = registry_backend(proxy, "distill_proxy") else {
                return Self::from_config(cfg);
            };
            sources.push(proxy);
            reg.proxy = Default::default();
        }
        sources.push(local);
        let mut backend = Self::from_config(cfg)?;
        backend.sources = sources;
        Ok(backend)
    }

    pub fn get_reader(&self, object: &str) -> io::Result<BackendReader> {
        let reader = self.backend.get_reader(object).map_err(new_std_io_error)?;
        let sources = self
            .sources
            .iter()
            .filter_map(|s| s.get_reader(object).ok())
            .collect();
        BackendReader::new(object, reader, sources)
    }

    pub fn backend_config(&self) -> &BackendConfigV2 {
        &self.backend_cfg
    }
}

impl Debug for GeneralBackend {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "general_backend:{}", self.backend_cfg.backend_type)
    }
}

fn registry_backend(registry: RegistryConfig, id: &str) -> Option<BackendHandle> {
    let cfg = BackendConfigV2 {
        backend_type: "registry".into(),
        registry: Some(registry),
        ..Default::default()
    };
    BlobFactory::new_backend(&cfg, id).ok()
}

fn local_backend(reg: &RegistryConfig) -> Option<BackendHandle> {
    let file = File::open(std::env::var_os("SANDBOXD_PULL_CONFIG")?).ok()?;
    let routes: std::collections::HashMap<String, String> = serde_json::from_reader(file).ok()?;
    let host = routes.get(&format!("{}/{}", reg.host, reg.repo))?;
    if host.is_empty()
        || host == &reg.host
        || !host
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b".-:".contains(&c))
    {
        return None;
    }
    // Do not copy origin tokens, proxy settings or redirect overrides.
    registry_backend(
        RegistryConfig {
            scheme: "https".into(),
            host: host.clone(),
            repo: reg.repo.clone(),
            connect_timeout: 1,
            timeout: 3,
            disable_token_refresh: true,
            ..Default::default()
        },
        "distill_local",
    )
}
