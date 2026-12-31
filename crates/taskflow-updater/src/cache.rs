use crate::{
    DownloadOptions, download_and_verify_with_progress, is_valid_sha256_hex,
    prune_old_entries_keep_latest_protected, verify_cached_file_fast, write_sha256_sidecar,
};
use std::{
    collections::HashMap,
    future::Future,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};
use taskflow_proto::{ArtifactDownloadSource, UpdateRole, normalize_version_str};
use tokio::sync::watch;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ArtifactCacheKey {
    pub version: String,
    pub platform: String,
    pub role: UpdateRole,
}

impl ArtifactCacheKey {
    pub fn new(version: impl Into<String>, platform: impl Into<String>, role: UpdateRole) -> Self {
        Self {
            version: version.into(),
            platform: platform.into(),
            role,
        }
    }

    pub fn canonical_key(&self) -> String {
        format!(
            "{}/{}/{}",
            normalize_version_str(&self.version),
            self.platform,
            self.role.as_str()
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactTransferOutcome {
    pub path: PathBuf,
    pub size_bytes: u64,
    pub sha256: String,
    pub source: ArtifactDownloadSource,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArtifactCacheSnapshot {
    pub external_downloads: u64,
    pub cache_hits: u64,
    pub coalesced_waits: u64,
}

#[derive(Debug, Clone)]
struct FlightResult {
    path: PathBuf,
    size_bytes: u64,
    sha256: String,
    was_disk_hit: bool,
}

struct InFlightFlight {
    expected_sha256: String,
    waiters: AtomicUsize,
    cancelling: AtomicBool,
    cancel_tx: watch::Sender<bool>,
    progress_rx: watch::Receiver<(u64, u64)>,
    outcome_rx: watch::Receiver<Option<Result<FlightResult, String>>>,
}

#[derive(Default)]
struct CacheInner {
    in_flight: Mutex<HashMap<String, Arc<InFlightFlight>>>,
    external_downloads: AtomicU64,
    cache_hits: AtomicU64,
    coalesced_waits: AtomicU64,
}

struct WaiterGuard {
    inner: Arc<CacheInner>,
    flight: Arc<InFlightFlight>,
    finished: bool,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // Hold the map lock while decrementing so a late joiner cannot attach to a
        // flight that is transitioning to cancelling; the spawned leader task owns
        // removing the map slot via `FlightCleanupGuard` only after file handles close.
        let _map = self
            .inner
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prev = self.flight.waiters.fetch_sub(1, Ordering::AcqRel);
        if prev <= 1 {
            self.flight.cancelling.store(true, Ordering::Release);
            let _ = self.flight.cancel_tx.send_replace(true);
        }
    }
}

struct FlightCleanupGuard {
    inner: Arc<CacheInner>,
    key: String,
    flight: Arc<InFlightFlight>,
    outcome_tx: Option<watch::Sender<Option<Result<FlightResult, String>>>>,
}

impl FlightCleanupGuard {
    fn finish(mut self, res: Result<FlightResult, String>) {
        self.remove_slot();
        if let Some(tx) = self.outcome_tx.take() {
            let _ = tx.send(Some(res));
        }
    }

    fn remove_slot(&self) {
        let mut map = self
            .inner
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = map.get(&self.key)
            && Arc::ptr_eq(cur, &self.flight)
        {
            map.remove(&self.key);
        }
    }
}

impl Drop for FlightCleanupGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.outcome_tx.take() {
            self.remove_slot();
            let _ = tx.send(Some(Err("artifact download task aborted".to_string())));
        }
    }
}

fn touch_version_dir_last_used(dest: &Path) {
    if let Some(version_dir) = dest.parent().and_then(Path::parent) {
        let _ = std::fs::write(version_dir.join(".last_used"), b"");
    }
}

/// Coalesces concurrent downloads for the same `(version, platform, role)` artifact key
/// onto a single verified external transfer while tracking cache reuse metrics.
#[derive(Clone, Default)]
pub struct SingleflightArtifactCache {
    inner: Arc<CacheInner>,
}

impl SingleflightArtifactCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_direct_cache_hit(&self) {
        self.inner.cache_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> ArtifactCacheSnapshot {
        ArtifactCacheSnapshot {
            external_downloads: self.inner.external_downloads.load(Ordering::Relaxed),
            cache_hits: self.inner.cache_hits.load(Ordering::Relaxed),
            coalesced_waits: self.inner.coalesced_waits.load(Ordering::Relaxed),
        }
    }

    pub fn cancel_all(&self) {
        let map = self
            .inner
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for flight in map.values() {
            flight.cancelling.store(true, Ordering::Release);
            let _ = flight.cancel_tx.send_replace(true);
        }
    }

    /// If an active transfer for `key` with matching `expected_sha256` is already in flight,
    /// waits for it to finish and returns its outcome without starting a duplicate transfer.
    pub async fn wait_if_in_flight_matching(
        &self,
        key: &ArtifactCacheKey,
        expected_sha256: &str,
    ) -> Option<Result<ArtifactTransferOutcome, String>> {
        let expected_norm = expected_sha256.trim().to_ascii_lowercase();
        if !is_valid_sha256_hex(&expected_norm) {
            return None;
        }
        let canon = key.canonical_key();
        enum WaitLookup {
            Matching(
                Arc<InFlightFlight>,
                watch::Receiver<Option<Result<FlightResult, String>>>,
            ),
            ConflictOrCancelling(watch::Receiver<Option<Result<FlightResult, String>>>),
        }
        let lookup = {
            let map = self
                .inner
                .in_flight
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let flight = map.get(&canon)?.clone();
            if flight.expected_sha256 != expected_norm || flight.cancelling.load(Ordering::Acquire)
            {
                WaitLookup::ConflictOrCancelling(flight.outcome_rx.clone())
            } else {
                flight.waiters.fetch_add(1, Ordering::AcqRel);
                let rx = flight.outcome_rx.clone();
                WaitLookup::Matching(flight, rx)
            }
        };
        let (flight, mut outcome_rx) = match lookup {
            WaitLookup::ConflictOrCancelling(mut rx) => {
                while rx.borrow().is_none() {
                    if rx.changed().await.is_err() {
                        break;
                    }
                }
                return None;
            }
            WaitLookup::Matching(f, rx) => (f, rx),
        };
        let mut guard = WaiterGuard {
            inner: self.inner.clone(),
            flight,
            finished: false,
        };
        loop {
            if let Some(res) = outcome_rx.borrow().clone() {
                guard.finished = true;
                return Some(match res {
                    Ok(fr) => {
                        let source = if fr.was_disk_hit {
                            self.inner.cache_hits.fetch_add(1, Ordering::Relaxed);
                            ArtifactDownloadSource::ControlCacheHit
                        } else {
                            self.inner.coalesced_waits.fetch_add(1, Ordering::Relaxed);
                            ArtifactDownloadSource::InFlightCoalesced
                        };
                        Ok(ArtifactTransferOutcome {
                            path: fr.path,
                            size_bytes: fr.size_bytes,
                            sha256: fr.sha256,
                            source,
                        })
                    }
                    Err(err) => Err(err),
                });
            }
            if outcome_rx.changed().await.is_err() {
                guard.finished = true;
                return None;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn get_or_download_with_progress<F, C, Fut>(
        &self,
        key: &ArtifactCacheKey,
        url: &str,
        dest: &Path,
        expected_sha256: &str,
        expected_size: Option<u64>,
        cache_root: Option<&Path>,
        opts: DownloadOptions,
        client_factory: C,
        mut on_progress: F,
    ) -> Result<ArtifactTransferOutcome, String>
    where
        C: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<reqwest::Client, String>> + Send + 'static,
        F: FnMut(u64, u64) + Send,
    {
        let expected_norm = expected_sha256.trim().to_ascii_lowercase();
        if !is_valid_sha256_hex(&expected_norm) {
            return Err(format!("invalid expected sha256 checksum for {url}"));
        }
        let canon = key.canonical_key();
        let exp_sz_opt = expected_size.filter(|&s| s > 0);
        let mut client_factory_opt = Some(client_factory);

        loop {
            enum AttachDecision {
                Joined {
                    flight: Arc<InFlightFlight>,
                    progress_rx: watch::Receiver<(u64, u64)>,
                    outcome_rx: watch::Receiver<Option<Result<FlightResult, String>>>,
                    is_leader: bool,
                },
                WaitConflict(watch::Receiver<Option<Result<FlightResult, String>>>),
            }

            let decision = {
                let mut map = self
                    .inner
                    .in_flight
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(existing) = map.get(&canon) {
                    if existing.expected_sha256 == expected_norm
                        && !existing.cancelling.load(Ordering::Acquire)
                        && !*existing.cancel_tx.borrow()
                    {
                        existing.waiters.fetch_add(1, Ordering::AcqRel);
                        AttachDecision::Joined {
                            flight: existing.clone(),
                            progress_rx: existing.progress_rx.clone(),
                            outcome_rx: existing.outcome_rx.clone(),
                            is_leader: false,
                        }
                    } else {
                        AttachDecision::WaitConflict(existing.outcome_rx.clone())
                    }
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    let (progress_tx, progress_rx) =
                        watch::channel((0u64, exp_sz_opt.unwrap_or(0)));
                    let (outcome_tx, outcome_rx) = watch::channel(None);
                    let flight = Arc::new(InFlightFlight {
                        expected_sha256: expected_norm.clone(),
                        waiters: AtomicUsize::new(1),
                        cancelling: AtomicBool::new(false),
                        cancel_tx,
                        progress_rx: progress_rx.clone(),
                        outcome_rx: outcome_rx.clone(),
                    });
                    map.insert(canon.clone(), flight.clone());
                    drop(map);

                    let inner_bg = self.inner.clone();
                    let key_bg = canon.clone();
                    let flight_bg = flight.clone();
                    let url_bg = url.to_string();
                    let dest_bg = dest.to_path_buf();
                    let sha_bg = expected_norm.clone();
                    let cache_root_bg = cache_root.map(Path::to_path_buf);
                    let opts_bg = opts.clone();
                    let factory = client_factory_opt
                        .take()
                        .expect("client_factory consumed only when becoming flight leader");
                    let mut cancel_rx_bg = cancel_rx;

                    tokio::spawn(async move {
                        let cleanup = FlightCleanupGuard {
                            inner: inner_bg.clone(),
                            key: key_bg,
                            flight: flight_bg,
                            outcome_tx: Some(outcome_tx),
                        };
                        let res = async {
                            let dest_chk = dest_bg.clone();
                            let sha_chk = sha_bg.clone();
                            let cached_hit = tokio::task::spawn_blocking(move || {
                                if !dest_chk.is_file() {
                                    return Ok::<Option<u64>, String>(None);
                                }
                                if let Some(exp_sz) = exp_sz_opt
                                    && std::fs::metadata(&dest_chk).map(|m| m.len()).unwrap_or(0)
                                        != exp_sz
                                {
                                    return Ok(None);
                                }
                                if verify_cached_file_fast(&dest_chk, &sha_chk)? {
                                    touch_version_dir_last_used(&dest_chk);
                                    let len =
                                        std::fs::metadata(&dest_chk).map(|m| m.len()).unwrap_or(0);
                                    Ok(Some(len))
                                } else {
                                    Ok(None)
                                }
                            })
                            .await
                            .map_err(|e| format!("verify cached artifact task failed: {e}"))??;

                            if let Some(size_bytes) = cached_hit {
                                let _ = progress_tx.send((size_bytes, size_bytes));
                                return Ok(FlightResult {
                                    path: dest_bg.clone(),
                                    size_bytes,
                                    sha256: sha_bg.clone(),
                                    was_disk_hit: true,
                                });
                            }

                            if *cancel_rx_bg.borrow() {
                                return Err("artifact download cancelled".to_string());
                            }

                            let client = tokio::select! {
                                _ = cancel_rx_bg.wait_for(|&c| c) => {
                                    return Err("artifact download cancelled".to_string());
                                }
                                c = factory() => c?,
                            };

                            let progress_tx_cb = progress_tx.clone();
                            let size_bytes = tokio::select! {
                                _ = cancel_rx_bg.wait_for(|&c| c) => {
                                    return Err("artifact download cancelled".to_string());
                                }
                                dl = download_and_verify_with_progress(
                                    &client,
                                    &url_bg,
                                    &dest_bg,
                                    &sha_bg,
                                    exp_sz_opt,
                                    opts_bg,
                                    move |done, total| {
                                        let _ = progress_tx_cb.send((done, total));
                                    },
                                ) => dl?,
                            };

                            let dest_sc = dest_bg.clone();
                            let sha_sc = sha_bg.clone();
                            let root_opt = cache_root_bg.clone();
                            let _ = tokio::task::spawn_blocking(move || {
                                write_sha256_sidecar(&dest_sc, size_bytes, &sha_sc);
                                touch_version_dir_last_used(&dest_sc);
                                if let Some(root) = root_opt {
                                    if let Some(version_dir) =
                                        dest_sc.parent().and_then(Path::parent)
                                    {
                                        prune_old_entries_keep_latest_protected(
                                            &root,
                                            3,
                                            None,
                                            &[version_dir],
                                        );
                                    } else {
                                        prune_old_entries_keep_latest_protected(
                                            &root,
                                            3,
                                            None,
                                            &[],
                                        );
                                    }
                                }
                            })
                            .await;

                            inner_bg.external_downloads.fetch_add(1, Ordering::Relaxed);
                            let _ = progress_tx.send((size_bytes, size_bytes));
                            Ok(FlightResult {
                                path: dest_bg.clone(),
                                size_bytes,
                                sha256: sha_bg.clone(),
                                was_disk_hit: false,
                            })
                        }
                        .await;

                        cleanup.finish(res);
                    });

                    AttachDecision::Joined {
                        flight,
                        progress_rx,
                        outcome_rx,
                        is_leader: true,
                    }
                }
            };

            match decision {
                AttachDecision::WaitConflict(mut outcome_rx) => {
                    while outcome_rx.borrow().is_none() {
                        if outcome_rx.changed().await.is_err() {
                            break;
                        }
                    }
                    continue;
                }
                AttachDecision::Joined {
                    flight,
                    mut progress_rx,
                    mut outcome_rx,
                    is_leader,
                } => {
                    let mut guard = WaiterGuard {
                        inner: self.inner.clone(),
                        flight,
                        finished: false,
                    };
                    loop {
                        if let Some(res) = outcome_rx.borrow().clone() {
                            guard.finished = true;
                            return match res {
                                Ok(fr) => {
                                    on_progress(fr.size_bytes, fr.size_bytes);
                                    let source = if fr.was_disk_hit {
                                        self.inner.cache_hits.fetch_add(1, Ordering::Relaxed);
                                        ArtifactDownloadSource::ControlCacheHit
                                    } else if is_leader {
                                        ArtifactDownloadSource::ExternalDownload
                                    } else {
                                        self.inner.coalesced_waits.fetch_add(1, Ordering::Relaxed);
                                        ArtifactDownloadSource::InFlightCoalesced
                                    };
                                    Ok(ArtifactTransferOutcome {
                                        path: fr.path,
                                        size_bytes: fr.size_bytes,
                                        sha256: fr.sha256,
                                        source,
                                    })
                                }
                                Err(err) => Err(err),
                            };
                        }
                        tokio::select! {
                            p = progress_rx.changed() => {
                                if p.is_ok() {
                                    let (done, total) = *progress_rx.borrow_and_update();
                                    on_progress(done, total);
                                }
                            }
                            o = outcome_rx.changed() => {
                                if o.is_err() && outcome_rx.borrow().is_none() {
                                    guard.finished = true;
                                    return Err("artifact download task exited unexpectedly".to_string());
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
