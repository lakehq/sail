// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use log::warn;
use object_store::aws::AwsCredential;
use object_store::azure::AzureCredential;
use object_store::gcp::GcpCredential;
use object_store::{CredentialProvider, Result};
use percent_encoding::percent_decode_str;
use sail_common::runtime::HandleExt;
use sail_common_datafusion::catalog::{StorageAccess, StorageCredential, TableStorageCredentials};
use tokio::runtime::Handle;

use super::lock_unpoisoned;
use super::types::{StorageCredentialFetch, StorageKind};

/// A credential is replaced when it expires within this time (ratio-clamped for short TTLs).
const REFRESH_MARGIN: Duration = Duration::from_secs(300);
/// A credential that is not expired yet is replaced at most once within this time
/// (ratio-clamped for short TTLs), and a failed replacement is repeated after this
/// time (clamped to remaining lifetime).
pub(super) const REFRESH_INTERVAL: Duration = Duration::from_secs(30);
/// Lower bound on proactive refresh interval and retry cooldown for very short TTLs.
const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(1);
/// A vended credential without an explicit expiration time is replaced after this time
/// and bounded to this cache validity lease so revoked credentials enter bypass.
pub(super) const DEFAULT_LIFETIME: Duration = Duration::from_secs(1800);
/// When no credential is valid and the credential cannot be fetched,
/// the requests within this time fail without another fetch.
pub(super) const FAILURE_BACKOFF: Duration = Duration::from_secs(5);
/// A fetch of the credential that does not finish within this time fails.
pub(super) const FETCH_TIMEOUT: Duration = Duration::from_secs(60);
/// Conservative skew margin subtracted from credential cache validity deadlines.
const CACHE_SKEW_MARGIN: Duration = Duration::from_secs(5);
/// Sentinel `valid_until_ms` value indicating unbounded cache validity (for ambient
/// endpoint-only credentials such as `StorageCredential::S3Environment`).
const NO_EXPIRY_OFFSET_MS: u64 = u64::MAX;

pub(super) fn credential_error(message: String) -> object_store::Error {
    object_store::Error::Generic {
        store: "vended credentials",
        source: message.into(),
    }
}

/// Callback invoked when a [`VendedCredentialProvider`] replaces an existing credential
/// during `fetch`, or when a storage-kind mismatch is detected.
pub(super) type CredentialChangeCallback = Arc<dyn Fn() + Send + Sync>;

/// Callback invoked strictly after cache-affecting state transitions (`set_current`,
/// `mark_invalidated`, or `NotIssuedState::mark_failed`) to bump `policy_version`.
pub(super) type PolicyChangeCallback = Arc<dyn Fn() + Send + Sync>;

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|x| i64::try_from(x.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

/// Lock-free classification of a credential's cache validity state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CredentialCacheEpoch {
    Live(u64),
    Uninitialized,
    Bypass,
}

/// Lock-free, tear-free credential cache validity and epoch state shared with
/// [`super::routing::PrefixRoutingObjectStore`].
///
/// Uses a zero-`unsafe` atomic SeqLock (Boehm 2012) with an immutable per-instance
/// monotonic [`tokio::time::Instant`] origin so reads avoid lock contention and remain
/// immune to wall-clock NTP steps and cross-runtime paused-time interference.
pub(super) struct CredentialCacheState {
    origin: tokio::time::Instant,
    /// Serializes infrequent writers (credential fetch, rotation, invalidation).
    writer: Mutex<()>,
    /// Even when quiescent, odd while a writer is updating `epoch`/`valid_until_ms`/`invalidated`.
    seq: AtomicU64,
    epoch: AtomicU64,
    /// Milliseconds relative to `self.origin`, or [`NO_EXPIRY_OFFSET_MS`] for unbounded leases.
    valid_until_ms: AtomicU64,
    invalidated: AtomicBool,
    on_policy_change: Option<PolicyChangeCallback>,
}

impl fmt::Debug for CredentialCacheState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (epoch, valid_until_ms, invalidated) = self.read_snapshot();
        f.debug_struct("CredentialCacheState")
            .field("epoch", &epoch)
            .field("valid_until_ms", &valid_until_ms)
            .field("invalidated", &invalidated)
            .finish()
    }
}

impl CredentialCacheState {
    fn new(
        origin: tokio::time::Instant,
        epoch: u64,
        valid_until: Option<tokio::time::Instant>,
        on_policy_change: Option<PolicyChangeCallback>,
    ) -> Self {
        let valid_until_ms = if epoch == 0 {
            0
        } else {
            Self::encode_valid_until(origin, valid_until)
        };
        Self {
            origin,
            writer: Mutex::new(()),
            seq: AtomicU64::new(0),
            epoch: AtomicU64::new(epoch),
            valid_until_ms: AtomicU64::new(valid_until_ms),
            invalidated: AtomicBool::new(false),
            on_policy_change,
        }
    }

    #[cfg(test)]
    pub(super) fn new_live() -> Self {
        Self::new(tokio::time::Instant::now(), 1, None, None)
    }

    fn encode_valid_until(
        origin: tokio::time::Instant,
        valid_until: Option<tokio::time::Instant>,
    ) -> u64 {
        match valid_until {
            None => NO_EXPIRY_OFFSET_MS,
            Some(deadline) => {
                let ms = deadline.saturating_duration_since(origin).as_millis();
                u64::try_from(ms)
                    .unwrap_or(NO_EXPIRY_OFFSET_MS - 1)
                    .min(NO_EXPIRY_OFFSET_MS - 1)
            }
        }
    }

    /// Publishes `(epoch, valid_until)` atomically via Boehm 2012 SeqLock fences.
    /// Does not invoke `on_policy_change`; callers must call [`Self::notify_policy_change`]
    /// strictly after dropping all outer locks.
    fn publish_state(&self, epoch: u64, valid_until: Option<tokio::time::Instant>) {
        let encoded = Self::encode_valid_until(self.origin, valid_until);
        let _writer = lock_unpoisoned(&self.writer);
        let s = self.seq.load(Ordering::Relaxed);
        self.seq.store(s.wrapping_add(1), Ordering::Relaxed);
        fence(Ordering::Release);
        self.epoch.store(epoch, Ordering::Relaxed);
        self.valid_until_ms.store(encoded, Ordering::Relaxed);
        self.seq.store(s.wrapping_add(2), Ordering::Release);
    }

    fn notify_policy_change(&self) {
        if let Some(on_policy_change) = &self.on_policy_change {
            on_policy_change();
        }
    }

    fn read_snapshot(&self) -> (u64, u64, bool) {
        loop {
            let s1 = self.seq.load(Ordering::Acquire);
            if s1 & 1 != 0 {
                std::hint::spin_loop();
                continue;
            }
            let epoch = self.epoch.load(Ordering::Relaxed);
            let valid_until_ms = self.valid_until_ms.load(Ordering::Relaxed);
            let invalidated = self.invalidated.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            let s2 = self.seq.load(Ordering::Relaxed);
            if s1 == s2 {
                return (epoch, valid_until_ms, invalidated);
            }
            std::hint::spin_loop();
        }
    }

    pub(super) fn mark_invalidated(&self) {
        {
            let _writer = lock_unpoisoned(&self.writer);
            let s = self.seq.load(Ordering::Relaxed);
            self.seq.store(s.wrapping_add(1), Ordering::Relaxed);
            fence(Ordering::Release);
            self.invalidated.store(true, Ordering::Relaxed);
            self.seq.store(s.wrapping_add(2), Ordering::Release);
        }
        self.notify_policy_change();
    }

    pub(super) fn is_invalidated(&self) -> bool {
        self.read_snapshot().2
    }

    /// Classifies the credential cache state in a single lock-free snapshot:
    /// `Live(epoch)` when initialized, non-expired, and not invalidated;
    /// `Uninitialized` for a cold route (`epoch == 0 && !invalidated`);
    /// `Bypass` when invalidated or expired.
    pub(super) fn cache_epoch(
        &self,
        now: &mut Option<tokio::time::Instant>,
    ) -> CredentialCacheEpoch {
        let (epoch, valid_until_ms, invalidated) = self.read_snapshot();
        if invalidated {
            return CredentialCacheEpoch::Bypass;
        }
        if epoch == 0 {
            return CredentialCacheEpoch::Uninitialized;
        }
        if valid_until_ms != NO_EXPIRY_OFFSET_MS {
            let now_instant = *now.get_or_insert_with(tokio::time::Instant::now);
            let elapsed_ms = u64::try_from(
                now_instant
                    .saturating_duration_since(self.origin)
                    .as_millis(),
            )
            .unwrap_or(u64::MAX);
            if elapsed_ms >= valid_until_ms {
                return CredentialCacheEpoch::Bypass;
            }
        }
        CredentialCacheEpoch::Live(epoch)
    }

    /// Returns the live credential epoch when the credential is initialized, non-expired,
    /// and not invalidated, or `None` when caches must be bypassed.
    pub(super) fn live_epoch(&self, now: &mut Option<tokio::time::Instant>) -> Option<u64> {
        match self.cache_epoch(now) {
            CredentialCacheEpoch::Live(epoch) => Some(epoch),
            _ => None,
        }
    }
}

/// Converts a [`StorageCredential`] into a backend-specific `object_store` credential.
pub(super) trait BackendCredential: Sized + Send + Sync + 'static {
    fn try_from_storage_credential(credential: &StorageCredential) -> Option<Self>;
}

impl BackendCredential for AwsCredential {
    fn try_from_storage_credential(credential: &StorageCredential) -> Option<Self> {
        match credential {
            StorageCredential::S3 {
                access_key_id,
                secret_access_key,
                session_token,
                endpoint: _,
            } => Some(AwsCredential {
                key_id: access_key_id.clone(),
                secret_key: secret_access_key.clone(),
                token: session_token.clone(),
            }),
            _ => None,
        }
    }
}

impl BackendCredential for AzureCredential {
    fn try_from_storage_credential(credential: &StorageCredential) -> Option<Self> {
        if let StorageCredential::OneLakeBearer { token } = credential {
            return Some(AzureCredential::BearerToken(token.clone()));
        }
        let StorageCredential::AzureSas { token } = credential else {
            return None;
        };
        // Split query parameters on `&` and `=` before percent-decoding each
        // key and value so that percent-encoded `&` (`%26`) or `=` (`%3D`)
        // inside a parameter value does not corrupt splitting.
        let pairs = token
            .trim()
            .trim_start_matches('?')
            .split('&')
            .filter(|x| !x.trim().is_empty())
            .map(|x| {
                let (key, value) = x.trim().split_once('=')?;
                let key = percent_decode_str(key).decode_utf8().ok()?.into_owned();
                let value = percent_decode_str(value).decode_utf8().ok()?.into_owned();
                Some((key, value))
            })
            .collect::<Option<Vec<_>>>()?;
        if pairs.is_empty() {
            return None;
        }
        Some(AzureCredential::SASToken(pairs))
    }
}

impl BackendCredential for GcpCredential {
    fn try_from_storage_credential(credential: &StorageCredential) -> Option<Self> {
        match credential {
            StorageCredential::GcsOauth { token } => Some(GcpCredential {
                bearer: token.clone(),
            }),
            _ => None,
        }
    }
}

struct CurrentCredential {
    credential: Arc<StorageCredential>,
    /// Wire-reported expiration timestamp in Unix milliseconds (`None` for `S3Environment`).
    expires_at_ms: Option<i64>,
    /// Monotonic deadline computed once upon receipt from `expires_at_ms`.
    expires_at: Option<tokio::time::Instant>,
    /// Initial lifetime remaining at receipt, used for ratio-clamped refresh thresholds.
    lifetime: Option<Duration>,
    fetched_at: tokio::time::Instant,
}

impl CurrentCredential {
    fn from_table_credentials(credentials: TableStorageCredentials) -> Self {
        let fetched_at = tokio::time::Instant::now();
        let is_env_only = matches!(
            credentials.credential,
            StorageCredential::S3Environment { .. }
        );
        let expires_at_ms = if is_env_only {
            None
        } else {
            credentials.expires_at_ms
        };
        let (expires_at, lifetime) = match expires_at_ms {
            Some(exp_ms) => {
                let now_ms = now_unix_ms();
                if exp_ms <= now_ms {
                    (Some(fetched_at), Some(Duration::ZERO))
                } else {
                    let delta_ms = u64::try_from(exp_ms.saturating_sub(now_ms)).unwrap_or(0);
                    let lifetime = Duration::from_millis(delta_ms);
                    match fetched_at.checked_add(lifetime) {
                        Some(exp) => (Some(exp), Some(lifetime)),
                        None => (None, None),
                    }
                }
            }
            None => (None, None),
        };
        Self {
            credential: Arc::new(credentials.credential),
            expires_at_ms,
            expires_at,
            lifetime,
            fetched_at,
        }
    }

    /// Returns the monotonic time until the credential expires, or `None` if it has no expiry.
    fn remaining(&self, now: tokio::time::Instant) -> Option<Duration> {
        self.expires_at
            .map(|exp| exp.saturating_duration_since(now))
    }

    fn is_expired(&self, now: tokio::time::Instant) -> bool {
        self.expires_at.is_some_and(|exp| now >= exp)
    }

    /// Whether the credential is valid but should be proactively replaced.
    ///
    /// Uses Flink-derived ratio-clamped thresholds for expiring credentials:
    /// - `age >= REFRESH_INTERVAL.min(lifetime / 4).max(1s)`
    /// - `remaining <= REFRESH_MARGIN.min(lifetime / 2)`
    ///
    /// Preserves exact 30s / 300s behavior for >=10m tokens while preventing refresh
    /// thrashing or stalls on short-TTL tokens.
    fn needs_refresh(&self, now: tokio::time::Instant) -> bool {
        let age = now.saturating_duration_since(self.fetched_at);
        match (self.expires_at, self.lifetime) {
            (Some(exp), Some(lifetime)) => {
                let min_age = REFRESH_INTERVAL.min(lifetime / 4).max(MIN_REFRESH_INTERVAL);
                let margin = REFRESH_MARGIN.min(lifetime / 2);
                let remaining = exp.saturating_duration_since(now);
                age >= min_age && remaining <= margin
            }
            _ => age >= DEFAULT_LIFETIME,
        }
    }

    /// Monotonic cache validity deadline for [`CredentialCacheState`].
    ///
    /// - `StorageCredential::S3Environment`: unbounded (`None`).
    /// - Expiring credentials: `fetched_at + remaining - min(5s, remaining / 10)`.
    /// - Unbounded vended secrets: `fetched_at + DEFAULT_LIFETIME` (1800s) so failed
    ///   background refresh on revocation enters `Bypass` and forces re-validation.
    fn cache_valid_until(&self) -> Option<tokio::time::Instant> {
        if matches!(
            self.credential.as_ref(),
            StorageCredential::S3Environment { .. }
        ) {
            return None;
        }
        match (self.expires_at, self.lifetime) {
            (Some(_), Some(remaining)) => {
                let skew = CACHE_SKEW_MARGIN.min(remaining / 10);
                let valid_duration = remaining.saturating_sub(skew);
                self.fetched_at.checked_add(valid_duration)
            }
            _ => self.fetched_at.checked_add(DEFAULT_LIFETIME),
        }
    }
}

struct CredentialState {
    fetch: StorageCredentialFetch,
    current: Option<CurrentCredential>,
    epoch: u64,
    /// The time and the error of the last fetch, if it failed.
    failure: Option<(tokio::time::Instant, String)>,
}

impl CredentialState {
    /// Whether a valid credential may be proactively replaced now, clamping the retry
    /// cooldown to `min(REFRESH_INTERVAL, remaining / 3).max(1s)` so short-TTL tokens
    /// still retry before expiring.
    fn may_refresh(&self, now: tokio::time::Instant) -> bool {
        let Some((at, _)) = self.failure.as_ref() else {
            return true;
        };
        let cooldown = self.current.as_ref().and_then(|c| c.remaining(now)).map_or(
            REFRESH_INTERVAL,
            |remaining| {
                REFRESH_INTERVAL
                    .min(remaining / 3)
                    .max(MIN_REFRESH_INTERVAL)
            },
        );
        now.saturating_duration_since(*at) >= cooldown
    }

    /// Updates the current credential and publishes the new epoch and monotonic validity
    /// deadline to `cache_state`. Callers must invoke `cache_state.notify_policy_change()`
    /// strictly after dropping the `state` lock.
    ///
    /// Returns `(changed, replaced_existing)`.
    fn set_current(
        &mut self,
        new_current: CurrentCredential,
        cache_state: &CredentialCacheState,
        now: tokio::time::Instant,
    ) -> (bool, bool) {
        let prev_was_some = self.current.is_some();
        let changed = match self.current.as_ref() {
            None => true,
            Some(existing) if existing.is_expired(now) => true,
            Some(existing) => existing.credential.as_ref() != new_current.credential.as_ref(),
        };
        if changed {
            self.epoch = self.epoch.saturating_add(1);
        }
        let valid_until = new_current.cache_valid_until();
        cache_state.publish_state(self.epoch, valid_until);
        self.current = Some(new_current);
        self.failure = None;
        (changed, prev_was_some && changed)
    }
}

#[derive(Default)]
struct ProviderHooks {
    on_change: Option<CredentialChangeCallback>,
    on_policy_change: Option<PolicyChangeCallback>,
    on_storage_mismatch: Option<CredentialChangeCallback>,
    mismatch_cache_state: Option<Arc<CredentialCacheState>>,
    primary: Option<Handle>,
}

enum FetchValidationError {
    StorageMismatch,
    Other(String),
}

pub(super) struct CredentialSource {
    access: StorageAccess,
    state: Mutex<CredentialState>,
    cache_state: Arc<CredentialCacheState>,
    /// Secret-free storage backend/endpoint identity shared across read & write providers.
    expected_kind: Arc<OnceLock<StorageKind>>,
    /// Additional cache state invalidated on storage mismatch (set to `read.cache_state` on
    /// write providers so write-side mismatches always invalidate the observed read cache).
    mismatch_cache_state: Option<Arc<CredentialCacheState>>,
    on_change: Option<CredentialChangeCallback>,
    on_storage_mismatch: Option<CredentialChangeCallback>,
    primary: Option<Handle>,
    /// Held while the credential is fetched, so that it is fetched once at a time.
    pub(super) refresh: Arc<tokio::sync::Mutex<()>>,
}

impl CredentialSource {
    fn state(&self) -> MutexGuard<'_, CredentialState> {
        lock_unpoisoned(&self.state)
    }

    fn validate_fetched(
        &self,
        credentials: TableStorageCredentials,
    ) -> std::result::Result<CurrentCredential, FetchValidationError> {
        let current = CurrentCredential::from_table_credentials(credentials);
        if let Some(expected) = self.expected_kind.get()
            && !expected.matches(&current.credential)
        {
            return Err(FetchValidationError::StorageMismatch);
        }
        if current.is_expired(current.fetched_at) {
            return Err(FetchValidationError::Other(
                "the storage credential has expired when it is issued".to_string(),
            ));
        }
        let expected = self
            .expected_kind
            .get_or_init(|| StorageKind::from_credential(&current.credential));
        if !expected.matches(&current.credential) {
            return Err(FetchValidationError::StorageMismatch);
        }
        Ok(current)
    }

    fn storage_mismatch_message(&self) -> String {
        if self.on_storage_mismatch.is_some() {
            "the catalog issued a storage credential for another storage than \
             before, which is used when the table is next used"
                .to_string()
        } else {
            "the storage credential is for another storage than before".to_string()
        }
    }

    /// Fetches the credential. The state is not locked while the credential is fetched,
    /// and all callbacks (`on_policy_change`, `on_change`, `on_storage_mismatch`) run
    /// strictly after dropping `self.state` and `cache_state.writer`.
    async fn fetch(&self) -> std::result::Result<(Arc<StorageCredential>, Option<i64>), String> {
        let fetch = Arc::clone(&self.state().fetch);
        let fetched = match tokio::time::timeout(FETCH_TIMEOUT, fetch(self.access)).await {
            Ok(Ok(credentials)) => self.validate_fetched(credentials),
            Ok(Err(message)) => Err(FetchValidationError::Other(message)),
            Err(_) => Err(FetchValidationError::Other(format!(
                "the storage credential is not issued within {} seconds",
                FETCH_TIMEOUT.as_secs()
            ))),
        };
        let (result, notify_policy, notify_change, storage_mismatch) = {
            let now = tokio::time::Instant::now();
            let mut state = self.state();
            match fetched {
                Ok(fetched) => {
                    let credential = (Arc::clone(&fetched.credential), fetched.expires_at_ms);
                    let (_changed, replaced_existing) =
                        state.set_current(fetched, &self.cache_state, now);
                    (Ok(credential), true, replaced_existing, false)
                }
                Err(FetchValidationError::StorageMismatch) => {
                    let message = self.storage_mismatch_message();
                    state.failure = Some((now, message.clone()));
                    (Err(message), false, false, true)
                }
                Err(FetchValidationError::Other(message)) => {
                    state.failure = Some((now, message.clone()));
                    (Err(message), false, false, false)
                }
            }
        };
        if notify_policy {
            self.cache_state.notify_policy_change();
        }
        if notify_change && let Some(on_change) = &self.on_change {
            on_change();
        }
        if storage_mismatch {
            self.cache_state.mark_invalidated();
            if let Some(target) = &self.mismatch_cache_state {
                target.mark_invalidated();
            }
            if let Some(on_mismatch) = &self.on_storage_mismatch {
                on_mismatch();
            }
        }
        result
    }
}

/// Concrete provider for [`StorageCredential`] issued for an access level.
///
/// The credential is fetched when first used and proactively refreshed before it expires.
#[derive(Clone)]
pub(super) struct VendedCredentialProvider {
    pub(super) source: Arc<CredentialSource>,
}

impl fmt::Debug for VendedCredentialProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VendedCredentialProvider")
            .field("access", &self.source.access)
            .finish_non_exhaustive()
    }
}

impl VendedCredentialProvider {
    fn build(
        access: StorageAccess,
        initial: Option<TableStorageCredentials>,
        fetch: StorageCredentialFetch,
        expected_kind: Arc<OnceLock<StorageKind>>,
        hooks: ProviderHooks,
    ) -> Self {
        let current = initial.map(|credentials| {
            let _ = expected_kind.set(StorageKind::from_credential(&credentials.credential));
            CurrentCredential::from_table_credentials(credentials)
        });
        let origin = current
            .as_ref()
            .map_or_else(tokio::time::Instant::now, |c| c.fetched_at);
        let (epoch, valid_until) = match current.as_ref() {
            Some(cur) => (1, cur.cache_valid_until()),
            None => (0, None),
        };
        let cache_state = Arc::new(CredentialCacheState::new(
            origin,
            epoch,
            valid_until,
            hooks.on_policy_change,
        ));
        Self {
            source: Arc::new(CredentialSource {
                access,
                state: Mutex::new(CredentialState {
                    fetch,
                    current,
                    epoch,
                    failure: None,
                }),
                cache_state,
                expected_kind,
                mismatch_cache_state: hooks.mismatch_cache_state,
                on_change: hooks.on_change,
                on_storage_mismatch: hooks.on_storage_mismatch,
                primary: hooks.primary,
                refresh: Arc::new(tokio::sync::Mutex::new(())),
            }),
        }
    }

    #[cfg(test)]
    pub(super) fn new(
        access: StorageAccess,
        initial: Option<TableStorageCredentials>,
        fetch: StorageCredentialFetch,
        on_change: Option<CredentialChangeCallback>,
        on_policy_change: Option<PolicyChangeCallback>,
    ) -> Self {
        Self::build(
            access,
            initial,
            fetch,
            Arc::new(OnceLock::new()),
            ProviderHooks {
                on_change,
                on_policy_change,
                on_storage_mismatch: None,
                mismatch_cache_state: None,
                primary: None,
            },
        )
    }

    pub(super) fn cache_state(&self) -> Arc<CredentialCacheState> {
        Arc::clone(&self.source.cache_state)
    }

    /// Returns the credential and its wire-reported expiration timestamp in Unix milliseconds.
    pub(super) async fn get(
        &self,
    ) -> std::result::Result<(Arc<StorageCredential>, Option<i64>), String> {
        let source = &self.source;
        {
            let now = tokio::time::Instant::now();
            let state = source.state();
            if let Some(current) = state.current.as_ref()
                && !current.is_expired(now)
            {
                // A valid credential is replaced in the background, so that the requests
                // to the storage do not wait for the catalog.
                let refresh = current.needs_refresh(now) && state.may_refresh(now);
                let credential = (Arc::clone(&current.credential), current.expires_at_ms);
                drop(state);
                if refresh
                    && let Some(handle) = source
                        .primary
                        .clone()
                        .or_else(|| Handle::try_current().ok())
                    && let Ok(guard) = Arc::clone(&source.refresh).try_lock_owned()
                {
                    let source = Arc::clone(source);
                    handle.spawn_detached(async move {
                        let _guard = guard;
                        if let Err(e) = source.fetch().await {
                            warn!("failed to replace a storage credential before it expires: {e}");
                        }
                    });
                }
                return Ok(credential);
            }
        }
        // No credential is valid, so the requests wait for the one that fetches it.
        let _guard = source.refresh.lock().await;
        {
            let now = tokio::time::Instant::now();
            let state = source.state();
            if let Some(current) = state.current.as_ref()
                && !current.is_expired(now)
            {
                return Ok((Arc::clone(&current.credential), current.expires_at_ms));
            }
            if let Some((at, message)) = state.failure.as_ref()
                && now.saturating_duration_since(*at) < FAILURE_BACKOFF
            {
                return Err(message.clone());
            }
        }
        source.fetch().await
    }

    /// Returns the credential for a caller that keeps it and asks again before it expires.
    /// A valid credential that should be replaced is replaced first, and is returned
    /// if it cannot be replaced.
    pub(super) async fn get_fresh(
        &self,
    ) -> std::result::Result<(Arc<StorageCredential>, Option<i64>), String> {
        let source = &self.source;
        let is_stale = |state: &CredentialState| {
            let now = tokio::time::Instant::now();
            state
                .current
                .as_ref()
                .is_some_and(|x| !x.is_expired(now) && x.needs_refresh(now))
                && state.may_refresh(now)
        };
        if is_stale(&source.state()) {
            let _guard = source.refresh.lock().await;
            if is_stale(&source.state())
                && let Err(e) = source.fetch().await
            {
                warn!("failed to replace a storage credential before it expires: {e}");
            }
        }
        self.get().await
    }

    /// Whether this provider has received at least one credential for its access level.
    pub(super) fn has_credential(&self) -> bool {
        self.source.state().current.is_some()
    }

    /// Replaces the refresh fetch callback in place when reusing an existing route.
    pub(super) fn set_fetch(&self, fetch: StorageCredentialFetch) {
        self.source.state().fetch = fetch;
    }

    /// Updates the cached credential in place and returns `true` when the active
    /// credential changed (advancing the cache epoch).
    ///
    /// - Returns `false` when `credentials` is already expired or mismatches the route's
    ///   [`StorageKind`], preserving any valid refreshed credential while keeping an
    ///   already-expired route expired so the next I/O triggers a refresh.
    /// - Always accepts and replaces the credential when missing, expired, or carrying
    ///   different unexpired credential material (even when the incoming TTL is shorter),
    ///   advancing the cache epoch and returning `true`.
    /// - When the same unexpired credential is presented, updates expiry in place when
    ///   fresher without bumping the cache epoch and returns `false`.
    pub(super) fn update_if_newer(&self, credentials: TableStorageCredentials) -> bool {
        let Ok(new_current) = self.source.validate_fetched(credentials) else {
            return false;
        };
        let (changed, replaced) = {
            let now = tokio::time::Instant::now();
            let mut state = self.source.state();
            let should_replace = match state.current.as_ref() {
                None => true,
                Some(existing) if existing.is_expired(now) => true,
                Some(existing)
                    if existing.credential.as_ref() != new_current.credential.as_ref() =>
                {
                    true
                }
                Some(existing) => match (new_current.expires_at, existing.expires_at) {
                    (Some(new_exp), Some(old_exp)) => new_exp >= old_exp,
                    (Some(_), None) | (None, None) => true,
                    (None, Some(_)) => false,
                },
            };
            if should_replace {
                let (changed, _) = state.set_current(new_current, &self.source.cache_state, now);
                (changed, true)
            } else {
                (false, false)
            }
        };
        if replaced {
            self.source.cache_state.notify_policy_change();
        }
        changed
    }
}

/// Thin stateless adapter that converts credentials from a shared
/// [`VendedCredentialProvider`] into a backend-specific `object_store` credential
/// without retaining initial secrets or adding a second refresh loop or lock layer.
pub(super) struct VendedCredentialAdapter<C> {
    inner: VendedCredentialProvider,
    _marker: PhantomData<fn() -> C>,
}

impl<C> VendedCredentialAdapter<C> {
    pub(super) fn new(inner: VendedCredentialProvider) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
    }
}

impl<C> fmt::Debug for VendedCredentialAdapter<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VendedCredentialAdapter")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl<C: BackendCredential> CredentialProvider for VendedCredentialAdapter<C> {
    type Credential = C;

    async fn get_credential(&self) -> Result<Arc<C>> {
        let (credential, _) = self.inner.get().await.map_err(credential_error)?;
        let converted = C::try_from_storage_credential(credential.as_ref()).ok_or_else(|| {
            credential_error("the storage credential cannot be used for the storage".to_string())
        })?;
        Ok(Arc::new(converted))
    }
}

/// The storage credentials issued for an owner in a session.
///
/// The object stores of the session and the workers of the session get the credentials
/// from here, so that the catalog is asked once for all of them. A worker has the
/// credentials that it fetched from the session here, so that the session is asked once
/// for the object stores of the worker.
pub(super) struct SessionCredentials {
    pub(super) read: VendedCredentialProvider,
    pub(super) write: VendedCredentialProvider,
}

impl SessionCredentials {
    /// Creates driver-side credentials initialized with `initial` and centralized
    /// [`StorageKind`] mismatch validation across both read and write providers.
    pub(super) fn new_driver(
        initial: TableStorageCredentials,
        fetch: StorageCredentialFetch,
        on_change: Option<CredentialChangeCallback>,
        on_policy_change: Option<PolicyChangeCallback>,
        on_storage_mismatch: Option<CredentialChangeCallback>,
        primary: Option<Handle>,
    ) -> Self {
        let expected_kind = Arc::new(OnceLock::new());
        let _ = expected_kind.set(StorageKind::from_credential(&initial.credential));
        let initial_write = (initial.access == StorageAccess::ReadWrite).then(|| initial.clone());
        let read = VendedCredentialProvider::build(
            StorageAccess::Read,
            Some(initial),
            Arc::clone(&fetch),
            Arc::clone(&expected_kind),
            ProviderHooks {
                on_change: on_change.clone(),
                on_policy_change: on_policy_change.clone(),
                on_storage_mismatch: on_storage_mismatch.clone(),
                mismatch_cache_state: None,
                primary: primary.clone(),
            },
        );
        let read_cache_state = read.cache_state();
        let write = VendedCredentialProvider::build(
            StorageAccess::ReadWrite,
            initial_write,
            fetch,
            expected_kind,
            ProviderHooks {
                on_change,
                on_policy_change,
                on_storage_mismatch,
                mismatch_cache_state: Some(read_cache_state),
                primary,
            },
        );
        Self { read, write }
    }

    /// Creates cold worker-side credentials whose shared [`StorageKind`] is pinned on
    /// the first successful fetch and validated centrally before every `set_current`.
    pub(super) fn new_worker(
        fetch: StorageCredentialFetch,
        on_policy_change: Option<PolicyChangeCallback>,
        primary: Option<Handle>,
    ) -> Self {
        let expected_kind = Arc::new(OnceLock::new());
        let read = VendedCredentialProvider::build(
            StorageAccess::Read,
            None,
            Arc::clone(&fetch),
            Arc::clone(&expected_kind),
            ProviderHooks {
                on_change: None,
                on_policy_change: on_policy_change.clone(),
                on_storage_mismatch: None,
                mismatch_cache_state: None,
                primary: primary.clone(),
            },
        );
        let read_cache_state = read.cache_state();
        let write = VendedCredentialProvider::build(
            StorageAccess::ReadWrite,
            None,
            fetch,
            expected_kind,
            ProviderHooks {
                on_change: None,
                on_policy_change,
                on_storage_mismatch: None,
                mismatch_cache_state: Some(read_cache_state),
                primary,
            },
        );
        Self { read, write }
    }

    fn provider_ref(&self, access: StorageAccess) -> &VendedCredentialProvider {
        match access {
            StorageAccess::Read => &self.read,
            StorageAccess::ReadWrite => &self.write,
        }
    }

    pub(super) fn provider(&self, access: StorageAccess) -> VendedCredentialProvider {
        self.provider_ref(access).clone()
    }

    /// Whether the session already holds a credential covering `access`.
    pub(super) fn has_access(&self, access: StorageAccess) -> bool {
        self.provider_ref(access).has_credential()
    }

    pub(super) fn current_credentials(
        &self,
        access: StorageAccess,
    ) -> Option<TableStorageCredentials> {
        let state = self.provider_ref(access).source.state();
        let current = state.current.as_ref()?;
        Some(TableStorageCredentials {
            credential: current.credential.as_ref().clone(),
            expires_at_ms: current.expires_at_ms,
            access,
        })
    }

    async fn get_credentials(
        &self,
        access: StorageAccess,
        fresh: bool,
    ) -> std::result::Result<TableStorageCredentials, String> {
        let provider = self.provider_ref(access);
        let (credential, expires_at_ms) = if fresh {
            provider.get_fresh().await?
        } else {
            provider.get().await?
        };
        Ok(TableStorageCredentials {
            credential: credential.as_ref().clone(),
            expires_at_ms,
            access,
        })
    }

    pub(super) async fn get(
        &self,
        access: StorageAccess,
    ) -> std::result::Result<TableStorageCredentials, String> {
        self.get_credentials(access, true).await
    }

    pub(super) async fn get_for_store(
        &self,
        access: StorageAccess,
    ) -> std::result::Result<TableStorageCredentials, String> {
        self.get_credentials(access, false).await
    }

    /// Replaces the refresh fetch callback on both read and write providers in place.
    pub(super) fn set_fetch(&self, fetch: StorageCredentialFetch) {
        self.read.set_fetch(Arc::clone(&fetch));
        self.write.set_fetch(fetch);
    }

    /// Updates cached initial credentials in place and returns `true` when any active
    /// credential changed (advancing its cache epoch).
    pub(super) fn update_initial(&self, initial: TableStorageCredentials) -> bool {
        if initial.access == StorageAccess::ReadWrite {
            let read_changed = self.read.update_if_newer(initial.clone());
            let write_changed = self.write.update_if_newer(initial);
            read_changed || write_changed
        } else {
            self.read.update_if_newer(initial)
        }
    }
}
