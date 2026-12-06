// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::future::BoxFuture;
use log::warn;
use object_store::aws::AwsCredential;
use object_store::azure::AzureCredential;
use object_store::gcp::GcpCredential;
use object_store::{CredentialProvider, Result};
use percent_encoding::percent_decode_str;
use sail_common_datafusion::catalog::{StorageAccess, StorageCredential, TableStorageCredentials};

use super::lock_unpoisoned;

/// A credential is replaced when it expires within this time.
const REFRESH_MARGIN: Duration = Duration::from_secs(300);
/// A credential that is not expired yet is replaced at most once within this time,
/// and a failed replacement is repeated after this time.
pub(super) const REFRESH_INTERVAL: Duration = Duration::from_secs(30);
/// A credential without an expiration time is replaced after this time.
pub(super) const DEFAULT_LIFETIME: Duration = Duration::from_secs(1800);
/// When no credential is valid and the credential cannot be fetched,
/// the requests within this time fail without another fetch.
pub(super) const FAILURE_BACKOFF: Duration = Duration::from_secs(5);
/// A fetch of the credential that does not finish within this time fails.
pub(super) const FETCH_TIMEOUT: Duration = Duration::from_secs(60);

/// Gets the storage credentials for an access level from where they are issued.
/// The error message must not contain secret values.
pub type StorageCredentialFetch = Arc<
    dyn Fn(
            StorageAccess,
        ) -> BoxFuture<'static, std::result::Result<TableStorageCredentials, String>>
        + Send
        + Sync,
>;

pub(super) fn credential_error(message: String) -> object_store::Error {
    object_store::Error::Generic {
        store: "vended credentials",
        source: message.into(),
    }
}

/// Returns the message of an error that says why a credential cannot be fetched.
fn credential_error_message(error: object_store::Error) -> String {
    match error {
        object_store::Error::Generic {
            store: "vended credentials",
            source,
        } => source.to_string(),
        error => error.to_string(),
    }
}

/// Sentinel `expires_at_ms` value indicating no expiry enforcement in [`CredentialCacheState`].
pub(super) const NO_EXPIRY_MS: i64 = i64::MAX;

/// Callback invoked when a [`VendedCredentialProvider`] replaces an existing credential during `fetch`.
pub(super) type CredentialChangeCallback = Arc<dyn Fn() + Send + Sync>;

pub(super) fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|x| i64::try_from(x.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

/// Lock-free, tear-free credential cache validity and epoch state shared with
/// [`super::routing::PrefixRoutingObjectStore`].
#[derive(Debug)]
pub(super) struct CredentialCacheState {
    epoch: AtomicU64,
    expires_at_ms: AtomicI64,
    invalidated: AtomicBool,
}

impl CredentialCacheState {
    fn new(epoch: u64, expires_at_ms: i64) -> Self {
        Self {
            epoch: AtomicU64::new(epoch),
            expires_at_ms: AtomicI64::new(expires_at_ms),
            invalidated: AtomicBool::new(false),
        }
    }

    pub(super) fn mark_invalidated(&self) {
        self.invalidated.store(true, Ordering::Release);
    }

    pub(super) fn is_invalidated(&self) -> bool {
        self.invalidated.load(Ordering::Acquire)
    }

    /// Returns the live credential epoch when the credential is initialized, non-expired,
    /// and not invalidated, or `None` when caches must be bypassed.
    pub(super) fn live_epoch(&self, now_ms: &mut Option<i64>) -> Option<u64> {
        if self.invalidated.load(Ordering::Acquire) {
            return None;
        }
        // Tear-free reader order: load `expires_at_ms` BEFORE `epoch` (paired with writer
        // storing `epoch` BEFORE `expires_at_ms`), so a reader can never pair a new valid
        // expiry with an old expired epoch.
        let exp = self.expires_at_ms.load(Ordering::Acquire);
        let epoch = self.epoch.load(Ordering::Acquire);
        if epoch == 0 {
            return None;
        }
        if exp != NO_EXPIRY_MS {
            let now = *now_ms.get_or_insert_with(now_unix_ms);
            if now >= exp {
                return None;
            }
        }
        Some(epoch)
    }
}

/// A credential of an object store that is created from a storage credential.
pub(super) trait VendedCredential: Sized + Send + Sync + 'static {
    fn try_from_credential(credential: StorageCredential) -> Option<Self>;
    fn same_credential(&self, other: &Self) -> bool;
    /// Whether this credential carries a vended secret refreshed via [`VendedCredentialProvider`].
    /// Ambient endpoint-only routes (such as `StorageCredential::S3Environment`) return `false`
    /// so they never enter a permanent expired-bypass state.
    fn has_vended_secret(&self) -> bool {
        true
    }
}

impl VendedCredential for AwsCredential {
    fn try_from_credential(credential: StorageCredential) -> Option<Self> {
        match credential {
            StorageCredential::S3 {
                access_key_id,
                secret_access_key,
                session_token,
                endpoint: _,
            } => Some(AwsCredential {
                key_id: access_key_id,
                secret_key: secret_access_key,
                token: session_token,
            }),
            _ => None,
        }
    }

    fn same_credential(&self, other: &Self) -> bool {
        self == other
    }
}

impl VendedCredential for AzureCredential {
    fn try_from_credential(credential: StorageCredential) -> Option<Self> {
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

    fn same_credential(&self, other: &Self) -> bool {
        self == other
    }
}

impl VendedCredential for GcpCredential {
    fn try_from_credential(credential: StorageCredential) -> Option<Self> {
        match credential {
            StorageCredential::GcsOauth { token } => Some(GcpCredential { bearer: token }),
            _ => None,
        }
    }

    fn same_credential(&self, other: &Self) -> bool {
        self == other
    }
}

impl VendedCredential for StorageCredential {
    fn try_from_credential(credential: StorageCredential) -> Option<Self> {
        Some(credential)
    }

    fn same_credential(&self, other: &Self) -> bool {
        self == other
    }

    fn has_vended_secret(&self) -> bool {
        !matches!(self, Self::S3Environment { .. })
    }
}

fn encode_expiry<C: VendedCredential>(current: &CurrentCredential<C>) -> i64 {
    if !current.credential.has_vended_secret() {
        return NO_EXPIRY_MS;
    }
    match current.expires_at_ms {
        Some(ms) => ms.min(NO_EXPIRY_MS - 1),
        None => NO_EXPIRY_MS,
    }
}

struct CurrentCredential<C> {
    credential: Arc<C>,
    expires_at_ms: Option<i64>,
    fetched_at: tokio::time::Instant,
}

impl<C> CurrentCredential<C> {
    /// Returns the time until the credential expires, or nothing if it does not expire.
    fn remaining(&self) -> Option<Duration> {
        let now = now_unix_ms();
        self.expires_at_ms.map(|expires_at_ms| {
            Duration::from_millis(u64::try_from(expires_at_ms.saturating_sub(now)).unwrap_or(0))
        })
    }

    fn is_expired(&self) -> bool {
        self.remaining().is_some_and(|x| x.is_zero())
    }

    /// Whether the credential is valid but should be replaced.
    /// A credential without an expiration time is replaced regularly,
    /// since the storage may stop accepting it at a time that is not known.
    fn needs_refresh(&self) -> bool {
        let age = self.fetched_at.elapsed();
        age >= REFRESH_INTERVAL
            && self
                .remaining()
                .map_or(age >= DEFAULT_LIFETIME, |x| x <= REFRESH_MARGIN)
    }
}

struct CredentialState<C> {
    fetch: StorageCredentialFetch,
    current: Option<CurrentCredential<C>>,
    epoch: u64,
    /// The time and the error of the last fetch, if it failed.
    failure: Option<(tokio::time::Instant, String)>,
}

impl<C> CredentialState<C> {
    /// Whether a valid credential may be replaced now, which is not the case right
    /// after a failure to replace it.
    fn may_refresh(&self) -> bool {
        self.failure
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= REFRESH_INTERVAL)
    }
}

impl<C: VendedCredential> CredentialState<C> {
    /// Updates the current credential and publishes the new epoch and expiry to `cache_state`
    /// in tear-free writer order (`epoch` BEFORE `expires_at_ms`).
    ///
    /// Returns `(changed, replaced_existing)`.
    fn set_current(
        &mut self,
        new_current: CurrentCredential<C>,
        cache_state: &CredentialCacheState,
    ) -> (bool, bool) {
        let prev_was_some = self.current.is_some();
        let changed = match self.current.as_ref() {
            None => true,
            Some(existing) if existing.is_expired() => true,
            Some(existing) => !existing.credential.same_credential(&new_current.credential),
        };
        if changed {
            self.epoch = self.epoch.saturating_add(1);
            cache_state.epoch.store(self.epoch, Ordering::Release);
        }
        cache_state
            .expires_at_ms
            .store(encode_expiry(&new_current), Ordering::Release);
        self.current = Some(new_current);
        self.failure = None;
        (changed, prev_was_some && changed)
    }
}

pub(super) struct CredentialSource<C> {
    access: StorageAccess,
    state: Mutex<CredentialState<C>>,
    cache_state: Arc<CredentialCacheState>,
    on_change: Option<CredentialChangeCallback>,
    /// Held while the credential is fetched, so that it is fetched once at a time.
    pub(super) refresh: Arc<tokio::sync::Mutex<()>>,
}

impl<C: VendedCredential> CredentialSource<C> {
    fn state(&self) -> MutexGuard<'_, CredentialState<C>> {
        lock_unpoisoned(&self.state)
    }

    fn current(
        credentials: TableStorageCredentials,
    ) -> std::result::Result<CurrentCredential<C>, String> {
        let credential = C::try_from_credential(credentials.credential)
            .ok_or_else(|| "the storage credential cannot be used for the storage".to_string())?;
        Ok(CurrentCredential {
            credential: Arc::new(credential),
            expires_at_ms: credentials.expires_at_ms,
            fetched_at: tokio::time::Instant::now(),
        })
    }

    /// Fetches the credential. The state is not locked while the credential is fetched.
    /// A fetch that times out or returns an expired credential fails.
    async fn fetch(&self) -> Result<(Arc<C>, Option<i64>)> {
        let fetch = Arc::clone(&self.state().fetch);
        let fetched = match tokio::time::timeout(FETCH_TIMEOUT, fetch(self.access)).await {
            Ok(Ok(credentials)) => Self::current(credentials).and_then(|current| {
                if current.is_expired() {
                    Err("the storage credential has expired when it is issued".to_string())
                } else {
                    Ok(current)
                }
            }),
            Ok(Err(message)) => Err(message),
            Err(_) => Err(format!(
                "the storage credential is not issued within {} seconds",
                FETCH_TIMEOUT.as_secs()
            )),
        };
        let (result, notify) = {
            let mut state = self.state();
            match fetched {
                Ok(fetched) => {
                    let credential = (Arc::clone(&fetched.credential), fetched.expires_at_ms);
                    let (_changed, replaced_existing) =
                        state.set_current(fetched, &self.cache_state);
                    (Ok(credential), replaced_existing)
                }
                Err(message) => {
                    state.failure = Some((tokio::time::Instant::now(), message.clone()));
                    (Err(credential_error(message)), false)
                }
            }
        };
        if notify && let Some(on_change) = &self.on_change {
            on_change();
        }
        result
    }
}

/// Provides the storage credential issued for an access level to an object store.
/// The credential is fetched when it is first used and before it expires.
pub(super) struct VendedCredentialProvider<C> {
    pub(super) source: Arc<CredentialSource<C>>,
}

impl<C> Clone for VendedCredentialProvider<C> {
    fn clone(&self) -> Self {
        Self {
            source: Arc::clone(&self.source),
        }
    }
}

impl<C: VendedCredential> VendedCredentialProvider<C> {
    fn from_current(
        access: StorageAccess,
        current: Option<CurrentCredential<C>>,
        fetch: StorageCredentialFetch,
        on_change: Option<CredentialChangeCallback>,
    ) -> Self {
        let (epoch, expires_at_ms) = match current.as_ref() {
            Some(cur) => (1, encode_expiry(cur)),
            None => (0, NO_EXPIRY_MS),
        };
        Self {
            source: Arc::new(CredentialSource {
                access,
                state: Mutex::new(CredentialState {
                    fetch,
                    current,
                    epoch,
                    failure: None,
                }),
                cache_state: Arc::new(CredentialCacheState::new(epoch, expires_at_ms)),
                on_change,
                refresh: Arc::new(tokio::sync::Mutex::new(())),
            }),
        }
    }

    #[cfg(test)]
    pub(super) fn try_new(
        access: StorageAccess,
        initial: Option<TableStorageCredentials>,
        fetch: StorageCredentialFetch,
    ) -> Result<Self> {
        Self::try_new_with_on_change(access, initial, fetch, None)
    }

    #[cfg(test)]
    pub(super) fn try_new_with_on_change(
        access: StorageAccess,
        initial: Option<TableStorageCredentials>,
        fetch: StorageCredentialFetch,
        on_change: Option<CredentialChangeCallback>,
    ) -> Result<Self> {
        let current = initial
            .map(CredentialSource::current)
            .transpose()
            .map_err(credential_error)?;
        Ok(Self::from_current(access, current, fetch, on_change))
    }

    pub(super) fn cache_state(&self) -> Arc<CredentialCacheState> {
        Arc::clone(&self.source.cache_state)
    }
}

impl VendedCredentialProvider<StorageCredential> {
    pub(super) fn new_storage(
        access: StorageAccess,
        initial: Option<TableStorageCredentials>,
        fetch: StorageCredentialFetch,
        on_change: Option<CredentialChangeCallback>,
    ) -> Self {
        let current = initial.map(|credentials| CurrentCredential {
            credential: Arc::new(credentials.credential),
            expires_at_ms: credentials.expires_at_ms,
            fetched_at: tokio::time::Instant::now(),
        });
        Self::from_current(access, current, fetch, on_change)
    }
}

impl<C> fmt::Debug for VendedCredentialProvider<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VendedCredentialProvider")
            .field("access", &self.source.access)
            .finish_non_exhaustive()
    }
}

impl<C: VendedCredential> VendedCredentialProvider<C> {
    /// Returns the credential and the time when it expires, in milliseconds since
    /// the Unix epoch.
    async fn get(&self) -> Result<(Arc<C>, Option<i64>)> {
        let source = &self.source;
        {
            let state = source.state();
            if let Some(current) = state.current.as_ref()
                && !current.is_expired()
            {
                // A valid credential is replaced in the background, so that the requests
                // to the storage do not wait for the catalog.
                let refresh = current.needs_refresh() && state.may_refresh();
                let credential = (Arc::clone(&current.credential), current.expires_at_ms);
                drop(state);
                if refresh && let Ok(guard) = Arc::clone(&source.refresh).try_lock_owned() {
                    let source = Arc::clone(source);
                    tokio::spawn(async move {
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
            let state = source.state();
            if let Some(current) = state.current.as_ref()
                && !current.is_expired()
            {
                return Ok((Arc::clone(&current.credential), current.expires_at_ms));
            }
            if let Some((at, message)) = state.failure.as_ref()
                && at.elapsed() < FAILURE_BACKOFF
            {
                return Err(credential_error(message.clone()));
            }
        }
        source.fetch().await
    }

    /// Returns the credential for one who keeps it and asks again before it expires.
    /// A valid credential that should be replaced is replaced first, and is returned
    /// if it cannot be replaced.
    async fn get_fresh(&self) -> Result<(Arc<C>, Option<i64>)> {
        let source = &self.source;
        let stale = |state: &CredentialState<C>| {
            state
                .current
                .as_ref()
                .is_some_and(|x| !x.is_expired() && x.needs_refresh())
                && state.may_refresh()
        };
        if stale(&source.state()) {
            let _guard = source.refresh.lock().await;
            if stale(&source.state())
                && let Err(e) = source.fetch().await
            {
                warn!("failed to replace a storage credential before it expires: {e}");
            }
        }
        self.get().await
    }

    /// Whether this provider has received at least one credential for its access level.
    fn has_credential(&self) -> bool {
        self.source.state().current.is_some()
    }

    /// Replaces the refresh fetch callback in place when reusing an existing route.
    fn set_fetch(&self, fetch: StorageCredentialFetch) {
        self.source.state().fetch = fetch;
    }

    /// Updates the cached credential in place and returns `true` when the active
    /// credential changed (advancing the cache epoch).
    ///
    /// - Returns `false` when `credentials` is already expired or unusable for this
    ///   credential type, preserving any valid refreshed credential while keeping an
    ///   already-expired route expired so the next I/O triggers a refresh.
    /// - Always accepts and replaces the credential when missing, expired, or carrying
    ///   different unexpired credential material (even when the incoming TTL is shorter),
    ///   advancing the cache epoch and returning `true`.
    /// - When the same unexpired credential is presented, updates expiry in place when
    ///   fresher without bumping the cache epoch and returns `false`.
    pub(super) fn update_if_newer(&self, credentials: TableStorageCredentials) -> bool {
        let Ok(new_current) = CredentialSource::<C>::current(credentials) else {
            return false;
        };
        if new_current.is_expired() {
            return false;
        }
        let mut state = self.source.state();
        let should_replace = match state.current.as_ref() {
            None => true,
            Some(existing) if existing.is_expired() => true,
            Some(existing) if !existing.credential.same_credential(&new_current.credential) => true,
            Some(existing) => match (new_current.expires_at_ms, existing.expires_at_ms) {
                (Some(new_exp), Some(old_exp)) => new_exp >= old_exp,
                (Some(_), None) | (None, None) => true,
                (None, Some(_)) => false,
            },
        };
        if should_replace {
            let (changed, _) = state.set_current(new_current, &self.source.cache_state);
            changed
        } else {
            false
        }
    }
}

#[async_trait::async_trait]
impl<C: VendedCredential> CredentialProvider for VendedCredentialProvider<C> {
    type Credential = C;

    async fn get_credential(&self) -> Result<Arc<C>> {
        Ok(self.get().await?.0)
    }
}

/// Thin stateless adapter that converts credentials from a shared
/// [`VendedCredentialProvider<StorageCredential>`] into a backend-specific
/// object-store credential without adding a second refresh loop or lock layer.
pub(super) struct VendedCredentialAdapter<C> {
    inner: VendedCredentialProvider<StorageCredential>,
    expected_kind: Option<StorageCredential>,
    _marker: PhantomData<fn() -> C>,
}

impl<C> VendedCredentialAdapter<C> {
    pub(super) fn new(
        inner: VendedCredentialProvider<StorageCredential>,
        expected_kind: Option<StorageCredential>,
    ) -> Self {
        Self {
            inner,
            expected_kind,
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
impl<C: VendedCredential> CredentialProvider for VendedCredentialAdapter<C> {
    type Credential = C;

    async fn get_credential(&self) -> Result<Arc<C>> {
        let (credential, _) = self.inner.get().await?;
        if let Some(expected) = &self.expected_kind
            && !credential.is_for_storage_of(expected)
        {
            self.inner.cache_state().mark_invalidated();
            return Err(credential_error(
                "the storage credential is for another storage than before".to_string(),
            ));
        }
        let converted = C::try_from_credential(credential.as_ref().clone()).ok_or_else(|| {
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
    pub(super) read: VendedCredentialProvider<StorageCredential>,
    pub(super) write: VendedCredentialProvider<StorageCredential>,
}

impl SessionCredentials {
    fn provider_ref(&self, access: StorageAccess) -> &VendedCredentialProvider<StorageCredential> {
        match access {
            StorageAccess::Read => &self.read,
            StorageAccess::ReadWrite => &self.write,
        }
    }

    pub(super) fn provider(
        &self,
        access: StorageAccess,
    ) -> VendedCredentialProvider<StorageCredential> {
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
        let result = if fresh {
            provider.get_fresh().await
        } else {
            provider.get().await
        };
        let (credential, expires_at_ms) = result.map_err(credential_error_message)?;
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
        let is_read_write = initial.access == StorageAccess::ReadWrite;
        let read_changed = self.read.update_if_newer(initial.clone());
        let write_changed = if is_read_write {
            self.write.update_if_newer(initial)
        } else {
            false
        };
        read_changed || write_changed
    }
}
