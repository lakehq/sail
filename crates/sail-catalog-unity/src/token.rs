// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/d7dea29162451fd00b9579e3d7fb546d95fb5e4a/crates/catalog-unity/src/client/token.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::borrow::Borrow;
use std::fmt::{Debug, Formatter};
use std::future::Future;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

/// Maximum proactive refresh margin before token expiry.
///
/// Actual refresh margin is clamped to `min(MAX_REFRESH_MARGIN, ttl / 4)` so short-lived
/// tokens still benefit from caching instead of refetching on every request.
const MAX_REFRESH_MARGIN: Duration = Duration::from_secs(300);

/// A temporary authentication token with an associated expiry
#[derive(Clone)]
pub struct TemporaryToken<T> {
    /// The temporary credential
    pub token: T,
    /// The instant at which this credential is no longer valid
    /// None means the credential does not expire
    pub expiry: Option<Instant>,
}

// The token is usable exactly as it is printed, so it is kept out of the debug output of the
// cache and of the credential providers that hold it.
impl<T> Debug for TemporaryToken<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TemporaryToken")
            .field("token", &"[REDACTED]")
            .field("expiry", &self.expiry)
            .finish()
    }
}

#[derive(Clone)]
struct CachedToken<T> {
    token: T,
    refresh_at: Option<Instant>,
}

impl<T> Debug for CachedToken<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedToken")
            .field("token", &"[REDACTED]")
            .field("refresh_at", &self.refresh_at)
            .finish()
    }
}

/// Provides [`TokenCache::get_or_insert_with`] which can be used to cache a
/// [`TemporaryToken`] based on its expiry
#[derive(Debug)]
pub struct TokenCache<T> {
    cache: Mutex<Option<CachedToken<T>>>,
}

impl<T> Default for TokenCache<T> {
    fn default() -> Self {
        Self {
            cache: Default::default(),
        }
    }
}

impl<T: Clone + Send> TokenCache<T> {
    /// Get current token or update with a given closure
    pub async fn get_or_insert_with<F, Fut, E>(&self, f: F) -> Result<T, E>
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = Result<TemporaryToken<T>, E>> + Send,
    {
        let mut locked = self.cache.lock().await;
        let now = Instant::now();

        if let Some(cached) = locked.as_ref()
            && cached.refresh_at.is_none_or(|refresh_at| now < refresh_at)
        {
            return Ok(cached.token.clone());
        }

        let cached = f().await?;
        let now = Instant::now();
        let refresh_at = cached.expiry.map(|expiry| {
            let ttl = expiry.saturating_duration_since(now);
            let margin = MAX_REFRESH_MARGIN.min(ttl / 4);
            now.checked_add(ttl.saturating_sub(margin))
                .unwrap_or(expiry)
        });
        let token = cached.token.clone();
        *locked = Some(CachedToken {
            token: cached.token,
            refresh_at,
        });

        Ok(token)
    }

    /// Invalidates the cached token only if it currently matches `rejected` (CAS).
    ///
    /// Prevents concurrent callers that observe a 401 on an older token from clearing a
    /// freshly refreshed token installed by another task.
    pub async fn invalidate_if_eq<Q>(&self, rejected: &Q) -> bool
    where
        T: Borrow<Q>,
        Q: PartialEq + ?Sized,
    {
        let mut locked = self.cache.lock().await;
        if locked
            .as_ref()
            .is_some_and(|cached| cached.token.borrow() == rejected)
        {
            *locked = None;
            true
        } else {
            false
        }
    }
}
