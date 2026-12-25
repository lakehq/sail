// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use object_store::CredentialProvider;
use object_store::aws::AwsCredential;
use sail_common_datafusion::catalog::{
    S3Endpoint, S3EnvironmentEndpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};

use super::{age, counting_fetch, key_id, now_ms, s3_credentials, stalled_fetch, wait_for_refresh};
use crate::vended::credentials::{
    CredentialChangeCallback, DEFAULT_LIFETIME, FAILURE_BACKOFF, PolicyChangeCallback,
    REFRESH_INTERVAL, SessionCredentials, VendedCredentialAdapter, VendedCredentialProvider,
};
use crate::vended::types::StorageCredentialFetch;

#[tokio::test]
async fn one_lake_store_uses_scoped_bearer_for_reads_and_writes() {
    use object_store::azure::AzureCredential;
    use url::Url;

    use crate::vended::builders::build_vended_onelake_store;

    let location = Url::parse("abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com").unwrap();
    for access in [StorageAccess::Read, StorageAccess::ReadWrite] {
        let initial = TableStorageCredentials {
            credential: StorageCredential::OneLakeBearer {
                token: "test-token".into(),
            },
            expires_at_ms: None,
            access,
        };
        assert_eq!(
            format!("{:?}", initial.credential),
            "StorageCredential::OneLakeBearer(<redacted>)"
        );
        let (fetch, requests) = counting_fetch(None);
        let provider = VendedCredentialProvider::new(access, Some(initial), fetch, None, None);
        let store = build_vended_onelake_store(&location, provider).unwrap();
        let credential = store.credentials().get_credential().await.unwrap();
        assert!(
            matches!(credential.as_ref(), AzureCredential::BearerToken(token) if token == "test-token")
        );
        assert!(!format!("{store:?}").contains("test-token"));
        assert!(requests.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn credential_provider_fetches_missing_and_expiring_credentials() {
    // A credential that does not expire soon is kept.
    for expires_at_ms in [None, Some(now_ms() + 3_600_000)] {
        let (fetch, requests) = counting_fetch(None);
        let provider = VendedCredentialProvider::new(
            StorageAccess::Read,
            Some(s3_credentials("initial", expires_at_ms)),
            fetch,
            None,
            None,
        );
        age(REFRESH_INTERVAL).await;
        assert_eq!(key_id(&provider).await, "initial");
        wait_for_refresh(&provider).await;
        assert!(requests.lock().unwrap().is_empty());
    }

    // A missing credential is fetched once for the access level of the provider.
    let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
    let provider = VendedCredentialProvider::new(StorageAccess::ReadWrite, None, fetch, None, None);
    assert_eq!(key_id(&provider).await, "ReadWrite-1");
    assert_eq!(key_id(&provider).await, "ReadWrite-1");
    assert_eq!(*requests.lock().unwrap(), vec![StorageAccess::ReadWrite]);

    // An expired credential is replaced before it is used.
    let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
    let provider = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() - 1))),
        fetch,
        None,
        None,
    );
    assert_eq!(key_id(&provider).await, "Read-1");
    assert_eq!(key_id(&provider).await, "Read-1");
    assert_eq!(requests.lock().unwrap().len(), 1);

    // A credential that expires soon is replaced once it is not fetched just now,
    // and is used until it is replaced.
    let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
    let provider = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() + 60_000))),
        fetch,
        None,
        None,
    );
    assert_eq!(key_id(&provider).await, "initial");
    wait_for_refresh(&provider).await;
    assert!(requests.lock().unwrap().is_empty());
    age(REFRESH_INTERVAL).await;
    assert_eq!(key_id(&provider).await, "initial");
    wait_for_refresh(&provider).await;
    assert_eq!(key_id(&provider).await, "Read-1");
    assert_eq!(*requests.lock().unwrap(), vec![StorageAccess::Read]);

    // A credential without an expiration time is replaced after a while.
    let (fetch, requests) = counting_fetch(None);
    let provider = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("initial", None)),
        fetch,
        None,
        None,
    );
    age(DEFAULT_LIFETIME).await;
    assert_eq!(key_id(&provider).await, "initial");
    wait_for_refresh(&provider).await;
    assert_eq!(key_id(&provider).await, "Read-1");
    assert_eq!(requests.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn credential_provider_does_not_wait_for_a_stalled_catalog() {
    let (fetch, requests) = stalled_fetch();
    let provider = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() + 60_000))),
        fetch,
        None,
        None,
    );
    age(REFRESH_INTERVAL).await;
    // The valid credential is used while the new one is fetched once.
    for _ in 0..3 {
        let key = tokio::time::timeout(Duration::from_secs(5), key_id(&provider))
            .await
            .unwrap();
        assert_eq!(key, "initial");
        tokio::task::yield_now().await;
    }
    assert_eq!(*requests.lock().unwrap(), 1);
}

#[tokio::test(start_paused = true)]
async fn credential_provider_fails_when_the_catalog_stalls_without_a_valid_credential() {
    let (fetch, requests) = stalled_fetch();
    let provider = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() - 1))),
        fetch,
        None,
        None,
    );
    let adapter = VendedCredentialAdapter::<AwsCredential>::new(provider.clone());
    // The request fails once the fetch times out, does not leak secrets in Debug output,
    // and requests right after the failure do not wait for the catalog again until backoff elapses.
    for _ in 0..2 {
        let error = adapter.get_credential().await.unwrap_err();
        let message = format!("{error} {error:?} {provider:?} {adapter:?}");
        assert!(message.contains("not issued within"), "{message}");
        for secret in ["initial", "secret-value", "token-value"] {
            assert!(!message.contains(secret), "{message}");
        }
    }
    assert_eq!(*requests.lock().unwrap(), 1);
    age(FAILURE_BACKOFF).await;
    assert!(adapter.get_credential().await.is_err());
    assert_eq!(*requests.lock().unwrap(), 2);
}

#[tokio::test(start_paused = true)]
async fn vended_credential_adapter_shares_single_provider_without_double_wrapping() {
    let sas = StorageCredential::AzureSas {
        token: "?sv=2024-01-01&sig=secret".to_string(),
    };
    assert_eq!(
        format!("{sas:?}"),
        "StorageCredential::AzureSas(<redacted>)"
    );
    let credentials = s3_credentials("key-value", None);
    let debug = format!("{credentials:?}");
    for secret in ["key-value", "secret-value", "token-value"] {
        assert!(!debug.contains(secret), "{debug}");
    }

    let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
    let shared = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() + 60_000))),
        fetch,
        None,
        None,
    );
    let adapter_a = VendedCredentialAdapter::<AwsCredential>::new(shared.clone());
    let adapter_b = VendedCredentialAdapter::<AwsCredential>::new(shared.clone());

    assert_eq!(adapter_a.get_credential().await.unwrap().key_id, "initial");
    assert_eq!(adapter_b.get_credential().await.unwrap().key_id, "initial");
    assert!(requests.lock().unwrap().is_empty());

    // One background refresh through `adapter_a` immediately updates `adapter_b`
    // because both adapt the exact same `VendedCredentialProvider`.
    age(REFRESH_INTERVAL).await;
    assert_eq!(adapter_a.get_credential().await.unwrap().key_id, "initial");
    wait_for_refresh(&shared).await;
    assert_eq!(adapter_a.get_credential().await.unwrap().key_id, "Read-1");
    assert_eq!(adapter_b.get_credential().await.unwrap().key_id, "Read-1");
    assert_eq!(*requests.lock().unwrap(), vec![StorageAccess::Read]);

    // Storage-kind mismatch check is centralized in `SessionCredentials` / `CredentialSource`:
    // a write-side fetch returning credentials for a different endpoint fails AND invalidates
    // both write and read `CredentialCacheState`s.
    let mismatch_fetch: StorageCredentialFetch = Arc::new(|access| {
        Box::pin(async move {
            Ok(TableStorageCredentials {
                credential: StorageCredential::S3 {
                    access_key_id: "other-key".to_string(),
                    secret_access_key: "other-secret".to_string(),
                    session_token: None,
                    endpoint: Some(S3Endpoint {
                        url: Some("http://other:9000".to_string()),
                        region: None,
                        path_style_access: None,
                    }),
                },
                expires_at_ms: Some(now_ms() + 3_600_000),
                access,
            })
        })
    });
    let (on_mismatch, mismatches) = counting_on_change();
    let (on_policy, policy_bumps) = counting_policy_change();
    let session_creds = SessionCredentials::new_driver(
        s3_credentials("initial-read", Some(now_ms() + 3_600_000)),
        mismatch_fetch,
        None,
        Some(on_policy),
        Some(on_mismatch),
        None,
    );
    let write_adapter = VendedCredentialAdapter::<AwsCredential>::new(
        session_creds.provider(StorageAccess::ReadWrite),
    );
    let err = write_adapter
        .get_credential()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("another storage"), "{err}");
    assert_eq!(mismatches.load(Ordering::SeqCst), 1);
    assert!(session_creds.write.cache_state().is_invalidated());
    assert!(session_creds.read.cache_state().is_invalidated());
    assert_eq!(session_creds.read.cache_state().live_epoch(&mut None), None);
    assert!(policy_bumps.load(Ordering::SeqCst) >= 2);
}

fn counting_on_change() -> (CredentialChangeCallback, Arc<AtomicUsize>) {
    let changes = Arc::new(AtomicUsize::new(0));
    let on_change: CredentialChangeCallback = {
        let changes = Arc::clone(&changes);
        Arc::new(move || {
            changes.fetch_add(1, Ordering::SeqCst);
        })
    };
    (on_change, changes)
}

fn counting_policy_change() -> (PolicyChangeCallback, Arc<AtomicUsize>) {
    let bumps = Arc::new(AtomicUsize::new(0));
    let on_policy_change: PolicyChangeCallback = {
        let bumps = Arc::clone(&bumps);
        Arc::new(move || {
            bumps.fetch_add(1, Ordering::SeqCst);
        })
    };
    (on_policy_change, bumps)
}

#[tokio::test(start_paused = true)]
async fn credential_cache_state_tracks_epoch_expiry_invalidation_and_on_change() {
    // 1. Cold provider (`initial: None`) starts in bypass (`epoch == 0`) and advances to
    //    `epoch == 1` on first fetch WITHOUT firing `on_change` (`prev_was_some == false`),
    //    while firing `on_policy_change`.
    let (on_change, changes) = counting_on_change();
    let (on_policy, policy_bumps) = counting_policy_change();
    let (fetch, _) = counting_fetch(Some(now_ms() + 3_600_000));
    let cold = VendedCredentialProvider::new(
        StorageAccess::Read,
        None,
        fetch,
        Some(on_change),
        Some(on_policy),
    );
    let cold_state = cold.cache_state();
    assert_eq!(cold_state.live_epoch(&mut None), None);
    assert_eq!(key_id(&cold).await, "Read-1");
    assert_eq!(cold_state.live_epoch(&mut None), Some(1));
    assert_eq!(changes.load(Ordering::SeqCst), 0);
    assert_eq!(policy_bumps.load(Ordering::SeqCst), 1);

    // 2. `update_if_newer`:
    //    - Same unexpired credential with fresher TTL -> false, epoch stays 1 (zero thrash),
    //      still notifies policy change on `set_current`.
    //    - Different unexpired credential with SHORTER TTL -> true, epoch advances to 2.
    //    - Already-expired incoming credential -> false, preserving the live refreshed credential.
    assert!(!cold.update_if_newer(s3_credentials("Read-1", Some(now_ms() + 7_200_000))));
    assert_eq!(cold_state.live_epoch(&mut None), Some(1));
    assert_eq!(policy_bumps.load(Ordering::SeqCst), 2);

    assert!(cold.update_if_newer(s3_credentials("rotated-short", Some(now_ms() + 900_000))));
    assert_eq!(cold_state.live_epoch(&mut None), Some(2));
    assert_eq!(policy_bumps.load(Ordering::SeqCst), 3);
    assert_eq!(key_id(&cold).await, "rotated-short");

    assert!(!cold.update_if_newer(s3_credentials("already-expired", Some(now_ms() - 1))));
    assert_eq!(cold_state.live_epoch(&mut None), Some(2));
    assert_eq!(policy_bumps.load(Ordering::SeqCst), 3);
    assert_eq!(key_id(&cold).await, "rotated-short");

    // 3. `mark_invalidated` forces bypass immediately even when credential is unexpired
    //    and notifies `on_policy_change`.
    cold_state.mark_invalidated();
    assert!(cold_state.is_invalidated());
    assert_eq!(cold_state.live_epoch(&mut None), None);
    assert_eq!(policy_bumps.load(Ordering::SeqCst), 4);

    // 4. Expired initial credential bypasses until `fetch()` replaces it, bumping epoch 1 -> 2
    //    and firing `on_change` (`prev_was_some == true`).
    let (on_refresh_change, refresh_changes) = counting_on_change();
    let (fetch, _) = counting_fetch(Some(now_ms() + 3_600_000));
    let expired = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("expired-initial", Some(now_ms() - 1))),
        fetch,
        Some(on_refresh_change),
        None,
    );
    let expired_state = expired.cache_state();
    assert_eq!(expired_state.live_epoch(&mut None), None);
    // Expired incoming credential against an already-expired credential returns false and keeps
    // `live_epoch() == None` (Bypass) so the next I/O triggers refresh.
    assert!(!expired.update_if_newer(s3_credentials("still-expired", Some(now_ms() - 1))));
    assert_eq!(expired_state.live_epoch(&mut None), None);
    assert_eq!(key_id(&expired).await, "Read-1");
    assert_eq!(expired_state.live_epoch(&mut None), Some(2));
    assert_eq!(refresh_changes.load(Ordering::SeqCst), 1);

    // 5. Background refresh returning the SAME unexpired credential does NOT bump epoch or
    //    fire `on_change` (zero cache thrash).
    let (on_same_change, same_changes) = counting_on_change();
    let same_fetch: StorageCredentialFetch = Arc::new(|_| {
        Box::pin(async move { Ok(s3_credentials("same-key", Some(now_ms() + 3_600_000))) })
    });
    let same = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("same-key", Some(now_ms() + 60_000))),
        same_fetch,
        Some(on_same_change),
        None,
    );
    let same_state = same.cache_state();
    assert_eq!(same_state.live_epoch(&mut None), Some(1));
    age(REFRESH_INTERVAL).await;
    assert_eq!(key_id(&same).await, "same-key");
    wait_for_refresh(&same).await;
    assert_eq!(same_state.live_epoch(&mut None), Some(1));
    assert_eq!(same_changes.load(Ordering::SeqCst), 0);

    // 6. `StorageCredential::S3Environment` never enters permanent expired-bypass state.
    let (env_fetch, _) = counting_fetch(None);
    let env_provider = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(TableStorageCredentials {
            credential: StorageCredential::S3Environment {
                endpoint: S3EnvironmentEndpoint {
                    url: "http://127.0.0.1:9000".to_string(),
                    region: Some("us-east-1".to_string()),
                    path_style_access: Some(true),
                },
            },
            expires_at_ms: Some(now_ms() - 10_000),
            access: StorageAccess::Read,
        }),
        env_fetch,
        None,
        None,
    );
    assert_eq!(env_provider.cache_state().live_epoch(&mut None), Some(1));
}

#[tokio::test(start_paused = true)]
async fn short_ttl_ratio_clamped_refresh_skew_margin_and_unbounded_vs_bounded_leases() {
    // 1. Short 60s TTL: min_age = min(30s, 60s/4) = 15s, margin = min(300s, 60s/2) = 30s.
    //    No thrashing before the 30s remaining mark, proactive refresh triggers once remaining <= 30s.
    let (fetch_60, requests_60) = counting_fetch(Some(now_ms() + 3_600_000));
    let provider_60 = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("short-60", Some(now_ms() + 60_000))),
        fetch_60,
        None,
        None,
    );
    age(Duration::from_secs(20)).await;
    assert_eq!(key_id(&provider_60).await, "short-60");
    wait_for_refresh(&provider_60).await;
    assert!(requests_60.lock().unwrap().is_empty());

    age(Duration::from_secs(11)).await;
    assert_eq!(key_id(&provider_60).await, "short-60");
    wait_for_refresh(&provider_60).await;
    assert_eq!(key_id(&provider_60).await, "Read-1");
    assert_eq!(requests_60.lock().unwrap().len(), 1);

    // 2. Very short 20s TTL: min_age = 5s, margin = 10s, retry cooldown = min(30s, remaining/3).max(1s).
    //    Refreshes proactively well before 30s `REFRESH_INTERVAL`, and a transient refresh failure
    //    retries before expiry without thrashing.
    let attempts = Arc::new(AtomicUsize::new(0));
    let flaky_fetch: StorageCredentialFetch = {
        let attempts = Arc::clone(&attempts);
        Arc::new(move |_| {
            let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
            Box::pin(async move {
                if n == 1 {
                    Err("transient refresh failure".to_string())
                } else {
                    Ok(s3_credentials(
                        "short-20-refreshed",
                        Some(now_ms() + 3_600_000),
                    ))
                }
            })
        })
    };
    let provider_20 = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("short-20", Some(now_ms() + 20_000))),
        flaky_fetch,
        None,
        None,
    );
    age(Duration::from_secs(5)).await;
    assert_eq!(key_id(&provider_20).await, "short-20");
    wait_for_refresh(&provider_20).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 0);

    // At t=11s (remaining ~9s <= 10s), first background refresh runs and fails.
    age(Duration::from_secs(6)).await;
    assert_eq!(key_id(&provider_20).await, "short-20");
    wait_for_refresh(&provider_20).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    // 1s later (t=12s): cooldown is remaining/3 (~2.6s), so no thrash.
    age(Duration::from_secs(1)).await;
    assert_eq!(key_id(&provider_20).await, "short-20");
    wait_for_refresh(&provider_20).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    // 3s later (t=15s, remaining ~5s): cooldown elapsed, retry succeeds before 20s expiry.
    age(Duration::from_secs(3)).await;
    assert_eq!(key_id(&provider_20).await, "short-20");
    wait_for_refresh(&provider_20).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(key_id(&provider_20).await, "short-20-refreshed");

    // 3. Skew-adjusted `CredentialCacheState::live_epoch`:
    //    - 60s TTL -> skew = min(5s, 6s) = 5s -> cache valid for 55s (bypasses before 60s expiry).
    //    - 20s TTL -> skew = min(5s, 2s) = 2s -> cache valid for 18s (bypasses before 20s expiry).
    let (skew_fetch_60, _) = stalled_fetch();
    let skew_60 = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("skew-60", Some(now_ms() + 60_000))),
        skew_fetch_60,
        None,
        None,
    );
    let (skew_fetch_20, _) = stalled_fetch();
    let skew_20 = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("skew-20", Some(now_ms() + 20_000))),
        skew_fetch_20,
        None,
        None,
    );
    age(Duration::from_secs(16)).await;
    assert_eq!(skew_20.cache_state().live_epoch(&mut None), Some(1));
    assert_eq!(skew_60.cache_state().live_epoch(&mut None), Some(1));
    age(Duration::from_secs(3)).await; // t = 19s: past 18s skew deadline for 20s token
    assert_eq!(skew_20.cache_state().live_epoch(&mut None), None);
    assert_eq!(skew_60.cache_state().live_epoch(&mut None), Some(1));
    age(Duration::from_secs(34)).await; // t = 53s: before 55s skew deadline for 60s token
    assert_eq!(skew_60.cache_state().live_epoch(&mut None), Some(1));
    age(Duration::from_secs(3)).await; // t = 56s: past 55s skew deadline (still 4s before expiry)
    assert_eq!(skew_60.cache_state().live_epoch(&mut None), None);

    // 4. Bounded `DEFAULT_LIFETIME` lease for `expires_at_ms = None` vended secrets vs
    //    unbounded lease for `StorageCredential::S3Environment`.
    let (secret_fetch, _) = stalled_fetch();
    let secret_no_exp = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("no-exp-secret", None)),
        secret_fetch,
        None,
        None,
    );
    let (env_fetch, _) = stalled_fetch();
    let env_unbounded = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(TableStorageCredentials {
            credential: StorageCredential::S3Environment {
                endpoint: S3EnvironmentEndpoint {
                    url: "http://127.0.0.1:9000".to_string(),
                    region: Some("us-east-1".to_string()),
                    path_style_access: Some(true),
                },
            },
            expires_at_ms: None,
            access: StorageAccess::Read,
        }),
        env_fetch,
        None,
        None,
    );
    age(DEFAULT_LIFETIME - Duration::from_secs(1)).await;
    assert_eq!(secret_no_exp.cache_state().live_epoch(&mut None), Some(1));
    assert_eq!(env_unbounded.cache_state().live_epoch(&mut None), Some(1));

    age(Duration::from_secs(1)).await; // t = DEFAULT_LIFETIME
    assert_eq!(secret_no_exp.cache_state().live_epoch(&mut None), None);
    assert_eq!(env_unbounded.cache_state().live_epoch(&mut None), Some(1));

    age(DEFAULT_LIFETIME).await; // t = 2 * DEFAULT_LIFETIME
    assert_eq!(secret_no_exp.cache_state().live_epoch(&mut None), None);
    assert_eq!(env_unbounded.cache_state().live_epoch(&mut None), Some(1));
}
