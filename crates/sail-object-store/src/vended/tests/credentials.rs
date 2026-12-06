// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use object_store::CredentialProvider;
use object_store::aws::AwsCredential;
use sail_common_datafusion::catalog::{
    S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};

use super::{age, counting_fetch, key_id, now_ms, s3_credentials, stalled_fetch, wait_for_refresh};
use crate::vended::credentials::{
    DEFAULT_LIFETIME, FAILURE_BACKOFF, REFRESH_INTERVAL, VendedCredentialAdapter,
    VendedCredentialProvider,
};

#[tokio::test(start_paused = true)]
async fn credential_provider_fetches_missing_and_expiring_credentials() {
    // A credential that does not expire soon is kept.
    for expires_at_ms in [None, Some(now_ms() + 3_600_000)] {
        let (fetch, requests) = counting_fetch(None);
        let provider = VendedCredentialProvider::<AwsCredential>::try_new(
            StorageAccess::Read,
            Some(s3_credentials("initial", expires_at_ms)),
            fetch,
        )
        .unwrap();
        age(REFRESH_INTERVAL).await;
        assert_eq!(key_id(&provider).await, "initial");
        wait_for_refresh(&provider).await;
        assert!(requests.lock().unwrap().is_empty());
    }

    // A missing credential is fetched once for the access level of the provider.
    let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
    let provider =
        VendedCredentialProvider::<AwsCredential>::try_new(StorageAccess::ReadWrite, None, fetch)
            .unwrap();
    assert_eq!(key_id(&provider).await, "ReadWrite-1");
    assert_eq!(key_id(&provider).await, "ReadWrite-1");
    assert_eq!(*requests.lock().unwrap(), vec![StorageAccess::ReadWrite]);

    // An expired credential is replaced before it is used.
    let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
    let provider = VendedCredentialProvider::<AwsCredential>::try_new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() - 1))),
        fetch,
    )
    .unwrap();
    assert_eq!(key_id(&provider).await, "Read-1");
    assert_eq!(key_id(&provider).await, "Read-1");
    assert_eq!(requests.lock().unwrap().len(), 1);

    // A credential that expires soon is replaced once it is not fetched just now,
    // and is used until it is replaced.
    let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
    let provider = VendedCredentialProvider::<AwsCredential>::try_new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() + 60_000))),
        fetch,
    )
    .unwrap();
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
    let provider = VendedCredentialProvider::<AwsCredential>::try_new(
        StorageAccess::Read,
        Some(s3_credentials("initial", None)),
        fetch,
    )
    .unwrap();
    age(DEFAULT_LIFETIME).await;
    assert_eq!(key_id(&provider).await, "initial");
    wait_for_refresh(&provider).await;
    assert_eq!(key_id(&provider).await, "Read-1");
    assert_eq!(requests.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn credential_provider_does_not_wait_for_a_stalled_catalog() {
    let (fetch, requests) = stalled_fetch();
    let provider = VendedCredentialProvider::<AwsCredential>::try_new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() + 60_000))),
        fetch,
    )
    .unwrap();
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
    let provider = VendedCredentialProvider::<AwsCredential>::try_new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() - 1))),
        fetch,
    )
    .unwrap();
    // The request fails once the fetch times out, does not leak secrets in Debug output,
    // and requests right after the failure do not wait for the catalog again until backoff elapses.
    for _ in 0..2 {
        let error = provider.get_credential().await.unwrap_err();
        let message = format!("{error} {error:?} {provider:?}");
        assert!(message.contains("not issued within"), "{message}");
        for secret in ["initial", "secret-value", "token-value"] {
            assert!(!message.contains(secret), "{message}");
        }
    }
    assert_eq!(*requests.lock().unwrap(), 1);
    age(FAILURE_BACKOFF).await;
    assert!(provider.get_credential().await.is_err());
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
    let shared = VendedCredentialProvider::<StorageCredential>::try_new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() + 60_000))),
        fetch,
    )
    .unwrap();
    let adapter_a = VendedCredentialAdapter::<AwsCredential>::new(shared.clone(), None);
    let adapter_b = VendedCredentialAdapter::<AwsCredential>::new(shared.clone(), None);

    assert_eq!(adapter_a.get_credential().await.unwrap().key_id, "initial");
    assert_eq!(adapter_b.get_credential().await.unwrap().key_id, "initial");
    assert!(requests.lock().unwrap().is_empty());

    // One background refresh through `adapter_a` immediately updates `adapter_b`
    // because both adapt the exact same `VendedCredentialProvider<StorageCredential>`.
    age(REFRESH_INTERVAL).await;
    assert_eq!(adapter_a.get_credential().await.unwrap().key_id, "initial");
    drop(shared.source.refresh.lock().await);
    assert_eq!(adapter_a.get_credential().await.unwrap().key_id, "Read-1");
    assert_eq!(adapter_b.get_credential().await.unwrap().key_id, "Read-1");
    assert_eq!(*requests.lock().unwrap(), vec![StorageAccess::Read]);

    // Storage mismatch check rejects credentials for a different endpoint.
    let expected = StorageCredential::S3 {
        access_key_id: String::new(),
        secret_access_key: String::new(),
        session_token: None,
        endpoint: Some(S3Endpoint {
            url: "http://other:9000".to_string(),
            region: None,
            path_style_access: None,
        }),
    };
    let mismatched = VendedCredentialAdapter::<AwsCredential>::new(shared, Some(expected));
    let err = mismatched.get_credential().await.unwrap_err().to_string();
    assert!(err.contains("another storage"), "{err}");
}

#[tokio::test(start_paused = true)]
async fn credential_cache_state_tracks_epoch_expiry_invalidation_and_on_change() {
    // 1. Cold provider (`initial: None`) starts in bypass (`epoch == 0`) and advances to
    //    `epoch == 1` on first fetch WITHOUT firing `on_change` (`prev_was_some == false`).
    let changes = Arc::new(AtomicUsize::new(0));
    let on_change = {
        let changes = Arc::clone(&changes);
        Arc::new(move || {
            changes.fetch_add(1, Ordering::SeqCst);
        })
    };
    let (fetch, _) = counting_fetch(Some(now_ms() + 3_600_000));
    let cold = VendedCredentialProvider::<AwsCredential>::try_new_with_on_change(
        StorageAccess::Read,
        None,
        fetch,
        Some(on_change),
    )
    .unwrap();
    let cold_state = cold.cache_state();
    assert_eq!(cold_state.live_epoch(&mut None), None);
    assert_eq!(key_id(&cold).await, "Read-1");
    assert_eq!(cold_state.live_epoch(&mut None), Some(1));
    assert_eq!(changes.load(Ordering::SeqCst), 0);

    // 2. `update_if_newer`:
    //    - Same unexpired credential with fresher TTL -> false, epoch stays 1 (zero thrash).
    //    - Different unexpired credential with SHORTER TTL -> true, epoch advances to 2.
    //    - Already-expired incoming credential -> false, preserving the live refreshed credential.
    assert!(!cold.update_if_newer(s3_credentials("Read-1", Some(now_ms() + 7_200_000))));
    assert_eq!(cold_state.live_epoch(&mut None), Some(1));

    assert!(cold.update_if_newer(s3_credentials("rotated-short", Some(now_ms() + 900_000))));
    assert_eq!(cold_state.live_epoch(&mut None), Some(2));
    assert_eq!(key_id(&cold).await, "rotated-short");

    assert!(!cold.update_if_newer(s3_credentials("already-expired", Some(now_ms() - 1))));
    assert_eq!(cold_state.live_epoch(&mut None), Some(2));
    assert_eq!(key_id(&cold).await, "rotated-short");

    // 3. `mark_invalidated` forces bypass immediately even when credential is unexpired.
    cold_state.mark_invalidated();
    assert!(cold_state.is_invalidated());
    assert_eq!(cold_state.live_epoch(&mut None), None);

    // 4. Expired initial credential bypasses until `fetch()` replaces it, bumping epoch 1 -> 2
    //    and firing `on_change` (`prev_was_some == true`).
    let refresh_changes = Arc::new(AtomicUsize::new(0));
    let on_refresh_change = {
        let refresh_changes = Arc::clone(&refresh_changes);
        Arc::new(move || {
            refresh_changes.fetch_add(1, Ordering::SeqCst);
        })
    };
    let (fetch, _) = counting_fetch(Some(now_ms() + 3_600_000));
    let expired = VendedCredentialProvider::<AwsCredential>::try_new_with_on_change(
        StorageAccess::Read,
        Some(s3_credentials("expired-initial", Some(now_ms() - 1))),
        fetch,
        Some(on_refresh_change),
    )
    .unwrap();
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
    let same_changes = Arc::new(AtomicUsize::new(0));
    let on_same_change = {
        let same_changes = Arc::clone(&same_changes);
        Arc::new(move || {
            same_changes.fetch_add(1, Ordering::SeqCst);
        })
    };
    let same_fetch: crate::vended::StorageCredentialFetch = Arc::new(|_| {
        Box::pin(async move { Ok(s3_credentials("same-key", Some(now_ms() + 3_600_000))) })
    });
    let same = VendedCredentialProvider::<AwsCredential>::try_new_with_on_change(
        StorageAccess::Read,
        Some(s3_credentials("same-key", Some(now_ms() + 60_000))),
        same_fetch,
        Some(on_same_change),
    )
    .unwrap();
    let same_state = same.cache_state();
    assert_eq!(same_state.live_epoch(&mut None), Some(1));
    age(REFRESH_INTERVAL).await;
    assert_eq!(key_id(&same).await, "same-key");
    wait_for_refresh(&same).await;
    assert_eq!(same_state.live_epoch(&mut None), Some(1));
    assert_eq!(same_changes.load(Ordering::SeqCst), 0);

    // 6. `StorageCredential::S3Environment` never enters permanent expired-bypass state.
    let (env_fetch, _) = counting_fetch(None);
    let env_provider = VendedCredentialProvider::<StorageCredential>::new_storage(
        StorageAccess::Read,
        Some(TableStorageCredentials {
            credential: StorageCredential::S3Environment {
                endpoint: S3Endpoint {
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
    );
    assert_eq!(env_provider.cache_state().live_epoch(&mut None), Some(1));
}
