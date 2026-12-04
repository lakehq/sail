// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Mutex};
use std::time::Duration;

use object_store::CredentialProvider;
use object_store::aws::AwsCredential;
use object_store::azure::AzureCredential;
use object_store::gcp::GcpCredential;
use sail_common_datafusion::catalog::{S3Endpoint, StorageAccess, StorageCredential};

use super::{age, counting_fetch, key_id, now_ms, s3_credentials, stalled_fetch, wait_for_refresh};
use crate::vended::credentials::{
    DEFAULT_LIFETIME, FAILURE_BACKOFF, REFRESH_INTERVAL, StorageCredentialFetch, VendedCredential,
    VendedCredentialAdapter, VendedCredentialProvider,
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
    // The request fails once the fetch times out, and the requests right after
    // the failure do not wait for the catalog again.
    for _ in 0..2 {
        let error = provider.get_credential().await.unwrap_err();
        assert!(error.to_string().contains("not issued within"), "{error}");
    }
    assert_eq!(*requests.lock().unwrap(), 1);
}

#[tokio::test(start_paused = true)]
async fn credential_provider_fails_when_the_catalog_issues_an_expired_credential() {
    let (fetch, requests) = counting_fetch(Some(now_ms() - 1));
    let provider =
        VendedCredentialProvider::<AwsCredential>::try_new(StorageAccess::Read, None, fetch)
            .unwrap();
    // The requests right after the failure do not ask the catalog again.
    for _ in 0..3 {
        let error = provider.get_credential().await.unwrap_err();
        assert!(error.to_string().contains("expired"), "{error}");
    }
    assert_eq!(requests.lock().unwrap().len(), 1);
    age(FAILURE_BACKOFF).await;
    assert!(provider.get_credential().await.is_err());
    assert_eq!(requests.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn credential_provider_reports_fetch_errors_without_secrets() {
    // The current credential is used while it is valid, and the failed fetch
    // is not repeated right away.
    let requests = Arc::new(Mutex::new(0));
    let fetch: StorageCredentialFetch = {
        let requests = Arc::clone(&requests);
        Arc::new(move |_| {
            *requests.lock().unwrap() += 1;
            Box::pin(async { Err("the catalog refused the request".to_string()) })
        })
    };
    let provider = VendedCredentialProvider::<AwsCredential>::try_new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() + 60_000))),
        fetch.clone(),
    )
    .unwrap();
    age(REFRESH_INTERVAL).await;
    assert_eq!(key_id(&provider).await, "initial");
    wait_for_refresh(&provider).await;
    assert_eq!(key_id(&provider).await, "initial");
    wait_for_refresh(&provider).await;
    assert_eq!(*requests.lock().unwrap(), 1);

    // Without a valid credential, the requests fail with the error of the catalog,
    // and the requests right after a failure do not ask the catalog again.
    *requests.lock().unwrap() = 0;
    let provider = VendedCredentialProvider::<AwsCredential>::try_new(
        StorageAccess::Read,
        Some(s3_credentials("initial", Some(now_ms() - 1))),
        fetch,
    )
    .unwrap();
    for _ in 0..2 {
        let error = provider.get_credential().await.unwrap_err();
        let message = format!("{error} {error:?} {provider:?}");
        assert!(
            message.contains("the catalog refused the request"),
            "{message}"
        );
        for secret in ["initial", "secret-value", "token-value"] {
            assert!(!message.contains(secret), "{message}");
        }
    }
    assert_eq!(*requests.lock().unwrap(), 1);
    age(FAILURE_BACKOFF).await;
    assert!(provider.get_credential().await.is_err());
    assert_eq!(*requests.lock().unwrap(), 2);

    // A credential for another storage is not used.
    let (fetch, _) = counting_fetch(None);
    let provider =
        VendedCredentialProvider::<GcpCredential>::try_new(StorageAccess::Read, None, fetch)
            .unwrap();
    let error = provider.get_credential().await.unwrap_err();
    let message = format!("{error} {error:?}");
    assert!(
        !message.contains("secret-value") && !message.contains("Read-1"),
        "{message}"
    );
}

#[test]
fn storage_credentials_are_converted_and_redacted() {
    let sas = StorageCredential::AzureSas {
        token: "?sv=2024-01-01&sig=a%2Bb%3D&se=2030".to_string(),
    };
    assert_eq!(
        format!("{sas:?}"),
        "StorageCredential::AzureSas(<redacted>)"
    );
    let pairs = match AzureCredential::try_from_credential(sas) {
        Some(AzureCredential::SASToken(pairs)) => pairs,
        _ => vec![],
    };
    assert_eq!(
        pairs,
        vec![
            ("sv".to_string(), "2024-01-01".to_string()),
            ("sig".to_string(), "a+b=".to_string()),
            ("se".to_string(), "2030".to_string()),
        ]
    );
    let credentials = s3_credentials("key-value", None);
    let debug = format!("{credentials:?}");
    for secret in ["key-value", "secret-value", "token-value"] {
        assert!(!debug.contains(secret), "{debug}");
    }
    assert!(AwsCredential::try_from_credential(credentials.credential).is_some());
    let gcs = StorageCredential::GcsOauth {
        token: "token".to_string(),
    };
    assert!(AwsCredential::try_from_credential(gcs.clone()).is_none());
    assert_eq!(
        GcpCredential::try_from_credential(gcs).unwrap().bearer,
        "token"
    );
}

#[test]
fn azure_sas_token_handles_percent_encoded_ampersand_and_equals() {
    let sas = StorageCredential::AzureSas {
        token: "?sv=2024-01-01&rscd=attachment%3Bfilename%3Da%26b.csv&sig=a%2Bb%3D&se=2030"
            .to_string(),
    };
    let pairs = match AzureCredential::try_from_credential(sas) {
        Some(AzureCredential::SASToken(pairs)) => pairs,
        _ => vec![],
    };
    assert_eq!(
        pairs,
        vec![
            ("sv".to_string(), "2024-01-01".to_string()),
            (
                "rscd".to_string(),
                "attachment;filename=a&b.csv".to_string()
            ),
            ("sig".to_string(), "a+b=".to_string()),
            ("se".to_string(), "2030".to_string()),
        ]
    );
    // Empty / bare `?` SAS tokens are rejected cleanly.
    for empty in ["", "?", "   "] {
        assert!(
            AzureCredential::try_from_credential(StorageCredential::AzureSas {
                token: empty.to_string(),
            })
            .is_none()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn vended_credential_adapter_shares_single_provider_without_double_wrapping() {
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
