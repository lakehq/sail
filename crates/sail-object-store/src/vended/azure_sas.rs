// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::azure::{AzureCredential, AzureCredentialProvider, MicrosoftAzure};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    ClientConfigKey, ClientOptions, CopyOptions, Error, GetOptions, GetResult, ListResult,
    MultipartId, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, RenameOptions, Result,
};
use percent_encoding::percent_decode_str;
use reqwest::header::CONTENT_LENGTH;
use reqwest::{Certificate, NoProxy, Proxy, StatusCode};
use url::Url;

const AZURE_STORAGE_VERSION: &str = "2023-08-03";
const SINGLE_BLOB_DELETE_CONCURRENCY: usize = 16;
const MAX_DELETE_RETRIES: u32 = 3;
const INITIAL_DELETE_RETRY_BACKOFF: Duration = Duration::from_millis(100);
const MAX_DELETE_RETRY_BACKOFF: Duration = Duration::from_secs(5);

/// Wrapper around [`MicrosoftAzure`] for Unity Catalog / vended Azure SAS credentials.
///
/// Upstream `object_store::azure::MicrosoftAzure::delete_stream` always issues a container-level
/// Blob Batch request (`POST /<container>?restype=container&comp=batch`). On ADLS Gen2 with
/// hierarchical namespace and directory-scoped User Delegation SAS tokens (`sr=d&sdd=N`), Azure
/// rejects container-level batch requests with `403 Signed Directory Depth Invalid`.
///
/// This wrapper delegates all other operations directly to [`MicrosoftAzure`] while executing
/// `delete_stream` via individual blob `DELETE` requests authorized with the vended SAS token.
pub(super) struct VendedAzureSasStore {
    inner: MicrosoftAzure,
    blob_container_url: Option<Url>,
    provider: AzureCredentialProvider,
    http_client: reqwest::Client,
}

impl fmt::Debug for VendedAzureSasStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VendedAzureSasStore")
            .field("inner", &self.inner)
            .field("has_blob_container_url", &self.blob_container_url.is_some())
            .finish()
    }
}

impl fmt::Display for VendedAzureSasStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.inner)
    }
}

impl VendedAzureSasStore {
    pub(super) fn try_new(
        inner: MicrosoftAzure,
        location: &Url,
        endpoint: Option<&str>,
        account_override: Option<&str>,
        provider: AzureCredentialProvider,
        client_options: &ClientOptions,
    ) -> Result<Self> {
        let blob_container_url = azure_blob_container_url(location, endpoint, account_override);
        let http_client = build_delete_http_client(client_options)?;
        Ok(Self {
            inner,
            blob_container_url,
            provider,
            http_client,
        })
    }
}

fn parse_bool_option(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

fn parse_duration_option(value: &str) -> Option<Duration> {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case("disabled") {
        return None;
    }
    if let Some(ms) = trimmed.strip_suffix("ms") {
        return ms.trim().parse::<u64>().ok().map(Duration::from_millis);
    }
    if let Some(secs) = trimmed.strip_suffix('s') {
        return secs.trim().parse::<u64>().ok().map(Duration::from_secs);
    }
    if let Some(mins) = trimmed.strip_suffix('m') {
        return mins
            .trim()
            .parse::<u64>()
            .ok()
            .map(|m| Duration::from_secs(m.saturating_mul(60)));
    }
    trimmed.parse::<u64>().ok().map(Duration::from_secs)
}

fn build_delete_http_client(options: &ClientOptions) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder();

    let allow_http = options
        .get_config_value(&ClientConfigKey::AllowHttp)
        .is_some_and(|v| parse_bool_option(&v));
    builder = builder.https_only(!allow_http);

    if options
        .get_config_value(&ClientConfigKey::AllowInvalidCertificates)
        .is_some_and(|v| parse_bool_option(&v))
    {
        builder = builder.danger_accept_invalid_certs(true);
    }

    if let Some(user_agent) = options.get_config_value(&ClientConfigKey::UserAgent) {
        builder = builder.user_agent(user_agent);
    }

    if let Some(timeout) = options.get_config_value(&ClientConfigKey::Timeout) {
        if let Some(duration) = parse_duration_option(&timeout) {
            builder = builder.timeout(duration);
        }
    } else {
        builder = builder.timeout(Duration::from_secs(30));
    }

    if let Some(connect_timeout) = options.get_config_value(&ClientConfigKey::ConnectTimeout) {
        if let Some(duration) = parse_duration_option(&connect_timeout) {
            builder = builder.connect_timeout(duration);
        }
    } else {
        builder = builder.connect_timeout(Duration::from_secs(5));
    }

    if let Some(idle_timeout) = options.get_config_value(&ClientConfigKey::PoolIdleTimeout)
        && let Some(duration) = parse_duration_option(&idle_timeout)
    {
        builder = builder.pool_idle_timeout(duration);
    }

    if let Some(max_idle) = options.get_config_value(&ClientConfigKey::PoolMaxIdlePerHost)
        && let Ok(max_idle) = max_idle.trim().parse::<usize>()
    {
        builder = builder.pool_max_idle_per_host(max_idle);
    }

    if let Some(proxy_url) = options.get_config_value(&ClientConfigKey::ProxyUrl) {
        let mut proxy = Proxy::all(&proxy_url).map_err(|err| Error::Generic {
            store: "Azure",
            source: format!("invalid Azure proxy URL: {err}").into(),
        })?;
        if let Some(excludes) = options.get_config_value(&ClientConfigKey::ProxyExcludes) {
            proxy = proxy.no_proxy(NoProxy::from_string(&excludes));
        }
        builder = builder.proxy(proxy);
    }

    if let Some(ca_pem) = options.get_config_value(&ClientConfigKey::ProxyCaCertificate) {
        let cert = Certificate::from_pem(ca_pem.as_bytes()).map_err(|err| Error::Generic {
            store: "Azure",
            source: format!("invalid Azure proxy CA certificate: {err}").into(),
        })?;
        builder = builder.add_root_certificate(cert);
    }

    if options
        .get_config_value(&ClientConfigKey::Http1Only)
        .is_some_and(|v| parse_bool_option(&v))
    {
        builder = builder.http1_only();
    } else if options
        .get_config_value(&ClientConfigKey::Http2Only)
        .is_some_and(|v| parse_bool_option(&v))
    {
        builder = builder.http2_prior_knowledge();
    }

    builder.build().map_err(|err| Error::Generic {
        store: "Azure",
        source: format!("failed to build Azure delete HTTP client: {err}").into(),
    })
}

#[async_trait]
impl ObjectStore for VendedAzureSasStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let Some(blob_container_url) = self.blob_container_url.clone() else {
            return self.inner.delete_stream(locations);
        };
        let provider = Arc::clone(&self.provider);
        let http_client = self.http_client.clone();
        locations
            .map(move |location_result| {
                let blob_container_url = blob_container_url.clone();
                let provider = Arc::clone(&provider);
                let http_client = http_client.clone();
                async move {
                    let location = location_result?;
                    delete_single_blob(&http_client, &blob_container_url, &provider, location).await
                }
            })
            .buffered(SINGLE_BLOB_DELETE_CONCURRENCY)
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[async_trait]
impl MultipartStore for VendedAzureSasStore {
    async fn create_multipart(&self, path: &Path) -> Result<MultipartId> {
        self.inner.create_multipart(path).await
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> Result<PartId> {
        self.inner.put_part(path, id, part_idx, data).await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        self.inner.complete_multipart(path, id, parts).await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        self.inner.abort_multipart(path, id).await
    }
}

async fn delete_single_blob(
    client: &reqwest::Client,
    blob_container_url: &Url,
    provider: &AzureCredentialProvider,
    location: Path,
) -> Result<Path> {
    let credential = provider.get_credential().await?;
    let AzureCredential::SASToken(pairs) = credential.as_ref() else {
        return Err(Error::Generic {
            store: "Azure",
            source: "vended Azure SAS delete expected an Azure SAS token credential".into(),
        });
    };

    let mut url = blob_container_url.clone();
    {
        let mut segments = url.path_segments_mut().map_err(|_| Error::Generic {
            store: "Azure",
            source: format!("invalid Azure blob container URL for `{location}`").into(),
        })?;
        for part in location.parts() {
            segments.push(part.as_ref());
        }
    }
    url.query_pairs_mut()
        .extend_pairs(pairs.iter().map(|(k, v)| (k.as_str(), v.as_str())));

    for attempt in 0..=MAX_DELETE_RETRIES {
        let response = match client
            .delete(url.clone())
            .header("x-ms-version", AZURE_STORAGE_VERSION)
            .header(CONTENT_LENGTH, 0)
            .send()
            .await
        {
            Ok(response) => response,
            Err(err) => {
                if attempt < MAX_DELETE_RETRIES
                    && (err.is_timeout() || err.is_connect() || err.is_request())
                {
                    tokio::time::sleep(delete_retry_delay(attempt, None)).await;
                    continue;
                }
                return Err(Error::Generic {
                    store: "Azure",
                    source: format!(
                        "failed to delete Azure blob `{location}`: {}",
                        err.without_url()
                    )
                    .into(),
                });
            }
        };

        let status = response.status();
        if status.is_success() {
            return Ok(location);
        }
        if status == StatusCode::NOT_FOUND {
            return Err(Error::NotFound {
                path: location.to_string(),
                source: format!("Azure blob `{location}` not found (404)").into(),
            });
        }
        let retryable = status == StatusCode::TOO_MANY_REQUESTS
            || status == StatusCode::REQUEST_TIMEOUT
            || status.is_server_error();
        if retryable && attempt < MAX_DELETE_RETRIES {
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok())
                .map(Duration::from_secs);
            tokio::time::sleep(delete_retry_delay(attempt, retry_after)).await;
            continue;
        }
        return Err(Error::Generic {
            store: "Azure",
            source: format!("failed to delete Azure blob `{location}`: HTTP {status}").into(),
        });
    }
    Err(Error::Generic {
        store: "Azure",
        source: format!("failed to delete Azure blob `{location}` after retries").into(),
    })
}

fn delete_retry_delay(attempt: u32, retry_after: Option<Duration>) -> Duration {
    if let Some(delay) = retry_after {
        return delay.min(MAX_DELETE_RETRY_BACKOFF);
    }
    let multiplier = 1u32.checked_shl(attempt).unwrap_or(u32::MAX);
    INITIAL_DELETE_RETRY_BACKOFF
        .saturating_mul(multiplier)
        .min(MAX_DELETE_RETRY_BACKOFF)
}

/// Resolves the Azure Blob base URL for single-blob DELETE requests from a table/store URL
/// and optional `AZURE_ENDPOINT` / `AZURE_ACCOUNT_NAME` overrides.
///
/// For scheme-with-container URLs (`abfss://`, `abfs://`, `wasbs://`, `wasb://`, `az://`, `adl://`),
/// incoming [`Path`] values are relative to the container, so the returned base URL includes
/// `/<container>`. For `http`/`https` Azure URLs, `PrefixRoutingObjectStore` retains the
/// container as the first segment of incoming [`Path`] values, so the returned base URL omits
/// `/<container>` to avoid duplicating it.
pub(super) fn azure_blob_container_url(
    location: &Url,
    endpoint: Option<&str>,
    account_override: Option<&str>,
) -> Option<Url> {
    let (container_for_base, blob_host) = match location.scheme() {
        "abfss" | "abfs" | "wasbs" | "wasb" | "az" | "adl" => {
            let user = location.username();
            let host = location.host_str()?;
            if !user.is_empty() {
                let decoded_user = percent_decode_str(user).decode_utf8().ok()?.into_owned();
                let host_lower = host.to_ascii_lowercase();
                let blob_host = if let Some((account, suffix)) = host_lower.split_once(".dfs.") {
                    format!("{account}.blob.{suffix}")
                } else if host_lower.contains(".blob.")
                    || host_lower.ends_with(".fabric.microsoft.com")
                {
                    host.to_string()
                } else {
                    let account = account_override.unwrap_or(host);
                    format!("{account}.blob.core.windows.net")
                };
                (Some(decoded_user), blob_host)
            } else {
                let account = account_override?;
                let decoded_host = percent_decode_str(host).decode_utf8().ok()?.into_owned();
                (
                    Some(decoded_host),
                    format!("{account}.blob.core.windows.net"),
                )
            }
        }
        "https" | "http" => {
            let host = location.host_str()?;
            let host_lower = host.to_ascii_lowercase();
            let blob_host = if let Some((account, suffix)) = host_lower.split_once(".dfs.") {
                format!("{account}.blob.{suffix}")
            } else {
                host.to_string()
            };
            (None, blob_host)
        }
        _ => return None,
    };

    if let Some(endpoint) = endpoint.filter(|e| !e.trim().is_empty()) {
        let mut base = Url::parse(endpoint).ok()?;
        if let Some(container) = container_for_base {
            base.path_segments_mut()
                .ok()?
                .pop_if_empty()
                .push(&container);
        }
        return Some(base);
    }

    let scheme = if location.scheme() == "http" {
        "http"
    } else {
        "https"
    };
    let mut base = Url::parse(&format!("{scheme}://{blob_host}")).ok()?;
    if let Some(container) = container_for_base {
        base.path_segments_mut().ok()?.push(&container);
    }
    Some(base)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn delete_errors_redact_response_body()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let app = axum::Router::new()
            .fallback(|| async { (StatusCode::FORBIDDEN, "private-sentinel-body") });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = Url::parse(&format!("http://{}/container", listener.local_addr()?))?;
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let provider: AzureCredentialProvider = Arc::new(
            object_store::StaticCredentialProvider::new(AzureCredential::SASToken(vec![(
                "sig".into(),
                "private-sentinel-signature".into(),
            )])),
        );
        let result =
            delete_single_blob(&reqwest::Client::new(), &url, &provider, Path::from("blob")).await;
        let Err(err) = result else {
            return Err("delete unexpectedly succeeded".into());
        };
        assert!(err.to_string().contains("HTTP 403"));
        assert!(!format!("{err} {err:?}").contains("private-sentinel"));
        Ok(())
    }

    #[test]
    fn sas_endpoint_overrides_only_apply_to_ordinary_azure()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use object_store::azure::AzureConfigKey;

        use crate::vended::builders::vended_azure_builder;

        let emulator = "http://127.0.0.1:10000/devstoreaccount1";
        for (url, account, endpoint, delete_base) in [
            (
                "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com",
                "onelake",
                None,
                "https://onelake.blob.fabric.microsoft.com/My%20Workspace",
            ),
            (
                "https://ws.z28.onelake.fabric.microsoft.com/container",
                "ws.z28",
                Some("https://ws.z28.onelake.fabric.microsoft.com"),
                "https://ws.z28.onelake.fabric.microsoft.com/",
            ),
            (
                "az://container",
                "devstoreaccount1",
                Some(emulator),
                "http://127.0.0.1:10000/devstoreaccount1/container",
            ),
        ] {
            let location = Url::parse(url)?;
            let builder = vended_azure_builder(
                &location,
                [
                    ("AZURE_STORAGE_ENDPOINT".into(), emulator.into()),
                    (
                        "AZURE_STORAGE_ACCOUNT_NAME".into(),
                        "devstoreaccount1".into(),
                    ),
                ],
            )?;
            let configured = builder.get_config_value(&AzureConfigKey::Endpoint);
            let name = builder.get_config_value(&AzureConfigKey::AccountName);
            assert_eq!(configured.as_deref(), endpoint);
            assert_eq!(name.as_deref(), Some(account));
            let delete =
                azure_blob_container_url(&location, configured.as_deref(), name.as_deref());
            assert_eq!(delete.as_ref().map(Url::as_str), Some(delete_base));
        }
        Ok(())
    }

    #[test]
    fn test_azure_blob_container_url() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let abfss = Url::parse(
            "abfss://unity-catalog-storage@dbstorage.dfs.core.windows.net/7405616578390300",
        )?;
        assert_eq!(
            azure_blob_container_url(&abfss, None, None)
                .as_ref()
                .map(Url::as_str),
            Some("https://dbstorage.blob.core.windows.net/unity-catalog-storage")
        );

        let gov = Url::parse("abfss://data@acct.dfs.core.usgovcloudapi.net/dir")?;
        assert_eq!(
            azure_blob_container_url(&gov, None, None)
                .as_ref()
                .map(Url::as_str),
            Some("https://acct.blob.core.usgovcloudapi.net/data")
        );

        let https_dfs = Url::parse("https://dbstorage.dfs.core.windows.net/mycontainer/table")?;
        assert_eq!(
            azure_blob_container_url(&https_dfs, None, None)
                .as_ref()
                .map(Url::as_str),
            Some("https://dbstorage.blob.core.windows.net/")
        );

        let https_blob = Url::parse("https://dbstorage.blob.core.windows.net/mycontainer/table")?;
        assert_eq!(
            azure_blob_container_url(&https_blob, None, None)
                .as_ref()
                .map(Url::as_str),
            Some("https://dbstorage.blob.core.windows.net/")
        );

        let onelake_spaced = Url::parse(
            "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t",
        )?;
        assert_eq!(
            azure_blob_container_url(&onelake_spaced, None, None)
                .as_ref()
                .map(Url::as_str),
            Some("https://onelake.blob.fabric.microsoft.com/My%20Workspace")
        );

        let onelake_dotted = Url::parse(
            "abfss://ws.with.dot@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t",
        )?;
        assert_eq!(
            azure_blob_container_url(&onelake_dotted, None, None)
                .as_ref()
                .map(Url::as_str),
            Some("https://onelake.blob.fabric.microsoft.com/ws.with.dot")
        );

        let onelake_wspl = Url::parse(
            "abfss://ws-1@ws1.z28.onelake.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t",
        )?;
        assert_eq!(
            azure_blob_container_url(&onelake_wspl, None, None)
                .as_ref()
                .map(Url::as_str),
            Some("https://ws1.z28.onelake.fabric.microsoft.com/ws-1")
        );

        let emulator = azure_blob_container_url(
            &abfss,
            Some("http://127.0.0.1:10000/devstoreaccount1"),
            None,
        );
        assert_eq!(
            emulator.as_ref().map(Url::as_str),
            Some("http://127.0.0.1:10000/devstoreaccount1/unity-catalog-storage")
        );

        let same_name_container =
            Url::parse("abfss://devstoreaccount1@devstoreaccount1.dfs.core.windows.net/table")?;
        assert_eq!(
            azure_blob_container_url(
                &same_name_container,
                Some("http://127.0.0.1:10000/devstoreaccount1"),
                None,
            )
            .as_ref()
            .map(Url::as_str),
            Some("http://127.0.0.1:10000/devstoreaccount1/devstoreaccount1")
        );

        let wasbs = Url::parse("wasbs://mycontainer@dbstorage.blob.core.windows.net/table")?;
        assert_eq!(
            azure_blob_container_url(&wasbs, None, None)
                .as_ref()
                .map(Url::as_str),
            Some("https://dbstorage.blob.core.windows.net/mycontainer")
        );
        Ok(())
    }
}
