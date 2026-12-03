// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/resolve.rs

use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequestBody, HttpResponse,
    ReqwestConnector,
};
use object_store::{ClientOptions, Result};
use tonic::codegen::http;
use url::Url;

/// A specialized `Error` for object store-related errors
#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("Bucket '{}' not found", bucket)]
    BucketNotFound { bucket: String },

    #[error("Failed to resolve region for bucket '{}'", bucket)]
    ResolveRegion { bucket: String, source: HttpError },

    #[error("Failed to parse the region for bucket '{}'", bucket)]
    RegionParse { bucket: String },
}

impl From<Error> for object_store::Error {
    fn from(source: Error) -> Self {
        Self::Generic {
            store: "S3",
            source: Box::new(source),
        }
    }
}

/// Get the bucket region using the [HeadBucket API]. This will fail if the bucket does not exist.
///
/// [HeadBucket API]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadBucket.html
pub(super) async fn resolve_bucket_region(
    bucket: &str,
    endpoint: &str,
    client_options: &ClientOptions,
) -> Result<String> {
    use http::StatusCode;

    let client = ReqwestConnector::default().connect(client_options)?;

    let response = head(&client, endpoint).await.map_err(|source| {
        let bucket = bucket.into();
        Error::ResolveRegion { bucket, source }
    })?;

    if response.status() == StatusCode::NOT_FOUND {
        let bucket = bucket.into();
        return Err(Error::BucketNotFound { bucket }.into());
    }

    let region = response
        .headers()
        .get("x-amz-bucket-region")
        .and_then(|x| x.to_str().ok())
        .ok_or_else(|| Error::RegionParse {
            bucket: bucket.into(),
        })?;

    Ok(region.to_string())
}

/// Send a `HEAD` request to the endpoint.
///
/// The endpoint is parsed as a URL first, as `reqwest` does for the upstream lookup,
/// since the HTTP client of `object_store` panics on a URI that is not a valid URL.
async fn head(client: &HttpClient, endpoint: &str) -> Result<HttpResponse, HttpError> {
    let url = Url::parse(endpoint).map_err(|e| HttpError::new(HttpErrorKind::Request, e))?;
    let request = http::Request::head(url.as_str())
        .body(HttpRequestBody::empty())
        .map_err(|e| HttpError::new(HttpErrorKind::Request, e))?;
    client.execute(request).await
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// The endpoint can contain any text from the URL or the configured region.
    /// No request is sent, since the endpoints are not valid URLs.
    #[tokio::test]
    async fn invalid_endpoint_is_an_error() {
        for endpoint in [
            "https://xn--a.s3.amazonaws.com",
            "https://s3.us-east-1:99999.amazonaws.com/bucket",
            "https://s3.us east 1.amazonaws.com/bucket",
            "",
        ] {
            assert!(Url::parse(endpoint).is_err(), "endpoint: {endpoint}");
            let error = resolve_bucket_region("bucket", endpoint, &ClientOptions::default())
                .await
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                "Generic S3 error: Failed to resolve region for bucket 'bucket'",
                "endpoint: {endpoint}",
            );
        }
    }
}
