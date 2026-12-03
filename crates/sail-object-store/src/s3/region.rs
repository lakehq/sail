// SPDX-License-Identifier: Apache-2.0

//! An HTTP client for the S3 store that follows the region S3 reports for the bucket.
//!
//! The store starts at the configured region. When an answer names another region for
//! the bucket, the request is sent again to that region and later requests go there.
//! When the first answer does not tell whether the region is right, and before the first
//! request with a body, the region is looked up with unsigned requests for the bucket.

use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared, WeakShared};
use log::{info, warn};
use object_store::ClientOptions;
use object_store::aws::{AwsAuthorizer, AwsCredentialProvider};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    ReqwestConnector,
};
use tonic::codegen::http::header::AUTHORIZATION;
use tonic::codegen::http::{StatusCode, Uri};

use crate::s3::endpoint::{Hosts, Kind, partition};
use crate::s3::lookup::{self, Found, Plan, Source, from_s3, usable_region};

#[derive(Debug, thiserror::Error)]
enum Error {
    // [CREDIT]: https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/resolve.rs#L28-L29
    #[error("Bucket '{bucket}' not found")]
    BucketNotFound { bucket: String },

    #[error("Could not determine the region of S3 bucket '{bucket}': {causes}")]
    RegionUnavailable { bucket: String, causes: String },

    #[error("Could not sign the request for region '{region}': {cause}")]
    Sign { region: String, cause: String },

    #[error(
        "The endpoint '{endpoint}' answered with a redirect and reports that S3 bucket '{bucket}' is in region '{region}'. Sail sends requests for this bucket only to this endpoint. Use an endpoint of region '{region}', or do not set one"
    )]
    Elsewhere {
        endpoint: String,
        bucket: String,
        region: String,
    },
}

impl From<Error> for HttpError {
    fn from(error: Error) -> Self {
        let kind = match error {
            // `object_store` retries this kind for every request. The error is returned
            // only for a request that was not sent or that S3 answered with an error.
            Error::RegionUnavailable { .. } => HttpErrorKind::Request,
            _ => HttpErrorKind::Unknown,
        };
        Self::new(kind, error)
    }
}

/// A region and the endpoint that requests for the bucket are sent to in that region.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Target {
    pub region: String,
    pub endpoint: String,
}

/// Whether the store knows the region of the bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
enum State {
    Unresolved,
    /// S3, or the endpoint, named this region for the bucket or answered a request
    /// there with a success.
    Resolved(Target),
}

/// The events that change the state, each with the target that it names.
#[derive(Debug)]
enum Event {
    /// An answer to a data request named another region for the bucket.
    Moved(Target),
    /// A lookup named the region of the bucket.
    Found(Target),
    /// A data request at the start target succeeded.
    Success(Target),
}

impl State {
    /// Applies the event. This is the only place that changes the state.
    /// Returns whether the event was applied.
    ///
    /// An answer to a data request always wins. A lookup or a success only resolves
    /// a store that is not resolved, and the store never becomes unresolved again.
    fn apply(&mut self, event: Event) -> bool {
        let target = match (event, &*self) {
            (Event::Moved(target), _) => target,
            (Event::Found(target) | Event::Success(target), Self::Unresolved) => target,
            (Event::Found(_) | Event::Success(_), Self::Resolved(_)) => return false,
        };
        *self = Self::Resolved(target);
        true
    }
}

/// What an answer to a data request tells about the region of the bucket.
#[derive(Debug, PartialEq, Eq)]
enum Class {
    /// The request succeeded where it was sent.
    Success,
    /// The bucket is in this region, and the request can be sent there.
    Moved(String),
    /// The bucket is in this region, which a fixed endpoint cannot reach.
    Elsewhere(String),
    /// The answer does not tell whether the region is right.
    Ask,
    /// The answer is not about the region.
    Pass,
}

/// Classifies the answer to a data request that was sent with the region `sent`.
/// The body of the response is never read.
///
/// The region header is honored only on a redirect and on a status of 400, which is how
/// S3 rejects a request for another region. On other answers it never causes an action.
fn class(kind: Kind, out: &Result<HttpResponse, HttpError>, sent: &str) -> Class {
    let other = match kind {
        Kind::Derived => Class::Ask,
        Kind::Fixed => Class::Pass,
    };
    let Ok(response) = out else {
        return other;
    };
    let (status, headers) = (response.status(), response.headers());
    if status.is_success() {
        // A success that does not come from S3 does not prove the region of a derived store.
        return if kind == Kind::Fixed || from_s3(headers) {
            Class::Success
        } else {
            Class::Ask
        };
    }
    if !status.is_redirection() && status != StatusCode::BAD_REQUEST {
        return other;
    }
    let region = usable_region(kind, headers, partition(sent).name).filter(|region| region != sent);
    match region {
        // The host of a fixed store cannot change, so its redirect is only reported.
        Some(region) if kind == Kind::Fixed && status.is_redirection() => Class::Elsewhere(region),
        Some(region) => Class::Moved(region),
        None => Class::Ask,
    }
}

/// Whether the result is an error status that `object_store` does not retry.
/// Such a request was not applied, so that an error that is retried can replace its answer.
fn is_final_error(out: &Result<HttpResponse, HttpError>) -> bool {
    out.as_ref().is_ok_and(|response| {
        let status = response.status();
        !(status.is_success()
            || status.is_server_error()
            || status == StatusCode::TOO_MANY_REQUESTS
            || status == StatusCode::REQUEST_TIMEOUT)
    })
}

/// What a caller of the lookup gets. A caller reads the region from the state.
#[derive(Debug, Clone)]
enum Outcome {
    Resolved,
    NotFound,
    /// The URL and the failure of each lookup request.
    Unavailable(String),
}

/// The configuration of the region handling of one S3 store.
#[derive(Debug)]
pub(super) struct Config {
    pub kind: Kind,
    /// Whether no region is configured, so that the start region is only a guess.
    pub guessed: bool,
    /// The target that the S3 store is built with.
    pub start: Target,
    pub bucket: String,
    pub hosts: Hosts,
    pub credentials: AwsCredentialProvider,
    /// The options of the fallback client of the lookup, if it has one.
    pub fallback: Option<ClientOptions>,
    pub plan: Plan,
}

#[derive(Debug)]
struct Store {
    config: Config,
    state: Mutex<State>,
    /// The lookup in progress, which all callers share.
    flight: Mutex<Option<WeakShared<BoxFuture<'static, Outcome>>>>,
    fallback_client: OnceLock<Result<HttpClient, String>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Store {
    fn resolved(&self) -> Option<Target> {
        match &*lock(&self.state) {
            State::Resolved(target) => Some(target.clone()),
            State::Unresolved => None,
        }
    }

    /// Returns the target of the region. A fixed store keeps its endpoint.
    fn target(&self, region: String) -> Target {
        let endpoint = match self.config.kind {
            Kind::Derived => (self.config.hosts.endpoint)(&region),
            Kind::Fixed => self.config.start.endpoint.clone(),
        };
        Target { region, endpoint }
    }

    /// Applies an event that names a region to the state. Returns whether it was applied.
    fn record(&self, event: fn(Target) -> Event, region: String) -> bool {
        let target = self.target(region);
        let mut state = lock(&self.state);
        let previous = match &*state {
            State::Resolved(target) => target.clone(),
            State::Unresolved => self.config.start.clone(),
        };
        let applied = state.apply(event(target.clone()));
        if applied
            && target != previous
            && partition(&target.region).name == partition(&previous.region).name
        {
            info!(
                "S3 bucket '{}' is in region '{}', not '{}'. Requests for this bucket are sent to '{}'",
                self.config.bucket, target.region, previous.region, target.region
            );
        }
        applied
    }

    fn fallback_client(&self) -> Result<HttpClient, String> {
        let client = self.fallback_client.get_or_init(|| {
            let options = self.config.fallback.as_ref();
            let options = options.ok_or_else(|| "no fallback client".to_string())?;
            let client = ReqwestConnector::default().connect(options);
            client.map_err(|e| e.to_string())
        });
        client.clone()
    }

    /// Looks up the region of the bucket, unless the store is resolved.
    /// All callers share one lookup at a time, with its result. A lookup that no caller
    /// waits for is dropped, and a caller that arrives after a lookup ended starts a new one.
    async fn lookup(self: &Arc<Self>, client: &HttpClient) -> Outcome {
        if self.resolved().is_some() {
            return Outcome::Resolved;
        }
        let flight: Shared<_> = {
            let mut slot = lock(&self.flight);
            match slot.as_ref().and_then(WeakShared::upgrade) {
                Some(flight) => flight,
                None => {
                    let flight = Arc::clone(self).fly(client.clone()).boxed().shared();
                    *slot = flight.downgrade();
                    flight
                }
            }
        };
        flight.await
    }

    /// Runs the lookup plan once and resolves the store if the lookup names a region.
    async fn fly(self: Arc<Self>, client: HttpClient) -> Outcome {
        let Config { bucket, plan, .. } = &self.config;
        let (found, causes) = lookup::run(plan, &client, &|| self.fallback_client()).await;
        let causes = causes.join(", ");
        let outcome = match found {
            Found::Region(region, source) => {
                if self.record(Event::Found, region.clone()) {
                    match source {
                        Source::Global if !plan.commercial => warn!(
                            "S3 bucket '{bucket}' was not found in partition '{}' ({causes}). Using the bucket of the same name in region '{region}' of the commercial partition until this process ends. A bucket of the same name in another partition is a different bucket",
                            partition(&self.config.start.region).name
                        ),
                        Source::GovCloud => warn!(
                            "S3 bucket '{bucket}' does not exist in the commercial AWS regions. Using the bucket of the same name in region '{region}' of AWS GovCloud (US) until this process ends. Configure a region to choose where Sail looks first"
                        ),
                        _ => {}
                    }
                }
                Outcome::Resolved
            }
            Found::Missing => Outcome::NotFound,
            Found::Unavailable => Outcome::Unavailable(causes),
        };
        // A caller that arrives from now on starts a new lookup.
        *lock(&self.flight) = None;
        outcome
    }

    /// Returns the request for the target. A request for the start target is unchanged.
    /// Any other request gets the endpoint of the target and is signed again for its region.
    async fn at(&self, mut req: HttpRequest, target: &Target) -> Result<HttpRequest, HttpError> {
        if *target == self.config.start {
            return Ok(req);
        }
        let sign = |cause: String| Error::Sign {
            region: target.region.clone(),
            cause,
        };
        let endpoint: Uri = target.endpoint.parse().map_err(|e| sign(format!("{e}")))?;
        let mut parts = req.uri().clone().into_parts();
        parts.scheme = endpoint.scheme().cloned();
        parts.authority = endpoint.authority().cloned();
        *req.uri_mut() = Uri::from_parts(parts).map_err(|e| sign(e.to_string()))?;
        if req.headers().contains_key(AUTHORIZATION) {
            self.resign(&mut req, &target.region).await.map_err(sign)?;
        }
        Ok(req)
    }

    /// Signs the request again for the region, with the payload hash of the first signature.
    async fn resign(&self, req: &mut HttpRequest, region: &str) -> Result<(), String> {
        let hash = req.headers().get("x-amz-content-sha256");
        let digest = match hash.and_then(|hash| hash.to_str().ok()) {
            Some("UNSIGNED-PAYLOAD") => None,
            Some(hash) if hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) => {
                let bytes = (0..hash.len()).step_by(2);
                let bytes = bytes.map(|i| u8::from_str_radix(&hash[i..i + 2], 16));
                Some(
                    bytes
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| e.to_string())?,
                )
            }
            _ => return Err("the request has no payload hash to sign".to_string()),
        };
        let credential = self.config.credentials.get_credential().await;
        let credential = credential.map_err(|e| e.to_string())?;
        // The authorizer sets the header again if the credential has a session token.
        req.headers_mut().remove("x-amz-security-token");
        AwsAuthorizer::new(&credential, "s3", region)
            .with_sign_payload(digest.is_some())
            .try_authorize(req, digest.as_deref())
            .map_err(|e| e.to_string())
    }

    fn not_found(&self) -> HttpError {
        let bucket = self.config.bucket.clone();
        Error::BucketNotFound { bucket }.into()
    }

    fn unavailable(&self, causes: String) -> HttpError {
        let bucket = self.config.bucket.clone();
        Error::RegionUnavailable { bucket, causes }.into()
    }

    fn elsewhere(&self, region: String) -> HttpError {
        let error = Error::Elsewhere {
            endpoint: self.config.start.endpoint.clone(),
            bucket: self.config.bucket.clone(),
            region,
        };
        error.into()
    }
}

/// Creates the HTTP client of an S3 store, which follows the region of the bucket.
#[derive(Debug)]
pub(super) struct RegionConnector(Arc<Store>);

impl RegionConnector {
    pub fn new(config: Config) -> Self {
        Self(Arc::new(Store {
            config,
            state: Mutex::new(State::Unresolved),
            flight: Mutex::new(None),
            fallback_client: OnceLock::new(),
        }))
    }
}

impl HttpConnector for RegionConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(RegionService {
            store: Arc::clone(&self.0),
            client: ReqwestConnector::default().connect(options)?,
        }))
    }
}

#[derive(Debug)]
struct RegionService {
    store: Arc<Store>,
    /// The HTTP client that sends the data requests and the lookup requests.
    client: HttpClient,
}

#[async_trait]
impl HttpService for RegionService {
    /// Sends the request to the region of the bucket.
    ///
    /// One call sends the request at most twice and never adds a delay or a retry.
    /// An unresolved store sends no request with a body, and a derived store that is
    /// unresolved returns no error status to its caller, since a status of 403 or 404
    /// from the wrong region tells nothing about the bucket.
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let store = &self.store;
        let Config { kind, start, .. } = &store.config;
        // Not `is_empty()`, which is inverted for upload payloads in `object_store` 0.14.2.
        let body = req.body().content_length() > 0;
        let sent = match store.resolved() {
            Some(target) => target,
            None if !(store.config.guessed || body) => start.clone(),
            None => match store.lookup(&self.client).await {
                Outcome::Resolved => store.resolved().unwrap_or_else(|| start.clone()),
                Outcome::NotFound => return Err(store.not_found()),
                Outcome::Unavailable(causes) => match kind {
                    Kind::Derived => return Err(store.unavailable(causes)),
                    Kind::Fixed => start.clone(),
                },
            },
        };
        let out = self
            .client
            .execute(store.at(req.clone(), &sent).await?)
            .await;
        // The state is read when the answer arrives, since another call may have resolved the store.
        match (class(*kind, &out, &sent.region), store.resolved()) {
            (Class::Success, None) => {
                // The request was sent at the start target, as every request of an unresolved store.
                lock(&store.state).apply(Event::Success(sent));
                return out;
            }
            (Class::Success, Some(_)) => return out,
            (Class::Moved(region), _) => {
                store.record(Event::Moved, region);
            }
            (Class::Elsewhere(region), _) => return Err(store.elsewhere(region)),
            (Class::Ask, None) => match store.lookup(&self.client).await {
                Outcome::Resolved => {}
                Outcome::NotFound => return Err(store.not_found()),
                // A request without an answer, or with a success or a status that is retried,
                // is returned as it is, so that the lookup does not change how the request
                // is retried.
                Outcome::Unavailable(causes) if *kind == Kind::Derived && is_final_error(&out) => {
                    return Err(store.unavailable(causes));
                }
                Outcome::Unavailable(_) => return out,
            },
            (Class::Ask | Class::Pass, _) => {}
        }
        // The answer came from the target of the store, or the store is not resolved.
        let Some(next) = store.resolved().filter(|next| *next != sent) else {
            return out;
        };
        // The store is at another target, so the answer is not about the bucket there.
        let out = self.client.execute(store.at(req, &next).await?).await;
        match class(*kind, &out, &next.region) {
            // The region is recorded for the next request and is not followed in this call.
            Class::Moved(region) => {
                store.record(Event::Moved, region);
                out
            }
            Class::Elsewhere(region) => Err(store.elsewhere(region)),
            _ => out,
        }
    }
}

#[cfg(test)]
mod tests {
    use object_store::client::HttpResponseBody;
    use tonic::codegen::http;

    use super::*;

    fn target(region: &str) -> Target {
        Target {
            region: region.to_string(),
            endpoint: format!("https://{region}"),
        }
    }

    #[test]
    fn state_changes_only_through_the_three_events() {
        let resolved = |region: &str| State::Resolved(target(region));
        for (from, event, to) in [
            (State::Unresolved, Event::Moved(target("b")), resolved("b")),
            (resolved("a"), Event::Moved(target("b")), resolved("b")),
            (State::Unresolved, Event::Found(target("b")), resolved("b")),
            (resolved("a"), Event::Found(target("b")), resolved("a")),
            (
                State::Unresolved,
                Event::Success(target("b")),
                resolved("b"),
            ),
            (resolved("a"), Event::Success(target("b")), resolved("a")),
        ] {
            let case = format!("{from:?} {event:?}");
            let mut state = from.clone();
            assert_eq!(state.apply(event), state != from, "{case}");
            assert_eq!(state, to, "{case}");
        }
    }

    fn response(status: u16, headers: &[(&'static str, &'static str)]) -> HttpResponse {
        let mut response = http::Response::new(HttpResponseBody::from(Vec::new()));
        *response.status_mut() = StatusCode::from_u16(status).unwrap_or_default();
        for (name, value) in headers {
            let value = http::HeaderValue::from_static(value);
            response.headers_mut().insert(*name, value);
        }
        response
    }

    #[test]
    fn data_answers_are_classified() {
        const ID: (&str, &str) = ("x-amz-request-id", "id");
        let region = |region: &'static str| ("x-amz-bucket-region", region);
        let moved = |region: &str| Class::Moved(region.to_string());
        let west = region("eu-west-1");
        for (status, headers, derived, fixed) in [
            (200, vec![ID], Class::Success, Class::Success),
            (206, vec![ID, west], Class::Success, Class::Success),
            (200, vec![], Class::Ask, Class::Success),
            (200, vec![west], Class::Ask, Class::Success),
            (400, vec![ID, west], moved("eu-west-1"), moved("eu-west-1")),
            (
                301,
                vec![ID, west],
                moved("eu-west-1"),
                Class::Elsewhere("eu-west-1".to_string()),
            ),
            (
                302,
                vec![west],
                moved("eu-west-1"),
                Class::Elsewhere("eu-west-1".to_string()),
            ),
            (
                307,
                vec![west],
                moved("eu-west-1"),
                Class::Elsewhere("eu-west-1".to_string()),
            ),
            // The region that the request was sent with, no region, and regions that
            // the store cannot use.
            (301, vec![ID, region("us-east-1")], Class::Ask, Class::Ask),
            (400, vec![ID, region("us-east-1")], Class::Ask, Class::Ask),
            (301, vec![ID], Class::Ask, Class::Ask),
            (400, vec![ID], Class::Ask, Class::Ask),
            (
                400,
                vec![ID, region("RegionOne")],
                Class::Ask,
                moved("RegionOne"),
            ),
            (
                400,
                vec![ID, region("us-gov-west-1")],
                Class::Ask,
                moved("us-gov-west-1"),
            ),
            (400, vec![ID, region("us east")], Class::Ask, Class::Ask),
            // The region header causes no action on any other status.
            (403, vec![ID, west], Class::Ask, Class::Pass),
            (404, vec![ID, west], Class::Ask, Class::Pass),
            (404, vec![ID], Class::Ask, Class::Pass),
            (412, vec![ID], Class::Ask, Class::Pass),
            (429, vec![ID, west], Class::Ask, Class::Pass),
            (503, vec![ID, west], Class::Ask, Class::Pass),
        ] {
            let case = format!("status: {status}, headers: {headers:?}");
            let out = Ok(response(status, &headers));
            assert_eq!(class(Kind::Derived, &out, "us-east-1"), derived, "{case}");
            assert_eq!(class(Kind::Fixed, &out, "us-east-1"), fixed, "{case}");
            let returned = matches!(status, 200 | 206 | 429 | 503);
            assert_eq!(is_final_error(&out), !returned, "{case}");
        }
        let error = Err(HttpError::new(
            HttpErrorKind::Connect,
            std::io::Error::other("refused"),
        ));
        assert_eq!(class(Kind::Derived, &error, "us-east-1"), Class::Ask);
        assert_eq!(class(Kind::Fixed, &error, "us-east-1"), Class::Pass);
        assert!(!is_final_error(&error));
    }

    #[test]
    fn errors_are_retried_only_when_the_lookup_is_unavailable() {
        let bucket = || "b".to_string();
        let unavailable = Error::RegionUnavailable {
            bucket: bucket(),
            causes: "https://host/b: connection refused".to_string(),
        };
        assert_eq!(
            unavailable.to_string(),
            "Could not determine the region of S3 bucket 'b': https://host/b: connection refused"
        );
        assert_eq!(HttpError::from(unavailable).kind(), HttpErrorKind::Request);
        let not_found = Error::BucketNotFound { bucket: bucket() };
        assert_eq!(not_found.to_string(), "Bucket 'b' not found");
        assert_eq!(HttpError::from(not_found).kind(), HttpErrorKind::Unknown);
    }
}
