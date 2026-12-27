//! Amazon S3 and S3-compatible `StorageClient` implementation over `clyote-http` (rustls)
//! and AWS Signature Version 4.
//!
//! The port's generation is a hash of the object's ETag (see [`crate::generation`]). Nothing is
//! remembered between calls: a generation is resolved by reading the ETag the service holds now,
//! so every process resolves it the same way.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use clyote_core::commit::{
    CasResult, CommitError, ListedObject, ObjectRef, StagedListing, VersionedObject,
};
use clyote_core::execution::ExecutionError;
use clyote_core::object_failure::{class_of_commit_error, class_of_status, cleanup_failed};
use clyote_http::EgressPolicy;
use clyote_object_store::{ListingFailure, ReadDenied, StorageClient};
use reqwest::Method;
use reqwest::blocking::{Client, Response};
use reqwest::header::HeaderMap;
use sha2::{Digest, Sha256};

use crate::credentials::{CredentialsProvider, S3Credentials, StaticCredentials};
use crate::generation::{generation_of_etag, quoted_etag};
use crate::sigv4::{SigV4Input, sha256_hex, sign_request, uri_encode};
use crate::xml::{extract_tag, parse_error_code, parse_initiate_multipart, parse_list_objects_v2};
use clyote_object_store::log_unreadable_etag;

const DEFAULT_MULTIPART_THRESHOLD_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_MULTIPART_PART_SIZE_BYTES: usize = 8 * 1024 * 1024;
/// The smallest part S3 accepts for a multipart upload except the last one.
const MIN_PART_SIZE_BYTES: usize = 5 * 1024 * 1024;
/// The component the client names in the events it says.
const COMPONENT: &str = "s3";
/// The step of the abort of a multipart upload whose write is failing.
const MULTIPART_ABORT_STEP: &str = "multipart_abort";
/// The key a write-access check opens a multipart upload on. Nothing is stored under it: the
/// upload is aborted at once.
const WRITE_CHECK_KEY: &str = "clyote-write-check";

/// Configuration for [`S3StorageClient`].
#[derive(Clone, Debug)]
pub struct S3Config {
    pub region: String,
    pub endpoint: Option<String>,
    pub path_style: bool,
    pub allow_insecure_loopback: bool,
    pub multipart_threshold_bytes: usize,
    pub multipart_part_size_bytes: usize,
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            region: std::env::var("AWS_REGION")
                .or_else(|_| std::env::var("AWS_DEFAULT_REGION"))
                .unwrap_or_else(|_| "us-east-1".to_owned()),
            endpoint: None,
            path_style: false,
            allow_insecure_loopback: false,
            multipart_threshold_bytes: DEFAULT_MULTIPART_THRESHOLD_BYTES,
            multipart_part_size_bytes: DEFAULT_MULTIPART_PART_SIZE_BYTES,
        }
    }
}

/// A request as it goes out: the URL, and every signed header with the authorization.
struct Prepared {
    url: String,
    headers: BTreeMap<String, String>,
}

/// Amazon S3 and S3-compatible client implementing [`StorageClient`].
pub struct S3StorageClient {
    config: S3Config,
    credentials: Arc<dyn CredentialsProvider>,
    http: Client,
}

impl S3StorageClient {
    /// Build an S3 client with explicit config, credential provider and egress policy. The policy
    /// refuses every address the pipeline does not name, checked again after name resolution.
    pub fn new(
        config: S3Config,
        credentials: Arc<dyn CredentialsProvider>,
        egress: EgressPolicy,
    ) -> Result<Self, ExecutionError> {
        if let Some(endpoint) = &config.endpoint {
            check_endpoint(endpoint, config.allow_insecure_loopback)?;
        }
        let http = clyote_http::hardened_blocking_client(&clyote_http::HardenedOptions {
            https_only: !config.allow_insecure_loopback,
            never_retry: true,
            egress: Some(egress),
            ..clyote_http::HardenedOptions::https()
        })
        .map_err(|_| ExecutionError::Http)?;
        Ok(Self {
            config,
            credentials,
            http,
        })
    }

    /// Build a loopback client for local S3 emulators (such as Floci) over plain HTTP.
    /// Refuses any non-loopback URL.
    pub fn loopback(endpoint: &str) -> Result<Self, ExecutionError> {
        if !is_loopback_http(endpoint) {
            return Err(ExecutionError::Http);
        }
        Self::new(
            S3Config {
                region: "us-east-1".to_owned(),
                endpoint: Some(endpoint.trim_end_matches('/').to_owned()),
                path_style: true,
                allow_insecure_loopback: true,
                ..S3Config::default()
            },
            Arc::new(StaticCredentials::new("test", "test", None)),
            EgressPolicy::permissive(),
        )
    }

    /// The URL, the `host` header and the path to sign of a request. The path to sign is the text
    /// before encoding, which the signer encodes once; the URL carries that same encoding, so the
    /// service decodes what it receives back to the bucket and key named, whatever the key holds.
    fn endpoint_for(&self, bucket: &str, key: Option<&str>) -> (String, String, String) {
        let key_path = key
            .map(|k| format!("/{}", k.trim_start_matches('/')))
            .unwrap_or_default();
        let (origin, host, path) = if let Some(ep) = &self.config.endpoint {
            // `new` parsed the endpoint, so it parses again here.
            let parsed = url::Url::parse(ep).expect("endpoint validated in new");
            let host = match parsed.port() {
                Some(p) => format!("{}:{p}", parsed.host_str().unwrap_or_default()),
                None => parsed.host_str().unwrap_or_default().to_owned(),
            };
            if self.config.path_style {
                let path = format!("/{bucket}{key_path}");
                (ep.trim_end_matches('/').to_owned(), host, path)
            } else {
                let vhost = format!("{bucket}.{host}");
                (format!("{}://{vhost}", parsed.scheme()), vhost, key_path)
            }
        } else {
            let host = format!("{bucket}.s3.{}.amazonaws.com", self.config.region);
            (format!("https://{host}"), host, key_path)
        };
        let path = if path.is_empty() {
            "/".to_owned()
        } else {
            path
        };
        let url = format!("{origin}{}", uri_encode(&path, false));
        (url, host, path)
    }

    /// The URL and the signed headers of one request, at the time `amz_date`.
    #[allow(clippy::too_many_arguments)]
    fn prepare(
        &self,
        method: &str,
        bucket: &str,
        key: Option<&str>,
        query: &[(String, String)],
        extra_headers: &[(&str, &str)],
        payload_hash: &str,
        amz_date: &str,
        creds: &S3Credentials,
    ) -> Prepared {
        let (mut url, host, path) = self.endpoint_for(bucket, key);

        let mut headers = BTreeMap::new();
        headers.insert("host".to_owned(), host);
        headers.insert("x-amz-content-sha256".to_owned(), payload_hash.to_owned());
        headers.insert("x-amz-date".to_owned(), amz_date.to_owned());
        if let Some(tok) = &creds.session_token {
            headers.insert("x-amz-security-token".to_owned(), tok.clone());
        }
        for (k, v) in extra_headers {
            headers.insert(k.to_ascii_lowercase(), (*v).to_owned());
        }

        let auth = sign_request(&SigV4Input {
            method,
            canonical_uri: &path,
            query_params: query,
            headers: &headers,
            payload_hash,
            amz_date,
            region: &self.config.region,
            service: "s3",
            access_key_id: &creds.access_key_id,
            secret_access_key: &creds.secret_access_key,
        });
        headers.insert("authorization".to_owned(), auth);

        if !query.is_empty() {
            let qs: Vec<String> = query
                .iter()
                .map(|(k, v)| format!("{}={}", uri_encode(k, true), uri_encode(v, true)))
                .collect();
            url.push('?');
            url.push_str(&qs.join("&"));
        }
        Prepared { url, headers }
    }

    #[allow(clippy::too_many_arguments)]
    fn send_signed(
        &self,
        method: Method,
        bucket: &str,
        key: Option<&str>,
        query: &[(String, String)],
        extra_headers: &[(&str, &str)],
        body: Vec<u8>,
        timeout: Duration,
    ) -> Result<Response, CommitError> {
        let creds = self
            .credentials
            .credentials()
            .map_err(|_| CommitError::StoreFailure)?;
        let amz_date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let prepared = self.prepare(
            method.as_str(),
            bucket,
            key,
            query,
            extra_headers,
            &sha256_hex(&body),
            &amz_date,
            &creds,
        );

        let mut req = self.http.request(method, prepared.url).timeout(timeout);
        for (k, v) in &prepared.headers {
            if k != "host" {
                req = req.header(k.as_str(), v.as_str());
            }
        }
        if !body.is_empty() {
            req = req.body(body);
        }
        req.send().map_err(|_| CommitError::StoreFailure)
    }

    /// A successful GET or HEAD response. `None` when the key is absent. A missing bucket is a
    /// failure, not an absent key, so it never reads as a missing pointer.
    fn fetch(
        &self,
        method: Method,
        bucket: &str,
        key: &str,
        timeout: Duration,
    ) -> Result<Option<Response>, CommitError> {
        Self::found(self.send_signed(method, bucket, Some(key), &[], &[], Vec::new(), timeout)?)
    }

    /// The answer to a read of an object: `None` when the key is absent.
    fn found(response: Response) -> Result<Option<Response>, CommitError> {
        let status = response.status().as_u16();
        if status == 404 {
            let code = response
                .text()
                .ok()
                .and_then(|body| parse_error_code(&body));
            return if code.as_deref() == Some("NoSuchBucket") {
                Err(CommitError::StoreFailure)
            } else {
                Ok(None)
            };
        }
        if (200..300).contains(&status) {
            Ok(Some(response))
        } else {
            Err(CommitError::StoreFailure)
        }
    }

    /// The generation and quoted ETag the object at `key` holds now. `None` when the key is absent.
    fn head_identity(
        &self,
        bucket: &str,
        key: &str,
        timeout: Duration,
    ) -> Result<Option<(u64, String)>, CommitError> {
        match self.fetch(Method::HEAD, bucket, key, timeout)? {
            None => Ok(None),
            Some(response) => {
                identity_of_headers("head_identity", key, response.headers()).map(Some)
            }
        }
    }

    /// The quoted ETag of `key` when it still holds `generation`. `None` when the key is absent or
    /// holds another generation.
    fn etag_of_generation_now(
        &self,
        bucket: &str,
        key: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<Option<String>, CommitError> {
        Ok(self
            .head_identity(bucket, key, timeout)?
            .filter(|(current, _)| *current == generation)
            .map(|(_, etag)| etag))
    }

    /// Every object under `prefix`, failing with `StagingLimitExceeded` past `max_objects`.
    fn list_all(
        &self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.list_all_counted(bucket, prefix, max_objects, timeout)
            .map_err(|failure| failure.error)
    }

    /// As [`Self::list_all`]; a failure also carries how many objects the listing held by then.
    fn list_all_counted(
        &self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, ListingFailure> {
        let mut out = Vec::new();
        match self.list_pages(bucket, prefix, max_objects, timeout, &mut out) {
            Ok(()) => Ok(out),
            Err(error) => Err(ListingFailure::new(error, out.len() as u64)),
        }
    }

    /// Page through the listing into `out`, so a failure leaves what was listed before it.
    fn list_pages(
        &self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
        out: &mut Vec<ListedObject>,
    ) -> Result<(), CommitError> {
        // One deadline over all pages: the timeout bounds the listing, not each request of it.
        let deadline = Instant::now() + timeout;
        let mut token: Option<String> = None;
        loop {
            let mut query = vec![
                ("list-type".to_owned(), "2".to_owned()),
                ("prefix".to_owned(), prefix.to_owned()),
            ];
            if let Some(t) = &token {
                query.push(("continuation-token".to_owned(), t.clone()));
            }
            let page_timeout = deadline
                .checked_duration_since(Instant::now())
                .filter(|left| !left.is_zero())
                .ok_or(CommitError::StoreFailure)?;
            let response = self.send_signed(
                Method::GET,
                bucket,
                None,
                &query,
                &[],
                Vec::new(),
                page_timeout,
            )?;
            if !response.status().is_success() {
                return Err(CommitError::StoreFailure);
            }
            let xml = response.text().map_err(|_| CommitError::StoreFailure)?;
            let (items, next) = parse_list_objects_v2(&xml)?;
            for item in items {
                let generation = generation_of_etag(&item.etag).ok_or_else(|| {
                    log_unreadable_etag("s3", "list_all", &item.key, Some(item.etag.as_str()));
                    CommitError::StoreFailure
                })?;
                let updated_at = item
                    .last_modified
                    .as_deref()
                    .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.with_timezone(&Utc))
                    .ok_or(CommitError::StoreFailure)?;
                out.push(ListedObject {
                    path: item.key,
                    generation,
                    bytes: item.size,
                    updated_at,
                });
                if out.len() > max_objects {
                    return Err(CommitError::StagingLimitExceeded);
                }
            }
            match next {
                Some(t) => token = Some(t),
                None => break,
            }
        }
        Ok(())
    }

    fn put_multipart(
        &mut self,
        bucket: &str,
        object: &str,
        data: &[u8],
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        let init_resp = self
            .send_signed(
                Method::POST,
                bucket,
                Some(object),
                &[("uploads".to_owned(), String::new())],
                &[],
                Vec::new(),
                timeout,
            )
            .map_err(|_| ExecutionError::Http)?;
        if !init_resp.status().is_success() {
            return Err(ExecutionError::Http);
        }
        let init_xml = init_resp.text().map_err(|_| ExecutionError::Http)?;
        let upload_id = parse_initiate_multipart(&init_xml)?;

        let part_size = self
            .config
            .multipart_part_size_bytes
            .max(MIN_PART_SIZE_BYTES);
        let mut completed_parts = Vec::new();
        for (idx, chunk) in data.chunks(part_size).enumerate() {
            let part_number = (idx + 1).to_string();
            let part_resp = self.send_signed(
                Method::PUT,
                bucket,
                Some(object),
                &[
                    ("partNumber".to_owned(), part_number.clone()),
                    ("uploadId".to_owned(), upload_id.clone()),
                ],
                &[],
                chunk.to_vec(),
                timeout,
            );
            let Ok(response) = part_resp else {
                self.abort_quietly(bucket, object, &upload_id, timeout);
                return Err(ExecutionError::Http);
            };
            if !response.status().is_success() {
                self.abort_quietly(bucket, object, &upload_id, timeout);
                return Err(ExecutionError::Http);
            }
            // A part without an ETag cannot be completed; the upload is aborted rather than
            // completed with a guessed ETag.
            let raw_part_etag = response.headers().get("etag").and_then(|v| v.to_str().ok());
            let Some(part_etag) = raw_part_etag.and_then(quoted_etag) else {
                log_unreadable_etag("s3", "upload_part", object, raw_part_etag);
                self.abort_quietly(bucket, object, &upload_id, timeout);
                return Err(ExecutionError::Http);
            };
            completed_parts.push((part_number, part_etag));
        }

        let mut complete_xml = String::from("<CompleteMultipartUpload>");
        for (num, etag) in completed_parts {
            complete_xml.push_str(&format!(
                "<Part><PartNumber>{num}</PartNumber><ETag>{etag}</ETag></Part>"
            ));
        }
        complete_xml.push_str("</CompleteMultipartUpload>");

        let comp_resp = self
            .send_signed(
                Method::POST,
                bucket,
                Some(object),
                &[("uploadId".to_owned(), upload_id.clone())],
                &[("content-type", "application/xml"), ("if-none-match", "*")],
                complete_xml.into_bytes(),
                timeout,
            )
            .map_err(|_| {
                self.abort_quietly(bucket, object, &upload_id, timeout);
                ExecutionError::Http
            })?;
        if !comp_resp.status().is_success() {
            self.abort_quietly(bucket, object, &upload_id, timeout);
            return Err(ExecutionError::Http);
        }
        // S3 can answer CompleteMultipartUpload with status 200 and an error document in the body.
        let body = comp_resp.text().map_err(|_| ExecutionError::Http)?;
        if body.contains("<Error>") {
            return Err(ExecutionError::Http);
        }
        let (generation, _) =
            identity_of_result("put_multipart", object, &body).map_err(|_| ExecutionError::Sink)?;
        Ok(generation)
    }

    /// Aborts the upload of a write that is already failing. The abort's own failure does not change
    /// that failure's answer: it is said once (`clyote_destination_cleanup_failed`, step
    /// `multipart_abort`) with the class of the service's answer, never its text, and the open upload
    /// stays until the bucket's lifecycle rule removes it.
    fn abort_quietly(&self, bucket: &str, object: &str, upload_id: &str, timeout: Duration) {
        let answer = self.send_signed(
            Method::DELETE,
            bucket,
            Some(object),
            &[("uploadId".to_owned(), upload_id.to_owned())],
            &[],
            Vec::new(),
            timeout,
        );
        let class = match answer {
            Ok(response) if response.status().is_success() => return,
            Ok(response) => class_of_status(response.status().as_u16()),
            Err(error) => class_of_commit_error(&error),
        };
        cleanup_failed(COMPONENT, MULTIPART_ABORT_STEP, class);
    }

    fn abort_multipart(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        let response = self.send_signed(
            Method::DELETE,
            bucket,
            Some(object),
            &[("uploadId".to_owned(), upload_id.to_owned())],
            &[],
            Vec::new(),
            timeout,
        )?;
        if (200..300).contains(&response.status().as_u16()) {
            Ok(())
        } else {
            Err(CommitError::StoreFailure)
        }
    }
}

/// The generation and quoted ETag of a response's `ETag` header. A missing or unusable ETag is a
/// failure: a generation is never guessed. The refusal is logged with its operation and object.
fn identity_of_headers(
    operation: &str,
    object: &str,
    headers: &HeaderMap,
) -> Result<(u64, String), CommitError> {
    let raw = headers.get("etag").and_then(|v| v.to_str().ok());
    identity_of_raw(operation, object, raw)
}

/// The generation and quoted ETag of an ETag's text, or of no text when the service sent none.
fn identity_of_raw(
    operation: &str,
    object: &str,
    raw: Option<&str>,
) -> Result<(u64, String), CommitError> {
    let identity = raw.and_then(|text| Some((generation_of_etag(text)?, quoted_etag(text)?)));
    identity.ok_or_else(|| {
        log_unreadable_etag("s3", operation, object, raw);
        CommitError::StoreFailure
    })
}

/// The generation and quoted ETag a CopyObject or CompleteMultipartUpload result names in its body.
fn identity_of_result(
    operation: &str,
    object: &str,
    body: &str,
) -> Result<(u64, String), CommitError> {
    let raw = extract_tag(body, "ETag");
    identity_of_raw(operation, object, raw.as_deref())
}

/// The first `max_bytes` of a body, or `None` when the body is longer.
fn read_bounded(response: &mut Response, max_bytes: usize) -> Result<Option<Vec<u8>>, CommitError> {
    let mut buf = Vec::new();
    response
        .by_ref()
        .take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut buf)
        .map_err(|_| CommitError::StoreFailure)?;
    Ok((buf.len() <= max_bytes).then_some(buf))
}

/// Whether `endpoint` is plain http on a loopback address and a port other than 80.
fn is_loopback_http(endpoint: &str) -> bool {
    url::Url::parse(endpoint).is_ok_and(|parsed| {
        parsed.scheme() == "http"
            && matches!(parsed.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
            && parsed.port().is_some_and(|p| p != 80)
    })
}

/// Whether `endpoint` is an origin this client may call: https, or plain http on a loopback address
/// when `allow_insecure_loopback` is set. A path, query, fragment or user information is refused.
///
/// # Errors
/// `Configuration` when the endpoint is not such an origin.
pub fn check_endpoint(endpoint: &str, allow_insecure_loopback: bool) -> Result<(), ExecutionError> {
    let parsed = url::Url::parse(endpoint).map_err(|_| ExecutionError::Configuration)?;
    let origin_only = parsed.username().is_empty()
        && parsed.password().is_none()
        && matches!(parsed.path(), "" | "/")
        && parsed.query().is_none()
        && parsed.fragment().is_none()
        && parsed.host_str().is_some();
    let secure = parsed.scheme() == "https";
    let loopback = allow_insecure_loopback && is_loopback_http(endpoint);
    if origin_only && (secure || loopback) {
        Ok(())
    } else {
        Err(ExecutionError::Configuration)
    }
}

/// Map an S3 conditional-write failure to `CommitError`. Only a precondition failure (412) and a
/// missing key on a conditional request (404 `NoSuchKey`) mean the write did not apply because the
/// object is not the expected one. Everything else, including `ConditionalRequestConflict` (409,
/// a concurrent write in flight) and throttling, is a store failure the caller may retry later.
pub fn map_conditional_error(status: u16, body: &str) -> Result<CasResult, CommitError> {
    match (status, parse_error_code(body).as_deref()) {
        (412, None | Some("PreconditionFailed")) => Ok(CasResult::Conflict),
        (404, Some("NoSuchKey")) => Ok(CasResult::Conflict),
        _ => Err(CommitError::StoreFailure),
    }
}

/// Whether an answer says that the identity may not read. A refused credential is a 403 too, with
/// another code.
fn access_denied(status: u16, body: &str) -> bool {
    status == 403 && parse_error_code(body).as_deref() == Some("AccessDenied")
}

/// The version and the bytes of an answer, which holds at most `max_bytes`.
fn versioned(
    object: &str,
    mut response: Response,
    max_bytes: usize,
) -> Result<VersionedObject, CommitError> {
    let (generation, _) = identity_of_headers("read_latest_bounded", object, response.headers())?;
    let bytes = read_bounded(&mut response, max_bytes)?.ok_or(CommitError::StoreFailure)?;
    Ok(VersionedObject { generation, bytes })
}

impl StorageClient for S3StorageClient {
    fn location_scheme(&self) -> &'static str {
        "s3://"
    }

    fn read_latest_bounded(
        &mut self,
        bucket: &str,
        object: &str,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.fetch(Method::GET, bucket, object, timeout)?
            .map(|response| versioned(object, response, max_bytes))
            .transpose()
    }

    fn read_latest_or_denied(
        &mut self,
        bucket: &str,
        object: &str,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Result<Option<VersionedObject>, ReadDenied>, CommitError> {
        let response = self.send_signed(
            Method::GET,
            bucket,
            Some(object),
            &[],
            &[],
            Vec::new(),
            timeout,
        )?;
        let status = response.status().as_u16();
        if status == 403 {
            let body = response.text().unwrap_or_default();
            return if access_denied(status, &body) {
                Ok(Err(ReadDenied))
            } else {
                Err(CommitError::StoreFailure)
            };
        }
        Self::found(response)?
            .map(|response| versioned(object, response, max_bytes))
            .transpose()
            .map(Ok)
    }

    fn check_write_access(
        &mut self,
        bucket: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        // Opening a multipart upload needs PutObject permission and creates no object; aborting it
        // leaves nothing behind. A listing would prove only read access.
        let init = self
            .send_signed(
                Method::POST,
                bucket,
                Some(WRITE_CHECK_KEY),
                &[("uploads".to_owned(), String::new())],
                &[],
                Vec::new(),
                timeout,
            )
            .map_err(|_| ExecutionError::Http)?;
        if !init.status().is_success() {
            return Err(ExecutionError::Http);
        }
        let xml = init.text().map_err(|_| ExecutionError::Http)?;
        let upload_id = parse_initiate_multipart(&xml)?;
        self.abort_multipart(bucket, WRITE_CHECK_KEY, &upload_id, timeout)
            .map_err(|_| ExecutionError::Http)
    }

    fn put(
        &mut self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        if data.len() > self.config.multipart_threshold_bytes {
            return self.put_multipart(bucket, object, &data, timeout);
        }
        let response = self
            .send_signed(
                Method::PUT,
                bucket,
                Some(object),
                &[],
                // An output object is created once and never replaced, as on the other stores.
                &[("if-none-match", "*")],
                data,
                timeout,
            )
            .map_err(|_| ExecutionError::Http)?;
        if !response.status().is_success() {
            return Err(ExecutionError::Http);
        }
        let (generation, _) = identity_of_headers("put", object, response.headers())
            .map_err(|_| ExecutionError::Sink)?;
        Ok(generation)
    }

    // A read takes the whole object.
    fn control_read_limit(&self) -> usize {
        usize::MAX
    }

    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        let Some(response) = self.fetch(Method::GET, bucket, object, timeout)? else {
            return Ok(None);
        };
        let (generation, _) = identity_of_headers("read_control", object, response.headers())?;
        let bytes = response
            .bytes()
            .map_err(|_| CommitError::StoreFailure)?
            .to_vec();
        Ok(Some(VersionedObject { generation, bytes }))
    }

    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        object: &str,
        expected_generation: Option<u64>,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        // The If-Match ETag is resolved from the object as it is now. If it no longer holds the
        // expected generation, the write is a conflict without being sent. The service then
        // compares the ETag atomically, so a change between the two requests fails with 412.
        let condition = match expected_generation {
            None => ("if-none-match", "*".to_owned()),
            Some(generation) => {
                match self.etag_of_generation_now(bucket, object, generation, timeout)? {
                    Some(etag) => ("if-match", etag),
                    None => return Ok(CasResult::Conflict),
                }
            }
        };

        let response = self.send_signed(
            Method::PUT,
            bucket,
            Some(object),
            &[],
            &[(condition.0, condition.1.as_str())],
            data.clone(),
            timeout,
        )?;
        let status = response.status().as_u16();
        if (200..300).contains(&status) {
            let (generation, _) =
                identity_of_headers("compare_exchange_control", object, response.headers())?;
            return Ok(CasResult::Written { generation });
        }
        let body = response.text().unwrap_or_default();
        if matches!(status, 409 | 412)
            // If this conditional write was retried after an ambiguous network failure, the
            // object may already hold our exact bytes.
            && let Ok(Some(current)) = self.read_control(bucket, object, timeout)
            && current.bytes == data
        {
            return Ok(CasResult::Written {
                generation: current.generation,
            });
        }
        map_conditional_error(status, &body)
    }

    fn verify_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        if object.generation == 0 {
            return Err(CommitError::InvalidPreparedOutput);
        }
        // S3 reports no SHA-256 of an object it was not asked to checksum, and an ETag is not one,
        // so the object is read and hashed as the Cloud Storage client does: its generation, its
        // length and its digest must all be the reference's.
        let Some(mut response) = self.fetch(Method::GET, bucket, &object.path, timeout)? else {
            return Err(CommitError::InvalidPreparedOutput);
        };
        let (generation, _) =
            identity_of_headers("verify_output_control", &object.path, response.headers())?;
        if generation != object.generation {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let mut digest = clyote_core::digest::BodyDigest::new();
        let mut size = 0_u64;
        let mut chunk = [0_u8; 64 * 1024];
        loop {
            let read = response
                .read(&mut chunk)
                .map_err(|_| CommitError::StoreFailure)?;
            if read == 0 {
                break;
            }
            size = size
                .checked_add(read as u64)
                .filter(|size| *size <= object.bytes)
                .ok_or(CommitError::InvalidPreparedOutput)?;
            digest.update(&chunk[..read]);
        }
        if size != object.bytes || digest.finalize_hex() != object.sha256 {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(())
    }

    fn read_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let Some(mut response) = self.fetch(Method::GET, bucket, &object.path, timeout)? else {
            return Err(CommitError::InvalidPreparedOutput);
        };
        let (generation, _) =
            identity_of_headers("read_output_control", &object.path, response.headers())?;
        if generation != object.generation {
            return Err(CommitError::InvalidPreparedOutput);
        }
        if object.bytes > u64::try_from(max_bytes).unwrap_or(u64::MAX) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let bytes =
            read_bounded(&mut response, max_bytes)?.ok_or(CommitError::InvalidPreparedOutput)?;
        if u64::try_from(bytes.len()).ok() != Some(object.bytes)
            || sha256_hex(&bytes) != object.sha256
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(bytes)
    }

    fn list_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        self.list_objects_limited(bucket, prefix, usize::MAX, timeout)
    }

    fn list_objects_limited(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        self.list_objects_limited_counted(bucket, prefix, max_objects, timeout)
            .map_err(|failure| failure.error)
    }

    fn list_objects_limited_counted(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, ListingFailure> {
        Ok(self
            .list_all_counted(bucket, prefix, max_objects, timeout)?
            .into_iter()
            .map(|object| StagedListing {
                path: object.path,
                generation: object.generation,
                updated_at: object.updated_at,
                bytes: object.bytes,
            })
            .collect())
    }

    fn list_sized_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.list_all(bucket, prefix, max_objects, timeout)
    }

    fn read_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        // The response's ETag is checked before any body byte is read, so the bytes belong to the
        // generation named.
        let Some(mut response) = self.fetch(Method::GET, bucket, object, timeout)? else {
            return Ok(None);
        };
        let (current, _) = identity_of_headers("read_generation", object, response.headers())?;
        if current != generation {
            return Ok(None);
        }
        read_bounded(&mut response, max_bytes)?
            .ok_or(CommitError::ViewMaterializationLimitExceeded)
            .map(Some)
    }

    fn delete_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        let Some(etag) = self.etag_of_generation_now(bucket, object, generation, timeout)? else {
            return Ok(false);
        };
        let response = self.send_signed(
            Method::DELETE,
            bucket,
            Some(object),
            &[],
            &[("if-match", etag.as_str())],
            Vec::new(),
            timeout,
        )?;
        let status = response.status().as_u16();
        if (200..300).contains(&status) {
            return Ok(true);
        }
        if matches!(status, 404 | 412) {
            return Ok(false);
        }
        Err(CommitError::StoreFailure)
    }

    fn copy_object_create_only(
        &mut self,
        bucket: &str,
        source: &str,
        source_generation: u64,
        destination: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        let Some(source_etag) =
            self.etag_of_generation_now(bucket, source, source_generation, timeout)?
        else {
            return Err(CommitError::InvalidPreparedOutput);
        };
        let copy_source = format!(
            "/{bucket}/{}",
            uri_encode(source.trim_start_matches('/'), false)
        );
        let response = self.send_signed(
            Method::PUT,
            bucket,
            Some(destination),
            &[],
            &[
                ("x-amz-copy-source", copy_source.as_str()),
                ("x-amz-copy-source-if-match", source_etag.as_str()),
                ("if-none-match", "*"),
            ],
            Vec::new(),
            timeout,
        )?;
        let status = response.status().as_u16();
        if (200..300).contains(&status) {
            let body = response.text().map_err(|_| CommitError::StoreFailure)?;
            let (generation, _) =
                identity_of_result("copy_object_create_only", destination, &body)?;
            return Ok(Some(generation));
        }
        if status == 412 {
            // The destination exists, or the source changed after it was resolved. The source
            // tells the two apart.
            return match self.etag_of_generation_now(bucket, source, source_generation, timeout)? {
                Some(_) => Ok(None),
                None => Err(CommitError::InvalidPreparedOutput),
            };
        }
        if status == 404 {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Err(CommitError::StoreFailure)
    }

    fn existing_object(
        &mut self,
        bucket: &str,
        object: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        let Some(mut response) = self.fetch(Method::GET, bucket, object, timeout)? else {
            return Ok(None);
        };
        let (generation, _) = identity_of_headers("existing_object", object, response.headers())?;
        let mut hasher = Sha256::new();
        let mut total = 0u64;
        let mut buf = [0u8; 8192];
        loop {
            let n = response
                .read(&mut buf)
                .map_err(|_| CommitError::StoreFailure)?;
            if n == 0 {
                break;
            }
            total += n as u64;
            if total > bytes {
                return Ok(None);
            }
            hasher.update(&buf[..n]);
        }
        if total != bytes {
            return Ok(None);
        }
        let digest = hex::encode(hasher.finalize());
        Ok((digest == sha256).then_some(generation))
    }
}

#[cfg(test)]
#[path = "../tests/unit/client.rs"]
mod wire_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_precondition_failures_to_conflict() {
        assert_eq!(map_conditional_error(412, "").unwrap(), CasResult::Conflict);
        assert_eq!(
            map_conditional_error(412, "<Error><Code>PreconditionFailed</Code></Error>").unwrap(),
            CasResult::Conflict
        );
        assert_eq!(
            map_conditional_error(404, "<Error><Code>NoSuchKey</Code></Error>").unwrap(),
            CasResult::Conflict
        );
    }

    #[test]
    fn maps_concurrent_missing_bucket_and_throttling_to_store_failure() {
        assert!(matches!(
            map_conditional_error(
                409,
                "<Error><Code>ConditionalRequestConflict</Code></Error>"
            ),
            Err(CommitError::StoreFailure)
        ));
        assert!(matches!(
            map_conditional_error(409, ""),
            Err(CommitError::StoreFailure)
        ));
        assert!(matches!(
            map_conditional_error(404, "<Error><Code>NoSuchBucket</Code></Error>"),
            Err(CommitError::StoreFailure)
        ));
        assert!(matches!(
            map_conditional_error(429, ""),
            Err(CommitError::StoreFailure)
        ));
        assert!(matches!(
            map_conditional_error(503, "<Error><Code>SlowDown</Code></Error>"),
            Err(CommitError::StoreFailure)
        ));
    }

    #[test]
    fn only_an_access_denied_answer_is_a_denied_read() {
        let denied = "<Error><Code>AccessDenied</Code></Error>";
        assert!(access_denied(403, denied));
        assert!(!access_denied(503, denied));
        for other in [
            "InvalidAccessKeyId",
            "ExpiredToken",
            "SignatureDoesNotMatch",
        ] {
            let body = format!("<Error><Code>{other}</Code></Error>");
            assert!(!access_denied(403, &body), "{other}");
        }
        assert!(!access_denied(403, ""));
    }

    #[test]
    fn result_etag_is_read_unescaped() {
        let body = "<CopyObjectResult><ETag>&quot;abc-2&quot;</ETag></CopyObjectResult>";
        let (generation, quoted) = identity_of_result("test", "key", body).unwrap();
        assert_ne!(generation, 0);
        assert_eq!(quoted, "\"abc-2\"");
        assert!(identity_of_result("test", "key", "<CopyObjectResult/>").is_err());
    }
}
