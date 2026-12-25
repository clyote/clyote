//! Authentication and default bind address policy for `clyote serve`.
use std::fmt;
use std::net::{TcpListener, ToSocketAddrs};

use clyote_core::serve_auth::{
    RotatableBearerAuth, ServeCredentials, validate_serve_bind_security,
};
use hyper::header::{self, HeaderMap};

const CLOUD_RUN_SERVICE_ENV: &str = "K_SERVICE";

/// Default bind address: `0.0.0.0` in Cloud Run (`K_SERVICE` set), `127.0.0.1` elsewhere.
pub(super) fn default_bind_address() -> &'static str {
    default_bind_for_k_service(
        std::env::var_os(CLOUD_RUN_SERVICE_ENV).is_some_and(|v| !v.is_empty()),
    )
}

pub(super) fn default_bind_for_k_service(in_cloud_run: bool) -> &'static str {
    if in_cloud_run { "0.0.0.0" } else { "127.0.0.1" }
}

pub(super) fn resolved_bind_address(configured: Option<&str>) -> String {
    configured.map_or_else(|| default_bind_address().to_owned(), str::to_owned)
}

pub(super) fn listener_and_auth(
    configured_bind: Option<&str>,
    port: u16,
) -> Result<(TcpListener, Option<ServeAuth>), String> {
    let auth = ServeAuth::from_env()?;
    let bind = resolved_bind_address(configured_bind);
    let listener = bind_listener(&bind, port, auth.as_ref())?;
    Ok((listener, auth))
}

pub(super) fn bind_listener(
    bind: &str,
    port: u16,
    auth: Option<&ServeAuth>,
) -> Result<TcpListener, String> {
    let bind_error = "clyote serve could not bind its configured address";
    let addresses: Vec<_> = (bind, port)
        .to_socket_addrs()
        .map_err(|_| bind_error.to_owned())?
        .collect();
    // Validate every address before binding so fallback cannot open an unprotected listener.
    for address in &addresses {
        validate_serve_bind_security(address.ip(), auth.is_some())?;
    }
    TcpListener::bind(addresses.as_slice()).map_err(|_| bind_error.to_owned())
}

/// Authentication by the configured primary and previous tokens, each given as the token or as its
/// SHA-256 digest; the service keeps digests only. A request carries a token in
/// `Authorization: Bearer <token>` or raw in the token header (`X-Clyote-Token` by default). Behind
/// Cloud Run IAM the `Authorization` header holds a Google identity token, so callers there use
/// the token header.
#[derive(Clone)]
pub(super) struct ServeAuth {
    bearer: RotatableBearerAuth,
    token_header: header::HeaderName,
}

impl fmt::Debug for ServeAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServeAuth")
            .field("configured", &true)
            .finish()
    }
}

impl ServeAuth {
    /// The authentication the serve variables configure, or `None` when they set no token.
    fn from_env() -> Result<Option<Self>, String> {
        let Some(credentials) = ServeCredentials::from_env()? else {
            return Ok(None);
        };
        Self::from_digests(credentials.digests)?
            .with_token_header(&credentials.header)
            .map(Some)
    }

    /// Read the raw token from the header `name` instead of the default.
    pub(super) fn with_token_header(self, name: &str) -> Result<Self, String> {
        let token_header = header::HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
            "the serve token header name is not a valid HTTP header name".to_owned()
        })?;
        Ok(Self {
            token_header,
            ..self
        })
    }

    /// Authentication by the lowercase hex SHA-256 digests of the active tokens.
    pub(super) fn from_digests<I, S>(digests: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Ok(Self {
            bearer: RotatableBearerAuth::from_digests(digests)?,
            token_header: header::HeaderName::from_static(
                clyote_core::product::header::SERVE_TOKEN_LOWER,
            ),
        })
    }

    #[cfg(test)]
    pub(super) fn from_tokens<I, S>(tokens: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let bearer = RotatableBearerAuth::new(tokens)?;
        Ok(Self {
            bearer,
            token_header: header::HeaderName::from_static(
                clyote_core::product::header::SERVE_TOKEN_LOWER,
            ),
        })
    }

    pub(super) fn authorizes(&self, headers: &HeaderMap) -> bool {
        let text = |name: &header::HeaderName| headers.get(name).and_then(|v| v.to_str().ok());
        self.bearer
            .verify_request(text(&header::AUTHORIZATION), text(&self.token_header))
    }
}
