//! The `api_root` setting of a destination that talks to a web service: where the service is, and
//! which hosts the login of this machine may be sent to.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use url::{Host, Url};

use crate::execution::ExecutionError;
use crate::product::env;

/// The longest `api_root` a destination document may carry.
const MAX_API_ROOT_BYTES: usize = 512;

/// Whether `raw` is an acceptable service root: `https://` to a host, or plain `http://` to the
/// loopback host `127.0.0.1`, `localhost` or `[::1]` only (for a local stand-in service). The host
/// is read from the parsed URL and compared whole, so a name that merely starts with a loopback
/// name (`localhost.example`) is refused. A root with credentials, a query, a fragment,
/// whitespace, control characters or a backslash is refused.
#[must_use]
pub fn valid_api_root(raw: &str) -> bool {
    if raw.len() > MAX_API_ROOT_BYTES
        || raw
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || c == '\\')
    {
        return false;
    }
    let Ok(url) = Url::parse(raw) else {
        return false;
    };
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return false;
    }
    match url.scheme() {
        "https" => url.host().is_some(),
        "http" => is_loopback(url.host()),
        _ => false,
    }
}

/// Whether `host` is exactly one of the names of this machine.
fn is_loopback(host: Option<Host<&str>>) -> bool {
    match host {
        Some(Host::Domain("localhost")) => true,
        Some(Host::Ipv4(address)) => address.octets() == [127, 0, 0, 1],
        Some(Host::Ipv6(address)) => address == std::net::Ipv6Addr::LOCALHOST,
        _ => false,
    }
}

/// A provider whose login a machine can have of itself, with no token in any document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Identity {
    Google,
    Azure,
}

impl Identity {
    const fn name(self) -> &'static str {
        match self {
            Self::Google => "Google",
            Self::Azure => "Azure",
        }
    }

    /// The domains only the provider answers on: each one, and every name below it.
    const fn domains(self) -> &'static [&'static str] {
        match self {
            Self::Google => &["googleapis.com"],
            Self::Azure => &[
                "blob.core.windows.net",
                "blob.core.usgovcloudapi.net",
                "blob.core.chinacloudapi.cn",
                "blob.storage.azure.net",
            ],
        }
    }
}

/// Whether the login of this machine for `identity` may be sent to `url`: this machine itself, the
/// provider's own domain over https on port 443, or over https a host that `named` lists, as
/// `host` (port 443) or `host:port`, separated by commas.
#[must_use]
pub fn identity_may_go_to(identity: Identity, url: &str, named: &str) -> bool {
    let Ok(url) = Url::parse(url) else {
        return false;
    };
    if matches!(url.scheme(), "http" | "https") && is_loopback(url.host()) {
        return true;
    }
    if url.scheme() != "https" {
        return false;
    }
    let (Some(host), Some(port)) = (host_of(&url), url.port_or_known_default()) else {
        return false;
    };
    let of_provider = port == 443
        && matches!(url.host(), Some(Host::Domain(_)))
        && identity.domains().iter().any(|domain| {
            host.strip_suffix(*domain)
                .is_some_and(|below| below.is_empty() || below.ends_with('.'))
        });
    let with_port = format!("{host}:{port}");
    of_provider
        || named.split(',').map(str::trim).any(|entry| {
            port == 443 && entry.eq_ignore_ascii_case(host)
                || entry.eq_ignore_ascii_case(&with_port)
        })
}

/// [`identity_may_go_to`] for a server that is reached by host and port and not by an address, as
/// a database is: this machine itself, or a host that `named` lists, as `host` (the service's
/// `default_port`) or `host:port`, an IPv6 address before a port in brackets. The provider's
/// domains do not count: the server there is one that somebody runs.
#[must_use]
pub fn identity_may_go_to_server(host: &str, port: u16, default_port: u16, named: &str) -> bool {
    let host = host.strip_suffix('.').unwrap_or(host);
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let written = match host.parse::<IpAddr>() {
        Ok(address)
            if address == IpAddr::V4(Ipv4Addr::LOCALHOST)
                || address == IpAddr::V6(Ipv6Addr::LOCALHOST) =>
        {
            return true;
        }
        Ok(IpAddr::V6(_)) => format!("[{host}]"),
        // A name or an IPv4 address holds no colon: what does is not a host.
        _ if host.is_empty() || host.contains(':') => return false,
        _ => host.to_owned(),
    };
    let with_port = format!("{written}:{port}");
    named.split(',').map(str::trim).any(|entry| {
        entry.eq_ignore_ascii_case(&with_port)
            || port == default_port
                && (entry.eq_ignore_ascii_case(&written) || entry.eq_ignore_ascii_case(host))
    })
}

/// The host of `url` in lower case, without the dot that may end a full name.
fn host_of(url: &Url) -> Option<&str> {
    url.host_str()
        .map(|host| host.strip_suffix('.').unwrap_or(host))
}

/// Refuses to send the login of this machine to `url` when [`identity_may_go_to`] says no. The
/// named hosts are those of `CLYOTE_IDENTITY_HOSTS` and the one of `operator_url`, an address the
/// person who runs Clyote gave outside any document. `instead` says which setting takes a token of
/// its own. Call it where the token is about to be asked for, not while a document is only read:
/// the environment of a run is not the environment of the machine that checks the document.
///
/// # Errors
/// [`ExecutionError::IdentityHostRefused`].
pub fn check_identity_host(
    identity: Identity,
    url: &str,
    operator_url: Option<&str>,
    instead: &'static str,
) -> Result<(), ExecutionError> {
    let mut named = std::env::var(env::IDENTITY_HOSTS).unwrap_or_default();
    if let Some(operator) = operator_url.and_then(|raw| Url::parse(raw).ok())
        && let (Some(host), Some(port)) = (host_of(&operator), operator.port_or_known_default())
    {
        named = format!("{named},{host}:{port}");
    }
    if identity_may_go_to(identity, url, &named) {
        return Ok(());
    }
    let refused = Url::parse(url).ok();
    let host = refused.as_ref().and_then(|url| {
        let host = host_of(url)?;
        Some(match url.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_owned(),
        })
    });
    Err(refusal(identity, &host.unwrap_or_default(), instead))
}

/// [`check_identity_host`] for a server that is reached by host and port:
/// [`identity_may_go_to_server`] over the hosts of `CLYOTE_IDENTITY_HOSTS`.
///
/// # Errors
/// [`ExecutionError::IdentityHostRefused`].
pub fn check_identity_server(
    identity: Identity,
    host: &str,
    port: u16,
    default_port: u16,
    instead: &'static str,
) -> Result<(), ExecutionError> {
    let named = std::env::var(env::IDENTITY_HOSTS).unwrap_or_default();
    if identity_may_go_to_server(host, port, default_port, &named) {
        return Ok(());
    }
    let written = if port == default_port {
        host.to_owned()
    } else if host.parse::<Ipv6Addr>().is_ok() {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    Err(refusal(identity, &written, instead))
}

fn refusal(identity: Identity, host: &str, instead: &'static str) -> ExecutionError {
    let error = ExecutionError::IdentityHostRefused {
        host: host.chars().take(260).collect(),
        provider: identity.name(),
        instead,
    };
    // A run's outcome carries the code alone; the terminal line also says what to do.
    crate::sources::failure::note_refused_line(error.to_string());
    error
}

#[cfg(test)]
mod tests {
    use super::{Identity, identity_may_go_to, identity_may_go_to_server, valid_api_root};

    #[test]
    fn a_machine_login_goes_to_the_provider_this_machine_or_a_named_host() {
        for (identity, url, named) in [
            (
                Identity::Google,
                "https://bigquery.googleapis.com/bigquery/v2",
                "",
            ),
            (Identity::Google, "https://googleapis.com", ""),
            (Identity::Google, "https://PubSub.GoogleAPIs.com./v1", ""),
            (Identity::Google, "https://sheets.googleapis.com:443/v4", ""),
            (
                Identity::Google,
                "https://bigquery.p.googleapis.com/bigquery/v2",
                "",
            ),
            (
                Identity::Azure,
                "https://orders.blob.core.windows.net/raw",
                "",
            ),
            (
                Identity::Azure,
                "https://orders.blob.core.usgovcloudapi.net/raw",
                "",
            ),
            (
                Identity::Azure,
                "https://orders.blob.core.chinacloudapi.cn/raw",
                "",
            ),
            (
                Identity::Azure,
                "https://orders.z12.blob.storage.azure.net/raw",
                "",
            ),
            (Identity::Google, "http://127.0.0.1:8080/v1", ""),
            (Identity::Google, "http://localhost:8085", ""),
            (Identity::Azure, "https://[::1]:10000/orders", ""),
            (
                Identity::Google,
                "https://gateway.example/v1",
                "gateway.example",
            ),
            (
                Identity::Google,
                "https://gateway.example/v1",
                "other.example, Gateway.Example",
            ),
            (
                Identity::Azure,
                "https://gateway.example:8443/",
                "gateway.example:8443",
            ),
            (
                Identity::Azure,
                "https://gateway.example/",
                "gateway.example:443",
            ),
        ] {
            assert!(identity_may_go_to(identity, url, named), "{url} {named}");
        }
    }

    #[test]
    fn a_machine_login_goes_to_no_other_host() {
        for (identity, url, named) in [
            (Identity::Google, "https://gateway.example/v1", ""),
            (
                Identity::Google,
                "https://googleapis.com.other.example/v1",
                "",
            ),
            (Identity::Google, "https://xgoogleapis.com/v1", ""),
            (
                Identity::Google,
                "https://googleapis.com@other.example/v1",
                "",
            ),
            (Identity::Google, "https://service.run.app/v1", ""),
            (
                Identity::Google,
                "https://bigquery.googleapis.com:8443/v2",
                "",
            ),
            (Identity::Google, "http://bigquery.googleapis.com/v2", ""),
            (
                Identity::Google,
                "https://orders.blob.core.windows.net/raw",
                "",
            ),
            (Identity::Azure, "https://bigquery.googleapis.com/v2", ""),
            (
                Identity::Azure,
                "https://orders.dfs.core.windows.net/raw",
                "",
            ),
            (
                Identity::Azure,
                "https://orders.web.core.windows.net/raw",
                "",
            ),
            (Identity::Google, "http://127.0.0.2/v1", ""),
            (
                Identity::Google,
                "https://gateway.example:8443/",
                "gateway.example",
            ),
            (
                Identity::Google,
                "http://gateway.example/",
                "gateway.example",
            ),
            (
                Identity::Google,
                "https://api.gateway.example/",
                "gateway.example",
            ),
            (Identity::Google, "not an address", "not an address"),
        ] {
            assert!(!identity_may_go_to(identity, url, named), "{url} {named}");
        }
    }

    #[test]
    fn a_server_gets_a_machine_login_only_on_this_machine_or_when_named() {
        for (host, port, named) in [
            ("localhost", 5432, ""),
            ("LocalHost.", 6432, ""),
            ("127.0.0.1", 5432, ""),
            ("::1", 5432, ""),
            ("db.orders.example", 5432, "db.orders.example"),
            (
                "DB.Orders.Example.",
                5432,
                "other.example, db.orders.example",
            ),
            ("db.orders.example", 6432, "db.orders.example:6432"),
            ("db.orders.example", 5432, "db.orders.example:5432"),
            ("fd00::5", 5432, "fd00::5"),
            ("fd00::5", 5432, "[fd00::5]"),
            ("fd00::5", 6432, "[fd00::5]:6432"),
        ] {
            assert!(
                identity_may_go_to_server(host, port, 5432, named),
                "{host} {port} {named}"
            );
        }
        for (host, port, named) in [
            ("db.orders.example", 5432, ""),
            ("db.orders.example", 6432, "db.orders.example"),
            ("db.orders.example", 5432, "db.orders.example:443"),
            ("replica.db.orders.example", 5432, "db.orders.example"),
            ("sqladmin.googleapis.com", 5432, ""),
            ("127.0.0.2", 5432, ""),
            ("localhost.orders.example", 5432, ""),
            ("/var/run/postgresql", 5432, ""),
            // The entry is another address, not this one with a port.
            ("fd00::1", 5432, "fd00::1:5432"),
            ("db.orders.example:443", 5432, "db.orders.example:443"),
            ("", 5432, ""),
        ] {
            assert!(
                !identity_may_go_to_server(host, port, 5432, named),
                "{host} {port} {named}"
            );
        }
    }

    #[test]
    fn a_service_root_is_https_or_plain_http_to_exactly_a_loopback_host() {
        for accepted in [
            "https://pubsub.googleapis.com/v1",
            "https://sheets.example",
            "http://127.0.0.1:8080/v1",
            "http://localhost:9000",
            "http://localhost",
            "http://[::1]:9000/v4",
        ] {
            assert!(valid_api_root(accepted), "{accepted}");
        }
    }

    #[test]
    fn a_look_alike_of_a_loopback_host_is_refused() {
        for refused in [
            "http://127.0.0.1.attacker.example/",
            "http://localhost.attacker.example/",
            "http://localhost@attacker.example/",
            "http://127.0.0.1@attacker.example/",
            "http://127.0.0.2/",
            "http://0.0.0.0/",
            "http://attacker.example/",
            "http://[::2]/",
            "http://localhost:80@attacker.example",
            "ftp://localhost/",
            "https://",
            "https://user:secret@host.example/",
            "https://host.example/?token=1",
            "https://host.example/#frag",
            "https://host.example\\@attacker.example/",
            "https://host.example/ path",
        ] {
            assert!(!valid_api_root(refused), "{refused}");
        }
        assert!(!valid_api_root(&format!(
            "https://h.example/{}",
            "a".repeat(512)
        )));
    }
}
