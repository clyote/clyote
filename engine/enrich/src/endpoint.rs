//! The origins that may receive Vertex requests.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

const HTTP: &str = "http://";
const HTTPS: &str = "https://";
const LOCALHOST: &str = "localhost";
const VERTEX_HOST: &str = "aiplatform.googleapis.com";
/// Where an Ollama server listens unless it is told otherwise.
pub(crate) const OLLAMA_ENDPOINT: &str = "http://127.0.0.1:11434/v1";

/// True for a Vertex HTTPS origin, a custom HTTPS origin with explicit opt-in, or an HTTP
/// loopback origin with an explicit port. Only an origin (with an optional trailing slash)
/// is accepted.
pub fn is_acceptable(text: &str, allow_custom_endpoint: bool) -> bool {
    if text
        .chars()
        .any(|c| c.is_control() || c.is_whitespace() || c == '\\')
    {
        return false;
    }
    if let Some(rest) = text.strip_prefix(HTTPS) {
        return split_authority(rest).is_some_and(|(host, port)| {
            port.is_none_or(valid_port)
                && host.split('.').all(is_dns_label)
                && (allow_custom_endpoint || (port.is_none_or(|p| p == "443") && is_vertex(host)))
        });
    }
    let Some(rest) = text.strip_prefix(HTTP) else {
        return false;
    };
    let Some((host, Some(port))) = split_authority(rest) else {
        return false;
    };
    valid_port(port) && is_loopback_host(host)
}

/// True for the base URL of a chat-completions endpoint: any HTTPS origin, or an HTTP origin on a
/// loopback host with a port, each with an optional path. No user, query or fragment.
pub fn is_chat_base(text: &str) -> bool {
    if text
        .chars()
        .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '\\' | '?' | '#' | '@'))
    {
        return false;
    }
    let (rest, secure) = match (text.strip_prefix(HTTPS), text.strip_prefix(HTTP)) {
        (Some(rest), _) => (rest, true),
        (_, Some(rest)) => (rest, false),
        _ => return false,
    };
    let authority = rest.split('/').next().unwrap_or_default();
    split_authority(authority).is_some_and(|(host, port)| {
        if secure {
            port.is_none_or(valid_port)
                && (host.starts_with('[') || host.split('.').all(is_dns_label))
        } else {
            port.is_some_and(valid_port) && is_loopback_host(host)
        }
    })
}

/// The base of an Ollama endpoint: an address written without a path, as `OLLAMA_HOST` takes it,
/// gets the `/v1` of its chat-completions request.
pub(crate) fn ollama_base(text: &str) -> String {
    let bare = text.trim_end_matches('/');
    match bare.split_once("://") {
        Some((_, rest)) if !rest.contains('/') => format!("{bare}/v1"),
        _ => text.to_owned(),
    }
}

/// Whether the rows of an `ollama` block stay on this machine: a loopback address, and a model that
/// is not one the server passes to Ollama's cloud (a name ending in `:cloud` or `-cloud`).
pub fn is_local_ollama(endpoint: &str, model: &str) -> bool {
    let rest = endpoint
        .split_once("://")
        .map_or(endpoint, |(_, rest)| rest);
    let authority = rest.split('/').next().unwrap_or_default();
    split_authority(authority).is_some_and(|(host, _)| is_loopback_host(host))
        && !model.ends_with(":cloud")
        && !model.ends_with("-cloud")
}

/// True for the base URL of a chat-completions endpoint over plain HTTP on a private network: an
/// HTTP origin with a port, each with an optional path, whose host is a name or a private address.
/// The addresses of a name are judged when the client connects. A block takes such a URL only with
/// `allow_private_http: true`.
pub fn is_private_http_base(text: &str) -> bool {
    if text
        .chars()
        .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '\\' | '?' | '#' | '@'))
    {
        return false;
    }
    let Some(rest) = text.strip_prefix(HTTP) else {
        return false;
    };
    let authority = rest.split('/').next().unwrap_or_default();
    let Some((host, Some(port))) = split_authority(authority) else {
        return false;
    };
    let bare = host
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(host);
    valid_port(port)
        && match bare.parse::<IpAddr>() {
            Ok(IpAddr::V4(ip)) => ip.is_private() || ip.is_loopback(),
            Ok(IpAddr::V6(ip)) => ip.is_loopback() || ip.segments()[0] & 0xfe00 == 0xfc00,
            Err(_) => !host.starts_with('[') && host.split('.').all(is_dns_label),
        }
}

/// One spelling of a base URL [`is_chat_base`] accepts: the host in lower case, no default port and
/// no trailing slash. The path keeps its case.
pub(crate) fn normalized_base(text: &str) -> String {
    let Some((scheme, rest)) = text.split_once("://") else {
        return text.to_owned();
    };
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let authority = authority.to_ascii_lowercase();
    let default_port = if scheme == "https" { ":443" } else { ":80" };
    let authority = authority.strip_suffix(default_port).unwrap_or(&authority);
    format!("{scheme}://{authority}{}", path.trim_end_matches('/'))
}

fn is_vertex(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    host == VERTEX_HOST
        || host
            .strip_suffix("-aiplatform.googleapis.com")
            .is_some_and(is_dns_label)
}

/// The authority of `rest` and its port, when `rest` is `authority` or `authority/`.
fn split_authority(rest: &str) -> Option<(&str, Option<&str>)> {
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    if authority.is_empty() || authority.contains(['/', '?', '#', '@']) {
        return None;
    }
    if authority.starts_with('[') {
        let end = authority.find(']')?;
        let host = &authority[..=end];
        return match &authority[end + 1..] {
            "" => Some((host, None)),
            tail => Some((host, Some(tail.strip_prefix(':')?))),
        };
    }
    match authority.split_once(':') {
        Some((host, port)) => Some((host, Some(port))),
        None => Some((authority, None)),
    }
}

fn valid_port(port: &str) -> bool {
    port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<u16>().is_ok_and(|p| p != 0)
}

fn is_dns_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 63
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn is_loopback_host(host: &str) -> bool {
    if host == LOCALHOST {
        return true;
    }
    if let Some(inner) = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
        return inner.parse::<Ipv6Addr>().is_ok_and(|a| a.is_loopback());
    }
    host.parse::<Ipv4Addr>().is_ok_and(|a| a.is_loopback())
}
