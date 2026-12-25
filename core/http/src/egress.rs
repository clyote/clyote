//! The egress policy: which destinations a client may reach. A private, link-local, metadata,
//! loopback or local-name destination is refused unless the operator names its host. A metadata
//! destination is refused even then. A client whose service may itself be on a private network
//! takes [`EgressPolicy::metadata_refused`] instead.
use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
};

/// Why a destination was refused. The variant names the class of address, never the address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefusalReason {
    Unspecified,
    Loopback,
    Private,
    SharedAddress,
    LinkLocal,
    Metadata,
    Multicast,
    Reserved,
    LocalName,
    NotPrivate,
}

impl RefusalReason {
    fn describe(self) -> &'static str {
        match self {
            Self::Unspecified => "unspecified address",
            Self::Loopback => "loopback address",
            Self::Private => "private address",
            Self::SharedAddress => "shared address space",
            Self::LinkLocal => "link-local address",
            Self::Metadata => "cloud metadata address",
            Self::Multicast => "multicast address",
            Self::Reserved => "reserved address",
            Self::LocalName => "local host name",
            Self::NotPrivate => "address that is not private",
        }
    }
}

/// A destination the policy refused. Its text carries the class only, never the host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EgressRefused(pub RefusalReason);

impl std::fmt::Display for EgressRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "egress refused: {}", self.0.describe())
    }
}

impl std::error::Error for EgressRefused {}

/// The class of an address, or `None` for a public address. An IPv4-mapped, IPv4-compatible or
/// NAT64 (`64:ff9b::/96`) IPv6 address is classified by the IPv4 address it embeds, and so is a
/// 6to4 (`2002::/16`) or Teredo (`2001::/32`) address. Site-local `fec0::/10` is private.
pub fn classify_address(addr: IpAddr) -> Option<RefusalReason> {
    match addr {
        IpAddr::V4(v4) => classify_v4(v4),
        IpAddr::V6(v6) => classify_v6(v6),
    }
}

fn classify_v4(ip: Ipv4Addr) -> Option<RefusalReason> {
    let [a, b, c, _] = ip.octets();
    let reason = if a == 0 {
        RefusalReason::Unspecified
    } else if a == 127 {
        RefusalReason::Loopback
    } else if a == 10 || (a == 172 && (16..=31).contains(&b)) || (a == 192 && b == 168) {
        RefusalReason::Private
    } else if a == 100 && (64..=127).contains(&b) {
        RefusalReason::SharedAddress
    } else if a == 169 && b == 254 {
        if clyote_core::is_metadata_ip(IpAddr::V4(ip)) {
            RefusalReason::Metadata
        } else {
            RefusalReason::LinkLocal
        }
    } else if (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 240
    {
        // `a >= 240` is 240.0.0.0/4 and includes 255.255.255.255.
        RefusalReason::Reserved
    } else if (224..=239).contains(&a) {
        RefusalReason::Multicast
    } else {
        return None;
    };
    Some(reason)
}

fn classify_v6(ip: Ipv6Addr) -> Option<RefusalReason> {
    if ip == Ipv6Addr::UNSPECIFIED {
        return Some(RefusalReason::Unspecified);
    }
    if ip == Ipv6Addr::LOCALHOST {
        return Some(RefusalReason::Loopback);
    }
    if let Some(v4) = ip.to_ipv4_mapped() {
        return classify_v4(v4);
    }
    let [a, b, c, d, e, f, g, h] = ip.segments();
    let embedded = Ipv4Addr::new((g >> 8) as u8, g as u8, (h >> 8) as u8, h as u8);
    // IPv4-compatible `::a.b.c.d` (deprecated) and NAT64 `64:ff9b::a.b.c.d`.
    if [a, b, c, d, e, f] == [0; 6] {
        return classify_v4(embedded);
    }
    if [a, b, c, d, e, f] == [0x64, 0xff9b, 0, 0, 0, 0] {
        return classify_v4(embedded);
    }
    // Local-use NAT64 `64:ff9b:1::/48` (RFC 8215): an operator's own translation prefix. Its
    // embedded address is not at a fixed place, so the whole range is refused.
    if a == 0x64 && b == 0xff9b && c == 1 {
        return Some(RefusalReason::Reserved);
    }
    // 6to4 `2002:AABB:CCDD::/48` embeds the IPv4 address `AA.BB.CC.DD` of its gateway.
    if a == 0x2002 {
        let gateway = Ipv4Addr::new((b >> 8) as u8, b as u8, (c >> 8) as u8, c as u8);
        return classify_v4(gateway);
    }
    // Teredo `2001:0::/32` embeds the IPv4 address of its server (bits 32 to 63) and, with every
    // bit inverted, the client's (bits 96 to 127). Either one refused refuses the address.
    if a == 0x2001 && b == 0 {
        let server = Ipv4Addr::new((c >> 8) as u8, c as u8, (d >> 8) as u8, d as u8);
        let client = Ipv4Addr::new((!g >> 8) as u8, !g as u8, (!h >> 8) as u8, !h as u8);
        return classify_v4(server).or_else(|| classify_v4(client));
    }
    if clyote_core::is_metadata_ip(IpAddr::V6(ip)) {
        return Some(RefusalReason::Metadata);
    }
    if a & 0xfe00 == 0xfc00 {
        return Some(RefusalReason::Private);
    }
    if a & 0xffc0 == 0xfe80 {
        return Some(RefusalReason::LinkLocal);
    }
    // Site-local `fec0::/10` is deprecated and was private scope.
    if a & 0xffc0 == 0xfec0 {
        return Some(RefusalReason::Private);
    }
    if a & 0xff00 == 0xff00 {
        return Some(RefusalReason::Multicast);
    }
    if (a == 0x2001 && b == 0x0db8) || (a == 0x0100 && b == 0 && c == 0 && d == 0) {
        return Some(RefusalReason::Reserved);
    }
    None
}

/// Which destinations a client may reach. `strict` refuses every non-public destination except
/// the allowed hosts; `metadata_refused` refuses the addresses no service is reached at;
/// `permissive` checks nothing and is for fixtures and debug builds.
#[derive(Clone, Debug)]
pub struct EgressPolicy {
    mode: Mode,
}

#[derive(Clone, Debug)]
enum Mode {
    Strict { allow: Arc<BTreeSet<String>> },
    PrivateOnly,
    MetadataRefused,
    Permissive,
}

impl EgressPolicy {
    /// Refuses every non-public destination, except the hosts in `allow_hosts`. An allowed host
    /// is matched exactly and skips the private, loopback and local-name checks, on its name and
    /// on the addresses it resolves to. A cloud metadata name or address is refused even then.
    pub fn strict(allow_hosts: impl IntoIterator<Item = String>) -> Self {
        let allow = allow_hosts
            .into_iter()
            .map(|host| normalize_host(&host))
            .filter(|host| !host.is_empty())
            .collect();
        Self {
            mode: Mode::Strict {
                allow: Arc::new(allow),
            },
        }
    }

    /// The reverse of `strict`, for a client that speaks plain HTTP: only private-network and
    /// loopback addresses pass, so that nothing leaves the network unencrypted. Every address a
    /// name resolves to must be one, and a cloud metadata name or address is refused.
    pub fn private_only() -> Self {
        Self {
            mode: Mode::PrivateOnly,
        }
    }

    /// Refuses a cloud metadata name or address and a link-local address, and nothing else: for
    /// a client that sends a credential to a service whose address a person writes, which may be
    /// a private endpoint, a host reached over a VPN or a server on the same machine. A private,
    /// shared-space or loopback address and a local name pass.
    pub fn metadata_refused() -> Self {
        Self {
            mode: Mode::MetadataRefused,
        }
    }

    /// This policy for a request to an address the operator chose, which the caller has checked:
    /// a strict policy then refuses only what [`EgressPolicy::metadata_refused`] does.
    pub(crate) fn for_operator_address(&self) -> Self {
        match self.mode {
            Mode::Strict { .. } => Self::metadata_refused(),
            _ => self.clone(),
        }
    }

    /// Checks nothing.
    pub fn permissive() -> Self {
        Self {
            mode: Mode::Permissive,
        }
    }

    /// Checks the URL's host. An IP literal is classified now; a name is checked by its text now
    /// and by its addresses when it resolves.
    pub fn check_url(&self, url: &url::Url) -> Result<(), EgressRefused> {
        match url.host() {
            Some(url::Host::Domain(name)) => self.check_host(name),
            Some(url::Host::Ipv4(ip)) => self.check_host(&ip.to_string()),
            Some(url::Host::Ipv6(ip)) => self.check_host(&ip.to_string()),
            None => Ok(()),
        }
    }

    /// Checks one bare host: a name, an IPv4 or IPv6 literal (brackets optional).
    pub fn check_host(&self, host: &str) -> Result<(), EgressRefused> {
        if matches!(self.mode, Mode::Permissive) {
            return Ok(());
        }
        let key = normalize_host(host);
        if clyote_core::is_metadata_host(&key) {
            return Err(EgressRefused(RefusalReason::Metadata));
        }
        let allow = match &self.mode {
            Mode::Strict { allow } => allow,
            // A name is judged by the addresses it resolves to.
            Mode::MetadataRefused => {
                return key.parse::<IpAddr>().map_or(Ok(()), refuse_link_local);
            }
            _ => {
                return match key.parse::<IpAddr>() {
                    Ok(ip) if !is_private_destination(ip) => {
                        Err(EgressRefused(RefusalReason::NotPrivate))
                    }
                    _ => Ok(()),
                };
            }
        };
        if allow.contains(&key) {
            return Ok(());
        }
        let reason = match key.parse::<IpAddr>() {
            Ok(ip) => classify_address(ip),
            Err(_) => name_reason(&key),
        };
        reason.map_or(Ok(()), |reason| Err(EgressRefused(reason)))
    }

    /// Checks the addresses a name resolved to. One metadata address refuses the whole answer,
    /// for an allowed host too. Otherwise an allowed host passes unchanged, and any other name
    /// needs every address public: one private address refuses the whole answer.
    pub fn filter_resolved(
        &self,
        host: &str,
        addrs: Vec<SocketAddr>,
    ) -> Result<Vec<SocketAddr>, EgressRefused> {
        if matches!(self.mode, Mode::Permissive) {
            return Ok(addrs);
        }
        if addrs
            .iter()
            .any(|addr| clyote_core::is_metadata_ip(addr.ip()))
        {
            return Err(EgressRefused(RefusalReason::Metadata));
        }
        let allow = match &self.mode {
            Mode::Strict { allow } => allow,
            Mode::MetadataRefused => {
                for addr in &addrs {
                    refuse_link_local(addr.ip())?;
                }
                return Ok(addrs);
            }
            _ => {
                if addrs.iter().any(|addr| !is_private_destination(addr.ip())) {
                    return Err(EgressRefused(RefusalReason::NotPrivate));
                }
                return Ok(addrs);
            }
        };
        if allow.contains(&normalize_host(host)) {
            return Ok(addrs);
        }
        for addr in &addrs {
            if let Some(reason) = classify_address(addr.ip()) {
                return Err(EgressRefused(reason));
            }
        }
        Ok(addrs)
    }

    /// Whether this policy refuses anything, so a client must resolve names through it.
    pub(crate) fn enforces(&self) -> bool {
        !matches!(self.mode, Mode::Permissive)
    }

    /// System resolution, then `filter_resolved`. The blocking lookup runs on the blocking pool.
    pub(crate) fn resolver(&self) -> Arc<dyn reqwest::dns::Resolve> {
        Arc::new(EgressResolver {
            policy: self.clone(),
        })
    }
}

/// The refusal of a link-local or metadata address, also one that another form embeds.
fn refuse_link_local(addr: IpAddr) -> Result<(), EgressRefused> {
    match classify_address(addr) {
        Some(reason @ (RefusalReason::LinkLocal | RefusalReason::Metadata)) => {
            Err(EgressRefused(reason))
        }
        _ => Ok(()),
    }
}

/// A private-network or loopback address written as itself. An address that only embeds a private
/// one (6to4, Teredo, NAT64) is not: it is reached over the public network.
fn is_private_destination(addr: IpAddr) -> bool {
    match addr.to_canonical() {
        IpAddr::V4(ip) => ip.is_private() || ip.is_loopback(),
        IpAddr::V6(ip) => ip.is_loopback() || ip.segments()[0] & 0xfe00 == 0xfc00,
    }
}

/// Resolves a name through the operating system and keeps only the answers the policy allows.
struct EgressResolver {
    policy: EgressPolicy,
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl reqwest::dns::Resolve for EgressResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let policy = self.policy.clone();
        let host = name.as_str().to_owned();
        Box::pin(async move { resolve_allowed(&policy, host).await })
    }
}

/// The system lookup of `host`, then the policy's answer. A refusal is an `EgressRefused` inside
/// the error, so the caller can tell it from a failed lookup.
async fn resolve_allowed(
    policy: &EgressPolicy,
    host: String,
) -> Result<reqwest::dns::Addrs, BoxError> {
    use std::net::ToSocketAddrs;
    let lookup = host.clone();
    let found = tokio::task::spawn_blocking(move || {
        (lookup.as_str(), 0_u16)
            .to_socket_addrs()
            .map(Iterator::collect::<Vec<SocketAddr>>)
    })
    .await
    .map_err(|error| -> BoxError { Box::new(error) })?
    .map_err(|error| -> BoxError { Box::new(error) })?;
    let allowed = policy
        .filter_resolved(&host, found)
        .map_err(|error| -> BoxError { Box::new(error) })?;
    let addrs: reqwest::dns::Addrs = Box::new(allowed.into_iter());
    Ok(addrs)
}

/// The name as the policy compares it: lower-case, no trailing dot, an IP literal in canonical
/// form without brackets.
fn normalize_host(host: &str) -> String {
    let trimmed = host.strip_suffix('.').unwrap_or(host);
    let bare = trimmed
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(trimmed);
    match bare.parse::<IpAddr>() {
        Ok(ip) => ip.to_string(),
        Err(_) => bare.to_ascii_lowercase(),
    }
}

/// The refusal for a name that is not an address: a metadata name, a local name, or a
/// single-label name (a LAN name, never a public one).
fn name_reason(name: &str) -> Option<RefusalReason> {
    if clyote_core::METADATA_NAMES.contains(&name) {
        Some(RefusalReason::Metadata)
    } else if name == "localhost" || name.ends_with(".localhost") || !name.contains('.') {
        Some(RefusalReason::LocalName)
    } else {
        None
    }
}

#[cfg(test)]
#[path = "../tests/unit/egress/tests.rs"]
mod tests;
