use super::*;

fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn resolve(policy: &EgressPolicy, name: &str) -> Result<Vec<SocketAddr>, EgressRefused> {
    let name: reqwest::dns::Name = name.parse().unwrap();
    let outcome = block_on(policy.resolver().resolve(name));
    match outcome {
        Ok(addrs) => Ok(addrs.collect()),
        Err(error) => Err(*error
            .downcast::<EgressRefused>()
            .expect("an egress refusal")),
    }
}

#[test]
fn resolver_refuses_a_name_whose_system_answer_is_loopback() {
    // `localhost` resolves to loopback on every supported system: no network is needed.
    let strict = EgressPolicy::strict(Vec::<String>::new());
    assert_eq!(
        resolve(&strict, "localhost"),
        Err(EgressRefused(RefusalReason::Loopback))
    );
}

#[test]
fn resolver_passes_the_system_answer_for_an_allowed_name() {
    let allowed = EgressPolicy::strict(["localhost".to_owned()]);
    let addrs = resolve(&allowed, "localhost").unwrap();
    assert!(!addrs.is_empty());
}

#[test]
fn private_only_passes_private_and_loopback_addresses_and_nothing_else() {
    let policy = EgressPolicy::private_only();
    let at = |ip: &str| SocketAddr::new(ip.parse().unwrap(), 11434);
    for ip in [
        "10.1.2.3",
        "172.18.0.2",
        "192.168.1.5",
        "127.0.0.1",
        "::1",
        "fd12::1",
        "::ffff:10.0.0.1",
    ] {
        assert!(
            policy.filter_resolved("ollama", vec![at(ip)]).is_ok(),
            "{ip}"
        );
    }
    for ip in [
        "8.8.8.8",
        "100.64.0.1",
        "169.254.1.1",
        "169.254.169.254",
        "fd00:ec2::254",
        "2001:4860:4860::8888",
        "2002:a00:1::1",
    ] {
        assert!(
            policy.filter_resolved("ollama", vec![at(ip)]).is_err(),
            "{ip}"
        );
    }
    // One public address refuses the whole answer of a name.
    let mixed = vec![at("10.0.0.1"), at("8.8.8.8")];
    assert!(policy.filter_resolved("ollama", mixed).is_err());
    // An address written as one number is still the address: no lookup would see it.
    let written = "http://134744072:11434".parse().unwrap();
    assert!(policy.check_url(&written).is_err());
    assert!(!resolve(&policy, "localhost").unwrap().is_empty());
}
