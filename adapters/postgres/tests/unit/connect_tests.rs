//! Sign-in and refusal against a PostgreSQL that takes only `hostssl` with SCRAM, through
//! `connect_client` as the product calls it. `dev/scripts/test-postgres-tls.sh` starts the server,
//! names its port, and sets `SSL_CERT_FILE` to its certificate authority, or leaves it unset for
//! the test that needs the authority to be unknown.
use super::*;
use postgres::config::ChannelBinding;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

fn options(host: &str) -> Config {
    let port = std::env::var("CLYOTE_TEST_PG_TLS_PORT")
        .expect("the port of the server of dev/scripts/test-postgres-tls.sh")
        .parse()
        .unwrap();
    let mut options = Config::new();
    options
        .host(host)
        .port(port)
        .user("clyote_test")
        .password("clyote-test")
        .dbname("clyote_test")
        .connect_timeout(Duration::from_secs(10));
    options
}

/// Why the handshake failed, which `connect_client` does not keep.
fn handshake_refusal(mut options: Config) -> String {
    let connector = tls_connector(None).unwrap();
    let Err(error) = options.ssl_mode(SslMode::Require).connect(connector) else {
        panic!("the server was accepted");
    };
    format!("{error:?}")
}

#[test]
#[ignore = "run with dev/scripts/test-postgres-tls.sh"]
fn a_scram_login_over_tls_binds_the_channel() {
    let mut options = options("127.0.0.1");
    // The sign-in fails without channel binding, and the server checks the value of it.
    options.channel_binding(ChannelBinding::Require);
    let mut client = connect_client(&mut options, SslMode::Require, None).unwrap();
    let encrypted: bool = client
        .query_one(
            "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(encrypted);
}

#[test]
#[ignore = "run with dev/scripts/test-postgres-tls.sh"]
fn a_result_of_several_mebibytes_comes_back_whole_over_tls() {
    // 8 MiB in which no stretch repeats, sent to the server and read back.
    let sent: String = (0..524_288).map(|i| format!("{i:016}")).collect();
    let mut client = connect_client(&mut options("127.0.0.1"), SslMode::Require, None).unwrap();
    let row = client.query_one("SELECT $1::text", &[&sent]).unwrap();
    let received: &str = row.get(0);
    assert_eq!(received.len(), sent.len());
    assert!(received == sent, "the text changed on the way");
}

#[test]
#[ignore = "run with dev/scripts/test-postgres-tls.sh"]
fn a_server_of_an_unknown_authority_is_refused() {
    assert!(std::env::var_os("SSL_CERT_FILE").is_none());
    let result = connect_client(&mut options("127.0.0.1"), SslMode::Require, None);
    assert!(matches!(result, Err(ExecutionError::Http)));
    let why = handshake_refusal(options("127.0.0.1"));
    assert!(why.contains("UnknownIssuer"), "{why}");
}

#[test]
#[ignore = "run with dev/scripts/test-postgres-tls.sh"]
fn a_server_certificate_for_another_name_is_refused() {
    // The address of the server, under a name its certificate does not carry.
    let elsewhere = || {
        let mut options = options("orders.example");
        options.hostaddr(IpAddr::V4(Ipv4Addr::LOCALHOST));
        options
    };
    let result = connect_client(&mut elsewhere(), SslMode::Require, None);
    assert!(matches!(result, Err(ExecutionError::Http)));
    let why = handshake_refusal(elsewhere());
    assert!(why.contains("NotValidForName"), "{why}");
}
