//! An adapter's request to its service: this machine and the hosts the operator named are reached
//! on a private network, and no other address is.
use super::*;
use clyote_core::execution::HttpTransportOptions;
use std::io::{Read, Write};

/// A release build's client: strict, with no host allowed and no plain HTTP.
fn strict(named: &str) -> ClientSettings {
    ClientSettings::new(EgressPolicy::strict(Vec::<String>::new())).named_hosts(named.to_owned())
}

fn get(
    client: &mut HttpsClient,
    url: &str,
    transport: HttpTransportOptions,
) -> Option<ExecutionError> {
    let request = HttpRequest {
        url: url.to_owned(),
        method: HttpMethod::Get,
        headers: Default::default(),
        body: None,
        json_rpc_id: None,
        transport,
    };
    client.send(&request, 1024, Duration::from_secs(5)).err()
}

fn refused(host: &str) -> Option<ExecutionError> {
    Some(ExecutionError::EgressRefused(host.to_owned()))
}

#[test]
fn a_service_on_this_machine_is_reached_over_plain_http_and_nothing_else_is() {
    let _guard = serial();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = Vec::new();
        let mut byte = [0];
        while !request.ends_with(b"\r\n\r\n") {
            socket.read_exact(&mut byte).unwrap();
            request.push(byte[0]);
        }
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .unwrap();
    });
    let mut client = HttpsClient::with_settings(strict("")).unwrap();
    // A manifest's request to the same place is not the adapter's.
    assert_eq!(
        get(&mut client, &url, HttpTransportOptions::default()),
        Some(ExecutionError::InsecureHttpRefused)
    );
    assert_eq!(
        get(&mut client, &url, HttpTransportOptions::service()),
        None
    );
    server.join().unwrap();
}

#[test]
fn an_address_only_the_document_names_and_the_metadata_addresses_stay_refused() {
    let _guard = serial();
    let named = "169.254.1.1, 169.254.169.254, metadata.google.internal";
    let mut client = HttpsClient::with_settings(strict(named)).unwrap();
    let service = HttpTransportOptions::service;
    assert_eq!(
        get(&mut client, "https://10.0.0.5/v1", service()),
        refused("10.0.0.5")
    );
    assert_eq!(
        get(&mut client, "http://10.0.0.5/v1", service()),
        Some(ExecutionError::InsecureHttpRefused)
    );
    for host in ["169.254.1.1", "169.254.169.254", "metadata.google.internal"] {
        assert_eq!(
            get(&mut client, &format!("https://{host}/v1"), service()),
            refused(host),
            "{host}"
        );
    }
}

#[test]
fn a_private_host_the_operator_named_is_reached_by_an_adapter_and_by_no_other_request() {
    let _guard = serial();
    // A name of one label is refused by its text: the fixed address below skips the resolver.
    // A port nothing listens on: a request that passes the rules ends as an unanswered one.
    let closed = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let url = format!("https://gateway:{}/v1", closed.port());
    let settings = strict(&format!("gateway:{}", closed.port()));
    let mut client = HttpsClient {
        policies: Arc::new(
            client_policy::ClientPolicies::with_settings(
                settings,
                Some(("gateway".into(), closed)),
            )
            .unwrap(),
        ),
    };
    assert_eq!(
        get(&mut client, &url, HttpTransportOptions::default()),
        refused("gateway")
    );
    assert_eq!(
        get(&mut client, &url, HttpTransportOptions::service()),
        Some(ExecutionError::Http)
    );
}
