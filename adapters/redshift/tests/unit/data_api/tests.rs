//! The production transport against listeners on this machine: what it reaches and what its
//! errors say.

use std::io::{ErrorKind, Read, Write};
use std::net::TcpListener;
use std::thread;

use super::*;

const SECRET: &str = "secret-session-token";

fn headers() -> BTreeMap<String, String> {
    BTreeMap::from([("x-amz-security-token".to_owned(), SECRET.to_owned())])
}

fn send(http: &mut ReqwestRedshiftHttp, url: &str) -> Result<DataApiHttpResponse, String> {
    http.send(DataApiMethod::Post, url, &headers(), "{}")
}

fn client() -> ReqwestRedshiftHttp {
    ReqwestRedshiftHttp::loopback(Duration::from_secs(5)).unwrap()
}

#[test]
fn a_redirect_is_answered_as_it_came_and_not_followed() {
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    target.set_nonblocking(true).unwrap();
    let location = format!("http://{}/second", target.local_addr().unwrap());
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/", origin.local_addr().unwrap());
    let server = thread::spawn(move || {
        let (mut stream, _) = origin.accept().unwrap();
        let mut head = [0; 4096];
        let _ = stream.read(&mut head).unwrap();
        let response = format!(
            "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(response.as_bytes()).unwrap();
    });
    assert_eq!(send(&mut client(), &url).unwrap().status, 302);
    server.join().unwrap();
    assert_eq!(
        target.accept().unwrap_err().kind(),
        ErrorKind::WouldBlock,
        "the redirect was followed"
    );
}

#[test]
fn a_metadata_address_is_refused_and_a_private_one_is_not() {
    let http = ReqwestRedshiftHttp::new(Duration::from_secs(5)).unwrap();
    for url in [
        "https://169.254.169.254/",
        "https://[fd00:ec2::254]/",
        "https://metadata.google.internal/",
    ] {
        let refused = http.destination(url).unwrap_err();
        assert!(refused.starts_with("egress refused"), "{url}: {refused}");
    }
    // A VPC endpoint answers the service's name with a private address.
    assert!(http.destination("https://10.0.12.7/").is_ok());
}

#[test]
fn the_stand_in_client_reaches_no_other_host() {
    let refused = send(&mut client(), "http://10.0.12.7/").unwrap_err();
    assert_eq!(refused, "egress refused: not a loopback address");
}

#[test]
fn a_failed_request_says_no_url_header_or_value() {
    let free = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = free.local_addr().unwrap();
    drop(free);
    let failure = send(&mut client(), &format!("http://{address}/?key={SECRET}")).unwrap_err();
    assert_eq!(failure, "the connection failed");

    let refused = DataApiError::Rejected {
        status: 400,
        message: SECRET.to_owned(),
    };
    assert_eq!(refused.to_string(), "Redshift Data API rejected (400)");
}
