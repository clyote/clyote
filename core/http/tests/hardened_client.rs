//! The hardened blocking client refuses plain HTTP, follows no redirect and decodes no body.
//! Every fixture is a loopback listener on plain TCP, so no TLS is involved.
use clyote_http::{HardenedOptions, hardened_blocking_client};
use std::{
    io::{ErrorKind, Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Duration,
};

/// Asserts that no connection reached the listener, and that none is pending.
fn assert_no_connection(listener: &TcpListener) {
    match listener.accept() {
        Err(error) => assert_eq!(
            error.kind(),
            ErrorKind::WouldBlock,
            "unexpected accept error"
        ),
        Ok((_, peer)) => panic!("a connection reached the listener from {peer}"),
    }
}

/// Reads the request head, so the fixture answers only after the client has written it.
fn read_request_head(stream: &mut TcpStream) {
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut head = Vec::new();
    let mut byte = [0; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte).unwrap() == 0 {
            break;
        }
        head.push(byte[0]);
    }
}

/// Options for a plain-HTTP loopback fixture: the only change from production is the scheme.
fn loopback_options() -> HardenedOptions {
    HardenedOptions {
        https_only: false,
        ..HardenedOptions::https()
    }
}

#[test]
fn https_only_refuses_http_without_connecting() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let client = hardened_blocking_client(&HardenedOptions::https()).unwrap();
    let result = client
        .get(format!("http://127.0.0.1:{port}/"))
        .timeout(Duration::from_secs(2))
        .send();
    assert!(result.is_err());
    assert_no_connection(&listener);
}

#[test]
fn redirects_are_not_followed() {
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    target.set_nonblocking(true).unwrap();
    let target_url = format!(
        "http://127.0.0.1:{}/second",
        target.local_addr().unwrap().port()
    );
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin_url = format!("http://127.0.0.1:{}/", origin.local_addr().unwrap().port());
    let server = thread::spawn(move || {
        let (mut stream, _) = origin.accept().unwrap();
        read_request_head(&mut stream);
        let response = format!(
            "HTTP/1.1 302 Found\r\nLocation: {target_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(response.as_bytes()).unwrap();
    });
    let client = hardened_blocking_client(&loopback_options()).unwrap();
    let response = client
        .get(origin_url)
        .timeout(Duration::from_secs(5))
        .send()
        .unwrap();
    assert_eq!(response.status().as_u16(), 302);
    server.join().unwrap();
    assert_no_connection(&target);
}

#[test]
fn gzip_bodies_are_not_decoded() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://127.0.0.1:{}/", origin.local_addr().unwrap().port());
    let server = thread::spawn(move || {
        let (mut stream, _) = origin.accept().unwrap();
        read_request_head(&mut stream);
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 5\r\nConnection: close\r\n\r\nplain",
            )
            .unwrap();
    });
    let client = hardened_blocking_client(&loopback_options()).unwrap();
    let body = client
        .get(url)
        .timeout(Duration::from_secs(5))
        .send()
        .unwrap()
        .bytes()
        .unwrap();
    assert_eq!(&body[..], b"plain");
    server.join().unwrap();
}

/// Holds the URL the child of [`a_proxy_variable_is_ignored`] asks for.
const CHILD_URL: &str = "HARDENED_CLIENT_CHILD_URL";

/// Runs itself again with every proxy variable set, because a test may not change the environment
/// of its own process.
#[test]
fn a_proxy_variable_is_ignored() {
    if let Ok(url) = std::env::var(CHILD_URL) {
        let client = hardened_blocking_client(&loopback_options()).unwrap();
        let response = client
            .get(url)
            .timeout(Duration::from_secs(5))
            .send()
            .unwrap();
        assert_eq!(response.status().as_u16(), 204);
        return;
    }
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let proxy_url = format!("http://127.0.0.1:{}", proxy.local_addr().unwrap().port());
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let origin_url = format!("http://127.0.0.1:{}/", origin.local_addr().unwrap().port());
    // The module path without the crate, which is how the test runner names this test.
    let module = module_path!().split_once("::").map_or("", |(_, rest)| rest);
    let this_test = format!("{module}::a_proxy_variable_is_ignored");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", &this_test])
        .env(CHILD_URL, &origin_url)
        .env_remove("NO_PROXY")
        .env_remove("no_proxy");
    for name in [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        child.env(name, &proxy_url);
    }
    let mut child = child.stdout(std::process::Stdio::null()).spawn().unwrap();
    // The request must come to the server it names; a child that ends without it fails here.
    let mut stream = loop {
        match origin.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "the request did not come to the server it names"
                );
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("accept: {error}"),
        }
    };
    stream.set_nonblocking(false).unwrap();
    read_request_head(&mut stream);
    stream
        .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
        .unwrap();
    assert!(child.wait().unwrap().success());
    assert_no_connection(&proxy);
}
