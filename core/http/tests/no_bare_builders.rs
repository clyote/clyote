//! Guard: every production reqwest client is built by `clyote_http::hardened_*`.
//!
//! Std only. It scans the sources of every product crate and fails on any bare client builder
//! outside `core/http/src/hardened.rs`. Files under a `tests/` directory, files named `tests.rs` or
//! `*_tests.rs`, and the item under a column-0 `#[cfg(test)]` line are not production code.
use std::{
    fs,
    path::{Path, PathBuf},
};

const BARE_BUILDERS: [&str; 4] = [
    "Client::builder(",
    "ClientBuilder::new(",
    "reqwest::Client::new(",
    "reqwest::blocking::Client::new(",
];
const HARDENED_FILE: &str = "core/http/src/hardened.rs";

/// `ClientBuilder` in this file is the broker client of `rskafka`, which speaks the Kafka
/// protocol and not HTTP.
const BROKER_CLIENT_FILE: &str = "adapters/kafka/src/producer.rs";

/// The folders that hold product crates, at any depth. `dev/` holds tools and benchmarks;
/// `sources/` and `destinations/` hold manifests, not code.
const AREAS: [&str; 5] = ["cli", "engine", "core", "adapters", "providers"];

fn repository() -> PathBuf {
    fs::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")).expect("the repository")
}

/// The `src` folder of every crate under `area`. An area without one fails the test: code that
/// moved elsewhere must not leave the scan reading nothing.
fn area_folders(root: &Path, area: &str) -> Vec<PathBuf> {
    let mut folders = Vec::new();
    crate_folders(&root.join(area), &mut folders);
    assert!(
        !folders.is_empty(),
        "no crate with a src folder under {area}/"
    );
    folders
}

fn crate_folders(dir: &Path, out: &mut Vec<PathBuf>) {
    let src = dir.join("src");
    if src.is_dir() {
        out.push(src);
        return;
    }
    for entry in fs::read_dir(dir).unwrap_or_else(|e| panic!("read {}: {e}", dir.display())) {
        let path = entry.expect("directory entry").path();
        if path.is_dir() && path.file_name().is_some_and(|name| name != "target") {
            crate_folders(&path, out);
        }
    }
}

/// `(path relative to the repository, absolute path)` for every production `.rs` file.
fn production_sources() -> Vec<(String, PathBuf)> {
    let root = repository();
    let mut sources = Vec::new();
    for area in AREAS {
        for src in area_folders(&root, area) {
            let mut files = Vec::new();
            rust_files(&src, &mut files);
            for path in files {
                if is_test_file(&path, &src) {
                    continue;
                }
                let display = path
                    .strip_prefix(&root)
                    .expect("file under the repository")
                    .to_string_lossy()
                    .replace('\\', "/");
                sources.push((display, path));
            }
        }
    }
    sources.sort();
    sources
}

/// The production lines of `source`, each with its number from 1. The item under a column-0
/// `#[cfg(test)]` is left out, and only that item: the code below it is read. An item of several
/// lines ends at the line in column 0 that closes it, where rustfmt puts it.
fn production_lines(source: &str) -> Vec<(usize, &str)> {
    let mut lines = Vec::new();
    let (mut in_test_item, mut at_head) = (false, false);
    for (index, line) in source.lines().enumerate() {
        if line.starts_with("#[cfg(test)]") {
            (in_test_item, at_head) = (true, true);
        } else if !in_test_item {
            lines.push((index + 1, line));
        } else if at_head {
            // Further attributes and comments stand between the attribute and its item.
            if !line.starts_with("#[") && !line.starts_with("//") {
                at_head = false;
                in_test_item = !(line.ends_with(';') || line.ends_with('}'));
            }
        } else if line.starts_with(['}', ']', ')']) && !line.ends_with('{') {
            in_test_item = false;
        }
    }
    lines
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap_or_else(|e| panic!("read {}: {e}", dir.display())) {
        let path = entry.expect("directory entry").path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

fn is_test_file(path: &Path, src: &Path) -> bool {
    let relative = path.strip_prefix(src).expect("file under src");
    let under_tests_dir = relative
        .parent()
        .into_iter()
        .flat_map(Path::components)
        .any(|component| component.as_os_str() == "tests");
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    under_tests_dir || name == "tests.rs" || name.ends_with("_tests.rs")
}

/// `file:line` for each production line of `source` that holds one of `patterns`.
fn hits_of(display: &str, source: &str, patterns: &[&str]) -> Vec<String> {
    production_lines(source)
        .into_iter()
        .filter(|(_, line)| patterns.iter().any(|pattern| line.contains(pattern)))
        .map(|(number, _)| format!("{display}:{number}"))
        .collect()
}

#[test]
fn production_clients_are_built_only_by_the_hardened_builder() {
    let sources = production_sources();
    assert!(
        sources
            .iter()
            .any(|(display, _)| display == "core/http/src/lib.rs"),
        "the walk must reach core/http/src/lib.rs, found {} files",
        sources.len()
    );
    let mut hits = Vec::new();
    for (display, path) in sources {
        if display == HARDENED_FILE {
            continue;
        }
        let source = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {display}: {e}"));
        let mut patterns = BARE_BUILDERS.to_vec();
        if display == BROKER_CLIENT_FILE {
            assert!(
                source.contains("use rskafka::client::{Client, ClientBuilder,")
                    && !source.contains("reqwest"),
                "the allowance is for the broker client only"
            );
            patterns.retain(|pattern| *pattern != "ClientBuilder::new(");
        }
        hits.extend(hits_of(&display, &source, &patterns));
    }
    assert!(
        hits.is_empty(),
        "bare reqwest client builders outside {HARDENED_FILE}; build them with \
         clyote_http::hardened_blocking_client or hardened_blocking_builder:\n{}",
        hits.join("\n")
    );
}

#[test]
fn every_product_crate_of_the_workspace_is_scanned() {
    let manifest = fs::read_to_string(repository().join("Cargo.toml")).expect("the workspace");
    let list = manifest
        .split_once("members = [")
        .and_then(|(_, rest)| rest.split_once(']'))
        .map(|(list, _)| list)
        .expect("the members list");
    let sources = production_sources();
    let missed: Vec<&str> = list
        .split('"')
        .skip(1)
        .step_by(2)
        .filter(|member| !member.starts_with("dev/"))
        .filter(|member| {
            let folder = format!("{member}/src/");
            !sources
                .iter()
                .any(|(display, _)| display.starts_with(&folder))
        })
        .collect();
    assert!(
        missed.is_empty(),
        "crates the scan does not read: {missed:?}"
    );
}

#[test]
#[should_panic(expected = "no crate with a src folder under sources/")]
fn an_area_that_holds_no_code_fails_the_scan() {
    area_folders(&repository(), "sources");
}

/// The clients that name no egress policy, each in a file whose clients reach no address a
/// document names, and how many there are.
const WITHOUT_EGRESS: [(&str, usize); 2] = [
    // AWS STS in the region of the environment, and the instance metadata service itself.
    ("providers/aws/s3-client/src/credentials.rs", 2),
    // The token authority of the environment, and the instance metadata service itself.
    ("providers/azure/blob-client/src/credential.rs", 2),
];

#[test]
fn every_client_outside_core_http_names_its_egress_policy() {
    let mut problems = Vec::new();
    for (display, path) in production_sources() {
        if display.starts_with("core/http/") {
            continue;
        }
        let source = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {display}: {e}"));
        let text = production_lines(&source);
        let built = text
            .iter()
            .filter(|(_, line)| line.contains("HardenedOptions::https()"))
            .count();
        let named = text
            .iter()
            .filter(|(_, line)| {
                line.trim_start().starts_with("egress: Some(")
                    || line.contains("options.egress = Some(")
            })
            .count();
        let allowed = WITHOUT_EGRESS
            .iter()
            .find(|(file, _)| *file == display)
            .map_or(0, |(_, count)| *count);
        if built.saturating_sub(named) != allowed {
            problems.push(format!(
                "{display}: {built} clients, {named} with an egress policy, {allowed} excused"
            ));
        }
    }
    assert!(
        problems.is_empty(),
        "a client names the addresses it may reach (HardenedOptions::egress):\n{}",
        problems.join("\n")
    );
}

#[test]
fn the_scan_finds_a_bare_builder_in_a_string_literal() {
    let fixture = r#"fn build() -> reqwest::blocking::ClientBuilder {
    reqwest::blocking::Client::builder()
}
#[cfg(test)]
use schema::Probe;
#[cfg(test)]
mod tests {
    fn probe() {
        let _ = reqwest::blocking::Client::builder();
    }
}
fn below() {
    let _ = reqwest::blocking::Client::new();
}
"#;
    let hits = hits_of("fixture.rs", fixture, &BARE_BUILDERS);
    assert_eq!(hits, ["fixture.rs:2", "fixture.rs:13"]);
}

/// APIs that turn a certificate or host-name check off. No production code may name one: the
/// `insecure_http_hosts` and `extra_ca_file` settings add a scheme and trust roots, and nothing
/// else weakens TLS.
const VERIFICATION_OFF: [&str; 6] = [
    "danger_accept_invalid_certs",
    "danger_accept_invalid_hostnames",
    "tls_danger_accept",
    "with_custom_certificate_verifier",
    "ServerCertVerifier",
    ".dangerous()",
];

/// The files that install a certificate verifier through rustls' `dangerous()` hatch, which is
/// the only way to give rustls a verifier of its own. The verifier they install is
/// `rustls_platform_verifier::Verifier`: the platform's own certificate and host-name check.
const PLATFORM_VERIFIER_FILES: [&str; 2] = [
    "adapters/kafka/src/producer.rs",
    "adapters/postgres/src/connect.rs",
];

/// The two calls that install it, each allowed once in such a file.
const INSTALLS_A_VERIFIER: [&str; 2] = [".dangerous()", "with_custom_certificate_verifier"];

#[test]
fn no_production_code_can_turn_certificate_verification_off() {
    let mut hits = Vec::new();
    for (display, path) in production_sources() {
        let source = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {display}: {e}"));
        let mut patterns = VERIFICATION_OFF.to_vec();
        if PLATFORM_VERIFIER_FILES.contains(&display.as_str()) {
            assert!(
                source.contains("rustls_platform_verifier::Verifier::new"),
                "{display}: the allowance is for the platform verifier only"
            );
            for call in INSTALLS_A_VERIFIER {
                assert_eq!(
                    hits_of(&display, &source, &[call]).len(),
                    1,
                    "{display}: {call} installs the one verifier"
                );
            }
            patterns.retain(|pattern| !INSTALLS_A_VERIFIER.contains(pattern));
        }
        hits.extend(hits_of(&display, &source, &patterns));
    }
    assert!(
        hits.is_empty(),
        "an API that disables certificate verification is named in production code:\n{}",
        hits.join("\n")
    );
}

/// The files allowed to take the source client's settings, which hold the `insecure_http_hosts`
/// list: the client's own crate, the one composition function that builds the source client, and
/// the Azure Blob Storage client, which is built from the same settings and lists only the host of
/// a plain-HTTP loopback endpoint. Every other destination and control-store client stays
/// HTTPS-only.
const INSECURE_LIST_OWNERS: [&str; 5] = [
    "core/http/src/client_policy.rs",
    "core/http/src/lib.rs",
    "cli/extract/src/commands/mod.rs",
    "providers/azure/blob-client/src/client.rs",
    "providers/azure/blob/src/config.rs",
];

#[test]
fn an_insecure_host_list_reaches_only_the_source_client() {
    let mut users = Vec::new();
    for (display, path) in production_sources() {
        let source = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {display}: {e}"));
        // The whole file, not only the text before `#[cfg(test)]`: the composition root declares
        // its test module before the function that builds the client.
        let production = &source;
        if production.contains("ClientSettings") {
            users.push(display);
        }
    }
    let stray: Vec<&String> = users
        .iter()
        .filter(|display| !INSECURE_LIST_OWNERS.contains(&display.as_str()))
        .collect();
    assert!(
        stray.is_empty(),
        "only the source client may take an insecure host list: {stray:?}"
    );
    assert!(
        users
            .iter()
            .any(|display| display == "cli/extract/src/commands/mod.rs"),
        "the composition root must be where the source client is given its list: {users:?}"
    );
    let read = |file: &str| {
        fs::read_to_string(repository().join(file)).unwrap_or_else(|e| panic!("read {file}: {e}"))
    };
    let azure = read("providers/azure/blob/src/config.rs");
    assert!(
        azure.contains("if endpoint.is_plain_http() {")
            && azure.matches(".insecure_http_hosts(").count() == 1
            && !read("providers/azure/blob-client/src/client.rs").contains(".insecure_http_hosts(")
            && read("providers/azure/blob-client/src/endpoint.rs")
                .contains(r#""http" if allow_insecure_loopback && is_loopback_host(host) => {}"#),
        "Azure Blob Storage lists a host only for a plain-HTTP loopback endpoint"
    );
}
