//! The direction of the dependencies between the workspace crates, read from `cargo metadata`.
//!
//! Every member has a class ([`CLASS_OF`]), and [`ALLOWED`] says which classes a class may depend
//! on. An edge of any kind (normal, dev or build) that the table does not allow is listed in
//! [`EXCEPTIONS`], a ratchet: a row whose edge is gone, or that the table allows by now, fails as
//! stale. Two rules read further than one edge: the extract side and the load side never reach each
//! other, and the neutral crates reach no I/O SDK, not even through a third-party crate.
//!
//! The classes are those of the layered workspace: `contract` below `extract` and `load`, joined by
//! `engine`. Today `clyote-core` still holds all four, in the class [`Class::Core`]; the classes
//! `Contract`, `Extract`, `Load`, `Engine` and `Orchestrate` get their first member when a crate
//! leaves it (or leaves the CLI, for `Orchestrate`).

use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;
use std::sync::OnceLock;

use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
    /// `clyote-core` before the split: contract, extract, load and engine in one crate.
    Core,
    Contract,
    Extract,
    Load,
    Engine,
    /// The libraries of `core/` that sit beneath providers and adapters and compose nothing.
    Shared,
    Provider,
    Adapter,
    /// The crates that compose providers and adapters for the binaries.
    Runtime,
    Orchestrate,
    TransformEngine,
    EnrichEngine,
    TransformCli,
    EnrichCli,
    Cli,
    Ops,
    Mcp,
    /// The `clyote` executable: the choice of a command surface.
    Binary,
    Tooling,
    TestSupport,
}

use Class::{
    Adapter, Binary, Cli, Contract, Core, Engine, EnrichCli, EnrichEngine, Extract, Load, Mcp, Ops,
    Orchestrate, Provider, Runtime, Shared, TestSupport, Tooling, TransformCli, TransformEngine,
};

/// The class of every workspace member. A new member fails until it has a row here.
const CLASS_OF: &[(&str, Class)] = &[
    ("clyote-core", Core),
    ("clyote-formats", Shared),
    ("clyote-http", Shared),
    ("clyote-object-store", Shared),
    ("clyote-aws-secrets", Provider),
    ("clyote-azure-blob", Provider),
    ("clyote-azure-blob-client", Provider),
    ("clyote-bigquery", Provider),
    ("clyote-gcp-auth", Provider),
    ("clyote-gcs", Provider),
    ("clyote-gcs-client", Provider),
    ("clyote-pubsub", Provider),
    ("clyote-s3", Provider),
    ("clyote-s3-client", Provider),
    ("clyote-secret-manager", Provider),
    ("clyote-clickhouse", Adapter),
    ("clyote-databricks", Adapter),
    ("clyote-duckdb", Adapter),
    ("clyote-files", Adapter),
    ("clyote-iceberg", Adapter),
    ("clyote-kafka", Adapter),
    ("clyote-local", Adapter),
    ("clyote-mssql", Adapter),
    ("clyote-mysql", Adapter),
    ("clyote-postgres", Adapter),
    ("clyote-redshift", Adapter),
    ("clyote-sheets", Adapter),
    ("clyote-snowflake", Adapter),
    ("clyote-view", Adapter),
    ("clyote-destinations", Runtime),
    ("clyote-runtime", Runtime),
    ("clyote-transform", TransformEngine),
    ("clyote-enrich-engine", EnrichEngine),
    ("clyote-transform-cli", TransformCli),
    ("clyote-enrich-cli", EnrichCli),
    ("clyote", Binary),
    ("clyote-extract", Cli),
    ("clyote-ops", Ops),
    ("clyote-mcp", Mcp),
    ("clyote-ci", Tooling),
    ("clyote-cloud-run-benchmark", Tooling),
    ("clyote-memory-benchmark", Tooling),
    ("clyote-reference-reconcile", Tooling),
    ("clyote-test-fixtures", TestSupport),
];

/// The classes each class may depend on. Only `Binary` names `Cli`, `Ops`, `Mcp`, `TransformCli` or
/// `EnrichCli`: they are the command surfaces, and only the `clyote` executable depends on one. No
/// row names `Binary`.
const ALLOWED: &[(Class, &[Class])] = &[
    (Contract, &[]),
    (Extract, &[Contract]),
    (Load, &[Contract]),
    (Engine, &[Contract, Extract, Load]),
    // The unsplit core re-exports each crate that leaves it.
    (Core, &[Contract, Extract, Load, Engine]),
    (Shared, &[Contract, Core, Shared]),
    (Provider, &[Contract, Core, Shared, Provider]),
    // An adapter of [`SOURCE_FAMILY`] may also depend on `Extract`.
    (Adapter, &[Contract, Core, Load, Shared, Provider]),
    (
        Runtime,
        &[
            Contract, Core, Load, Engine, Shared, Provider, Adapter, Runtime,
        ],
    ),
    (Orchestrate, &[Contract, Core, Engine, Shared, Runtime]),
    (TransformEngine, &[]),
    (EnrichEngine, &[]),
    (
        TransformCli,
        &[
            Contract,
            Core,
            Load,
            Engine,
            Shared,
            Provider,
            Adapter,
            Runtime,
            TransformEngine,
        ],
    ),
    (
        EnrichCli,
        &[
            Contract,
            Core,
            Load,
            Engine,
            Shared,
            Provider,
            Adapter,
            Runtime,
            EnrichEngine,
        ],
    ),
    (
        Cli,
        &[
            Contract,
            Core,
            Extract,
            Load,
            Engine,
            Shared,
            Provider,
            Adapter,
            Runtime,
            Orchestrate,
        ],
    ),
    (
        Ops,
        &[
            Contract, Core, Load, Engine, Shared, Provider, Adapter, Runtime,
        ],
    ),
    (Mcp, &[Contract, Core, Runtime]),
    (
        Binary,
        &[
            Contract,
            Core,
            Runtime,
            Cli,
            Ops,
            Mcp,
            TransformCli,
            EnrichCli,
        ],
    ),
    // Maintainer tools are not shipped: they may use any library.
    (
        Tooling,
        &[
            Contract,
            Core,
            Extract,
            Load,
            Engine,
            Shared,
            Provider,
            Adapter,
            Runtime,
            Orchestrate,
            TransformEngine,
            EnrichEngine,
        ],
    ),
    (TestSupport, &[]),
];

/// The adapters that implement the port of a source family, which is part of the extract side.
const SOURCE_FAMILY: &[&str] = &["clyote-postgres", "clyote-files", "clyote-view"];

/// The edges that [`ALLOWED`] refuses, as `(from, to, kind, reason)`. The reason starts with the
/// step that removes the edge, or says that no step does.
const EXCEPTIONS: &[(&str, &str, &str, &str)] = &[
    (
        "clyote-clickhouse",
        "clyote-local",
        "dev",
        "no planned step: the incremental run tests keep the cursor in a local directory",
    ),
    (
        "clyote-kafka",
        "clyote-local",
        "dev",
        "no planned step: the incremental run tests keep the cursor in a local directory",
    ),
    (
        "clyote-pubsub",
        "clyote-local",
        "dev",
        "no planned step: the incremental run tests keep the cursor in a local directory",
    ),
    (
        "clyote-sheets",
        "clyote-local",
        "dev",
        "no planned step: the incremental run tests keep the cursor in a local directory",
    ),
];

/// The classes whose dependency closure holds no I/O SDK.
const NEUTRAL: &[Class] = &[Core, Contract];

/// Third-party crates that the prefixes of `IO_SDK_PREFIXES` match and that perform no I/O.
const NOT_IO: &[(&str, &str)] = &[
    (
        "aws-lc-rs",
        "a cryptography library, the signing backend of jsonwebtoken",
    ),
    ("aws-lc-sys", "the C library under aws-lc-rs"),
];

/// What the rules read of `cargo metadata`.
struct Graph {
    members: BTreeSet<String>,
    /// `(from, to, kind)` between members; `kind` is `normal`, `dev` or `build`.
    edges: BTreeSet<(String, String, String)>,
    /// For each member, the names of every package it reaches through normal dependencies, as
    /// Cargo resolved them.
    closures: BTreeMap<String, BTreeSet<String>>,
}

fn list(value: &Value) -> &[Value] {
    value
        .as_array()
        .unwrap_or_else(|| panic!("cargo metadata: not a list: {value}"))
}

fn text(value: &Value) -> &str {
    value
        .as_str()
        .unwrap_or_else(|| panic!("cargo metadata: not a text: {value}"))
}

impl Graph {
    fn read(metadata: &Value) -> Self {
        let ids: BTreeSet<&str> = list(&metadata["workspace_members"])
            .iter()
            .map(text)
            .collect();
        let mut names = BTreeMap::new();
        for package in list(&metadata["packages"]) {
            names.insert(text(&package["id"]), text(&package["name"]));
        }
        let members: BTreeSet<String> = ids.iter().map(|id| names[id].to_owned()).collect();

        let mut edges = BTreeSet::new();
        for package in list(&metadata["packages"]) {
            if !ids.contains(text(&package["id"])) {
                continue;
            }
            let from = text(&package["name"]);
            for dependency in list(&package["dependencies"]) {
                // `name` is the package name, also for a renamed dependency.
                let to = text(&dependency["name"]);
                if to != from && members.contains(to) {
                    let kind = dependency["kind"].as_str().unwrap_or("normal");
                    edges.insert((from.to_owned(), to.to_owned(), kind.to_owned()));
                }
            }
        }

        let mut resolved: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for node in list(&metadata["resolve"]["nodes"]) {
            let normal = list(&node["deps"])
                .iter()
                .filter(|dependency| {
                    list(&dependency["dep_kinds"])
                        .iter()
                        .any(|kind| kind["kind"].is_null())
                })
                .map(|dependency| text(&dependency["pkg"]))
                .collect();
            resolved.insert(text(&node["id"]), normal);
        }
        let closures: BTreeMap<String, BTreeSet<String>> = ids
            .iter()
            .map(|id| {
                let mut seen = BTreeSet::new();
                let mut pending = vec![*id];
                while let Some(current) = pending.pop() {
                    for next in resolved.get(current).into_iter().flatten() {
                        if seen.insert(*next) {
                            pending.push(*next);
                        }
                    }
                }
                let reached: BTreeSet<String> =
                    seen.iter().map(|id| names[id].to_owned()).collect();
                (names[id].to_owned(), reached)
            })
            .collect();

        Graph {
            members,
            edges,
            closures,
        }
    }
}

fn class_of(classes: &[(&str, Class)], name: &str) -> Option<Class> {
    classes
        .iter()
        .find(|(member, _)| *member == name)
        .map(|(_, class)| *class)
}

/// Whether the table allows the edge, without the exceptions.
fn permitted(classes: &[(&str, Class)], from: &str, to: &str, kind: &str) -> bool {
    let (Some(from_class), Some(to_class)) = (class_of(classes, from), class_of(classes, to))
    else {
        return false;
    };
    // Test support is linked by tests only.
    if to_class == TestSupport {
        return kind == "dev";
    }
    if from_class == Adapter && to_class == Extract && SOURCE_FAMILY.contains(&from) {
        return true;
    }
    ALLOWED
        .iter()
        .any(|(class, targets)| *class == from_class && targets.contains(&to_class))
}

/// The problems of the classes, the edges and the exceptions, one line each.
fn direction_problems(
    graph: &Graph,
    classes: &[(&str, Class)],
    exceptions: &[(&str, &str, &str, &str)],
) -> Vec<String> {
    let mut problems = Vec::new();
    let mut named = BTreeSet::new();
    for (name, _) in classes {
        if !named.insert(*name) {
            problems.push(format!("{name}: two rows in CLASS_OF"));
        }
        if !graph.members.contains(*name) {
            problems.push(format!(
                "{name}: not a workspace member; remove its row from CLASS_OF"
            ));
        }
    }
    for member in &graph.members {
        if class_of(classes, member).is_none() {
            problems.push(format!("{member}: no class; add a row to CLASS_OF"));
        }
    }
    for (from, to, kind) in &graph.edges {
        let (Some(from_class), Some(to_class)) = (class_of(classes, from), class_of(classes, to))
        else {
            continue;
        };
        let excepted = exceptions
            .iter()
            .any(|row| row.0 == from && row.1 == to && row.2 == kind);
        if !excepted && !permitted(classes, from, to, kind) {
            problems.push(format!(
                "{from} -> {to} ({from_class:?} -> {to_class:?}) [{kind}]: ALLOWED does not allow it; remove the dependency, or record it in EXCEPTIONS with the step that removes it"
            ));
        }
    }
    for (from, to, kind, reason) in exceptions {
        if reason.trim().is_empty() {
            problems.push(format!(
                "{from} -> {to} [{kind}]: the exception gives no reason"
            ));
        }
        let present =
            graph
                .edges
                .contains(&((*from).to_owned(), (*to).to_owned(), (*kind).to_owned()));
        if !present {
            problems.push(format!(
                "{from} -> {to} [{kind}]: stale, no such edge; remove the row from EXCEPTIONS"
            ));
        } else if permitted(classes, from, to, kind) {
            problems.push(format!(
                "{from} -> {to} [{kind}]: stale, ALLOWED allows it; remove the row from EXCEPTIONS"
            ));
        }
    }
    problems
}

/// Where an `Extract` crate reaches a `Load` crate, or the reverse, through any chain of normal
/// dependencies. An exception for one edge of the chain does not hide it.
fn layer_crossings(graph: &Graph, classes: &[(&str, Class)]) -> Vec<String> {
    let mut problems = Vec::new();
    for (start, class) in classes {
        let other = match class {
            Extract => Load,
            Load => Extract,
            _ => continue,
        };
        let mut seen = BTreeSet::new();
        let mut pending = vec![(*start).to_owned()];
        while let Some(current) = pending.pop() {
            for (from, to, kind) in &graph.edges {
                if *from == current && kind == "normal" && seen.insert(to.clone()) {
                    pending.push(to.clone());
                }
            }
        }
        for reached in seen {
            if class_of(classes, &reached) == Some(other) {
                problems.push(format!(
                    "{start} -> {reached} ({class:?} reaches {other:?})"
                ));
            }
        }
    }
    problems
}

/// The I/O SDKs the neutral crates reach, and the rows of `not_io` that none of them reaches.
fn neutral_sdk_problems(
    graph: &Graph,
    classes: &[(&str, Class)],
    not_io: &[(&str, &str)],
) -> Vec<String> {
    let mut problems = Vec::new();
    let mut used = BTreeSet::new();
    for (name, class) in classes {
        if !NEUTRAL.contains(class) {
            continue;
        }
        for reached in graph.closures.get(*name).into_iter().flatten() {
            if !super::is_io_sdk(reached) {
                continue;
            }
            if not_io.iter().any(|(allowed, _)| allowed == reached) {
                used.insert(reached.as_str());
            } else {
                problems.push(format!("{name} reaches the I/O SDK {reached}"));
            }
        }
    }
    for (allowed, _) in not_io {
        if !used.contains(allowed) {
            problems.push(format!(
                "{allowed}: stale, no neutral crate reaches it; remove the row from NOT_IO"
            ));
        }
    }
    problems
}

/// The metadata of this workspace, read once. `--locked` fails on a stale `Cargo.lock`, and every
/// feature is on, so an optional dependency counts.
fn workspace_graph() -> &'static Graph {
    static GRAPH: OnceLock<Graph> = OnceLock::new();
    GRAPH.get_or_init(|| {
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
        let output = Command::new(cargo)
            .args([
                "metadata",
                "--format-version",
                "1",
                "--locked",
                "--all-features",
            ])
            .current_dir(super::workspace_root())
            .output()
            .unwrap_or_else(|error| panic!("cannot run cargo metadata: {error}"));
        assert!(
            output.status.success(),
            "cargo metadata failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let metadata = serde_json::from_slice(&output.stdout).expect("cargo metadata prints JSON");
        Graph::read(&metadata)
    })
}

#[test]
fn every_dependency_between_members_points_in_an_allowed_direction() {
    let problems = direction_problems(workspace_graph(), CLASS_OF, EXCEPTIONS);
    assert!(
        problems.is_empty(),
        "the dependency direction (cli/extract/tests/architecture/dependency_direction.rs):\n{}",
        problems.join("\n")
    );
}

#[test]
fn the_extract_and_load_sides_never_reach_each_other() {
    let problems = layer_crossings(workspace_graph(), CLASS_OF);
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn the_neutral_crates_reach_no_io_sdk_through_any_dependency() {
    let graph = workspace_graph();
    // The closure is read from the resolved graph: an empty one would pass without looking.
    assert!(
        graph.closures["clyote-core"].contains("serde_json"),
        "the resolved dependencies of clyote-core were not read"
    );
    let problems = neutral_sdk_problems(graph, CLASS_OF, NOT_IO);
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// The text `cargo metadata` would print, cut to what [`Graph::read`] reads: the members, packages
/// that are not members, and the dependencies `(from, to, kind)`. An id is the name.
fn synthetic(members: &[&str], others: &[&str], dependencies: &[(&str, &str, &str)]) -> Graph {
    let kind = |kind: &str| match kind {
        "normal" => Value::Null,
        other => json!(other),
    };
    let all = || members.iter().chain(others);
    let packages: Vec<Value> = all()
        .map(|name| {
            let own: Vec<Value> = dependencies
                .iter()
                .filter(|(from, _, _)| from == name)
                .map(|(_, to, of)| json!({"name": to, "kind": kind(of)}))
                .collect();
            json!({"id": name, "name": name, "dependencies": own})
        })
        .collect();
    let nodes: Vec<Value> = all()
        .map(|name| {
            let deps: Vec<Value> = dependencies
                .iter()
                .filter(|(from, _, _)| from == name)
                .map(|(_, to, of)| json!({"pkg": to, "dep_kinds": [{"kind": kind(of)}]}))
                .collect();
            json!({"id": name, "deps": deps})
        })
        .collect();
    let metadata = json!({
        "workspace_members": members,
        "packages": packages,
        "resolve": {"nodes": nodes},
    });
    let printed = metadata.to_string();
    Graph::read(&serde_json::from_str(&printed).expect("JSON"))
}

#[test]
fn a_forbidden_edge_is_named_with_its_classes_and_kind() {
    let classes = [("contract", Contract), ("extract", Extract), ("load", Load)];
    let graph = synthetic(
        &["contract", "extract", "load"],
        &["serde"],
        &[
            ("extract", "contract", "normal"),
            ("load", "contract", "normal"),
            ("extract", "serde", "normal"),
            ("extract", "load", "dev"),
        ],
    );
    let problems = direction_problems(&graph, &classes, &[]);
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(
        problems[0].starts_with("extract -> load (Extract -> Load) [dev]:"),
        "{problems:?}"
    );
    let excepted = [("extract", "load", "dev", "step 9: a reason")];
    assert!(direction_problems(&graph, &classes, &excepted).is_empty());
}

#[test]
fn an_exception_goes_stale_with_its_edge_and_covers_one_kind() {
    let classes = [("contract", Contract), ("load", Load)];
    let graph = synthetic(
        &["contract", "load"],
        &[],
        &[
            ("contract", "load", "normal"),
            ("load", "contract", "normal"),
        ],
    );
    // A dev exception does not cover the normal edge, and names no edge itself.
    let problems = direction_problems(&graph, &classes, &[("contract", "load", "dev", "a reason")]);
    assert_eq!(problems.len(), 2, "{problems:?}");
    assert!(problems[0].contains("contract -> load (Contract -> Load) [normal]"));
    assert!(problems[1].contains("stale, no such edge"));

    let allowed = [
        ("contract", "load", "normal", "a reason"),
        ("load", "contract", "normal", " "),
    ];
    let problems = direction_problems(&graph, &classes, &allowed);
    assert_eq!(problems.len(), 2, "{problems:?}");
    assert!(problems[0].contains("gives no reason"));
    assert!(problems[1].contains("stale, ALLOWED allows it"));
}

#[test]
fn every_member_has_one_class_and_every_class_row_a_member() {
    let classes = [("here", Contract), ("here", Load), ("gone", Load)];
    let graph = synthetic(&["here", "new"], &[], &[]);
    let problems = direction_problems(&graph, &classes, &[]);
    assert_eq!(problems.len(), 3, "{problems:?}");
    assert!(problems[0].contains("here: two rows"));
    assert!(problems[1].contains("gone: not a workspace member"));
    assert!(problems[2].contains("new: no class"));
}

#[test]
fn test_support_is_a_dev_dependency_only_and_roots_have_no_dependents() {
    let classes = [
        ("adapter", Adapter),
        ("fixtures", TestSupport),
        ("cli", Cli),
        ("tool", Tooling),
    ];
    let graph = synthetic(
        &["adapter", "fixtures", "cli", "tool"],
        &[],
        &[
            ("adapter", "fixtures", "dev"),
            ("cli", "fixtures", "normal"),
            ("adapter", "cli", "dev"),
            ("tool", "cli", "normal"),
        ],
    );
    let problems = direction_problems(&graph, &classes, &[]);
    assert_eq!(problems.len(), 3, "{problems:?}");
    assert!(problems[0].starts_with("adapter -> cli "));
    assert!(problems[1].starts_with("cli -> fixtures "));
    assert!(problems[2].starts_with("tool -> cli "));
}

#[test]
fn only_a_source_family_adapter_depends_on_the_extract_side() {
    let family = SOURCE_FAMILY[0];
    let classes = [(family, Adapter), ("other", Adapter), ("extract", Extract)];
    let graph = synthetic(
        &[family, "other", "extract"],
        &[],
        &[
            (family, "extract", "normal"),
            ("other", "extract", "normal"),
        ],
    );
    let problems = direction_problems(&graph, &classes, &[]);
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].starts_with("other -> extract "));
}

#[test]
fn a_chain_between_extract_and_load_is_found() {
    let classes = [("extract", Extract), ("between", Shared), ("load", Load)];
    let graph = synthetic(
        &["extract", "between", "load"],
        &[],
        &[
            ("extract", "between", "normal"),
            ("between", "load", "normal"),
            ("load", "extract", "dev"),
        ],
    );
    assert_eq!(
        layer_crossings(&graph, &classes),
        ["extract -> load (Extract reaches Load)"]
    );
}

#[test]
fn an_io_sdk_behind_a_third_party_crate_is_found() {
    let classes = [("contract", Contract), ("adapter", Adapter)];
    let graph = synthetic(
        &["contract", "adapter"],
        &["helper", "reqwest", "tokio", "aws-lc-rs"],
        &[
            ("contract", "helper", "normal"),
            ("helper", "reqwest", "normal"),
            ("contract", "tokio", "dev"),
            ("contract", "aws-lc-rs", "normal"),
            ("adapter", "tokio", "normal"),
        ],
    );
    let crypto = [("aws-lc-rs", "cryptography")];
    assert_eq!(
        neutral_sdk_problems(&graph, &classes, &crypto),
        ["contract reaches the I/O SDK reqwest"]
    );
    let stale = [("aws-lc-rs", "cryptography"), ("hyper", "gone")];
    let problems = neutral_sdk_problems(&graph, &classes, &stale);
    assert_eq!(problems.len(), 2, "{problems:?}");
    assert!(problems[1].starts_with("hyper: stale"));
}
