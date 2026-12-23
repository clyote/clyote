use super::*;
use crate::companion::{INCOMPATIBLE, Probe};

/// Write `text` to `path` as an executable, through a shell of its own, so that this process never
/// holds the file open for writing. The tests run on threads that start processes: a child forked
/// while such a descriptor was open would keep it until it execs, and executing the file in that
/// window fails with "text file busy".
#[cfg(unix)]
fn write_executable(path: &Path, text: &str) {
    use std::io::Write as _;
    let mut writer = std::process::Command::new("/bin/sh")
        .args(["-c", r#"cat > "$1" && chmod 755 "$1""#, "sh"])
        .arg(path)
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    writer
        .stdin
        .take()
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
    assert!(writer.wait().unwrap().success(), "{}", path.display());
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-runtime-forward-{name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    /// An executable shell script `name` in `dir` that answers the identity probes: the product
    /// `product` at version `version`, as JSON for `--version --json` and as `<product> <version>`
    /// for `--version`.
    #[cfg(unix)]
    fn sibling(&self, dir: &str, name: &str, product: &str, version: &str) -> PathBuf {
        let dir = self.0.join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        write_executable(
            &path,
            &format!(
                "#!/bin/sh\nif [ \"$1\" = '--version' ] && [ \"$2\" = '--json' ]; then echo '{{\"product\":\"{product}\",\"version\":\"{version}\"}}'; exit 0; fi\nif [ \"$1\" = '--version' ]; then echo '{product} {version}'; exit 0; fi\nexit 0\n"
            ),
        );
        path
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn four_words_hand_over_to_four_executables_and_no_other_word_does() {
    let pairs: Vec<(&str, &str, &str)> = FORWARDED
        .iter()
        .map(|(word, tool)| (*word, tool.name, tool.bin_env))
        .collect();
    assert_eq!(
        pairs,
        [
            ("transform", "clyote-transform", "CLYOTE_TRANSFORM_BIN"),
            ("enrich", "clyote-enrich", "CLYOTE_ENRICH_BIN"),
            ("ops", "clyote-ops", "CLYOTE_OPS_BIN"),
            ("mcp", "clyote-mcp", "CLYOTE_MCP_BIN"),
        ]
    );
    for (word, tool) in FORWARDED {
        assert_eq!(
            tool_for(OsStr::new(word)).map(|found| found.name),
            Some(tool.name)
        );
    }
    // The moved commands keep their refusals, and a word is matched whole and in lower case.
    for other in [
        "",
        "history",
        "gc",
        "run",
        "Transform",
        "transform ",
        "transforms",
        "clyote-ops",
        "-",
    ] {
        assert!(tool_for(OsStr::new(other)).is_none(), "{other:?}");
    }
}

#[test]
fn the_install_hint_of_each_forwarded_tool_names_the_override_and_fits_one_line() {
    for (_, tool) in FORWARDED {
        assert!(tool.install.contains(tool.bin_env), "{}", tool.install);
        // `transform` is no command word, so its hint names the build feature, not a command.
        let names = if tool.name == TRANSFORM.name {
            "the feature `transform`"
        } else {
            tool.command
        };
        assert!(tool.install.contains(names), "{}", tool.install);
        assert!(!tool.install.contains("PATH"), "{}", tool.install);
        assert!(tool.install.chars().count() <= 160, "{}", tool.install);
    }
}

#[test]
fn the_identity_probe_matches_what_each_executable_answers() {
    assert_eq!(TRANSFORM.probe, Probe::Json);
    assert_eq!(ENRICH.probe, Probe::Json);
    assert_eq!(CLYOTE_OPS.probe, Probe::Plain);
    assert_eq!(MCP.probe, Probe::Plain);
}

#[cfg(unix)]
#[test]
fn a_sibling_beside_the_calling_executable_is_found_and_verified() {
    let scratch = Scratch::new("beside");
    let version = env!("CARGO_PKG_VERSION");
    let caller = scratch.0.join("install/clyote");
    for (word, tool) in FORWARDED {
        let sibling = scratch.sibling("install", tool.name, tool.command, version);
        let prepared = prepare(tool, None, Some(&caller));
        assert_eq!(prepared, Ok(sibling), "{word}");
        // An empty override is no override.
        assert!(
            prepare(tool, Some(OsString::new()), Some(&caller)).is_ok(),
            "{word}"
        );
    }
}

#[cfg(unix)]
#[test]
fn the_override_is_the_only_candidate_and_wins_over_the_file_beside() {
    let scratch = Scratch::new("override");
    let version = env!("CARGO_PKG_VERSION");
    let caller = scratch.0.join("install/clyote");
    scratch.sibling("install", "clyote-ops", "clyote ops", version);
    let pinned = scratch.sibling("pinned", "my-ops", "clyote ops", version);
    assert_eq!(
        prepare(
            &CLYOTE_OPS,
            Some(pinned.clone().into_os_string()),
            Some(&caller)
        ),
        Ok(pinned)
    );

    // A name that is not a file does not fall back to the file beside, though one exists.
    let missing = scratch.0.join("pinned/absent-ops");
    let refused = prepare(&CLYOTE_OPS, Some(missing.into_os_string()), Some(&caller)).unwrap_err();
    assert!(
        refused.starts_with("CLY-COMPANION-NOT-FOUND: "),
        "{refused}"
    );
    assert!(refused.contains("CLYOTE_OPS_BIN names"), "{refused}");
    assert!(refused.contains("not an executable file"), "{refused}");

    let relative = prepare(
        &CLYOTE_OPS,
        Some(OsString::from("clyote-ops")),
        Some(&caller),
    )
    .unwrap_err();
    assert!(
        relative.starts_with("CLY-COMPANION-NOT-FOUND: "),
        "{relative}"
    );
    assert!(relative.contains("not an absolute path"), "{relative}");
}

#[test]
fn a_missing_sibling_names_where_it_looked_and_how_to_override() {
    let scratch = Scratch::new("missing");
    let caller = scratch.0.join("install/clyote");
    for (_, tool) in FORWARDED {
        let refused = prepare(tool, None, Some(&caller)).unwrap_err();
        assert!(
            refused.starts_with("CLY-COMPANION-NOT-FOUND: "),
            "{refused}"
        );
        assert!(
            refused.contains(&format!("{}: not set", tool.bin_env)),
            "{refused}"
        );
        assert!(
            refused.contains(
                &scratch
                    .0
                    .join("install")
                    .join(tool.name)
                    .display()
                    .to_string()
            ),
            "{refused}"
        );
        assert!(refused.ends_with(tool.install), "{refused}");
        assert!(!refused.contains("PATH"), "{refused}");
        assert!(
            !refused.ends_with('\n'),
            "one refusal, no trailing line break"
        );
    }
    let unknown = prepare(&TRANSFORM, None, None).unwrap_err();
    assert!(
        unknown.contains("the directory of this executable is unknown"),
        "{unknown}"
    );
}

#[cfg(unix)]
#[test]
fn a_sibling_of_another_release_or_product_is_refused_before_it_runs() {
    let scratch = Scratch::new("skew");
    let caller = scratch.0.join("install/clyote");
    let version = env!("CARGO_PKG_VERSION");
    for (_, tool) in FORWARDED {
        scratch.sibling("install", tool.name, tool.command, "0.0.1-other");
        let skewed = prepare(tool, None, Some(&caller)).unwrap_err();
        assert!(skewed.starts_with(INCOMPATIBLE), "{skewed}");
        assert!(
            skewed.contains(&format!("reported {} 0.0.1-other", tool.command)),
            "{skewed}"
        );
        let expected = if tool.name == TRANSFORM.name {
            format!("Expected the transform stage of release {version}")
        } else {
            format!("Expected {} {version}", tool.command)
        };
        assert!(skewed.contains(&expected), "{skewed}");
        assert!(skewed.contains(tool.bin_env), "{skewed}");

        scratch.sibling("install", tool.name, "clyote-other", version);
        let other = prepare(tool, None, Some(&caller)).unwrap_err();
        assert!(other.starts_with(INCOMPATIBLE), "{other}");
        assert!(
            other.contains(&format!("reported clyote-other {version}")),
            "{other}"
        );
    }
}

#[cfg(unix)]
#[test]
fn an_executable_that_answers_the_probe_with_nothing_usable_is_refused() {
    let scratch = Scratch::new("silent");
    let caller = scratch.0.join("install/clyote");
    let dir = scratch.0.join("install");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("clyote-mcp");
    write_executable(&path, "#!/bin/sh\necho 'nothing'\n");
    let refused = prepare(&MCP, None, Some(&caller)).unwrap_err();
    assert!(refused.starts_with(INCOMPATIBLE), "{refused}");
    assert!(
        refused.contains("returned no valid product and version"),
        "{refused}"
    );

    write_executable(&path, "#!/bin/sh\nexit 7\n");
    let failed = prepare(&MCP, None, Some(&caller)).unwrap_err();
    assert!(failed.contains("version probe exited with"), "{failed}");
}

#[test]
fn a_start_failure_names_its_code_the_file_and_the_reason() {
    let error = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
    let message = start_failed(Path::new("/opt/clyote/clyote-ops"), &error);
    assert!(
        message.starts_with("CLY-COMPANION-START-FAILED: could not start /opt/clyote/clyote-ops: "),
        "{message}"
    );
    assert!(message.ends_with('.'), "{message}");
}
