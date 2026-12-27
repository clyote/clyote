use super::*;

fn executable(dir: &Path, name: &str) -> PathBuf {
    std::fs::create_dir_all(dir).unwrap();
    let path = dir.join(name);
    std::fs::write(&path, "#!/bin/sh\n").unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    path
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-runtime-companion-{name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn lookup_never_searches_path_and_refuses_relative_env() {
    let scratch = Scratch::new("t23");
    let beside = executable(&scratch.0.join("install"), "clyote-transform");
    let explicit = executable(&scratch.0.join("custom"), "my-transform");

    // Relative CLYOTE_TRANSFORM_BIN is refused even when a sibling executable exists.
    let relative = locate(
        &TRANSFORM,
        Some(OsString::from("clyote-transform")),
        Some(&scratch.0.join("install/clyote")),
        false,
    )
    .unwrap_err();
    assert!(relative.contains("CLYOTE_TRANSFORM_BIN"), "{relative}");
    assert!(relative.contains("not an absolute path"), "{relative}");

    // Relative CLYOTE_ENRICH_BIN is refused too.
    let relative_enrich = locate(
        &ENRICH,
        Some(OsString::from("./clyote-enrich")),
        None,
        false,
    )
    .unwrap_err();
    assert!(
        relative_enrich.contains("CLYOTE_ENRICH_BIN"),
        "{relative_enrich}"
    );
    assert!(
        relative_enrich.contains("not an absolute path"),
        "{relative_enrich}"
    );

    // Absolute env var wins over beside caller.
    let from_env = locate(
        &TRANSFORM,
        Some(explicit.clone().into_os_string()),
        Some(&scratch.0.join("install/clyote")),
        false,
    )
    .unwrap();
    assert_eq!(
        from_env,
        Located {
            path: explicit,
            source: LocationSource::Env
        }
    );

    // Unset (or empty) env var finds sibling beside caller.
    let from_beside = locate(
        &TRANSFORM,
        Some(OsString::new()),
        Some(&scratch.0.join("install/clyote")),
        false,
    )
    .unwrap();
    assert_eq!(
        from_beside,
        Located {
            path: beside,
            source: LocationSource::Beside
        }
    );

    // When neither env var nor sibling exists, lookup fails even if an executable is elsewhere
    // (PATH is not even an input to `locate` and is never searched).
    let missing = locate(
        &TRANSFORM,
        None,
        Some(&scratch.0.join("elsewhere/clyote")),
        false,
    )
    .unwrap_err();
    assert!(
        missing.contains("CLYOTE_TRANSFORM_BIN: not set"),
        "{missing}"
    );
    assert!(missing.contains("beside caller"), "{missing}");
    assert!(!missing.contains("PATH"), "{missing}");
}

#[test]
fn non_executable_file_or_directory_is_refused() {
    let scratch = Scratch::new("non-exec");
    std::fs::create_dir_all(scratch.0.join("dir/clyote-transform")).unwrap();
    assert!(locate(&TRANSFORM, None, Some(&scratch.0.join("dir/clyote")), false).is_err());

    #[cfg(unix)]
    {
        let plain = scratch.0.join("plain");
        std::fs::create_dir_all(&plain).unwrap();
        let file = plain.join("clyote-transform");
        std::fs::write(&file, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(0o644))
            .unwrap();
        assert!(locate(&TRANSFORM, Some(file.into_os_string()), None, false).is_err());
        assert!(locate(&TRANSFORM, None, Some(&plain.join("clyote")), false).is_err());
    }
}

#[test]
fn a_surface_this_executable_holds_is_this_executable_run_as_clyote() {
    let scratch = Scratch::new("own");
    // No sibling file is needed, and one beside is not preferred: the current executable is it.
    executable(&scratch.0, "clyote-transform");
    let current = scratch.0.join("clyote-ops");
    let own = locate(&TRANSFORM, None, Some(&current), true).unwrap();
    assert_eq!(
        own,
        Located {
            path: current.clone(),
            source: LocationSource::Own(Some("transform"))
        }
    );
    let command = own.command();
    assert_eq!(command.get_program(), current.as_os_str());
    assert_eq!(
        command.get_args().collect::<Vec<_>>(),
        ["__child", "transform"]
    );

    // `clyote` itself takes no word, and is told that a command started it.
    let clyote = locate(&CLYOTE, None, Some(&current), true).unwrap();
    assert_eq!(clyote.source, LocationSource::Own(None));
    assert_eq!(clyote.command().get_args().collect::<Vec<_>>(), ["__child"]);

    // The override still wins.
    let explicit = executable(&scratch.0.join("custom"), "my-transform");
    let from_env = locate(
        &TRANSFORM,
        Some(explicit.clone().into_os_string()),
        Some(&current),
        true,
    )
    .unwrap();
    assert_eq!(from_env.source, LocationSource::Env);
}

/// A service says it once: every command of a child it starts, however it was found, is told to
/// download nothing.
#[test]
fn a_child_of_a_service_is_told_to_download_nothing() {
    clyote_core::official::never_download();
    let found = |source| Located {
        path: PathBuf::from("/nonexistent/clyote-transform"),
        source,
    };
    for command in [
        companion_command("clyote-transform"),
        own_command(Path::new("/nonexistent/clyote")),
        found(LocationSource::Own(Some("transform"))).command(),
        found(LocationSource::Env).command(),
        found(LocationSource::Beside).command(),
    ] {
        let told = command
            .get_envs()
            .find(|(name, _)| *name == clyote_core::product::env::SOURCES_DOWNLOAD)
            .and_then(|(_, value)| value);
        assert_eq!(told, Some(std::ffi::OsStr::new("off")), "{command:?}");
    }
}

#[cfg(unix)]
#[test]
fn an_alias_of_an_executable_that_leaves_a_surface_out_does_not_provide_it() {
    let scratch = Scratch::new("alias");
    let current = executable(&scratch.0, "clyote");
    std::os::unix::fs::symlink(&current, scratch.0.join("clyote-transform")).unwrap();
    std::fs::hard_link(&current, scratch.0.join("clyote-enrich")).unwrap();
    for tool in [&TRANSFORM, &ENRICH] {
        let missing = locate(tool, None, Some(&current), false).unwrap_err();
        assert!(missing.contains("was not found"), "{missing}");
    }
}

#[test]
fn companion_command_strips_serve_token_variables() {
    let command = companion_command("clyote-transform");
    let removed: Vec<_> = command
        .get_envs()
        .filter(|(_, value)| value.is_none())
        .map(|(name, _)| name.to_string_lossy().into_owned())
        .collect();
    for name in clyote_core::serve_auth::SERVE_ENV_VARIABLES {
        assert!(removed.iter().any(|r| r == name), "{name} is inherited");
    }
}

#[cfg(unix)]
#[test]
fn a_child_takes_the_held_documents_on_its_input() {
    let scratch = Scratch::new("candidate");
    let held = clyote_core::candidate::hold([(scratch.0.join("pipeline.yaml"), b"id: a".to_vec())]);
    let script = format!(
        "echo \"${}\"; cat",
        clyote_core::product::env::CANDIDATE_ON_STDIN
    );

    let output = output_with_candidate(Command::new("sh").args(["-c", &script])).unwrap();
    drop(held);

    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.starts_with("1\n[["), "{text}");
    assert!(text.contains("pipeline.yaml"), "{text}");
    assert!(!scratch.0.join("pipeline.yaml").exists());
}
