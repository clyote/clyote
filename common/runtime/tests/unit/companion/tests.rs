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
fn u13_t23_lookup_never_searches_path_and_refuses_relative_env() {
    let scratch = Scratch::new("t23");
    let beside = executable(&scratch.0.join("install"), "clyote-transform");
    let explicit = executable(&scratch.0.join("custom"), "my-transform");

    // Relative CLYOTE_TRANSFORM_BIN is refused even when a sibling executable exists.
    let relative = locate(
        &TRANSFORM,
        Some(OsString::from("clyote-transform")),
        Some(&scratch.0.join("install/clyote")),
    )
    .unwrap_err();
    assert!(relative.contains("CLYOTE_TRANSFORM_BIN"), "{relative}");
    assert!(relative.contains("not an absolute path"), "{relative}");

    // Relative CLYOTE_ENRICH_BIN is refused too.
    let relative_enrich =
        locate(&ENRICH, Some(OsString::from("./clyote-enrich")), None).unwrap_err();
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
    let missing = locate(&TRANSFORM, None, Some(&scratch.0.join("elsewhere/clyote"))).unwrap_err();
    assert!(
        missing.contains("CLYOTE_TRANSFORM_BIN: not set"),
        "{missing}"
    );
    assert!(missing.contains("beside caller"), "{missing}");
    assert!(!missing.contains("PATH"), "{missing}");
}

#[test]
fn u13_t23_non_executable_file_or_directory_is_refused() {
    let scratch = Scratch::new("non-exec");
    std::fs::create_dir_all(scratch.0.join("dir/clyote-transform")).unwrap();
    assert!(locate(&TRANSFORM, None, Some(&scratch.0.join("dir/clyote"))).is_err());

    #[cfg(unix)]
    {
        let plain = scratch.0.join("plain");
        std::fs::create_dir_all(&plain).unwrap();
        let file = plain.join("clyote-transform");
        std::fs::write(&file, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(0o644))
            .unwrap();
        assert!(locate(&TRANSFORM, Some(file.into_os_string()), None).is_err());
        assert!(locate(&TRANSFORM, None, Some(&plain.join("clyote"))).is_err());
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
