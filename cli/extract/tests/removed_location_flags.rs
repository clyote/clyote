//! T27: removed location flags exit 64 (`EXIT_USAGE`), name `--pipeline` as the replacement,
//! and name the command's help path.
use std::process::Command;

fn clyote() -> Command {
    Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
}

#[test]
fn removed_location_flags_exit_64_with_replacement_and_help_path() {
    let cases: &[(&[&str], &str, &str)] = &[
        (
            &[
                "status",
                "--pipeline-id",
                "orders",
                "--pipeline",
                "pipeline.yaml",
                "--run-id",
                "00000000-0000-0000-0000-000000000001",
            ],
            "--pipeline-id",
            "clyote status --help",
        ),
        (
            &[
                "status",
                "--database",
                "state.duckdb",
                "--run-id",
                "00000000-0000-0000-0000-000000000001",
            ],
            "--database",
            "clyote status --help",
        ),
        (
            &[
                "state",
                "reset",
                "--pipeline-id",
                "orders",
                "--pipeline",
                "pipeline.yaml",
                "--stream-key",
                "items",
                "--confirm",
                "items",
            ],
            "--pipeline-id",
            "clyote state reset --help",
        ),
        (
            &[
                "run",
                "--pipeline",
                "pipeline.yaml",
                "--control-database",
                "control.duckdb",
            ],
            "--control-database",
            "clyote run --help",
        ),
        (
            &[
                "serve",
                "--pipeline",
                "pipeline.yaml",
                "--control-database",
                "control.duckdb",
            ],
            "--control-database",
            "clyote serve --help",
        ),
    ];

    for (args, flag, help_path) in cases {
        let output = clyote().args(*args).output().expect("clyote runs");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(64),
            "expected exit 64 for {args:?}; stderr:\n{stderr}"
        );
        assert!(
            stderr.contains(flag),
            "expected stderr to name removed flag {flag} for {args:?}; stderr:\n{stderr}"
        );
        assert!(
            stderr.contains("--pipeline"),
            "expected stderr to name replacement --pipeline for {args:?}; stderr:\n{stderr}"
        );
        assert!(
            stderr.contains(help_path),
            "expected stderr to name help path `{help_path}` for {args:?}; stderr:\n{stderr}"
        );
    }
}
