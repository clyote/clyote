//! T27 (clyote ops): removed location flags exit 64 (`EXIT_USAGE`), name `--pipeline` as the
//! replacement, and name the command's help path.
use std::process::Command;

fn clyote_ops() -> Command {
    Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
}

#[test]
fn removed_location_flags_exit_64_with_replacement_and_help_path() {
    let cases: &[(&[&str], &str, &str)] = &[
        (
            &[
                "history",
                "audit",
                "--pipeline-id",
                "orders",
                "--pipeline",
                "pipeline.yaml",
            ],
            "--pipeline-id",
            "clyote ops history audit --help",
        ),
        (
            &["history", "audit", "--database", "state.duckdb"],
            "--database",
            "clyote ops history audit --help",
        ),
        (
            &[
                "history",
                "index",
                "--pipeline-id",
                "orders",
                "--pipeline",
                "pipeline.yaml",
            ],
            "--pipeline-id",
            "clyote ops history index --help",
        ),
        (
            &["history", "index", "--database", "state.duckdb"],
            "--database",
            "clyote ops history index --help",
        ),
        (
            &[
                "attachments",
                "inventory",
                "--pipeline",
                "pipeline.yaml",
                "--pipeline-id",
                "orders",
                "--stream",
                "items",
                "--pointer-generation",
                "1",
                "--descriptor",
                "desc.json",
                "--format",
                "parquet",
            ],
            "--pipeline-id",
            "clyote ops attachments inventory --help",
        ),
    ];

    for (args, flag, help_path) in cases {
        let output = clyote_ops().args(*args).output().expect("clyote ops runs");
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
            stderr.contains("name the pipeline instead"),
            "expected stderr to name the replacement for {args:?}; stderr:\n{stderr}"
        );
        assert!(
            stderr.contains(help_path),
            "expected stderr to name help path `{help_path}` for {args:?}; stderr:\n{stderr}"
        );
    }
}
