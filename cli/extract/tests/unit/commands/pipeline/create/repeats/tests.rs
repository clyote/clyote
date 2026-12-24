use super::super::super::selection::Offered;
use super::*;

fn chosen(namespace: Option<&str>, name: &str, mode: &str) -> Chosen {
    Chosen {
        stream: Offered {
            name: name.to_owned(),
            namespace: namespace.map(str::to_owned),
            modes: vec![mode.to_owned()],
        },
        mode: mode.to_owned(),
    }
}

#[test]
fn streams_read_in_full_are_named_with_what_to_change() {
    let streams = [
        chosen(None, "issues", "incremental"),
        chosen(None, "commits", "full_refresh"),
        chosen(Some("public"), "releases", "full_refresh"),
    ];
    assert_eq!(
        said(&streams, Some("pipelines/p/pipeline.yaml")).as_deref(),
        Some(
            "Warning: these streams are read in full, so every run adds all their rows again: commits, public/releases. To replace their rows instead, set `write_mode: overwrite` on each of them under `streams` in pipelines/p/pipeline.yaml."
        )
    );
    assert_eq!(
        said(&streams, None).as_deref(),
        Some(
            "Warning: these streams are read in full, so every run adds all their rows again: commits, public/releases. To replace their rows instead, create a second Pipeline that names them with `--stream`, which gets write mode overwrite, and leave them out of this one."
        )
    );
}

#[test]
fn streams_read_from_a_cursor_say_nothing() {
    assert_eq!(said(&[chosen(None, "issues", "incremental")], None), None);
}
