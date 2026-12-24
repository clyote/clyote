use super::*;

#[test]
fn a_pipeline_written_as_one_file_is_listed() {
    let dir = std::env::temp_dir().join(format!("clyote-list-{}", std::process::id()));
    let folder = dir.join("pipelines");
    std::fs::create_dir_all(folder.join("users")).unwrap();
    for (file, text) in [
        ("orders.yaml", "kind: pipeline\nid: orders\n"),
        ("users/pipeline.yaml", "kind: pipeline\nid: users\n"),
        // The folder of its name wins.
        ("users.yaml", "kind: pipeline\nid: users\n"),
        ("values.yaml", "note: nothing\n"),
    ] {
        std::fs::write(folder.join(file), text).unwrap();
    }
    let found = candidates(&dir).unwrap();
    let listed: Vec<(String, String)> = found
        .iter()
        .filter_map(|(name, relative)| read(&dir, name, relative))
        .map(|item| (item.id, item.path))
        .collect();
    std::fs::remove_dir_all(&dir).unwrap();
    assert_eq!(
        listed,
        [
            ("orders".to_owned(), "pipelines/orders.yaml".to_owned()),
            (
                "users".to_owned(),
                "pipelines/users/pipeline.yaml".to_owned()
            ),
        ]
    );
}
