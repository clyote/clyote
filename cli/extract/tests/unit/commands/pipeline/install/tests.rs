use super::*;

#[test]
fn a_gitignore_only_gains_the_lines_it_lacks() {
    let wanted = [".state/".to_owned(), "pipelines/*/data/".to_owned()];
    assert_eq!(with_lines(b"", &wanted), b".state/\npipelines/*/data/\n");
    assert_eq!(
        with_lines(b"target/\n.state/", &wanted),
        b"target/\n.state/\npipelines/*/data/\n"
    );
    assert_eq!(
        with_lines(b"a\r\n", &wanted),
        b"a\r\n.state/\r\npipelines/*/data/\r\n"
    );
    let complete = b"pipelines/*/data/\n.state/\n";
    assert_eq!(with_lines(complete, &wanted), complete);
}

#[test]
fn only_a_missing_folder_and_one_that_holds_git_alone_are_new() {
    let root = std::env::temp_dir().join(format!("install-unit-{}", uuid::Uuid::new_v4()));
    assert!(!has_files_of_its_own(&root));
    std::fs::create_dir_all(&root).unwrap();
    assert!(!has_files_of_its_own(&root));
    std::fs::create_dir_all(root.join(".git")).unwrap();
    assert!(!has_files_of_its_own(&root));
    std::fs::write(root.join("README.md"), "mine").unwrap();
    assert!(has_files_of_its_own(&root));
    std::fs::remove_dir_all(&root).unwrap();
}
