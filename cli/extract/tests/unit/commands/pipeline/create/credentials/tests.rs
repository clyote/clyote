use super::super::super::install::has_files_of_its_own;
use super::*;

/// A terminal where a key can be typed.
struct Typed(Vec<String>);

impl Prompter for Typed {
    fn ask(&mut self, question: &str) -> Option<String> {
        self.0.push(question.to_owned());
        Some("skip".to_owned())
    }
    fn ask_hidden(&mut self, question: &str) -> Option<String> {
        self.0.push(question.to_owned());
        Some(" sk_test_1234 ".to_owned())
    }
    fn tell(&mut self, line: &str) {
        self.0.push(line.to_owned());
    }
}

#[test]
fn a_typed_key_is_written_to_the_env_file_git_ignores_and_shown_nowhere() {
    let root = std::env::temp_dir().join(format!("clyote-key-unit-{}", uuid::Uuid::new_v4()));
    let mut typed = Typed(Vec::new());
    ask(&root, &["SHOP_API_KEY"], &mut typed);
    let held = std::fs::read_to_string(root.join(".env")).unwrap();
    assert_eq!(held, "SHOP_API_KEY=sk_test_1234\n");
    let ignored = std::fs::read_to_string(root.join(".gitignore")).unwrap();
    assert_eq!(ignored, ".env\n");
    assert!(
        typed.0.iter().all(|line| !line.contains("sk_test_1234")),
        "{:?}",
        typed.0
    );
    assert!(typed.0[0].starts_with("Key for SHOP_API_KEY, not shown as you type"));
    // The folder is still a new project: it gets its README.md.
    assert!(!has_files_of_its_own(&root));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(root.join(".env"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o077, 0);
    }
    // A second key, and one with a `#`, on lines of their own.
    keep(&root, "OTHER_KEY", "a #b").unwrap();
    let held = std::fs::read_to_string(root.join(".env")).unwrap();
    assert_eq!(held, "SHOP_API_KEY=sk_test_1234\nOTHER_KEY=\"a #b\"\n");
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn a_key_the_env_file_cannot_hold_is_not_written() {
    let root = std::env::temp_dir().join(format!("clyote-key-unit-{}", uuid::Uuid::new_v4()));
    // Both kinds of quote are held as they are, unless the reader would take one for syntax.
    for key in ["a\"b'c#d", "a \"b' c"] {
        keep(&root, "HELD_KEY", key).unwrap();
        assert_eq!(dotenv::values_of(&root, &["HELD_KEY"]), [key]);
    }
    let before = std::fs::read_to_string(root.join(".env")).unwrap();
    let said = format!(
        "OTHER_KEY was not written, as {} cannot hold this value, which has both kinds of quote: set OTHER_KEY in the environment before the run.",
        dotenv::file_of(&root).display()
    );
    for key in ["a\"b'c #d", "\"a'b", "'a\"#b"] {
        assert_eq!(keep(&root, "OTHER_KEY", key), Err(said.clone()), "{key}");
    }
    assert_eq!(std::fs::read_to_string(root.join(".env")).unwrap(), before);
    std::fs::remove_dir_all(&root).unwrap();
}
