use super::*;
use serde_json::json;

#[test]
fn a_key_is_said_to_be_of_the_side_that_names_it() {
    let owners = Owners::of(&json!({
        "source": {"manifest": "official:stripe@1.2.0"},
        "destination": {"manifest": "postgres"},
    }));
    assert_eq!(owners.of_place("`secrets.api_key` of the source"), "stripe");
    assert_eq!(
        owners.of_place("`secrets.password` of the destination"),
        "postgres"
    );
    assert_eq!(
        owners.of_place("`secrets.password` of the destination of stage one"),
        "postgres"
    );
    assert_eq!(owners.of_place("`output.protect_key`"), "The pipeline");
    let nested = Owners::of(&json!({"extract": {"source": {"manifest": "shop"}}}));
    assert_eq!(nested.of_place("`secrets.token` of the source"), "shop");
    assert_eq!(
        nested.of_place("`secrets.token` of the destination"),
        "The destination"
    );
}

/// A terminal where a key is typed and the question after it is answered `answer`.
struct Answers {
    answer: &'static str,
    said: Vec<String>,
}

impl Prompter for Answers {
    fn ask(&mut self, question: &str) -> Option<String> {
        self.said.push(question.to_owned());
        Some(self.answer.to_owned())
    }
    fn ask_hidden(&mut self, question: &str) -> Option<String> {
        self.said.push(question.to_owned());
        Some(" sk_test_1234 ".to_owned())
    }
    fn tell(&mut self, line: &str) {
        self.said.push(line.to_owned());
    }
}

#[test]
fn a_key_is_saved_only_on_a_yes() {
    for (answer, saved) in [("", false), ("n", false), ("y", true), ("YES", true)] {
        let root = std::env::temp_dir().join(format!(
            "clyote-ask-key-{}-{}",
            std::process::id(),
            answer.len() + usize::from(saved) * 10
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let mut typed = Answers {
            answer,
            said: Vec::new(),
        };
        let variable = "CLYOTE_UNIT_ASKED_KEY";
        assert_eq!(
            one_into(Some(&root), "shop", variable, &mut typed),
            saved,
            "{answer}"
        );
        assert_eq!(
            typed.said[..2],
            [
                format!("shop needs a key: {variable}"),
                "Paste it here (it is not shown):".to_owned()
            ]
        );
        assert!(typed.said[2].starts_with("Save it in "), "{:?}", typed.said);
        assert!(
            typed.said.iter().all(|line| !line.contains("sk_test_1234")),
            "{:?}",
            typed.said
        );
        let held = std::fs::read_to_string(root.join(".env")).ok();
        assert_eq!(
            held,
            saved.then(|| format!("{variable}=sk_test_1234\n")),
            "{answer}"
        );
        std::fs::remove_dir_all(&root).unwrap();
    }
}
