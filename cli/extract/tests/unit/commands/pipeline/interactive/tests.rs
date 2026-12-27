use super::*;

/// A terminal that answers with each of these in turn.
struct Typed {
    answers: Vec<&'static str>,
    asked: Vec<String>,
    told: Vec<String>,
}

impl Prompter for Typed {
    fn ask(&mut self, question: &str) -> Option<String> {
        self.asked.push(question.to_owned());
        (!self.answers.is_empty()).then(|| self.answers.remove(0).to_owned())
    }
    fn tell(&mut self, line: &str) {
        self.told.push(line.to_owned());
    }
}

/// Two questions, as a command asks them: it starts again when the person goes back.
fn run(typed: &mut Typed) -> Option<(String, String)> {
    let mut stepping = Stepping::new(typed);
    loop {
        stepping.tell("Names:");
        stepping.explain("The name of the folder.");
        let name = stepping.ask("Name:");
        stepping.tell("Destinations: local, duckdb");
        stepping.explain("Where the rows go.");
        let destination = stepping.ask("Destination:");
        if !stepping.again() {
            return name.zip(destination);
        }
    }
}

#[test]
fn a_question_is_explained_and_the_one_before_can_be_answered_again() {
    let mut typed = Typed {
        answers: vec!["<", "orderz", "?", "<", "orders", "duckdb"],
        asked: Vec::new(),
        told: Vec::new(),
    };
    assert_eq!(
        run(&mut typed),
        Some(("orders".to_owned(), "duckdb".to_owned()))
    );
    assert_eq!(
        typed.asked,
        [
            "Name:",
            "Name:",
            "Destination:",
            "Destination:",
            "Name:",
            "Destination:"
        ]
    );
    assert_eq!(
        typed.told,
        [
            "Names:",
            "At any question, ? explains it and < goes back to the one before.",
            "  There is no question before this one.",
            "Destinations: local, duckdb",
            "Where the rows go.",
            "Names:",
            "Destinations: local, duckdb",
        ]
    );
}

#[test]
fn input_that_ends_ends_the_questions() {
    let mut typed = Typed {
        answers: vec!["orders"],
        asked: Vec::new(),
        told: Vec::new(),
    };
    assert_eq!(run(&mut typed), None);
}

#[cfg(unix)]
#[test]
fn a_key_typed_unseen_is_edited_as_a_line_and_ctrl_c_is_not_part_of_it() {
    let typed = |keys: &[u8]| hidden_line(&mut &keys[..]);
    let line = |text: &str| Hidden::Line(text.to_owned());
    assert_eq!(typed(b"sk_1\nnext\n"), line("sk_1"));
    assert_eq!(typed(b"sk_12\x7f\x08_2\r"), line("sk_2"));
    assert_eq!(typed("chaveç\u{7f}\n".as_bytes()), line("chave"));
    assert_eq!(typed(b"wrong\x15right\n"), line("right"));
    assert_eq!(typed(b"\n"), line(""));
    assert_eq!(typed(b""), Hidden::Ended);
    assert_eq!(typed(b"\x04"), Hidden::Ended);
    assert_eq!(typed(b"sk_1\x03"), Hidden::Interrupted);
}
