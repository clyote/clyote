//! Offline help for a registered diagnostic code.
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::process::ExitCode;

use clyote_core::diagnostic_registry;
use clyote_runtime::result::{Console, Process};
use serde_json::json;

fn explain(code: &str, json: bool, console: &mut dyn Console) -> u8 {
    let Some(entry) = diagnostic_registry::lookup(code) else {
        console.err(&format!("Unknown diagnostic code {code:?}"));
        return EXIT_NOT_STARTED;
    };
    if json {
        let answer = json!({
            "code": entry.code,
            "meaning": entry.summary,
            "action": diagnostic_registry::hint(code),
        });
        console.out(&answer.to_string());
        return EXIT_SUCCESS;
    }
    console.out(&format!("{}\n{}", entry.code, entry.summary));
    if let Some(hint) = diagnostic_registry::hint(code) {
        console.out(&format!("Action: {hint}"));
    }
    EXIT_SUCCESS
}

pub(crate) fn run(code: &str, json: bool) -> ExitCode {
    ExitCode::from(explain(code, json, &mut Process))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clyote_runtime::result::Collect;

    #[test]
    fn explains_clyote_enrich_and_ops_codes() {
        for code in [
            "CLY-COMMAND-NOT-COMPILED",
            "ENR-ANALYSIS-AUTOMATIC-DUPLICATE",
            "gc_scope_invalid",
        ] {
            let mut console = Collect::default();
            let entry = diagnostic_registry::lookup(code).unwrap();
            assert_eq!(explain(code, false, &mut console), 0);
            assert!(console.stdout.contains(code));
            assert!(console.stdout.contains(&entry.summary));
            assert!(console.stdout.contains(&entry.action));
            assert!(console.stderr.is_empty());
        }
    }

    #[test]
    fn with_json_the_answer_is_one_object() {
        let mut console = Collect::default();
        let entry = diagnostic_registry::lookup("CLY-FILE-READ").unwrap();
        assert_eq!(explain("CLY-FILE-READ", true, &mut console), 0);
        let answer: serde_json::Value = serde_json::from_str(&console.stdout).unwrap();
        assert_eq!(answer.as_object().unwrap().len(), 3);
        assert_eq!(answer["code"], "CLY-FILE-READ");
        assert_eq!(answer["meaning"], json!(entry.summary));
        assert_eq!(answer["action"], json!(entry.action));
        assert!(console.stderr.is_empty());
    }

    #[test]
    fn unknown_code_has_a_usage_exit_code() {
        let mut console = Collect::default();
        assert_eq!(explain("unknown", false, &mut console), 2);
        assert!(console.stdout.is_empty());
        assert!(console.stderr.contains("Unknown diagnostic code"));
    }
}
