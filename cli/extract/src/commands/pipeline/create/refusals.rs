//! What `create pipeline` refuses with.
use super::Problem;

/// The refusal of a source type this build lacks; `message` names its Cargo feature.
pub(super) fn type_not_compiled(message: String) -> Vec<Problem> {
    vec![Problem::new(
        clyote_core::adapters::ADAPTER_NOT_COMPILED,
        "source",
        "/extract/source",
        message,
    )]
}

pub(super) fn refused(message: impl Into<String>) -> Vec<Problem> {
    vec![Problem::new(
        "CLY-PIPELINE-WRITE-REFUSED",
        "pipeline",
        "",
        message,
    )]
}

/// A problem of the manifest, as `validate` words it. Plain `http://` needs a list that no flag
/// of `create pipeline` writes, so that one also says where the Pipeline gets it.
pub(super) fn manifest_problem(found: &clyote_core::Diagnostic) -> Problem {
    let mut problem = Problem::of(found);
    if found.code == "CLY-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED" {
        problem.message.push_str(
            " `create pipeline` does not write that list, so write the Pipeline for this manifest by hand.",
        );
    }
    problem
}
