use super::*;

#[test]
fn the_least_output_run_deadline_is_the_least_the_core_accepts() {
    assert!(clyote_core::commit::valid_run_deadline(
        OUTPUT_RUN_MIN.as_secs()
    ));
    assert!(!clyote_core::commit::valid_run_deadline(
        OUTPUT_RUN_MIN.as_secs() - 1
    ));
}

#[test]
fn an_output_line_names_the_stage_it_belongs_to() {
    assert_eq!(
        Block::ENRICH.output_label("items_enriched"),
        "enrich output items_enriched"
    );
    assert_eq!(
        Block::TRANSFORM.output_label("items"),
        "transform output items"
    );
}
