use super::*;

#[test]
fn a_sample_takes_its_pages_of_each_stream_and_one_row_more_is_asked_for() {
    let limits = Limits::default();
    let mode = Mode::Sample { pages: 2 };
    for _stream in 0..2 {
        let mut sample = TableSample::of(mode, &limits);
        assert_eq!(sample.rows(), Some(1_024));
        assert_eq!(sample.row_limit(), Some(1_025));
        sample.page_sent();
        assert!(!sample.full());
        sample.page_sent();
        assert!(sample.full());
    }
    // The pages of one stream do not use up those of another.
    assert_eq!(TableSample::run_pages(mode, &limits), usize::MAX);
    // The pages of the pipeline bound each stream.
    let beyond = TableSample::of(Mode::Sample { pages: 1_000 }, &limits);
    assert_eq!(beyond.rows(), Some(limits.pages * 512));
}

#[test]
fn a_run_reads_whole_tables_under_the_pages_of_the_run() {
    let limits = Limits::default();
    for mode in [Mode::Extract, Mode::Read] {
        let mut sample = TableSample::of(mode, &limits);
        for _ in 0..=limits.pages {
            sample.page_sent();
        }
        assert!(!sample.full());
        assert_eq!(sample.row_limit(), None);
        assert_eq!(TableSample::run_pages(mode, &limits), limits.pages);
    }
}
