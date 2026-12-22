//! `clyote query`: the words it gives the transform surface.
use std::ffi::OsString;
use std::path::PathBuf;

use super::{Globals, QueryArgs, words};

#[test]
fn the_sql_is_one_word_of_the_surface_whatever_it_starts_with() {
    let args = QueryArgs {
        name: "orders".to_owned(),
        sql: Some("-- totals\nSELECT count(*) FROM orders".to_owned()),
        file: None,
        show: Some(5),
    };
    let globals = Globals {
        json: true,
        log_level: None,
        quiet: false,
    };
    let expected: Vec<OsString> = [
        "query",
        "--pipeline",
        "orders.yaml",
        "--sql=-- totals\nSELECT count(*) FROM orders",
        "--show=5",
        "--json",
    ]
    .map(OsString::from)
    .to_vec();
    assert_eq!(
        words(&args, PathBuf::from("orders.yaml"), &globals),
        expected
    );
}
