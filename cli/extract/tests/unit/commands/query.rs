//! `clyote query`: the words it gives the transform surface.
use std::ffi::OsString;
use std::path::PathBuf;

use super::{Globals, QueryArgs, after_select, words};

#[test]
fn the_sql_is_one_word_of_the_surface_whatever_it_starts_with() {
    let args = QueryArgs {
        name: Some("orders".to_owned()),
        select: None,
        sql: Some("-- totals\nSELECT count(*) FROM orders".to_owned()),
        file: None,
        show: Some(5),
        sample: false,
        source: None,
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

#[test]
fn with_select_the_word_without_an_option_is_the_sql() {
    let mut args = QueryArgs {
        name: Some("select 1".to_owned()),
        select: Some("orders".to_owned()),
        sql: None,
        file: None,
        show: None,
        sample: false,
        source: None,
    };
    assert_eq!(after_select(&mut args), Ok(()));
    assert_eq!(args.sql.as_deref(), Some("select 1"));
    assert_eq!(args.name, None);
}

#[test]
fn a_query_with_no_select_asks_the_surface_for_the_list_and_an_empty_one_does_not() {
    let mut args = QueryArgs {
        name: Some("orders".to_owned()),
        select: None,
        sql: None,
        file: None,
        show: None,
        sample: false,
        source: None,
    };
    let globals = Globals {
        json: false,
        log_level: None,
        quiet: false,
    };
    let listed = |args: &QueryArgs| {
        words(args, PathBuf::from("orders.yaml"), &globals).contains(&OsString::from("--list"))
    };
    assert!(listed(&args));
    args.sql = Some(String::new());
    assert!(!listed(&args));
}
