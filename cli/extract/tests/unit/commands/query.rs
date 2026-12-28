//! `clyote query`: the words it gives the transform surface.
use std::ffi::OsString;
use std::path::PathBuf;

use super::{Globals, QueryArgs, after_select, select_needed, tables_of, words};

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
fn a_query_with_no_select_names_the_tables_and_gives_one_example() {
    let mut args = QueryArgs {
        name: Some("pokeapi".to_owned()),
        select: None,
        sql: None,
        file: None,
        show: None,
        sample: false,
        source: None,
    };
    assert_eq!(after_select(&mut args), Ok(()));
    let pipeline = serde_json::json!({
        "extract": {"streams": [{"name": "pokemon"}, {"name": "ability"}]},
        "transform": {"totals": {"outputs": {"pokemon_totals": {}}}},
    });
    assert_eq!(
        tables_of(&pipeline),
        ["pokemon", "ability", "pokemon_totals"]
    );
    assert_eq!(
        select_needed("pokeapi", "pokeapi", &tables_of(&pipeline)),
        "`query` needs one SELECT, after the pipeline or in `--file`.\n\
         Tables of `pokeapi`: pokemon, ability, pokemon_totals.\n\
         For example:\n  clyote query pokeapi \"SELECT * FROM pokemon LIMIT 10\""
    );
    assert!(
        select_needed("shop", "shop", &["Order Lines"])
            .ends_with("\n  clyote query shop 'SELECT * FROM \"Order Lines\" LIMIT 10'")
    );
}
