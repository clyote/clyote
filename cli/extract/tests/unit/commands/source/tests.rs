use super::no_such_database;

#[test]
fn a_database_that_is_not_read_is_answered_with_the_ones_that_are() {
    let said = no_such_database("sqlite").expect("a database");
    assert!(
        said.starts_with("Clyote does not read sqlite. Databases it reads: "),
        "{said}"
    );
    assert!(
        !said.contains("files") && !said.contains("sheets"),
        "{said}"
    );
    assert_eq!(
        no_such_database("postgresql").as_deref(),
        Some("No source is named postgresql: write postgres.")
    );
    assert_eq!(no_such_database("pokeapi"), None);
}
