use super::{home_place, of_source, own, shown};
use std::path::{Path, PathBuf};

#[test]
fn a_name_that_is_no_id_reads_the_folder_given() {
    let here = PathBuf::from("somewhere");
    assert_eq!(of_source("./openapi.yaml", here.clone()), here);
}

#[test]
fn a_folder_outside_the_home_is_shown_whole() {
    let folder = Path::new("/nowhere/at-all/clyote");
    assert_eq!(shown(folder), "/nowhere/at-all/clyote");
}

#[test]
fn the_folder_of_clyote_is_the_home_place_its_config_holds() {
    let own = own().expect("a home");
    let home = own.parent().unwrap().to_path_buf();
    assert_eq!(home_place(home.clone()), own);
    assert_eq!(home_place(home.join("")), own);
    assert_eq!(home_place(own.clone()), own);
    let elsewhere = PathBuf::from("/nowhere/at-all");
    assert_eq!(home_place(elsewhere.clone()), elsewhere);
}
