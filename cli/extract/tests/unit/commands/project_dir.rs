use super::{of_source, shown};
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
