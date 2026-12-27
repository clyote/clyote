//! Embed the editor schemas shipped by this binary. It reads the copies under `packaged/`
//! (`dev/scripts/sync-packaged-files.py`), which the published crate carries.
use std::{env, fs, path::Path};
fn main() {
    let root = Path::new("packaged");
    let schema_dir = root.join("schemas");
    println!("cargo:rerun-if-changed={}", schema_dir.display());
    let mut schemas: Vec<_> = fs::read_dir(schema_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_str().unwrap().ends_with(".schema.json"))
        .collect();
    schemas.sort();
    let mut catalog = String::from("pub(super) const SCHEMAS: &[(&str, &[u8])] = &[\n");
    for schema in schemas {
        println!("cargo:rerun-if-changed={}", schema.display());
        catalog.push_str(&format!(
            "({:?}, include_bytes!({:?})),\n",
            schema.file_name().unwrap(),
            schema.canonicalize().unwrap()
        ));
    }
    catalog.push_str("];\n");
    fs::write(
        Path::new(&env::var_os("OUT_DIR").unwrap()).join("init_assets.rs"),
        catalog,
    )
    .unwrap();
}
