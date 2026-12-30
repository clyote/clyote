//! `create stage` checks the stage from memory: `--plan` needs no folder it can write, and a run
//! that writes leaves no temporary file.
#![cfg(all(unix, feature = "http", feature = "localfs", feature = "gcs"))]
use super::*;
use clap::Parser;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;

#[derive(Parser)]
struct Wrapper {
    #[command(flatten)]
    args: AddArgs,
}

fn arguments(extra: &[&str]) -> AddArgs {
    let mut argv = vec!["stage", "--kind", "transform"];
    argv.extend_from_slice(extra);
    Wrapper::parse_from(argv).args
}

/// A copy of the `pipeline-create-pokeapi` fixture.
struct Bundle(PathBuf);

impl Bundle {
    fn new() -> Self {
        crate::register_for_validation().expect("destinations register");
        let path = std::env::temp_dir().join(format!("clyote-add-unit-{}", uuid::Uuid::new_v4()));
        let fixture =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/pipeline-create-pokeapi");
        for relative in [
            "manifests/official/pokeapi/0.1.0/manifest.yaml",
            "manifests/official/pokeapi/0.1.0/registry.json",
            "product.lock",
        ] {
            copy(&fixture, &path, relative);
        }
        copy(&fixture, &path, "pipelines/pokemon/pipeline.yaml");
        Self(path)
    }

    fn pipeline(&self) -> PathBuf {
        self.0.join("pipelines/pokemon/pipeline.yaml")
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        set_folder_mode(&self.0, 0o755);
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn copy(from: &Path, to: &Path, relative: &str) {
    let target = to.join(relative);
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::copy(from.join(relative), target).unwrap();
}

/// Every file and folder below `folder`, with the bytes of each file.
fn listing(folder: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(listing(&path));
            found.insert(path, Vec::new());
        } else {
            let bytes = std::fs::read(&path).unwrap();
            found.insert(path, bytes);
        }
    }
    found
}

/// Sets the mode of `folder` and of every folder below it.
fn set_folder_mode(folder: &Path, mode: u32) {
    let _ = std::fs::set_permissions(folder, std::fs::Permissions::from_mode(mode));
    for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            set_folder_mode(&path, mode);
        }
    }
}

#[test]
fn a_planned_stage_works_on_a_folder_that_cannot_be_written() {
    let bundle = Bundle::new();
    let before = listing(&bundle.0);
    set_folder_mode(&bundle.0, 0o555);

    let done = add(&arguments(&["--plan"]), &bundle.pipeline()).map_err(|p| p[0].text());

    let done = done.unwrap();
    assert!(!done.files.is_empty());
    let lines = done.planned.expect("a plan holds the lines");
    assert!(lines.contains("pokemon-transform"), "{lines}");
    assert_eq!(listing(&bundle.0), before);
}

#[test]
fn a_stage_reads_only_the_streams_the_pipeline_selects() {
    let bundle = Bundle::new();
    // A second stream of the source that the Pipeline does not select, with no primary key. A
    // published file is not edited, so the Pipeline reads a manifest of the project.
    let published = bundle
        .0
        .join("manifests/official/pokeapi/0.1.0/manifest.yaml");
    let manifest = bundle.0.join("manifests/pokeapi/manifest.yaml");
    let mut text = std::fs::read_to_string(published).unwrap();
    std::fs::create_dir_all(manifest.parent().unwrap()).unwrap();
    let pipeline = std::fs::read_to_string(bundle.pipeline()).unwrap();
    std::fs::write(
        bundle.pipeline(),
        pipeline.replace("manifest: official:pokeapi@0.1.0", "manifest: pokeapi"),
    )
    .unwrap();
    text.push_str(
        "  - name: berry\n    path: berry\n    method: GET\n    records_path:\n      - results\n    schema:\n      type: object\n",
    );
    std::fs::write(&manifest, text).unwrap();
    std::fs::remove_file(bundle.0.join("product.lock")).unwrap();

    let done = add(&arguments(&["--plan"]), &bundle.pipeline()).map_err(|p| p[0].text());

    let lines = done.unwrap().planned.expect("a plan holds the lines");
    assert!(lines.contains("stream: pokemon"), "{lines}");
    assert!(!lines.contains("berry"), "{lines}");
}

#[test]
fn a_written_stage_leaves_no_temporary_file() {
    let bundle = Bundle::new();
    let mut expected: Vec<PathBuf> = listing(&bundle.0).into_keys().collect();

    let done = add(&arguments(&[]), &bundle.pipeline()).map_err(|p| p[0].text());

    let done = done.unwrap();
    let folder = bundle.pipeline().parent().unwrap().to_path_buf();
    for file in &done.files {
        expected.push(folder.join(file));
    }
    expected.push(folder.join("sql"));
    expected.sort();
    let found: Vec<PathBuf> = listing(&bundle.0).into_keys().collect();
    assert_eq!(found, expected);
}

#[test]
fn create_stage_creates_its_files_anew() {
    let bundle = Bundle::new();
    let folder = bundle.pipeline().parent().unwrap().to_path_buf();
    let elsewhere = bundle.0.join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let pipeline = std::fs::read(bundle.pipeline()).unwrap();
    let planned = add(&arguments(&["--plan"]), &bundle.pipeline()).map_err(|p| p[0].text());
    let table = folder.join(&planned.unwrap().files[0]);
    let sql = table.parent().unwrap().to_path_buf();
    let refused = || {
        let refused = match add(&arguments(&[]), &bundle.pipeline()) {
            Ok(done) => panic!("added stage {}", done.stage),
            Err(problems) => problems[0].message.clone(),
        };
        assert_eq!(std::fs::read(bundle.pipeline()).unwrap(), pipeline);
        assert_eq!(std::fs::read_dir(&elsewhere).unwrap().count(), 0);
        refused
    };

    // A link that leads nowhere has its name already.
    std::fs::create_dir_all(&sql).unwrap();
    std::os::unix::fs::symlink(elsewhere.join("new.sql"), &table).unwrap();
    let message = refused();
    assert!(message.contains(" exists: "), "{message}");

    // The folder of the SQL files is the Pipeline's own, not a link.
    std::fs::remove_dir_all(&sql).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &sql).unwrap();
    let message = refused();
    assert!(message.contains(" is a link: "), "{message}");
    std::fs::remove_file(&sql).unwrap();

    // The temporary file beside the Pipeline is created too; what has its name stays.
    let temporary = folder.join(format!(".pipeline.yaml.add-{}", std::process::id()));
    std::os::unix::fs::symlink(elsewhere.join("new.yaml"), &temporary).unwrap();
    refused();
    assert!(temporary.symlink_metadata().is_ok());
    assert!(table.symlink_metadata().is_err());
}

#[test]
fn the_next_step_names_the_pipeline_the_sql_file_and_the_sample() {
    let done = |files: &[&str]| Done {
        pipeline: PathBuf::from("./pipelines/pokemon/pipeline.yaml"),
        stage: "pokemon-transform".to_owned(),
        files: files.iter().map(PathBuf::from).collect(),
        given: Vec::new(),
        warning: None,
        replaces_tables: false,
        planned: None,
    };
    // SQL that was given is not to be edited.
    let given = next_step(&Done {
        given: vec!["pokemon".to_owned()],
        ..done(&["sql/pokemon.sql"])
    });
    assert!(
        !given.contains("edit ")
            && given.contains(" validate pipeline pokemon`")
            && given.contains(" run pipeline pokemon.pokemon-transform --sample`"),
        "{given}"
    );
    let one_starter = next_step(&Done {
        given: vec!["pokemon".to_owned()],
        ..done(&["sql/pokemon.sql", "sql/moves.sql"])
    });
    assert!(
        one_starter.contains("edit ./pipelines/pokemon/sql/moves.sql, then run"),
        "{one_starter}"
    );
    let transform = next_step(&done(&["sql/pokemon.sql"]));
    assert!(
        transform.contains("edit ./pipelines/pokemon/sql/pokemon.sql")
            && transform.contains(" validate pipeline pokemon`")
            && transform.contains(" run pipeline pokemon.pokemon-transform --sample`"),
        "{transform}"
    );
    let enrich = next_step(&done(&[]));
    assert!(
        enrich.contains(" run pipeline pokemon.pokemon-transform --plan`"),
        "{enrich}"
    );
    assert_eq!(
        pipeline_word(Path::new("/srv/x/pipeline.yaml")),
        "/srv/x/pipeline.yaml"
    );
}

/// `--stream` chooses what a stage reads, for both kinds, and an option of the other kind is
/// refused by its own name.
#[test]
fn stream_chooses_what_a_transform_stage_reads() {
    let bundle = Bundle::new();
    let refusal = |args: AddArgs| match add(&args, &bundle.pipeline()) {
        Ok(done) => panic!("added stage {}", done.stage),
        Err(problems) => problems[0].message.clone(),
    };

    let done = add(
        &arguments(&["--stream", "pokemon", "--plan"]),
        &bundle.pipeline(),
    )
    .unwrap_or_else(|problems| panic!("{}", problems[0].message));
    let lines = done.planned.expect("a plan");
    assert!(lines.contains("stream: pokemon"), "{lines}");

    let message = refusal(arguments(&["--stream", "nope"]));
    assert!(message.starts_with("--stream \"nope\""), "{message}");

    let message = refusal(arguments(&["--enrich-input", "file"]));
    assert_eq!(
        message,
        "--kind transform does not take --enrich-input: it is an option of --kind enrich"
    );

    let enrich = |extra: &[&str]| {
        let argv = ["stage", "--kind", "enrich"].iter().chain(extra);
        Wrapper::parse_from(argv).args
    };
    let message = refusal(enrich(&[
        "--transform-table",
        "a=pokemon",
        "--transform-key",
        "a=id",
    ]));
    assert_eq!(
        message,
        "--kind enrich does not take --transform-table, --transform-key: they are options of --kind transform"
    );
    let message = refusal(enrich(&["--stream", "a", "--stream", "b"]));
    assert!(message.contains("give --stream once"), "{message}");
}
