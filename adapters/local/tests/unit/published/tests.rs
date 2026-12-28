//! The publication of readable folders over files: names, a cut publication, a replaced view,
//! what is left alone, and the claim of a folder.
use super::*;
use clyote_core::commit::{
    CasResult, CommitControlPort, CommitPointer, CommittedRun, POINTER_SCHEMA_VERSION,
    SourceSyncMode, StreamView, WriteMode, parse_pointer_object, pointer_path,
};
use clyote_core::execution::ObjectPort;
use clyote_core::mapping::OutputIdentity;
use clyote_core::raw_names::{StageHome, claim_raw_folders};
use clyote_object_store::flat_parts::stage_table::{TableRun, place_stage_table};
use clyote_object_store::flat_parts::{
    FlatPartsOutcome, FlatPartsTarget, FlatStream, publish_flat_parts,
};

const T: Duration = Duration::from_secs(5);
const PIPELINE: &str = "shop";
const KEY: &str = "[null,\"orders\"]";

/// An empty folder of one test, removed when it drops.
struct Folder(PathBuf);

impl Folder {
    fn new(label: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("clyote-published-{label}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn store(&self) -> LocalObjectStore {
        LocalObjectStore::new(self.0.join("control/shop")).unwrap()
    }

    fn published(&self) -> LocalPublished {
        LocalPublished::open(&self.0.join("control/shop"), &self.0).unwrap()
    }

    /// The files under `data/`, by name, with their text.
    fn data(&self) -> Vec<(String, String)> {
        let mut found = Vec::new();
        walk(&self.0.join("data"), "", "", usize::MAX, &mut found).unwrap();
        let mut files = found
            .into_iter()
            // The owners of the folders and the `.gitignore` of `data/` are no table's files.
            .filter(|file| !file.path.ends_with(OWNER_FILE) && file.path != ".gitignore")
            .map(|file| {
                let text = fs::read_to_string(self.0.join("data").join(&file.path)).unwrap();
                (by_number(&file.path), text)
            })
            .collect::<Vec<_>>();
        files.sort();
        files
    }

    fn names(&self) -> Vec<String> {
        self.data().into_iter().map(|(name, _)| name).collect()
    }
}

/// A published file's name in the `part-<number>` form, which these tests compare numbers and
/// folders by; the start and the run a name carries are asserted on their own.
fn by_number(path: &str) -> String {
    let (folder, file) = path.rsplit_once('/').map_or(("", path), |(a, b)| (a, b));
    let split = file
        .rsplit_once('.')
        .and_then(|(stem, extension)| Some((stem.rsplit_once('-')?, extension)));
    match split {
        Some(((start, number), extension))
            if start.as_bytes().get(8) == Some(&b'T')
                && start.as_bytes().get(15) == Some(&b'Z') =>
        {
            let number: u64 = number.parse().unwrap();
            let slash = if folder.is_empty() { "" } else { "/" };
            format!("{folder}{slash}part-{number:08}.{extension}")
        }
        _ => path.to_owned(),
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Stage one part of a run as the writer does.
fn stage_part(
    store: &mut LocalObjectStore,
    run: &str,
    part: usize,
    day: Option<&str>,
) -> ObjectRef {
    let day = day
        .map(|day| format!("partition_date={day}/"))
        .unwrap_or_default();
    let path = format!("_clyote/staging/{PIPELINE}/{run}/a/stream=orders/{day}part-{part:05}.csv");
    let bytes = format!("{run}-{part}").into_bytes();
    let generation = ObjectPort::put(store, &path, bytes.clone(), T).unwrap();
    ObjectRef {
        path,
        generation,
        sha256: clyote_core::digest::sha256_hex(&bytes),
        bytes: bytes.len() as u64,
        records: 1,
    }
}

/// Commit `objects` as the stream's whole view (`replace`) or appended to it, as run `run`.
fn commit(store: &mut LocalObjectStore, run: &str, objects: Vec<ObjectRef>, replace: bool) {
    // The record a commit leaves of its run, which holds the run's start.
    let record = br#"{"created_at":"2026-12-01T10:00:00Z"}"#.to_vec();
    store
        .compare_and_swap(&format!("commits/{PIPELINE}/{run}/a.json"), None, record, T)
        .unwrap();
    let path = pointer_path(PIPELINE);
    let current = CommitControlPort::read(store, &path, T).unwrap();
    let mut pointer = current
        .as_ref()
        .map(|stored| parse_pointer_object(stored).unwrap())
        .unwrap_or(CommitPointer {
            schema_version: POINTER_SCHEMA_VERSION,
            ..CommitPointer::default()
        });
    let view = pointer
        .streams
        .entry(KEY.to_owned())
        .or_insert_with(|| StreamView {
            identity: OutputIdentity {
                schema: "1".repeat(64),
                format: "2".repeat(64),
            },
            objects: Vec::new(),
            segments: Vec::new(),
            previous_identities: Vec::new(),
            identity_reset: false,
        });
    if replace {
        view.objects.clear();
    }
    view.objects.extend(objects.iter().cloned());
    pointer.history.push(CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        run_id: run.to_owned(),
        attempt_id: "a".to_owned(),
        stream: KEY.to_owned(),
        mode: if replace {
            WriteMode::Overwrite
        } else {
            WriteMode::Append
        },
        source_mode: SourceSyncMode::FullRefresh,
        objects,
        prepared_record: None,
    });
    let written = store
        .compare_and_swap(
            &path,
            current.map(|stored| stored.generation),
            serde_json::to_vec(&pointer).unwrap(),
            T,
        )
        .unwrap();
    assert!(matches!(written, CasResult::Written { .. }));
}

fn streams() -> Vec<FlatStream> {
    vec![FlatStream {
        key: KEY.to_owned(),
        dir: "orders".to_owned(),
        empty_part: None,
        home: None,
    }]
}

fn target(streams: &[FlatStream]) -> FlatPartsTarget<'_> {
    FlatPartsTarget {
        pipeline_id: PIPELINE,
        prefix: "",
        raw_path: PIPELINE,
        streams,
    }
}

fn publish_with(
    store: &mut LocalObjectStore,
    data: &mut impl PublishedObjectPort,
) -> Result<FlatPartsOutcome, &'static str> {
    let streams = streams();
    publish_flat_parts(store, data, target(&streams), T).unwrap()[0]
        .outcome
        .clone()
}

fn publish(folder: &Folder) -> Result<FlatPartsOutcome, &'static str> {
    publish_with(&mut folder.store(), &mut folder.published())
}

#[test]
fn committed_objects_become_readable_files_and_nothing_twice() {
    let folder = Folder::new("append");
    let mut store = folder.store();
    let first = vec![
        stage_part(&mut store, "r1", 0, None),
        stage_part(&mut store, "r1", 1, Some("2026-12-23")),
    ];
    commit(&mut store, "r1", first, false);
    // A run that staged its part and failed before its commit.
    stage_part(&mut store, "r2", 0, None);
    assert!(matches!(
        publish(&folder),
        Ok(FlatPartsOutcome::Published { copied: 2, .. })
    ));
    assert_eq!(
        folder.data(),
        [
            (
                "shop/orders/dt=2026-12-23/part-00000000.csv".to_owned(),
                "r1-1".to_owned()
            ),
            (
                "shop/orders/part-00000000.csv".to_owned(),
                "r1-0".to_owned()
            ),
        ]
    );
    assert_eq!(publish(&folder), Ok(FlatPartsOutcome::AlreadyPublished));
}

/// A port that stops after `copies` copies, as a process that died there would.
struct Cut {
    inner: LocalPublished,
    copies: usize,
}

impl PublishedObjectPort for Cut {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        if self.copies == 0 {
            return Err(CommitError::StoreFailure);
        }
        self.copies -= 1;
        self.inner.copy_create_only(source, name, timeout)
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner.holds_exactly(name, bytes, sha256, timeout)
    }

    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        self.inner.list_published(prefix, max_objects, timeout)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner.delete_published(name, generation, timeout)
    }
}

#[test]
fn a_replaced_view_keeps_the_old_files_until_the_new_ones_are_there() {
    let folder = Folder::new("replace");
    let mut store = folder.store();
    let first = vec![stage_part(&mut store, "r1", 0, Some("2026-12-22"))];
    commit(&mut store, "r1", first, true);
    publish(&folder).unwrap();
    let second = vec![
        stage_part(&mut store, "r2", 0, None),
        stage_part(&mut store, "r2", 1, None),
    ];
    commit(&mut store, "r2", second, true);
    for copies in [0, 1] {
        let mut cut = Cut {
            inner: folder.published(),
            copies,
        };
        assert!(publish_with(&mut store, &mut cut).is_err());
        assert!(
            folder
                .names()
                .contains(&"shop/orders/dt=2026-12-22/part-00000000.csv".to_owned()),
            "cut after {copies}: {:?}",
            folder.names()
        );
    }
    assert!(matches!(
        publish(&folder),
        Ok(FlatPartsOutcome::Published { retired: 1, .. })
    ));
    assert_eq!(
        folder.names(),
        [
            "shop/orders/part-00000000.csv",
            "shop/orders/part-00000001.csv"
        ]
    );
    // The day that emptied is gone with its file.
    assert!(!folder.0.join("data/shop/orders/dt=2026-12-22").exists());
}

#[test]
fn a_file_someone_else_put_there_stays_and_one_in_the_way_is_never_replaced() {
    let folder = Folder::new("others");
    let mine = folder.0.join("data/shop/orders/notes.csv");
    let in_the_way = folder.0.join("data/shop/orders/part-00000000.csv");
    fs::create_dir_all(mine.parent().unwrap()).unwrap();
    fs::write(&mine, "mine").unwrap();
    fs::write(&in_the_way, "mine").unwrap();
    let mut store = folder.store();
    let first = vec![stage_part(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, false);
    assert_eq!(
        publish(&folder),
        Err(clyote_object_store::flat_parts::NAME_TAKEN)
    );
    assert_eq!(fs::read_to_string(&in_the_way).unwrap(), "mine");
    assert_eq!(fs::read_to_string(&mine).unwrap(), "mine");
}

#[test]
fn a_folder_with_parts_and_no_record_is_not_published_into() {
    for left in [
        "part-00000000.csv",
        "dt=2026-01-01/part-00000000.csv",
        "dt=2026-01-01/compacted-0123456789abcdef0123456789abcdef.parquet",
    ] {
        let folder = Folder::new("unrecorded");
        let file = folder.0.join("data/shop/orders").join(left);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(&file, "old").unwrap();
        let mut store = folder.store();
        let first = vec![stage_part(&mut store, "r1", 0, Some("2026-12-23"))];
        commit(&mut store, "r1", first, false);
        assert_eq!(
            publish(&folder),
            Err(clyote_object_store::flat_parts::NAME_TAKEN),
            "{left}"
        );
        assert_eq!(folder.names(), [format!("shop/orders/{left}")]);
        let record = clyote_object_store::flat_parts::state_path(PIPELINE, "orders");
        assert!(
            CommitControlPort::read(&mut store, &record, T)
                .unwrap()
                .is_none()
        );
        fs::remove_dir_all(folder.0.join("data/shop/orders")).unwrap();
        assert!(matches!(
            publish(&folder),
            Ok(FlatPartsOutcome::Published { copied: 1, .. })
        ));
    }
}

#[test]
fn a_first_publication_beside_a_persons_files_goes_through() {
    let folder = Folder::new("person");
    let day = folder.0.join("data/shop/orders/dt=2026-12-23");
    fs::create_dir_all(&day).unwrap();
    fs::write(folder.0.join("data/shop/orders/notes.csv"), "mine").unwrap();
    fs::write(day.join("report.parquet"), "mine").unwrap();
    let mut store = folder.store();
    let first = vec![stage_part(&mut store, "r1", 0, Some("2026-12-23"))];
    commit(&mut store, "r1", first, false);
    assert!(matches!(
        publish(&folder),
        Ok(FlatPartsOutcome::Published { copied: 1, .. })
    ));
    assert_eq!(
        folder.names(),
        [
            "shop/orders/dt=2026-12-23/part-00000000.csv",
            "shop/orders/dt=2026-12-23/report.parquet",
            "shop/orders/notes.csv"
        ]
    );
}

#[test]
fn a_first_publication_that_was_cut_is_finished_not_refused() {
    for (copies, label) in [(0, "first-cut-0"), (1, "first-cut-1")] {
        let folder = Folder::new(label);
        let mut store = folder.store();
        let first = vec![
            stage_part(&mut store, "r1", 0, None),
            stage_part(&mut store, "r1", 1, None),
        ];
        commit(&mut store, "r1", first, false);
        let mut cut = Cut {
            inner: folder.published(),
            copies,
        };
        assert!(publish_with(&mut store, &mut cut).is_err());
        assert_eq!(folder.names().len(), copies);
        // The record was written before the first copy, so the folder is not looked at again.
        assert!(matches!(
            publish(&folder),
            Ok(FlatPartsOutcome::Published { .. })
        ));
        assert_eq!(folder.names().len(), 2);
    }
}

#[test]
fn a_listing_skips_temporary_files_and_removes_old_leftovers() {
    let folder = Folder::new("leftovers");
    let directory = folder.0.join("data/shop/orders");
    fs::create_dir_all(&directory).unwrap();
    let young = directory.join(".clyote-file-1-0");
    let old = directory.join(".clyote-file-1-1");
    for path in [&young, &old] {
        fs::write(path, "half").unwrap();
    }
    File::options()
        .write(true)
        .open(&old)
        .unwrap()
        .set_modified(SystemTime::now() - LEFTOVER_AGE - Duration::from_secs(60))
        .unwrap();
    let listed = folder
        .published()
        .list_published("data/shop/orders/", 10, T)
        .unwrap();
    assert!(listed.is_empty(), "{listed:?}");
    assert!(young.exists() && !old.exists());
}

#[test]
fn a_published_name_never_leaves_the_base() {
    let folder = Folder::new("escape");
    let mut port = folder.published();
    for name in ["../x", "data/../../x", "data//x", "/etc/x"] {
        assert_eq!(
            port.put_create_only(name, b"x".to_vec(), T),
            Err(CommitError::StoreFailure),
            "{name}"
        );
    }
}

fn names(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(stream, name)| ((*stream).to_owned(), (*name).to_owned()))
        .collect()
}

#[test]
fn a_folder_belongs_to_the_first_pipeline_and_stream_that_claim_it() {
    let folder = Folder::new("claim");
    let orders = names(&[(KEY, "orders")]);
    claim_data_folders(&folder.0, "", "shop", "shop", &orders, None).unwrap();
    claim_data_folders(&folder.0, "", "shop", "shop", &orders, None).unwrap();
    assert_eq!(
        claim_data_folders(&folder.0, "", "store", "shop", &orders, None),
        Err(RawFolderClaim::Owned {
            folder: "shop/orders".to_owned(),
            owner_pipeline: "shop".to_owned(),
            owner_stream: KEY.to_owned(),
        })
    );
    // Folders that macOS and Windows would make one are refused on every system.
    for (raw_path, raw_name, existing) in
        [("Shop", "customers", "shop"), ("shop", "Orders", "orders")]
    {
        assert_eq!(
            claim_data_folders(
                &folder.0,
                "",
                "other",
                raw_path,
                &names(&[(KEY, raw_name)]),
                None
            ),
            Err(RawFolderClaim::LetterCase {
                folder: format!("{raw_path}/{raw_name}"),
                existing: existing.to_owned(),
            })
        );
    }
    // A name that could leave its folder is one folder inside data/.
    claim_data_folders(&folder.0, "", "shop", "..", &names(&[(KEY, "a/b")]), None).unwrap();
    assert!(folder.0.join("data/~2E~2E/a~2Fb/.owner.json").is_file());
}

/// The home of the stage `store-transform` of the Pipeline `store`. The run that writes its table
/// `orders` is `PIPELINE`, whose own raw path is its id.
fn home(taken: &[&str]) -> StageHome {
    StageHome::new(
        "store",
        "store-transform",
        taken.iter().map(|name| (*name).to_owned()),
        ["orders".to_owned()],
    )
}

/// Decide where the table of the run `pipeline_id` is published, as its publication does.
fn place(folder: &Folder, pipeline_id: &str, home: &StageHome) -> Option<String> {
    try_place(folder, pipeline_id, home).unwrap()
}

fn try_place(
    folder: &Folder,
    pipeline_id: &str,
    home: &StageHome,
) -> Result<Option<String>, &'static str> {
    let mut stream = streams().remove(0);
    let run = TableRun {
        pipeline_id,
        prefix: "",
        raw_path: pipeline_id,
    };
    let mut claim = |pipeline_id: &str, raw_path: &str, names: &BTreeMap<String, String>| {
        claim_data_folders(&folder.0, "", pipeline_id, raw_path, names, None).map(|_| ())
    };
    place_stage_table(
        &mut folder.store(),
        &mut folder.published(),
        run,
        &mut stream,
        home,
        &mut claim,
        T,
    )?;
    Ok(stream.home)
}

/// Place the table of the run `PIPELINE` and publish it.
fn publish_table(folder: &Folder, home: &StageHome) -> Result<FlatPartsOutcome, &'static str> {
    let mut streams = streams();
    streams[0].home = place(folder, PIPELINE, home);
    publish_flat_parts(
        &mut folder.store(),
        &mut folder.published(),
        target(&streams),
        T,
    )
    .unwrap()[0]
        .outcome
        .clone()
}

fn commit_one(folder: &Folder, run: &str, replace: bool) {
    let mut store = folder.store();
    let part = vec![stage_part(&mut store, run, 0, None)];
    commit(&mut store, run, part, replace);
}

#[test]
fn a_stage_table_lies_beside_the_tables_of_its_pipeline_and_stays_there() {
    let folder = Folder::new("table-plain");
    commit_one(&folder, "r1", false);
    publish_table(&folder, &home(&["customers"])).unwrap();
    assert_eq!(folder.names(), ["store/orders/part-00000000.csv"]);
    // A stream of the same name added to the Pipeline later: the table stays, and the stream
    // finds the folder taken.
    commit_one(&folder, "r2", false);
    publish_table(&folder, &home(&["orders"])).unwrap();
    assert_eq!(
        folder.names(),
        [
            "store/orders/part-00000000.csv",
            "store/orders/part-00000001.csv"
        ]
    );
    assert!(matches!(
        claim_raw_folders(
            &mut folder.store(),
            "store",
            "store",
            &names(&[(KEY, "orders")]),
            T
        ),
        Err(RawFolderClaim::Owned { .. })
    ));
}

#[test]
fn a_stage_table_named_as_a_stream_lies_in_the_folder_of_its_stage() {
    let folder = Folder::new("table-stream");
    // The stream of the Pipeline and its file.
    claim_data_folders(
        &folder.0,
        "",
        "store",
        "store",
        &names(&[(KEY, "orders")]),
        None,
    )
    .unwrap();
    let stream = folder.0.join("data/store/orders/part-00000000.csv");
    fs::write(&stream, "the stream's").unwrap();
    commit_one(&folder, "r1", false);
    publish_table(&folder, &home(&["orders"])).unwrap();
    commit_one(&folder, "r2", true);
    publish_table(&folder, &home(&["orders"])).unwrap();
    // Replacing the table removes its own file only.
    assert_eq!(
        folder.names(),
        [
            "store/orders/part-00000000.csv",
            "store/store-transform/orders/part-00000001.csv"
        ]
    );
    // The stage's folder holds folders, so no stream and no table takes it.
    for (pipeline_id, stream) in [("store", KEY), ("other-transform--x", "[null,\"x\"]")] {
        assert!(matches!(
            claim_raw_folders(
                &mut folder.store(),
                pipeline_id,
                "store",
                &names(&[(stream, "store-transform")]),
                T
            ),
            Err(RawFolderClaim::Owned { .. })
        ));
    }
}

#[test]
fn two_stages_never_share_a_folder_and_a_stage_folder_is_never_inside_a_table() {
    let folder = Folder::new("table-stages");
    assert_eq!(
        place(&folder, "first--orders", &home(&[])),
        Some("store".to_owned())
    );
    let second = StageHome::new("store", "second", Vec::new(), ["orders".to_owned()]);
    assert_eq!(
        place(&folder, "second--orders", &second),
        Some("store/second".to_owned())
    );
    // Both decisions are kept, whatever the document says later.
    assert_eq!(
        place(&folder, "first--orders", &home(&["orders"])),
        Some("store".to_owned())
    );
    assert_eq!(
        place(&folder, "second--orders", &second),
        Some("store/second".to_owned())
    );
    // A stage named as a table that is taken cannot make its folder inside it, and a folder of
    // no step has no other to fall back to.
    let third = StageHome::new("store", "orders", Vec::new(), ["orders".to_owned()]);
    assert_eq!(
        try_place(&folder, "orders--orders", &third),
        Err("raw_folder_owned")
    );
}

#[test]
fn a_stage_table_published_before_stays_where_it_is() {
    for (area, label) in [("data", "table-former-data"), ("raw", "table-former-raw")] {
        let folder = Folder::new(label);
        if area == "raw" {
            // What makes an unrecorded stream of this run publish under raw/.
            fs::create_dir_all(folder.0.join("raw/shop")).unwrap();
            fs::write(folder.0.join("raw/shop/earlier"), "").unwrap();
        }
        commit_one(&folder, "r1", false);
        assert!(publish(&folder).is_ok());
        commit_one(&folder, "r2", false);
        publish_table(&folder, &home(&[])).unwrap();
        let files = fs::read_dir(folder.0.join(format!("{area}/shop/orders")))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name != OWNER_FILE)
            .map(|name| by_number(&name))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            files.into_iter().collect::<Vec<_>>(),
            ["part-00000000.csv", "part-00000001.csv"],
            "{area}"
        );
        assert!(!folder.0.join("data/store").exists(), "{area}");
    }
}

#[test]
fn a_refused_disk_claim_writes_nothing_and_a_left_marker_is_taken_over() {
    let folder = Folder::new("claim-all");
    let claim = |pipeline: &str, path: &str, tables: &[(&str, &str)], control: Option<&Path>| {
        claim_data_folders(&folder.0, "", pipeline, path, &names(tables), control)
    };
    let second = "[null,\"two\"]";
    claim("one", "shop", &[(KEY, "orders")], None).unwrap();
    claim("two", "shop", &[(second, "balance"), (KEY, "orders")], None).unwrap_err();
    assert!(!folder.0.join("data/shop/balance/.owner.json").exists());
    assert!(folder.0.join("data/.gitignore").is_file());
    // No table folder holds the table folder of another.
    assert!(matches!(
        claim("two", "shop/orders", &[(KEY, "items")], None),
        Err(RawFolderClaim::Nested { .. })
    ));
    assert!(matches!(
        claim("two", "", &[(KEY, "shop")], None),
        Err(RawFolderClaim::Nested { .. })
    ));
    // A Pipeline that committed nothing does not keep a folder from the next.
    let records = folder.0.join("_clyote/control/failed");
    crate::LocalObjectStore::new(records.clone()).unwrap();
    claim("failed", "shop", &[(KEY, "stripe")], Some(&records)).unwrap();
    // Two that start at once: the first has no commit pointer yet, and keeps its claim.
    claim("next", "shop", &[(KEY, "stripe")], None).unwrap_err();
    let pointer = serde_json::to_vec(&CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        ..CommitPointer::default()
    })
    .unwrap();
    crate::LocalObjectStore::new(records.clone())
        .unwrap()
        .compare_and_swap(&pointer_path("failed"), None, pointer, T)
        .unwrap();
    claim("next", "shop", &[(KEY, "stripe")], None).unwrap();
    assert!(folder.0.join("_clyote/.gitignore").is_file());
}

/// A stage whose table has the name of a stream, in the folder of a step: its own folder's
/// marker does not refuse it.
#[test]
fn a_stage_claims_the_table_inside_its_own_folder() {
    let folder = Folder::new("stage-step");
    let claim = |pipeline: &str, path: &str, tables: &[(&str, &str)]| {
        claim_data_folders(&folder.0, "", pipeline, path, &names(tables), None)
    };
    let of_stage = [(clyote_core::raw_names::STAGE_TABLES, "stage")];
    claim("stage", "transformed/shop", &of_stage).unwrap();
    claim("shop--orders", "transformed/shop/stage", &[(KEY, "orders")]).unwrap();
    assert!(
        folder
            .0
            .join("data/transformed/shop/stage/orders/.owner.json")
            .is_file()
    );
}
