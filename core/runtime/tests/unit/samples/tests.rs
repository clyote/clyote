use super::*;

/// A folder of one test, removed with it.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("clyote-samples-{}", random()));
        fs::create_dir(&path).unwrap();
        Self(candidate::resolved(&path))
    }

    fn place(&self) -> Place {
        Place {
            root: self.0.join(HOME_DIRECTORY).join(AREA),
            keep_days: 7,
        }
    }

    fn pipeline(&self) -> PathBuf {
        self.0.join("pipelines/orders/pipeline.yaml")
    }

    fn key(&self) -> Key {
        Key::Pipeline(self.pipeline())
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn document(store: &Path) -> Value {
    json!({
        "kind": "pipeline",
        "destination": {
            "manifest": "local",
            "config": {"path": store, "format": "parquet", "reject_empty_overwrite": false},
        },
    })
}

fn record(rows: u64) -> Record {
    Record {
        read_at: Utc::now(),
        pages: 1,
        streams: vec![StreamCount {
            name: "orders".to_owned(),
            rows,
            complete: false,
        }],
        ..Record::default()
    }
}

/// A sample whose documents are saved and that is not finished yet.
fn started(scratch: &Scratch) -> Writing {
    let writing = begin(&scratch.place(), &scratch.key()).unwrap();
    let bytes = serde_json::to_vec(&document(&writing.store())).unwrap();
    writing
        .write_documents(&scratch.pipeline(), &bytes, &[])
        .unwrap();
    writing
}

fn finished(scratch: &Scratch, rows: u64) -> PathBuf {
    let writing = started(scratch);
    let folder = writing.folder().to_path_buf();
    fs::create_dir_all(folder.join("data")).unwrap();
    writing.finish(record(rows)).unwrap();
    folder
}

fn in_use(scratch: &Scratch) -> Option<Found> {
    current(&scratch.place(), &scratch.key()).unwrap()
}

/// What a run writes into a sample is known by the mark of the area above it.
#[test]
fn a_path_below_an_area_is_in_it() {
    let scratch = Scratch::new();
    let folder = finished(&scratch, 1);
    assert!(in_area(&folder.join("data/orders")));
    assert!(!in_area(&scratch.0.join("data/orders")));
}

#[test]
fn a_sample_of_an_earlier_release_is_still_read() {
    let scratch = Scratch::new();
    let writing = started(&scratch);
    let folder = writing.folder().to_path_buf();
    // It kept its rows and its records in `store/`, which its Pipeline names.
    fs::create_dir_all(folder.join("store")).unwrap();
    let bytes = serde_json::to_vec(&document(&folder.join("store"))).unwrap();
    fs::remove_file(folder.join(DOCUMENTS)).unwrap();
    writing
        .write_documents(&scratch.pipeline(), &bytes, &[])
        .unwrap();
    writing.finish(record(1)).unwrap();
    assert!(open(&folder, Some(&scratch.pipeline())).is_ok());
}

#[test]
fn a_finished_sample_is_the_one_in_use_and_holds_its_document() {
    let scratch = Scratch::new();
    assert!(in_use(&scratch).is_none());
    let folder = finished(&scratch, 3);
    let found = in_use(&scratch).unwrap();
    assert_eq!(
        (found.folder.clone(), found.expired),
        (folder.clone(), false)
    );
    assert_eq!(found.record.streams[0].rows, 3);
    assert_eq!(found.record.documents, [scratch.pipeline()]);
    let opened = open(&folder, Some(&scratch.pipeline())).unwrap();
    assert_eq!(opened.record.as_ref().unwrap().streams[0].rows, 3);
    let held = clyote_core::read_document_value(&scratch.pipeline(), "pipeline").unwrap();
    assert_eq!(held, document(&folder));
    drop(opened);
    // The document was held in memory only.
    assert!(!scratch.pipeline().exists());
}

#[test]
fn a_sample_being_made_is_read_by_its_stages_and_is_not_in_use() {
    let scratch = Scratch::new();
    let writing = started(&scratch);
    let opened = open(writing.folder(), Some(&scratch.pipeline())).unwrap();
    assert!(opened.record.is_none());
    assert!(in_use(&scratch).is_none());
}

#[test]
fn two_writers_at_once_keep_their_folders_and_the_last_to_finish_is_in_use() {
    let scratch = Scratch::new();
    let first = started(&scratch);
    let second = started(&scratch);
    let (one, two) = (first.folder().to_path_buf(), second.folder().to_path_buf());
    assert_ne!(one, two);
    sweep(&scratch.place());
    assert!(one.is_dir() && two.is_dir());
    first.finish(record(1)).unwrap();
    assert!(
        two.is_dir(),
        "the sweep of the first left the one being made"
    );
    assert_eq!(in_use(&scratch).unwrap().folder, one);
    second.finish(record(2)).unwrap();
    assert_eq!(in_use(&scratch).unwrap().folder, two);
    assert!(!one.exists());
}

#[test]
fn a_dropped_writer_leaves_nothing_and_a_killed_one_is_swept() {
    let scratch = Scratch::new();
    let former = finished(&scratch, 1);
    let dropped = started(&scratch);
    let folder = dropped.folder().to_path_buf();
    drop(dropped);
    assert!(!folder.exists());
    let mut killed = started(&scratch);
    let folder = killed.folder().to_path_buf();
    // A killed process deletes nothing; the system lets its lock go.
    killed.finished = true;
    drop(killed);
    assert!(folder.is_dir());
    sweep(&scratch.place());
    assert!(!folder.exists());
    assert_eq!(in_use(&scratch).unwrap().folder, former);
}

#[test]
fn a_sweep_leaves_a_folder_that_is_being_read() {
    let scratch = Scratch::new();
    let former = finished(&scratch, 1);
    let opened = open(&former, None).unwrap();
    let latest = finished(&scratch, 2);
    assert!(former.is_dir(), "a reader holds it");
    drop(opened);
    sweep(&scratch.place());
    assert!(!former.exists());
    assert!(latest.is_dir());
}

#[test]
fn a_sample_older_than_the_days_kept_expires_and_is_swept() {
    let scratch = Scratch::new();
    let folder = finished(&scratch, 1);
    let read_at = in_use(&scratch).unwrap().record.read_at;
    let at = |days, seconds| read_at + TimeDelta::days(days) + TimeDelta::seconds(seconds);
    let expired = |now| {
        current_at(&scratch.place(), &scratch.key(), now)
            .unwrap()
            .unwrap()
            .expired
    };
    assert!(!expired(at(7, 0)));
    assert!(expired(at(7, 1)));
    sweep_at(&scratch.place(), at(7, 0));
    assert!(folder.is_dir());
    sweep_at(&scratch.place(), at(7, 1));
    assert!(!folder.parent().unwrap().exists());
    assert!(in_use(&scratch).is_none());
}

#[test]
fn the_sweep_deletes_only_names_of_its_shape() {
    let scratch = Scratch::new();
    let folder = finished(&scratch, 1);
    let kept = [
        scratch.place().root.join("notes"),
        folder.parent().unwrap().join("notes"),
    ];
    for other in &kept {
        fs::create_dir(other).unwrap();
    }
    sweep_at(&scratch.place(), Utc::now() + TimeDelta::days(30));
    assert!(!folder.exists());
    assert!(kept.iter().all(|other| other.is_dir()));
}

#[cfg(unix)]
#[test]
fn folders_are_for_their_owner_alone() {
    use std::os::unix::fs::PermissionsExt;
    let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    let scratch = Scratch::new();
    let writing = started(&scratch);
    let folder = writing.folder().to_path_buf();
    let rows = writing.store().join("data/orders.parquet");
    fs::create_dir_all(rows.parent().unwrap()).unwrap();
    fs::write(&rows, b"rows").unwrap();
    set_mode(&rows, 0o644).unwrap();
    writing.finish(record(1)).unwrap();
    let key_folder = folder.parent().unwrap();
    for path in [
        key_folder,
        &scratch.place().root,
        &folder,
        &folder.join("data"),
    ] {
        assert_eq!(mode(path), 0o700, "{}", path.display());
    }
    for path in [
        scratch.place().root.join(IGNORE),
        key_folder.join(CURRENT),
        folder.join(LOCK),
        folder.join(DOCUMENTS),
        folder.join(RECORD),
        folder.join("data").join("orders.parquet"),
    ] {
        assert_eq!(mode(&path), 0o600, "{}", path.display());
    }
    assert_eq!(
        fs::read_to_string(scratch.place().root.join(IGNORE)).unwrap(),
        "*\n"
    );

    // An area that others can read is refused, and stays as it was.
    set_mode(&scratch.place().root, 0o755).unwrap();
    let refused = current(&scratch.place(), &scratch.key()).unwrap_err();
    assert_eq!(refused.code, UNSAFE);
    assert_eq!(
        begin(&scratch.place(), &scratch.key()).unwrap_err().code,
        UNSAFE
    );
    assert_eq!(mode(&scratch.place().root), 0o755);
}

#[cfg(unix)]
#[test]
fn a_link_at_each_level_is_refused() {
    let scratch = Scratch::new();
    let folder = finished(&scratch, 1);
    let key_folder = folder.parent().unwrap().to_path_buf();
    let levels = [
        scratch.place().root,
        key_folder.clone(),
        folder.clone(),
        key_folder.join(CURRENT),
        folder.join(RECORD),
        folder.join(DOCUMENTS),
        folder.join(LOCK),
        folder.join("data"),
    ];
    let elsewhere = scratch.0.join("elsewhere");
    for level in levels {
        fs::rename(&level, &elsewhere).unwrap();
        std::os::unix::fs::symlink(&elsewhere, &level).unwrap();
        let refused = match current(&scratch.place(), &scratch.key()) {
            Ok(Some(_)) => open(&folder, None).err(),
            Ok(None) => None,
            Err(refusal) => Some(refusal),
        };
        assert_eq!(
            refused.map(|refusal| refusal.code),
            Some(UNSAFE),
            "{}",
            level.display()
        );
        fs::remove_file(&level).unwrap();
        fs::rename(&elsewhere, &level).unwrap();
    }
    assert!(open(&folder, None).is_ok());
}

#[test]
fn a_forged_document_is_refused() {
    let scratch = Scratch::new();
    let folder = finished(&scratch, 1);
    let path = folder.join(DOCUMENTS);
    let original = fs::read(&path).unwrap();
    let refused = |documents: &Documents| {
        fs::write(&path, serde_json::to_vec(documents).unwrap()).unwrap();
        open(&folder, None).err().map(|refusal| refusal.code)
    };
    let saved = || serde_json::from_slice::<Documents>(&original).unwrap();

    // It reads another folder.
    let mut forged = saved();
    forged.pipeline.1 = serde_json::to_vec(&document(&scratch.0)).unwrap();
    assert_eq!(refused(&forged), Some(UNSAFE));

    // It holds a document that the record does not name.
    let mut forged = saved();
    forged.beside = vec![(folder.join("other.yaml"), b"{}".to_vec())];
    assert_eq!(refused(&forged), Some(UNSAFE));

    // `current` is a path.
    fs::write(&path, &original).unwrap();
    fs::write(folder.parent().unwrap().join(CURRENT), "../..").unwrap();
    assert_eq!(
        current(&scratch.place(), &scratch.key()).unwrap_err().code,
        UNSAFE
    );
}

#[test]
fn only_a_document_that_writes_in_its_own_folder_passes() {
    let store = Path::new("/samples/orders/store");
    assert!(only_writes_in(&document(store), store).is_ok());
    let changed = |change: &dyn Fn(&mut Value)| {
        let mut document = document(store);
        change(&mut document);
        only_writes_in(&document, store)
            .err()
            .map(|refusal| refusal.code)
    };
    let changes: [&dyn Fn(&mut Value); 10] = [
        &|document| document["destination"]["manifest"] = json!("gcs"),
        &|document| document["destination"]["secrets"] = json!({}),
        &|document| document["destination"]["config"]["path"] = json!("/elsewhere"),
        &|document| document["destination"]["config"]["bucket"] = json!("orders"),
        &|document| document["control"] = json!({}),
        &|document| document["output"] = json!({"events": {}}),
        &|document| document["transform"] = json!({"totals": {"destination": {}}}),
        &|document| document["enrich"] = json!({"labels": {"events": {}}}),
        &|document| document["transform"] = json!({"totals": {"output": {"prefix": "x"}}}),
        &|document| document["notify"] = json!({}),
    ];
    for (at, change) in changes.into_iter().enumerate() {
        assert_eq!(changed(change), Some(UNSAFE), "change {at}");
    }
    assert_eq!(
        changed(&|document| document["transform"] = json!({"totals": {"sql": "totals.sql"}})),
        None
    );
}

#[test]
fn an_id_never_leads_out_of_the_area() {
    let scratch = Scratch::new();
    let key = Key::Official("../../x".to_owned());
    let writing = begin(&scratch.place(), &key).unwrap();
    let folder = writing.folder();
    assert_eq!(
        folder.parent().and_then(Path::parent),
        Some(scratch.place().root.as_path())
    );
    assert!(is_named(folder.parent().unwrap(), is_key_name));
    assert!(is_named(folder, is_sample_name));
    assert!(key.folder_name().starts_with("x-"));
    let long = Key::Official("A".repeat(100)).folder_name();
    assert_eq!(long.len(), NAME_CHARS + 17);
}

#[test]
fn each_query_of_an_address_is_a_list_of_its_own_and_no_part_of_it_names_a_folder() {
    let folder = |address: &str| Key::Url(address.to_owned()).folder_name();
    let open = folder("https://api.invalid/v1/orders?status=open");
    assert_ne!(open, folder("https://api.invalid/v1/orders?status=closed"));
    assert_ne!(open, folder("https://api.invalid/v1/orders"));
    assert!(open.starts_with("source-"), "{open}");
    assert!(is_key_name(&open), "{open}");
}

#[cfg(unix)]
#[test]
fn a_new_folder_that_stays_open_to_others_is_refused_and_not_left() {
    let scratch = Scratch::new();
    let folder = scratch.0.join("rows");
    // As a mount that shows every folder as 0777 does.
    let refused = make_folder_closed(&folder, |path, _| set_mode(path, 0o777)).unwrap_err();
    assert_eq!(refused.code, UNSAFE);
    assert!(
        refused.message.contains("sample.path"),
        "{}",
        refused.message
    );
    assert!(!folder.exists());
}

#[cfg(unix)]
#[test]
fn a_folder_that_holds_other_things_is_never_taken_for_the_area() {
    let scratch = Scratch::new();
    let root = scratch.place().root;
    // Names with the shape of those of an area.
    let key_folder = root.join("backup-2026122714030012");
    let theirs = key_folder.join("20261227T140311-8f2c");
    fs::create_dir_all(&theirs).unwrap();
    for folder in [&root, &key_folder, &theirs] {
        set_mode(folder, 0o700).unwrap();
    }
    let refused = begin(&scratch.place(), &scratch.key()).unwrap_err();
    assert_eq!(refused.code, UNSAFE);
    assert!(
        refused.message.contains("sample.path"),
        "{}",
        refused.message
    );
    sweep_at(&scratch.place(), Utc::now() + TimeDelta::days(30));
    assert_eq!(remove_all(&scratch.place()).unwrap(), 0);
    assert!(theirs.is_dir());
    assert!(!root.join(IGNORE).exists() && !root.join(MARK).exists());
}

#[test]
fn remove_deletes_the_sample_of_one_key_or_all() {
    let scratch = Scratch::new();
    let other = Key::Official("customers".to_owned());
    assert!(!remove(&scratch.place(), &scratch.key()).unwrap());
    let folder = finished(&scratch, 1);
    begin(&scratch.place(), &other)
        .unwrap()
        .finish(record(1))
        .unwrap();
    assert!(remove(&scratch.place(), &scratch.key()).unwrap());
    assert!(!folder.exists());
    assert!(current(&scratch.place(), &other).unwrap().is_some());
    assert_eq!(remove_all(&scratch.place()).unwrap(), 1);
    assert!(current(&scratch.place(), &other).unwrap().is_none());
}

#[test]
fn a_path_written_in_sample_json_is_never_read() {
    let scratch = Scratch::new();
    let elsewhere = scratch.0.join("elsewhere");
    fs::write(&elsewhere, "a file of the user").unwrap();
    let writing = started(&scratch);
    let folder = writing.folder().to_path_buf();
    let mut sampled = record(1);
    sampled.pipeline = Some(PipelineFile {
        path: elsewhere,
        sha256: "0".to_owned(),
    });
    writing.finish(sampled).unwrap();
    assert!(!in_use(&scratch).unwrap().record.pipeline_changed);
    let opened = open(&folder, Some(&scratch.pipeline())).unwrap();
    assert!(!opened.record.unwrap().pipeline_changed);
}

/// A child of another thread holds the lock of a sample just finished for a moment.
#[test]
fn a_lock_held_for_a_moment_does_not_refuse_a_finished_sample() {
    let scratch = Scratch::new();
    let folder = finished(&scratch, 1);
    let held = File::open(folder.join(LOCK)).unwrap();
    held.try_lock().unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(20));
        drop(held);
    });
    open(&folder, Some(&scratch.pipeline())).unwrap();
    release.join().unwrap();
}

#[cfg(unix)]
#[test]
fn a_pipe_in_the_area_is_refused_and_not_waited_for() {
    let scratch = Scratch::new();
    let folder = finished(&scratch, 1);
    let record = folder.join(RECORD);
    fs::remove_file(&record).unwrap();
    let made = std::process::Command::new("mkfifo")
        .arg(&record)
        .status()
        .unwrap();
    assert!(made.success());
    let refusal = current(&scratch.place(), &scratch.key()).unwrap_err();
    assert_eq!(refusal.code, UNSAFE, "{}", refusal.message);
}

#[test]
fn a_changed_pipeline_file_is_said() {
    let scratch = Scratch::new();
    let file = scratch.pipeline();
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, "before").unwrap();
    let writing = started(&scratch);
    let mut sampled = record(1);
    sampled.pipeline = Some(PipelineFile::of(&file, b"before"));
    writing.finish(sampled).unwrap();
    assert!(!in_use(&scratch).unwrap().record.pipeline_changed);
    fs::write(&file, "after").unwrap();
    let found = in_use(&scratch).unwrap();
    assert!(found.record.pipeline_changed);
    assert!(
        found
            .record
            .line()
            .ends_with(" The Pipeline changed since: run the sample again.")
    );
    assert_eq!(found.record.to_json()["pipeline_changed"], true);
}

#[test]
fn a_changed_file_of_a_stage_or_of_the_manifest_is_said_too() {
    let scratch = Scratch::new();
    let file = scratch.pipeline();
    let folder = file.parent().unwrap().to_path_buf();
    let manifest = scratch.0.join("manifests/shop/manifest.yaml");
    let sql = folder.join("shape.sql");
    let outside = scratch.0.with_extension("outside.sql");
    let pipeline = format!(
        "kind: pipeline\nid: orders\nsource: {{manifest: shop}}\ntransform:\n  shape:\n    outputs:\n      orders: {{sql: shape.sql}}\n      others: {{sql: {}}}\n",
        outside.display()
    );
    for (path, text) in [
        (&file, pipeline.as_str()),
        (&manifest, "kind: manifest\n"),
        (&sql, "SELECT 1"),
        (&outside, "SELECT 1"),
    ] {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }
    let writing = started(&scratch);
    let mut sampled = record(1);
    sampled.pipeline = Some(PipelineFile::of(&file, pipeline.as_bytes()));
    writing.finish(sampled).unwrap();
    let changed = || in_use(&scratch).unwrap().record.pipeline_changed;
    assert!(!changed());
    for path in [&sql, &manifest] {
        let before = fs::read(path).unwrap();
        fs::write(path, "other").unwrap();
        assert!(changed(), "{}", path.display());
        fs::write(path, before).unwrap();
        assert!(!changed(), "{}", path.display());
    }
    // A file outside the bundle is never read.
    fs::write(&outside, "other").unwrap();
    assert!(!changed());
    fs::remove_file(&outside).unwrap();
}

#[test]
fn the_line_and_the_key_of_a_sample() {
    let stream = |name: &str, rows, complete| StreamCount {
        name: name.to_owned(),
        rows,
        complete,
    };
    let record = Record {
        read_at: "2026-12-27T14:03:11Z".parse().unwrap(),
        pages: 1,
        streams: vec![stream("orders", 100, false), stream("customers", 12, true)],
        ..Record::default()
    };
    assert_eq!(
        record.line(),
        "Sample, not all the data: 100 rows of orders, 12 of customers, read 2026-12-27 14:03 (1 page of each)."
    );
    assert_eq!(
        record.to_json(),
        json!({
            "rows": 112,
            "read_at": "2026-12-27T14:03:11Z",
            "pages": 1,
            "complete": false,
            "streams": [
                {"name": "orders", "rows": 100, "complete": false},
                {"name": "customers", "rows": 12, "complete": true},
            ],
            "left_out": [],
            "pipeline_changed": false,
        })
    );
}

#[test]
fn the_area_is_the_project_s_or_the_user_s() {
    let scratch = Scratch::new();
    let project = scratch.0.join("project");
    let home = scratch.0.join("home");
    let own = home.join(HOME_DIRECTORY);
    let pipeline = project.join("pipelines/orders.yaml");
    fs::create_dir_all(pipeline.parent().unwrap()).unwrap();
    let folders = Folders {
        config_dir: None,
        home: Some(home.clone().into_os_string()),
        xdg_config_home: None,
    };
    let root = |pipeline: Option<&Path>, settings: Option<&Settings>, server: bool| {
        place_in(pipeline, settings, &folders, Some(&own), server)
    };
    assert_eq!(
        root(Some(&pipeline), None, false).unwrap(),
        Place {
            root: project.join(".clyote/samples"),
            keep_days: 7
        }
    );
    assert_eq!(root(None, None, false).unwrap().root, own.join(AREA));
    let loose = scratch.0.join("orders.yaml");
    assert_eq!(
        root(Some(&loose), None, false).unwrap().root,
        own.join(AREA)
    );
    let named = Folders {
        config_dir: Some(scratch.0.join("config").into_os_string()),
        home: Some(home.clone().into_os_string()),
        xdg_config_home: None,
    };
    assert_eq!(
        place_in(Some(&pipeline), None, &named, Some(&own), false)
            .unwrap()
            .root,
        own.join(AREA)
    );

    let settings = |lines: &str| {
        let text = format!("api_version: clyote/v1\nkind: settings\nsample:\n{lines}");
        fs::write(project.join("settings.yaml"), text).unwrap();
        clyote_core::settings::of_pipeline(&pipeline).unwrap()
    };
    let relative = settings("  path: rows\n  keep_days: 30\n");
    assert_eq!(
        root(Some(&pipeline), relative.as_ref(), true).unwrap(),
        Place {
            root: project.join("rows"),
            keep_days: 30
        }
    );
    let elsewhere = scratch.0.join("elsewhere");
    let absolute = settings(&format!("  path: {}\n", elsewhere.display()));
    assert_eq!(
        root(Some(&pipeline), absolute.as_ref(), false)
            .unwrap()
            .root,
        elsewhere
    );
    assert_eq!(
        root(Some(&pipeline), absolute.as_ref(), true)
            .unwrap_err()
            .code,
        UNSAFE
    );
    assert_eq!(
        place_in(None, None, &folders, None, false)
            .unwrap_err()
            .code,
        UNSAFE
    );
}

#[cfg(unix)]
#[test]
fn a_link_in_the_rows_or_on_the_way_to_the_area_is_refused() {
    use std::os::unix::fs::symlink;

    let scratch = Scratch::new();
    let folder = finished(&scratch, 1);
    let outside = scratch.0.join("outside");
    fs::create_dir_all(&outside).unwrap();
    let store = folder.join("store");
    fs::create_dir_all(store.join("orders")).unwrap();
    for link in [store.join("objects"), store.join("orders/part.parquet")] {
        symlink(&outside, &link).unwrap();
        let refused = open(&folder, None).err().map(|refusal| refusal.code);
        assert_eq!(refused, Some(UNSAFE), "{}", link.display());
        fs::remove_file(&link).unwrap();
    }
    assert!(open(&folder, None).is_ok());

    let project = scratch.0.join("linked");
    let pipeline = project.join("pipelines/orders.yaml");
    fs::create_dir_all(pipeline.parent().unwrap()).unwrap();
    let folders = Folders {
        config_dir: None,
        home: Some(scratch.0.join("home").into_os_string()),
        xdg_config_home: None,
    };
    let place = |settings: Option<&Settings>| {
        place_in(Some(&pipeline), settings, &folders, None, false)
            .map(drop)
            .map_err(|refusal| refusal.code)
    };
    assert_eq!(place(None), Ok(()));
    symlink(&outside, project.join(HOME_DIRECTORY)).unwrap();
    assert_eq!(place(None), Err(UNSAFE));

    fs::write(
        project.join("settings.yaml"),
        "api_version: clyote/v1\nkind: settings\nsample:\n  path: kept/rows\n",
    )
    .unwrap();
    let settings = clyote_core::settings::of_pipeline(&pipeline).unwrap();
    assert_eq!(place(settings.as_ref()), Ok(()));
    symlink(&outside, project.join("kept")).unwrap();
    assert_eq!(place(settings.as_ref()), Err(UNSAFE));
}

#[test]
fn a_published_version_is_kept_by_its_location_and_id() {
    let scratch = Scratch::new();
    let copy = |name: &str| {
        let path = scratch.0.join(name).join("pipelines/orders.yaml");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            &path,
            "api_version: clyote/v1\nkind: pipeline\nid: orders\n",
        )
        .unwrap();
        Key::of_version("gs://bucket".to_owned(), &path)
    };
    assert_eq!(copy("one"), copy("two"));
    assert_eq!(
        copy("one"),
        Key::Config {
            location: "gs://bucket".to_owned(),
            id: "orders".to_owned()
        }
    );
}

#[test]
fn a_sample_in_use_is_not_removed() {
    let scratch = Scratch::new();
    let place = scratch.place();
    let folder = finished(&scratch, 1);
    let busy = |removed: io::Result<bool>| removed.unwrap_err().kind();

    // Being read.
    let opened = open(&folder, None).unwrap();
    assert_eq!(
        busy(remove(&place, &scratch.key())),
        io::ErrorKind::ResourceBusy
    );
    assert_eq!(
        remove_all(&place).unwrap_err().kind(),
        io::ErrorKind::ResourceBusy
    );
    assert!(folder.join(RECORD).is_file());
    drop(opened);

    // Being made, beside the one that is finished.
    let writing = started(&scratch);
    assert_eq!(
        busy(remove(&place, &scratch.key())),
        io::ErrorKind::ResourceBusy
    );
    assert!(folder.join(RECORD).is_file() && writing.folder().is_dir());
    drop(writing);

    assert!(remove(&place, &scratch.key()).unwrap());
    assert!(!folder.exists());
}

#[test]
fn a_sample_without_its_record_is_read_only_while_it_is_made() {
    let scratch = Scratch::new();
    let writing = started(&scratch);
    assert!(open(writing.folder(), None).unwrap().record.is_none());

    let folder = finished(&scratch, 1);
    fs::remove_file(folder.join(RECORD)).unwrap();
    let refused = open(&folder, None).err().map(|refusal| refusal.code);
    assert_eq!(refused, Some(NOT_FOUND));
}

#[cfg(unix)]
#[test]
fn a_folder_is_closed_from_the_start_and_a_key_being_switched_is_not_swept() {
    use std::os::unix::fs::PermissionsExt;

    let scratch = Scratch::new();
    let folder = scratch.0.join("new");
    make_folder_closed(&folder, |path, _| {
        // Before anything closes it.
        assert_eq!(fs::metadata(path)?.permissions().mode() & 0o077, 0);
        Ok(())
    })
    .unwrap();

    let sample = finished(&scratch, 1);
    let key_folder = sample.parent().unwrap();
    let later = Utc::now() + TimeDelta::days(30);
    let switching = key_lock(key_folder).unwrap();
    switching.lock().unwrap();
    sweep_at(&scratch.place(), later);
    assert!(sample.is_dir() && key_folder.join(CURRENT).is_file());

    // And the sample that finishes waits for it.
    let writing = started(&scratch);
    let next = writing.folder().to_path_buf();
    let finishing = std::thread::spawn(move || writing.finish(record(2)));
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(!finishing.is_finished());
    drop(switching);
    finishing.join().unwrap().unwrap();
    assert_eq!(in_use(&scratch).unwrap().folder, next);
}

#[test]
fn the_days_of_a_source_are_those_of_the_settings_in_config() {
    let scratch = Scratch::new();
    let config = scratch.0.join("config");
    fs::create_dir_all(&config).unwrap();
    fs::write(
        config.join("settings.yaml"),
        "api_version: clyote/v1\nkind: settings\nsample:\n  keep_days: 2\n",
    )
    .unwrap();
    let settings = own_settings(&scratch.0).expect("the settings of the own folder");
    assert_eq!(settings.sample_keep_days(), Some(2));
}
