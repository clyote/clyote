use clyote_core::destinations::DestinationStore;
use std::collections::BTreeMap;

use clyote_core::commit::{CasResult, CommitError, VersionedObject};
use clyote_enrich::{LockOutcome, Usage, ensure_lock};

use super::*;

/// A control port in memory that keeps the object names it was given.
#[derive(Default)]
struct Memory(BTreeMap<String, Vec<u8>>);

impl CommitControlPort for Memory {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.get(path).map(|bytes| VersionedObject {
            bytes: bytes.clone(),
            generation: 1,
        }))
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.0.contains_key(path) {
            return Err(CommitError::ConcurrentModification);
        }
        self.0.insert(path.to_owned(), bytes);
        Ok(1)
    }

    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        _: usize,
        _: Duration,
    ) -> Result<Vec<clyote_core::commit::ListedObject>, CommitError> {
        Ok(self
            .0
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, bytes)| clyote_core::commit::ListedObject {
                path: name.clone(),
                generation: 1,
                updated_at: chrono::DateTime::UNIX_EPOCH,
                bytes: bytes.len() as u64,
            })
            .collect())
    }
}

fn result(text: &str) -> CachedResult {
    CachedResult {
        output: serde_json::json!({ "summary": text }),
        model_version: "fake-model-001".to_owned(),
        usage: Usage {
            input_tokens: 10,
            input_audio_tokens: 0,
            output_tokens: 5,
            thoughts_tokens: 0,
        },
        cost_usd: 0.001,
    }
}

fn key() -> CacheKey {
    CacheKey {
        operation: "summary".to_owned(),
        result_id: "ab".repeat(32),
    }
}

fn names(store: &ResultStore<Memory>) -> Vec<String> {
    store.store().0.keys().cloned().collect()
}

#[test]
fn a_result_is_kept_create_only_under_the_hidden_area_of_the_destination_prefix() {
    for (prefix, root) in [
        ("", "_clyote"),
        ("derived/enrich/", "derived/enrich/_clyote"),
    ] {
        let store = ResultStore::new(Memory::default(), prefix);
        assert_eq!(store.get(&key()).unwrap(), None);
        store.put(&key(), &result("first")).unwrap();
        assert_eq!(
            names(&store),
            [format!(
                "{root}/control/enrich/shared/cache/summary/{}.json",
                "ab".repeat(32)
            )]
        );
        // A second writer of the same content leaves the first entry as it is, and is no error.
        store.put(&key(), &result("second")).unwrap();
        assert_eq!(store.get(&key()).unwrap(), Some(result("first")));
    }
}

#[test]
fn the_local_cache_reads_lists_and_prunes_only_through_its_own_store() {
    let root = std::env::temp_dir().join(format!("enrich-cache-test-{}", uuid::Uuid::new_v4()));
    let local = clyote_local::LocalObjectStore::new(root.clone()).unwrap();
    // An entry in the object store, outside the checkpointed cache, is not a hit of a local cache.
    let plain = ResultStore::new(local.clone(), "derived");
    plain.put(&key(), &result("object store")).unwrap();
    let store = ResultStore::for_process(
        DestinationStore::new(local).in_directory(root.clone()),
        "derived",
    );
    assert_eq!(store.get(&key()).unwrap(), None);
    assert!(
        store
            .list_objects("enrich/shared/cache/summary/")
            .unwrap()
            .is_empty()
    );

    store.put(&key(), &result("checkpointed")).unwrap();
    assert_eq!(store.get(&key()).unwrap(), Some(result("checkpointed")));
    let names = store.list_objects("enrich/shared/cache/summary/").unwrap();
    assert_eq!(names.len(), 1);
    for name in names {
        assert!(store.delete_object(&name).unwrap());
        assert!(store.read_object(&name).unwrap().is_none());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn an_entry_that_is_not_a_result_is_a_miss() {
    let store = ResultStore::new(Memory::default(), "");
    store.store().0.insert(
        store.current(&format!("enrich/{}", cache_name(&key()))),
        b"not json".to_vec(),
    );
    assert_eq!(store.get(&key()).unwrap(), None);
}

#[test]
fn a_result_over_one_mebibyte_is_refused() {
    let store = ResultStore::new(Memory::default(), "");
    let big = "x".repeat(MAX_CACHED_RESULT_BYTES);
    assert!(store.put(&key(), &result(&big)).is_err());
    assert!(names(&store).is_empty());
}

#[test]
fn objects_are_written_create_only_listed_by_prefix_and_named_as_the_engine_names_them() {
    let store = ResultStore::new(Memory::default(), "pre");
    let day = "enrich/surveys/stats/dt=2026-11-21/";
    for name in ["derived/summary/run-2.json", "derived/summary/run-1.json"] {
        let path = format!("{day}{name}");
        assert_eq!(
            store.create_object(&path, "first").unwrap(),
            CreateOutcome::Created
        );
        assert_eq!(
            store.create_object(&path, "second").unwrap(),
            CreateOutcome::AlreadyExists
        );
        assert_eq!(store.read_object(&path).unwrap().as_deref(), Some("first"));
    }
    store
        .create_object(
            "enrich/surveys/stats/dt=2026-11-22/derived/summary/run-3.json",
            "x",
        )
        .unwrap();
    assert_eq!(
        store.list_objects(day).unwrap(),
        [
            format!("{day}derived/summary/run-1.json"),
            format!("{day}derived/summary/run-2.json")
        ],
        "one day, in name order"
    );
    assert_eq!(
        names(&store)[0],
        "pre/_clyote/control/enrich/surveys/stats/dt=2026-11-21/derived/summary/run-1.json"
    );
}

#[test]
fn a_taxonomy_lock_is_written_once_under_the_pipeline_in_the_hidden_area() {
    let store = ResultStore::new(Memory::default(), "pre");
    let identity = clyote_enrich::TaxonomyIdentity {
        name: "survey-reason".to_owned(),
        version: 2,
        labels_digest: "d1".to_owned(),
    };
    assert_eq!(
        ensure_lock(&store, "surveys", &identity, "2026-11-21T00:00:00Z").unwrap(),
        LockOutcome::Created
    );
    assert_eq!(
        names(&store),
        ["pre/_clyote/control/enrich/surveys/taxonomies/survey-reason/v2.lock.json"]
    );
    assert_eq!(
        ensure_lock(&store, "surveys", &identity, "2026-11-22T00:00:00Z").unwrap(),
        LockOutcome::Matched
    );
    let edited = clyote_enrich::TaxonomyIdentity {
        labels_digest: "d2".to_owned(),
        ..identity
    };
    assert!(matches!(
        ensure_lock(&store, "surveys", &edited, "2026-11-22T00:00:00Z"),
        Err(clyote_enrich::LockError::Edited(_))
    ));
}

/// A store whose destination has a `control` block: the logical names are the declared place, and
/// the names under `_clyote/control/` are what an earlier release left beside the data.
mod control_place {
    use std::sync::Arc;

    use clyote_core::commit::ListedObject;

    use super::*;
    use crate::spend::{Spend, record_batch, spent_in};

    const BEFORE: &str = "derived/_clyote/control/";

    #[derive(Default)]
    struct Rows {
        objects: BTreeMap<String, (Vec<u8>, u64)>,
        /// The stages the store was told keep their records in the declared place.
        held: Vec<String>,
    }

    /// Both places in memory, shared by the stores of runs that go on at once.
    #[derive(Clone, Default)]
    struct Shared(Arc<Mutex<Rows>>);

    impl Shared {
        fn rows(&self) -> std::sync::MutexGuard<'_, Rows> {
            self.0.lock().unwrap()
        }

        fn store(&self) -> ResultStore<Self> {
            ResultStore::new(self.clone(), "derived").in_control_place("surveys")
        }

        fn left(&self, path: &str, text: &str) {
            let row = (text.as_bytes().to_vec(), 1);
            self.rows().objects.insert(format!("{BEFORE}{path}"), row);
        }

        fn text(&self, name: &str) -> Option<String> {
            self.rows()
                .objects
                .get(name)
                .map(|(bytes, _)| String::from_utf8_lossy(bytes).into_owned())
        }
    }

    impl CommitControlPort for Shared {
        fn read(
            &mut self,
            path: &str,
            _: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            Ok(self
                .rows()
                .objects
                .get(path)
                .map(|(bytes, generation)| VersionedObject {
                    bytes: bytes.clone(),
                    generation: *generation,
                }))
        }

        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            _: Duration,
        ) -> Result<u64, CommitError> {
            let mut rows = self.rows();
            if rows.objects.contains_key(path) {
                return Err(CommitError::ConcurrentModification);
            }
            rows.objects.insert(path.to_owned(), (bytes, 1));
            Ok(1)
        }

        fn compare_and_swap(
            &mut self,
            path: &str,
            expected: Option<u64>,
            bytes: Vec<u8>,
            _: Duration,
        ) -> Result<CasResult, CommitError> {
            let mut rows = self.rows();
            let current = rows.objects.get(path).map(|(_, generation)| *generation);
            if current != expected {
                return Ok(CasResult::Conflict);
            }
            let generation = current.unwrap_or(0) + 1;
            rows.objects.insert(path.to_owned(), (bytes, generation));
            Ok(CasResult::Written { generation })
        }

        fn list_objects(
            &mut self,
            prefix: &str,
            _: usize,
            _: Duration,
        ) -> Result<Vec<ListedObject>, CommitError> {
            Ok(self
                .rows()
                .objects
                .iter()
                .filter(|(name, _)| name.starts_with(prefix))
                .map(|(name, (bytes, generation))| ListedObject {
                    path: name.clone(),
                    generation: *generation,
                    updated_at: chrono::DateTime::UNIX_EPOCH,
                    bytes: bytes.len() as u64,
                })
                .collect())
        }

        fn delete_object_generation(
            &mut self,
            path: &str,
            generation: u64,
            _: Duration,
        ) -> Result<bool, CommitError> {
            let mut rows = self.rows();
            if rows.objects.get(path).map(|(_, held)| *held) != Some(generation) {
                return Ok(false);
            }
            rows.objects.remove(path);
            Ok(true)
        }

        fn hold_tool_records(&mut self, id: &str, _: Duration) -> Result<(), CommitError> {
            self.rows().held.push(id.to_owned());
            Ok(())
        }
    }

    #[test]
    fn what_was_spent_before_and_after_the_move_is_counted_once_each() {
        let shared = Shared::default();
        let spend = r#"{"usd":0.5,"tokens":100}"#;
        shared.left(
            "enrich/surveys/spend/dt=2026-12-01/attempt-before.json",
            spend,
        );
        let store = shared.store();
        let day = "2026-12-01".parse().unwrap();
        let paid = Spend {
            usd: 0.25,
            tokens: 7,
        };
        assert!(record_batch(&store, "surveys", day, "job", paid).unwrap());
        let new = "enrich/surveys/spend/dt=2026-12-01/batch-job.json";
        assert!(shared.text(new).is_some(), "written under its logical name");
        assert_eq!(spent_in(&store, "surveys", None, day).unwrap(), (0.75, 107));

        // A record that is in both places is one record.
        let copy = "enrich/surveys/spend/dt=2026-12-01/attempt-before.json";
        store.create_only(copy, spend.as_bytes().to_vec()).unwrap();
        assert_eq!(spent_in(&store, "surveys", None, day).unwrap(), (0.75, 107));
        assert_eq!(
            shared.rows().held,
            ["surveys"],
            "told once, before the write"
        );
    }

    #[test]
    fn a_record_left_beside_the_data_is_not_created_again() {
        let shared = Shared::default();
        let job = "enrich/surveys/spend/dt=2026-12-01/batch-job.json";
        shared.left(job, r#"{"usd":0.5,"tokens":100}"#);
        let store = shared.store();
        let paid = Spend {
            usd: 0.5,
            tokens: 100,
        };
        let day = "2026-12-01".parse().unwrap();
        assert!(!record_batch(&store, "surveys", day, "job", paid).unwrap());
        assert_eq!(store.swap_object(job, None, "{}").unwrap(), None);
        assert_eq!(shared.text(job), None);
        assert!(shared.rows().held.is_empty(), "nothing was written");
    }

    #[test]
    fn of_two_runs_that_read_a_record_beside_the_data_one_writes_it() {
        let shared = Shared::default();
        let path = "enrich/surveys/waiting.json";
        shared.left(path, "before");
        let (first, second) = (shared.store(), shared.store());
        let (text, seen_first) = first.read_versioned(path).unwrap().unwrap();
        assert_eq!(text, "before");
        let (_, seen_second) = second.read_versioned(path).unwrap().unwrap();
        let written = first.swap_object(path, Some(seen_first), "first").unwrap();
        assert!(written.is_some());
        let refused = second
            .swap_object(path, Some(seen_second), "second")
            .unwrap();
        assert_eq!(refused, None);
        let (text, _) = second.read_versioned(path).unwrap().unwrap();
        assert_eq!(text, "first");
        assert_eq!(
            shared.text(&format!("{BEFORE}{path}")).as_deref(),
            Some("before"),
            "what was beside the data is not touched"
        );
    }

    #[test]
    fn a_cached_answer_left_beside_the_data_is_used_and_a_run_copies_it() {
        let shared = Shared::default();
        let path = format!("enrich/{}", cache_name(&key()));
        shared.left(&path, &result("paid").to_json().to_string());

        let reader = shared.store();
        assert_eq!(reader.get(&key()).unwrap(), Some(result("paid")));
        assert_eq!(shared.text(&path), None, "a reader writes nothing");
        assert!(shared.rows().held.is_empty());

        let run = shared.store().carrying_over();
        assert_eq!(run.get(&key()).unwrap(), Some(result("paid")));
        assert!(shared.text(&path).is_some());
        assert_eq!(shared.rows().held, ["surveys"]);

        let listed = run.list_objects("enrich/shared/cache/summary/").unwrap();
        assert_eq!(listed, std::slice::from_ref(&path));
        assert!(run.delete_object(&path).unwrap());
        assert!(shared.rows().objects.is_empty(), "removed from both places");
    }

    #[test]
    fn a_new_answer_is_written_to_the_declared_place_alone() {
        let shared = Shared::default();
        let store = shared.store();
        store.put(&key(), &result("paid")).unwrap();
        let names: Vec<String> = shared.rows().objects.keys().cloned().collect();
        assert_eq!(names, [format!("enrich/{}", cache_name(&key()))]);
        assert_eq!(store.get(&key()).unwrap(), Some(result("paid")));
    }

    #[test]
    fn a_large_cache_of_a_declared_place_is_listed_in_pages() {
        let scope = "enrich/shared/cache/analysis-field/";
        let pages = Shared::default().store().cache_pages(scope);
        assert_eq!(pages.len(), 16);
        assert_eq!(pages[10], format!("{scope}a"));
        let beside = ResultStore::new(Memory::default(), "");
        assert_eq!(beside.cache_pages(scope), [scope]);
    }
}
